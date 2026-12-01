"""Reschedule saga: the task Lambda behind the Step Functions state machine.

infrastructure/statemachines/reschedule-saga.asl.json calls `handler` once per step with
{"action": <step>, "saga": <state>, "execution": <execution name>} and gets the updated state back.

    ValidateRequest -> ClaimTargetSeat -> SwitchAppointment -> ReleaseOriginalSeat -> Finalize
                                               |                     |
                                               |                     +-- fails --> CompensateRevertAppointment
                                               +-- fails ----------------------------> CompensateReleaseTarget
                                                                                        -> MarkCompensated -> Fail

From the patient's side the operation is atomic: they always hold exactly one appointment.
  * ValidateRequest locks the appointment (RDS status CONFIRMED -> RESCHEDULING), so a second
    reschedule or a cancellation is refused while the saga runs.
  * The target seat is claimed first (one conditional DynamoDB update, the booking engine's rule).
    A full target ends the saga before anything changed: the original appointment is untouched.
  * The appointment row then points at the target slot in ONE conditional RDS update. Its id never
    changes, so there is never "neither" and never "both".
  * The original seat is released last. If that release fails after the successful claim, the
    compensation moves the appointment back and gives the target seat back.

Rules (Frozen Rule Set, medislot_shared.reschedule_problem): at most 2 reschedules per appointment,
none within 6 hours of the start (both SSM-configurable), same doctor and consultation type. Each
completed reschedule is recorded in the DynamoDB idempotency table, which is what the limit counts.

Forcing a failure (mentor checkpoint): set /medislot/<env>/reschedule/force-release-failure to
"true" and the ReleaseOriginalSeat step fails, which runs the compensation branch.
"""
import json
import logging
import os
from datetime import datetime, timedelta, timezone

import medislot_shared as shared
from medislot_shared import log_event, logger


class RescheduleRejected(Exception):
    """A rule said no before anything changed. The message is JSON: {status, code, message}."""

    def __init__(self, status, code, message):
        super().__init__(json.dumps({"status": status, "code": code, "message": message}))
        self.status, self.code, self.text = status, code, message


class TargetSlotFull(RescheduleRejected):
    def __init__(self):
        super().__init__(409, "SLOT_FULL", "The target slot is full. Your original appointment is unchanged.")


class SwitchFailed(Exception):
    """The appointment changed while the saga ran (e.g. it was cancelled)."""


class ReleaseFailed(Exception):
    """The original seat could not be released."""


class ForcedReleaseFailure(ReleaseFailed):
    """Fault injection for the checkpoint: the release fails on purpose."""


class CompensationIncomplete(Exception):
    """A compensating action could not finish; Step Functions retries it."""


def _utcnow():
    return datetime.now(timezone.utc)


def _force_release_failure(state):
    if state.get("force_release_failure"):
        return True
    raw = shared.get_config_value(os.environ.get("RESCHEDULE_FORCE_FAILURE_PARAMETER"), "false", ttl=5)
    return str(raw).strip().lower() in ("true", "1", "yes")


def _write(statement):
    """Run one RDS change in its own transaction. Returns what `statement(cursor)` returned."""
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            result = statement(cur)
        conn.commit()
        return result
    except BaseException:
        conn.rollback()
        logger.warning(json.dumps({"event": "reschedule_db_step_rolled_back"}))
        raise
    finally:
        conn.close()


def _unlock(state):
    """RESCHEDULING -> CONFIRMED (no-op when the appointment is not locked any more)."""
    changed = _write(lambda cur: shared.set_appointment_status(cur, state["appointment_id"], shared.RESCHEDULING,
                                                               shared.CONFIRMED))
    if not changed:
        log_event("reschedule_lock_not_held", appointment_id=state["appointment_id"])
    return changed


# ---------------------------------------------------------------- steps

def validate(state, execution):
    now = _utcnow()
    patient_id = int(state["patient_id"])

    def check_and_lock(cur):
        row = shared.get_appointment(cur, state["appointment_id"], for_update=True)
        if not row or int(row["patient_id"]) != patient_id:
            raise RescheduleRejected(404, "APPOINTMENT_NOT_FOUND", "Appointment not found.")
        used = len(shared.reschedules_by_appointment(patient_id).get(str(row["appointment_id"]), []))
        view = shared.appointment_view(row)
        target = shared.get_slot(state["target_slot_id"])
        problem = shared.reschedule_problem(view, target, now, used)
        if problem:
            raise RescheduleRejected(*problem)
        if shared.active_in_slot(cur, patient_id, state["target_slot_id"]):
            raise RescheduleRejected(409, "ALREADY_BOOKED", "You already have an appointment in the target slot.")
        if not shared.lock_for_reschedule(cur, row["appointment_id"], row["slot_id"],
                                          now - timedelta(seconds=shared.LOCK_STALE_SECONDS)):
            raise RescheduleRejected(409, "RESCHEDULE_IN_PROGRESS",
                                     "This appointment changed or is already being rescheduled.")
        return view, target, used

    view, target, used = _write(check_and_lock)
    return {**state, "locked": True, "doctor_id": view["doctor_id"],
            "original_slot_id": view["slot_id"], "original_start_utc": view["start_time_utc"],
            "original_end_utc": view["end_time_utc"], "original_reschedule_count": used,
            "target_start_utc": target["start_time_utc"], "target_end_utc": target["end_time_utc"]}


def claim_target(state, execution):
    """One seat of the target slot (one conditional update; nothing else changes when it is full)."""
    if state.get("target_claimed"):
        return state
    if shared.claim_seat(state["target_slot_id"]):
        return {**state, "target_claimed": True}
    raise TargetSlotFull()


def switch(state, execution):
    """Point the appointment at the target slot in one conditional update (the commit point)."""
    moved = _write(lambda cur: shared.move_appointment(
        cur, state["appointment_id"], state["original_slot_id"], state["target_slot_id"],
        state["target_start_utc"], state["target_end_utc"], shared.RESCHEDULING))
    if not moved:
        current = _write(lambda cur: shared.get_appointment(cur, state["appointment_id"])) or {}
        if current.get("slot_id") == state["target_slot_id"] and current.get("status") == shared.RESCHEDULING:
            log_event("reschedule_switch_already_done", appointment_id=state["appointment_id"])
            return {**state, "switched": True}
        log_event("reschedule_switch_failed", logging.ERROR, appointment_id=state["appointment_id"])
        raise SwitchFailed("The appointment changed while it was being rescheduled.")
    return {**state, "switched": True}


def release_original(state, execution):
    if _force_release_failure(state):
        log_event("reschedule_release_forced_failure", logging.WARNING, appointment_id=state["appointment_id"])
        raise ForcedReleaseFailure("Forced failure while releasing the original seat (fault injection).")
    slot_after = shared.release_seat(state["original_slot_id"])
    if slot_after is None:
        raise ReleaseFailed("The original seat could not be released.")
    return {**state, "original_released": True, "original_free_seats": slot_after["free_seats"],
            "original_slot_status": slot_after["status"]}


def compensate_revert(state, execution):
    """Move the appointment back to the original slot (only if this saga moved it)."""
    moved = _write(lambda cur: shared.move_appointment(
        cur, state["appointment_id"], state["target_slot_id"], state["original_slot_id"],
        state["original_start_utc"], state["original_end_utc"], shared.RESCHEDULING))
    if not moved:
        current = _write(lambda cur: shared.get_appointment(cur, state["appointment_id"])) or {}
        if current.get("slot_id") != state["target_slot_id"]:
            log_event("reschedule_revert_not_needed", appointment_id=state["appointment_id"])
            return {**state, "reverted": True}
        log_event("reschedule_revert_failed", logging.ERROR, appointment_id=state["appointment_id"])
        raise CompensationIncomplete("Could not move the appointment back to its original slot.")
    return {**state, "reverted": True}


def compensate_release_target(state, execution):
    """Give the claimed target seat back."""
    if state.get("target_claimed") and not state.get("target_released"):
        if shared.release_seat(state["target_slot_id"]) is None:
            raise CompensationIncomplete("Could not release the target seat.")
    return {**state, "target_released": True}


def mark_compensated(state, execution):
    _unlock(state)
    shared.emit_metric("ReschedulesCompensated", 1)
    log_event("reschedule_compensated", logging.WARNING, appointment_id=state["appointment_id"],
              original_slot_id=state.get("original_slot_id"), target_slot_id=state.get("target_slot_id"),
              execution=execution)
    return state


def finalize(state, execution):
    _unlock(state)
    shared.record_reschedule(state["patient_id"], execution, state["appointment_id"], state["original_slot_id"],
                             state["target_slot_id"])
    count = state["original_reschedule_count"] + 1
    target = shared.get_slot(state["target_slot_id"]) or {}
    shared.publish_event("AppointmentRescheduled", {
        "appointment_id": str(state["appointment_id"]), "patient_id": int(state["patient_id"]),
        "doctor_id": int(state["doctor_id"]), "from_slot_id": state["original_slot_id"],
        "to_slot_id": state["target_slot_id"], "previous_start_time_utc": state["original_start_utc"],
        "start_time_utc": state["target_start_utc"], "end_time_utc": state["target_end_utc"],
        "consultation_name": target.get("consultation_name"), "fee": target.get("fee"),
        "timezone": target.get("timezone"), "reschedule_count": count})
    if state.get("original_slot_status") == shared.SLOT_AVAILABLE:
        shared.publish_event("SlotSeatFreed", {"slot_id": state["original_slot_id"], "doctor_id": int(state["doctor_id"]),
                                               "appointment_id": str(state["appointment_id"]), "reason": "RESCHEDULED",
                                               "free_seats": state.get("original_free_seats")})
    shared.emit_metric("ReschedulesCompleted", 1)
    log_event("appointment_rescheduled", appointment_id=state["appointment_id"], reschedule_count=count,
              execution=execution)
    return {**state, "result": "RESCHEDULED", "reschedule_count": count}


def unlock(state, execution):
    """Used on the rejection path: nothing changed, only the lock (if this saga took it) is removed."""
    if state.get("locked"):
        _unlock(state)
    return state


ACTIONS = {"validate": validate, "claim_target": claim_target, "switch": switch,
           "release_original": release_original, "compensate_revert": compensate_revert,
           "compensate_release_target": compensate_release_target, "mark_compensated": mark_compensated,
           "finalize": finalize, "unlock": unlock}


def handler(event, context):
    action = event["action"]
    state = event.get("saga") or {}
    execution = event.get("execution") or state.get("execution") or "manual"
    log_event("reschedule_step", action=action, appointment_id=state.get("appointment_id"), execution=execution)
    return ACTIONS[action](state, execution)
