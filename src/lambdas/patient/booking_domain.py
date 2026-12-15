"""MediSlot booking engine: book, list, cancel (with refunds) and reschedule appointments.

Where the data lives
  * SLOTS are DynamoDB items (table slot-state): capacity, booked_count, status.
  * APPOINTMENTS are rows of the RDS appointments table.
  * Idempotency records are DynamoDB items (table idempotency).
  * The refund LEDGER is the RDS table refund_ledger (one row per cancelled / no-show appointment).

Routes (PATIENT only; the caller is ALWAYS the authorizer's userId, never an id from the
URL, query string or body, so a patient can only ever see or change their own data)

  POST /appointments                    book one seat in a slot (Idempotency-Key header required)
  GET  /appointments                    own appointments (?status=&upcoming=true&page=&page_size=)
  GET  /appointments/{id}               one own appointment, with a refund preview when cancellable
  POST /appointments/{id}/cancel        cancel; refund tier comes from the SSM refund policy
  DELETE /appointments/{id}             the same cancel; returns the refund
  GET  /patients/me/refunds             own refund ledger entries and their total
  PATCH /appointments/{id}              reschedule to {"target_slot_id": ...} (Step Functions saga)
  POST/DELETE /slots/{slotId}/waitlist  join / leave a waitlist      (see waitlist_domain.py)
  GET  /patients/me/waitlists           active waitlists and pending hold offers
  POST /waitlist-offers/{id}/accept     accept a hold offer

How a booking stays correct under contention
  * A seat is claimed with ONE conditional DynamoDB update on the slot-state item:
        ADD booked_count 1  IF status = AVAILABLE AND booked_count < capacity
    so exactly `capacity` bookings succeed, however many arrive at once.
  * A request that loses the race re-reads the slot. If it is now full the answer is 409 SLOT_FULL;
    otherwise it retries after a jittered exponential backoff, at most `max-conflict-retries`
    times (SSM), then answers 409 BOOKING_CONTENTION. Lost races are the BookingConflictRetries metric.
  * A patient's own bookings are serialised with a row lock on their patients row (RDS), which
    makes "one active appointment per patient per slot" and the per-doctor limit exact.
  * When patients are WAITING for a slot, a seat that became free belongs to them (the waitlist
    worker offers it): a direct booking is answered 409 SLOT_FULL.

Order of the steps of a booking
  idempotency key -> lock patient -> read and validate slot -> already booked? -> doctor limit
  -> claim seat (DynamoDB) -> insert appointment (RDS) -> commit -> re-check the slot -> event.
  If the appointment cannot be saved the seat is given back.

Cancellation cut-off when patients are waiting: if anyone is WAITING on the slot's waitlist, the
booked patient may cancel only up to WAITLIST_CANCEL_CUTOFF_HOURS (default 3, optional SSM
parameter) before the start, so the first patient in line has time to accept the freed seat. A
later cancel is answered 409 CANCEL_CUTOFF_WAITLIST. Without a waitlist the usual rules apply.
Right after a cancel the freed seat is offered to the first patient in line (and they are e-mailed
through the WaitlistOfferIssued event); the SlotSeatFreed event is still sent as the safety net.

Cancellation: inside ONE RDS transaction the appointment moves CONFIRMED -> CANCELLED_BY_PATIENT and
its refund_ledger row is written, then the seat is given back in DynamoDB, then the transaction commits. If giving the seat back
fails, the transaction is rolled back and the appointment stays CONFIRMED, so the cancel can
simply be repeated: a cancelled appointment never keeps its seat.
"""
import json
import logging
import os
import random
import re
import time
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote
from time import monotonic as _monotonic

import boto3

import medislot_shared as shared
import waitlist_domain
from medislot_shared import ApiError, json_body, log_event, logger, response

DEFAULT_MAX_UPCOMING_PER_DOCTOR = 3
DEFAULT_MAX_CONFLICT_RETRIES = 6
DEFAULT_WAITLIST_CANCEL_CUTOFF_HOURS = 3
BACKOFF_BASE_SECONDS = 0.02
BACKOFF_CAP_SECONDS = 0.4
DEFAULT_PAGE_SIZE = 10
MAX_PAGE_SIZE = 50

KEY_RE = re.compile(r"[A-Za-z0-9._:-]{8,128}")
ID_RE = r"\d+"


# ---------------------------------------------------------------------------
# Small helpers (module level so tests can replace them)
# ---------------------------------------------------------------------------

def _utcnow():
    return datetime.now(timezone.utc)


def _sleep(seconds):
    time.sleep(seconds)


def _backoff_seconds(retry_number):
    """Full-jitter exponential backoff: random between 0 and min(cap, base * 2^n)."""
    return random.uniform(0, min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * (2 ** retry_number)))


def _max_upcoming_per_doctor():
    return shared.int_setting("MAX_UPCOMING_PARAMETER", DEFAULT_MAX_UPCOMING_PER_DOCTOR)


def _max_conflict_retries():
    return shared.int_setting("MAX_RETRIES_PARAMETER", DEFAULT_MAX_CONFLICT_RETRIES)


def _waitlist_cancel_cutoff_hours():
    return shared.int_setting("WAITLIST_CANCEL_CUTOFF_HOURS_PARAMETER", DEFAULT_WAITLIST_CANCEL_CUTOFF_HOURS)


def _waitlist_cutoff_problem(row, now):
    """(code, message) when patients are waiting and the cut-off before the start has passed, else None."""
    hours = _waitlist_cancel_cutoff_hours()
    start = shared.parse_instant(row["scheduled_start_utc"])
    if start - now >= timedelta(hours=hours) or not shared.patients_waiting(row["slot_id"]):
        return None
    return ("CANCEL_CUTOFF_WAITLIST",
            f"Other patients are on the waitlist for this slot, so it can only be cancelled at least {hours} hours "
            "before the start. Please attend the appointment.")


def _rollback_quietly(conn):
    try:
        conn.rollback()
    except Exception as exc:
        logger.warning(json.dumps({"event": "rollback_failed", "error": str(exc)[:200]}))


# ---------------------------------------------------------------------------
# Appointment views
# ---------------------------------------------------------------------------

def _view(row, reschedules=None):
    slot = shared.get_slot(row["slot_id"])
    return shared.appointment_view(row, slot, (reschedules or {}).get(str(row["appointment_id"])))


def _own_appointment(cursor, appointment_id, patient_id, for_update=False):
    """The appointment, only when it belongs to this patient (otherwise it looks like it does not exist)."""
    row = shared.get_appointment(cursor, appointment_id, for_update)
    if not row or int(row["patient_id"]) != int(patient_id):
        raise ApiError(404, "APPOINTMENT_NOT_FOUND", "Appointment not found.")
    return row


def _page_args(query):
    try:
        page = int(query.get("page") or 1)
        size = int(query.get("page_size") or query.get("pageSize") or DEFAULT_PAGE_SIZE)
    except ValueError as exc:
        logger.warning(json.dumps({"event": "page_arguments_invalid", "error": str(exc)[:100]}))
        raise ApiError(400, "VALIDATION", "page and page_size must be whole numbers.")
    if page < 1 or not 1 <= size <= MAX_PAGE_SIZE:
        raise ApiError(400, "VALIDATION", f"page must be 1 or more and page_size between 1 and {MAX_PAGE_SIZE}.")
    return page, size


def _list_appointments(cursor, patient_id, query):
    page, size = _page_args(query)
    status = (query.get("status") or "").upper()
    if status and status not in shared.STATUS_FILTERS:
        raise ApiError(400, "VALIDATION", "status must be one of " + ", ".join(sorted(shared.STATUS_FILTERS)))
    upcoming = str(query.get("upcoming") or "").lower() in ("1", "true", "yes")
    now = shared.to_utc_naive(_utcnow())
    rows = shared.appointments_for_patient(cursor, patient_id, newest_first=not upcoming)
    if status:
        rows = [r for r in rows if shared.status_matches(r["status"], status)]
    if upcoming:
        rows = [r for r in rows if r["status"] in shared.ACTIVE_STATUSES and r["scheduled_start_utc"] > now]
    total = len(rows)
    chosen = rows[(page - 1) * size: page * size]
    slots = shared.get_slots_by_id(r["slot_id"] for r in chosen)
    reschedules = shared.reschedules_by_appointment(patient_id) if chosen else {}
    return {"appointments": [shared.appointment_view(r, slots.get(r["slot_id"]),
                                                     reschedules.get(str(r["appointment_id"]))) for r in chosen],
            "pagination": {"page": page, "page_size": size, "total": total, "total_pages": max(1, -(-total // size))}}


def _cancellation_preview(cursor, row):
    """What cancelling right now would refund (shown to the patient before they confirm)."""
    now = _utcnow()
    start = shared.parse_instant(row["scheduled_start_utc"])
    if row["status"] != shared.CONFIRMED or start <= now:
        return None
    blocked = _waitlist_cutoff_problem(row, now)
    if blocked:
        return {"cancellable": False, "code": blocked[0], "message": blocked[1],
                "cutoff_hours": _waitlist_cancel_cutoff_hours()}
    result = shared.calculate_refund(shared.appointment_fee(cursor, row), start, now, shared.refund_policy())
    return {"cancellable": True, "tier": result.tier, "refund_percent": float(result.percent), "refund_amount": float(result.refund_amount),
            "deduction": float(result.deduction_amount), "hours_before_start": float(result.hours_before_start)}


def _list_refunds(cursor, patient_id, query):
    page, size = _page_args(query)
    cursor.execute("SELECT COUNT(*) AS n, COALESCE(SUM(refund_amount), 0) AS total FROM refund_ledger "
                   "WHERE patient_id = %s", (patient_id,))
    summary = cursor.fetchone() or {}
    total = int(summary.get("n") or 0)
    cursor.execute("""SELECT r.refund_id, r.appointment_id, r.trigger_type, r.tier, r.refund_percent,
        r.fee_amount, r.refund_amount, r.deduction_amount, r.hours_before_start, r.currency, r.created_at,
        r.slot_id, r.scheduled_start_utc, d.first_name AS doctor_first_name, d.last_name AS doctor_last_name
        FROM refund_ledger r JOIN doctors d ON d.user_id = r.doctor_id
        WHERE r.patient_id = %s ORDER BY r.created_at DESC, r.refund_id DESC LIMIT %s OFFSET %s""",
                   (patient_id, size, (page - 1) * size))
    amount = lambda v: float(shared.money(v))  # noqa: E731
    entries = [{
        "refund_id": int(r["refund_id"]), "appointment_id": str(r["appointment_id"]),
        "trigger": r["trigger_type"], "tier": r["tier"], "percent": amount(r["refund_percent"]),
        "fee": amount(r["fee_amount"]), "refund_amount": amount(r["refund_amount"]),
        "deduction": amount(r["deduction_amount"]), "currency": r["currency"],
        "doctor_name": f"{r['doctor_first_name']} {r['doctor_last_name']}",
        "appointment_start_utc": shared.iso_utc(r["scheduled_start_utc"]), "recorded_at": shared.iso_utc(r["created_at"]),
    } for r in cursor.fetchall()]
    return {"refunds": entries, "total_refunded": amount(summary.get("total")),
            "note": "Refunds are recorded in a ledger only. No payment is made or taken.",
            "pagination": {"page": page, "page_size": size, "total": total, "total_pages": max(1, -(-total // size))}}


# ---------------------------------------------------------------------------
# Seats (DynamoDB slot-state)
# ---------------------------------------------------------------------------

def _check_bookable(slot, now):
    """Raise the right ApiError unless the slot can take a booking right now."""
    if not slot:
        raise ApiError(404, "SLOT_NOT_FOUND", "This slot does not exist.")
    if slot["status"] != shared.SLOT_AVAILABLE:
        raise ApiError(409, "SLOT_UNAVAILABLE", "This slot is no longer available.")
    if shared.parse_instant(slot["start_time_utc"]) <= now:
        raise ApiError(400, "SLOT_IN_PAST", "This slot has already started and can no longer be booked.")
    if slot["free_seats"] <= 0:
        raise ApiError(409, "SLOT_FULL", "This slot is full.")


def _claim_seat(slot, stats):
    """Take one seat with the conditional update; retry with backoff on a lost race."""
    slot_id = slot["slot_id"]
    max_retries = _max_conflict_retries()
    while True:
        if shared.claim_seat(slot_id):
            return
        # Lost the race. Re-read: "now full" becomes SLOT_FULL, otherwise back off and try again.
        stats["retries"] += 1
        slot = shared.get_slot(slot_id)
        _check_bookable(slot, _utcnow())
        if stats["retries"] > max_retries:
            raise ApiError(409, "BOOKING_CONTENTION", "This slot is very busy right now. Please try again in a moment.")
        _sleep(_backoff_seconds(stats["retries"]))


def _release_seat(slot_id, appointment_id=None):
    """Give one seat back. Returns the slot after the release, or None when it could not be released."""
    try:
        return shared.release_seat(slot_id)
    except Exception as exc:
        logger.error(json.dumps({"event": "seat_release_failed", "slot_id": slot_id, "appointment_id": appointment_id,
                                 "error_type": type(exc).__name__, "error": str(exc)[:200]}))
        return None


# ---------------------------------------------------------------------------
# Booking
# ---------------------------------------------------------------------------

def _book_once(patient_id, slot_id):
    """Validate, claim a seat, save the appointment. Returns the appointment view."""
    conn = shared.db_connect()
    stats = {"retries": 0}
    claimed = False
    try:
        with conn.cursor() as cur:
            if not shared.lock_patient(cur, patient_id):
                raise ApiError(409, "PROFILE_REQUIRED", "Create your patient profile before booking.")
            slot = shared.get_slot(slot_id)
            _check_bookable(slot, _utcnow())
            if shared.active_in_slot(cur, patient_id, slot_id):
                raise ApiError(409, "ALREADY_BOOKED", "You already have an appointment in this slot.")
            if shared.patients_waiting(slot_id):
                raise ApiError(409, "SLOT_FULL", "This slot is full. Patients on its waitlist are offered free seats first.")
            limit = _max_upcoming_per_doctor()
            if shared.count_upcoming_with_doctor(cur, patient_id, slot["doctor_id"], _utcnow()) >= limit:
                raise ApiError(409, "DOCTOR_LIMIT_REACHED",
                               f"You can hold at most {limit} upcoming appointments with the same doctor.")
            cur.execute("""SELECT 1 FROM doctor_consultation_types dct JOIN users u ON u.user_id = dct.doctor_id
                WHERE dct.doctor_id = %s AND dct.consultation_type_id = %s AND dct.is_active = 1
                AND u.account_status = 'ACTIVE'""", (slot["doctor_id"], slot["consultation_type_id"]))
            if not cur.fetchone():
                raise ApiError(409, "SLOT_UNAVAILABLE", "This doctor is not offering this consultation any more.")

            _claim_seat(slot, stats)
            claimed = True
            appointment_id = shared.insert_appointment(cur, patient_id, slot)
        conn.commit()
        claimed = False  # the appointment exists now; later failures do not give the seat back

        with conn.cursor() as cur:
            row = shared.get_appointment(cur, appointment_id)
        conn.commit()
        _close_race_with_doctor_cancel(conn, row)
        slot = shared.get_slot(slot_id) or slot
        shared.publish_event("AppointmentBooked", shared.event_detail(row, slot))
        log_event("appointment_booked", patient_id=patient_id, appointment_id=appointment_id, slot_id=slot_id,
                  conflict_retries=stats["retries"])
        return shared.appointment_view(row, slot)
    except BaseException as exc:
        logger.warning(json.dumps({"event": "booking_not_completed", "slot_id": slot_id, "patient_id": patient_id,
                                   "error_type": type(exc).__name__, "claimed": claimed}))
        _rollback_quietly(conn)
        if claimed and _release_seat(slot_id) is None:
            # The seat was taken but no appointment was saved, and it could not be handed back.
            logger.error(json.dumps({"event": "seat_release_failed_after_booking_error", "slot_id": slot_id}))
            shared.emit_metric("SeatReleaseFailures", 1)
        raise
    finally:
        shared.emit_metric("BookingConflictRetries", stats["retries"])
        conn.close()


def _close_race_with_doctor_cancel(conn, row):
    """The doctor may cancel the slot after we claimed the seat but before the appointment was saved.

    The doctor's cancellation only cancels appointments it can see, so such a late appointment
    would be stranded on a closed slot. Re-check the slot after saving and, if it was closed
    meanwhile, cancel this appointment as doctor-cancelled with a full refund.
    """
    slot = shared.get_slot(row["slot_id"])
    if slot and slot["status"] == shared.SLOT_AVAILABLE:
        return
    with conn.cursor() as cur:
        changed = shared.set_appointment_status(cur, row["appointment_id"], shared.CONFIRMED, shared.CANCELLED_BY_DOCTOR)
        result = shared.full_refund(shared.appointment_fee(cur, row))
        if changed:
            shared.record_refund(cur, row, shared.DOCTOR_CANCELLATION, result)
    conn.commit()
    if changed:
        shared.publish_event("AppointmentCancelled", {**shared.event_detail(row, slot), "cancelled_by": "DOCTOR",
                                                      "refund": shared.refund_summary(result)})
        shared.emit_metric("CancellationsByTier", 1, Tier=result.tier)
    raise ApiError(409, "SLOT_CANCELLED", "The doctor cancelled this slot just now. You have not been charged.")


def book(event, patient_id):
    headers = {str(k).lower(): v for k, v in (event.get("headers") or {}).items()}
    key = (headers.get("idempotency-key") or "").strip()
    if not key:
        raise ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "The Idempotency-Key header is required.")
    if not KEY_RE.fullmatch(key):
        raise ApiError(400, "IDEMPOTENCY_KEY_INVALID", "Idempotency-Key must be 8-128 characters: letters, digits, . _ : -")
    body = json_body(event)
    slot_id = body.get("slot_id")
    if not isinstance(slot_id, str) or not slot_id.strip() or len(slot_id) > 128:
        raise ApiError(400, "VALIDATION", "slot_id is required.")
    slot_id = slot_id.strip()
    digest = shared.key_hash(key)
    request_hash = shared.key_hash(json.dumps({"slot_id": slot_id}, sort_keys=True))

    replay = shared.idempotency_begin(patient_id, digest, request_hash, slot_id)
    if replay:
        log_event("booking_replayed", patient_id=patient_id)
        snapshot = replay.get("response_snapshot") or {}
        result = response(int(snapshot.get("status_code") or 200), json.loads(snapshot.get("body") or "{}"))
        result["headers"]["Idempotent-Replayed"] = "true"
        return result
    try:
        appointment = _book_once(patient_id, slot_id)
    except BaseException as exc:
        logger.warning(json.dumps({"event": "booking_failed_releasing_idempotency_key", "error_type": type(exc).__name__}))
        shared.idempotency_abort(patient_id, digest)
        raise
    body = {"message": "Appointment confirmed", "appointment": appointment}
    shared.idempotency_complete(patient_id, digest, 201, body, appointment["appointment_id"])
    return response(201, body)


# ---------------------------------------------------------------------------
# Cancellation
# ---------------------------------------------------------------------------

def cancel(patient_id, appointment_id):
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            row = _own_appointment(cur, appointment_id, patient_id, for_update=True)
            if row["status"] == shared.CANCELLED_BY_PATIENT:
                conn.commit()
                return response(200, {"message": "Appointment already cancelled", "appointment": _view(row)})
            if row["status"] == shared.RESCHEDULING:
                raise ApiError(409, "RESCHEDULE_IN_PROGRESS", "This appointment is being rescheduled. Try again in a moment.")
            if row["status"] != shared.CONFIRMED:
                raise ApiError(409, "NOT_CANCELLABLE", f"This appointment is {row['status']} and cannot be cancelled.")
            now = _utcnow()
            if shared.parse_instant(row["scheduled_start_utc"]) <= now:
                raise ApiError(409, "ALREADY_STARTED", "This appointment has already started and cannot be cancelled.")
            blocked = _waitlist_cutoff_problem(row, now)
            if blocked:
                raise ApiError(409, *blocked)
            policy = shared.refund_policy()
            result = shared.calculate_refund(shared.appointment_fee(cur, row), shared.parse_instant(row["scheduled_start_utc"]),
                                             now, policy)
            if not shared.set_appointment_status(cur, appointment_id, shared.CONFIRMED, shared.CANCELLED_BY_PATIENT):
                raise ApiError(409, "NOT_CANCELLABLE", "This appointment can no longer be cancelled.")
            shared.record_refund(cur, row, shared.PATIENT_CANCELLATION, result, policy["currency"])
            # Give the seat back BEFORE committing: if that fails the cancel is rolled back and can be repeated.
            slot_after = shared.release_seat(row["slot_id"])
            row = shared.get_appointment(cur, appointment_id)
        conn.commit()
    except BaseException:
        _rollback_quietly(conn)
        logger.warning(json.dumps({"event": "cancel_not_completed", "appointment_id": str(appointment_id)}))
        raise
    finally:
        conn.close()
    slot = slot_after or shared.get_slot(row["slot_id"])
    shared.publish_event("AppointmentCancelled", {**shared.event_detail(row, slot), "cancelled_by": "PATIENT",
                                                  "refund": shared.refund_summary(result, policy["currency"])})
    shared.publish_seat_freed(slot_after, appointment_id)
    offers = _offer_freed_seat(slot_after)
    shared.emit_metric("CancellationsByTier", 1, Tier=result.tier)
    log_event("appointment_cancelled", patient_id=patient_id, appointment_id=appointment_id, tier=result.tier,
              refund_percent=float(result.percent), seat_released=slot_after is not None,
              waitlist_offers_issued=len(offers))
    return response(200, {"message": "Appointment cancelled", "appointment": shared.appointment_view(row, slot)})


def _offer_freed_seat(slot_after):
    """Offer the freed seat to the first patient in line now (they get the WaitlistOfferIssued e-mail).

    Best effort: the cancel has already succeeded. If this fails, the SlotSeatFreed worker and
    the expiry sweeper offer the seat a moment later; both are idempotent, so nothing is offered twice.
    """
    if slot_after is None or slot_after["status"] != shared.SLOT_AVAILABLE:
        return []
    try:
        return waitlist_domain.promote_slot(slot_after["slot_id"])
    except Exception as exc:
        logger.warning(json.dumps({"event": "waitlist_offer_after_cancel_deferred", "slot_id": slot_after["slot_id"],
                                   "error_type": type(exc).__name__}))
        return []


# ---------------------------------------------------------------------------
# Reschedule: start the Step Functions saga and wait briefly for it
# ---------------------------------------------------------------------------

_sfn_client = None
RESCHEDULE_WAIT_SECONDS = 20


def set_sfn_client(client):
    """Tests inject a fake Step Functions client here."""
    global _sfn_client
    _sfn_client = client


def _sfn():
    global _sfn_client
    if _sfn_client is None:
        _sfn_client = boto3.client("stepfunctions")
    return _sfn_client


def _saga_failure(error, cause):
    """Turn a failed execution into the API answer. The original appointment is always intact."""
    detail = {}
    try:
        message = json.loads(cause or "{}").get("errorMessage") or "{}"
        detail = json.loads(message) if message.startswith("{") else {"message": message}
    except (TypeError, ValueError) as exc:
        logger.warning(json.dumps({"event": "saga_cause_unreadable", "error_type": type(exc).__name__}))
    if error == "RescheduleCompensated":
        shared.emit_metric("ReschedulesFailed", 1, Reason="COMPENSATED")
        return ApiError(409, "RESCHEDULE_COMPENSATED", "The reschedule could not be completed and was undone. "
                        "Your original appointment is unchanged.")
    if detail.get("code"):
        return ApiError(int(detail.get("status") or 409), detail["code"], detail.get("message") or "Reschedule refused.")
    shared.emit_metric("ReschedulesFailed", 1, Reason=error or "UNKNOWN")
    return ApiError(502, "RESCHEDULE_FAILED", "The reschedule could not be completed. Your original appointment is unchanged.")


def _current_view(patient_id, appointment_id):
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            row = _own_appointment(cur, appointment_id, patient_id)
        conn.commit()
    finally:
        conn.close()
    return _view(row, shared.reschedules_by_appointment(patient_id))


def reschedule(patient_id, appointment_id, body):
    target = body.get("target_slot_id") or body.get("slot_id")
    if not isinstance(target, str) or not target.strip() or len(target) > 128:
        raise ApiError(400, "VALIDATION", "target_slot_id is required.")
    target = target.strip()
    current = _current_view(patient_id, appointment_id)
    problem = shared.reschedule_problem(current, shared.get_slot(target), _utcnow(), current["reschedule_count"])
    if problem:
        raise ApiError(*problem)

    # Unique per request: the name identifies the reschedule record that counts towards the limit, and
    # two requests in the same millisecond must never share it (Step Functions also requires unique names).
    name = f"appt-{appointment_id}-{int(time.time() * 1000)}-{secrets.token_hex(4)}"
    started = _sfn().start_execution(
        stateMachineArn=os.environ["RESCHEDULE_STATE_MACHINE_ARN"], name=name,
        input=json.dumps({"appointment_id": str(appointment_id), "patient_id": int(patient_id),
                          "target_slot_id": target, "requested_at": shared.now_iso()}))
    execution_arn = started["executionArn"]
    log_event("reschedule_started", patient_id=patient_id, appointment_id=appointment_id, execution=name)
    deadline = _monotonic() + RESCHEDULE_WAIT_SECONDS
    pause = 0.2
    while True:
        result = _sfn().describe_execution(executionArn=execution_arn)
        status = result.get("status")
        if status == "SUCCEEDED":
            return response(200, {"message": "Appointment rescheduled", "execution": name,
                                  "appointment": _current_view(patient_id, appointment_id)})
        if status in ("FAILED", "TIMED_OUT", "ABORTED"):
            raise _saga_failure(result.get("error"), result.get("cause"))
        if _monotonic() >= deadline:
            return response(202, {"message": "The reschedule is still being processed. Refresh in a moment.",
                                  "execution": name, "code": "RESCHEDULE_PENDING"})
        _sleep(pause)
        pause = min(pause * 1.5, 1.0)


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------

def _clean_path(event):
    path = event.get("path") or event.get("resource") or ""
    path = "/" + path.strip("/")
    stage = (event.get("requestContext") or {}).get("stage")
    if stage and path.startswith("/" + stage + "/"):
        path = path[len(stage) + 1:]
    return path


def _read(fn, *args):
    """Run one read-only query function with its own connection."""
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            result = fn(cur, *args)
        conn.commit()
        return result
    finally:
        conn.close()


def _handle_api(event, context):
    method = (event.get("httpMethod") or "GET").upper()
    if method == "OPTIONS":
        return response(204, {})
    auth = (event.get("requestContext") or {}).get("authorizer") or {}
    user_id, role = auth.get("userId"), auth.get("role")
    if not user_id or role != "PATIENT":
        return response(403, {"message": "A patient account is required", "code": "FORBIDDEN"})
    patient_id = int(user_id)
    path = _clean_path(event)
    query = event.get("queryStringParameters") or {}
    try:
        if path == "/appointments" and method == "POST":
            return book(event, patient_id)

        if path == "/appointments" and method == "GET":
            return response(200, _read(_list_appointments, patient_id, query))

        match = re.fullmatch(f"/appointments/({ID_RE})", path)
        if match and method == "GET":
            view = _current_view(patient_id, match.group(1))
            view["cancellation_preview"] = _read(lambda cur: _cancellation_preview(
                cur, _own_appointment(cur, match.group(1), patient_id)))
            return response(200, {"appointment": view})

        match = re.fullmatch(f"/appointments/({ID_RE})/cancel", path)
        if match and method == "POST":
            return cancel(patient_id, match.group(1))

        match = re.fullmatch(f"/appointments/({ID_RE})", path)
        if match and method == "DELETE":
            return cancel(patient_id, match.group(1))
        if match and method == "PATCH":
            return reschedule(patient_id, match.group(1), json_body(event))

        match = re.fullmatch(r"/slots/([^/]{1,128})/waitlist", path)
        if match and method in ("POST", "DELETE"):
            slot_id = unquote(match.group(1))
            action = waitlist_domain.join if method == "POST" else waitlist_domain.leave
            return response(*action(patient_id, slot_id))

        if path == "/patients/me/waitlists" and method == "GET":
            return response(*waitlist_domain.list_mine(patient_id))

        match = re.fullmatch(f"/waitlist-offers/({ID_RE})/accept", path)
        if match and method == "POST":
            status, body = waitlist_domain.accept(patient_id, match.group(1))
            if body.get("appointment_id"):
                body["appointment"] = _current_view(patient_id, body["appointment_id"])
            return response(status, body)

        if path == "/patients/me/refunds" and method == "GET":
            return response(200, _read(_list_refunds, patient_id, query))

        if re.fullmatch(f"/appointments(/{ID_RE}(/cancel)?)?|/patients/me/(refunds|waitlists)"
                        f"|/slots/[^/]+/waitlist|/waitlist-offers/{ID_RE}/accept", path):
            return response(405, {"message": "Method not allowed", "code": "METHOD_NOT_ALLOWED"})
        return response(404, {"message": "Endpoint not found", "path": path})
    except ApiError as exc:
        log_event("booking_rejected", logging.WARNING, request_id=getattr(context, "aws_request_id", None),
                  code=exc.code, status=exc.status, method=method, path=path)
        if exc.code in ("SLOT_FULL", "BOOKING_CONTENTION", "DOCTOR_LIMIT_REACHED", "ALREADY_BOOKED"):
            shared.emit_metric("BookingsRejected", 1, Reason=exc.code)
        return shared.error_response(exc)
    except (ValueError, TypeError) as exc:
        log_event("booking_validation_failed", logging.WARNING, request_id=getattr(context, "aws_request_id", None),
                  method=method, path=path, error_type=type(exc).__name__, message=str(exc)[:200])
        return response(400, {"message": str(exc), "code": "VALIDATION"})
    except Exception as exc:
        logger.exception("Booking request failed; request_id=%s", getattr(context, "aws_request_id", None))
        if shared.is_transient_db_error(exc):
            # Overload, not a bug: nothing was booked, the client may retry with the same Idempotency-Key.
            result = response(503, {"message": "The service is busy. Please retry in a moment.",
                                    "code": "TEMPORARILY_UNAVAILABLE"})
            result["headers"]["Retry-After"] = "1"
            return result
        return response(500, {"message": "Booking request failed", "code": "INTERNAL_ERROR"})


def lambda_handler(event, context):
    started = _monotonic()
    result = _handle_api(event, context)
    status = result.get("statusCode") if isinstance(result, dict) else None
    level = logging.INFO if not status or status < 400 else logging.WARNING if status < 500 else logging.ERROR
    auth = (event.get("requestContext") or {}).get("authorizer") or {}
    log_event("booking_api_request", level, request_id=getattr(context, "aws_request_id", None),
              method=event.get("httpMethod"), resource=event.get("resource"), user_id=auth.get("userId"),
              status=status, duration_ms=int((_monotonic() - started) * 1000))
    return result
