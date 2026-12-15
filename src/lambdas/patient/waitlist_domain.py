"""MediSlot waitlist and hold offers.

Where the data lives: the line of each slot is in the DynamoDB table `waitlists`, the hold offers
are in `offers`, the seat counter is the slot's `slot-state` item and the appointment that an
accepted offer creates is a row of the RDS `appointments` table.

Three entry points share this module (one ZIP, three Lambda handlers):

  * API (called by booking_domain's router, PATIENT only; the caller is always the authorizer's
    userId, never an id taken from the request):
        POST   /slots/{slotId}/waitlist          join the line of a full slot
        DELETE /slots/{slotId}/waitlist          leave it (a live offer is declined and passed on)
        GET    /patients/me/waitlists            active waitlists with their pending offers
        POST   /waitlist-offers/{offerId}/accept turn a hold offer into a CONFIRMED appointment
  * seat_freed_handler: SQS consumer of SlotSeatFreed (EventBridge -> SQS -> Lambda, failed
    messages are retried and finally moved to the dead-letter queue). Offers every free seat to
    the patients in line.
  * expiry_sweeper_handler: runs every minute (EventBridge Scheduler). Expires offers whose hold
    time is over and passes the seat on, closes the lines of slots that started, and re-checks
    every line, so a lost SlotSeatFreed event cannot leave a seat unoffered.

Rules (Frozen Rule Set): the line is ordered by join time; a hold reserves the seat exclusively
for the hold duration (SSM, default 15 minutes): the seat stays counted in the slot's
booked_count, so nobody else can book it; a patient may be on at most 5 waitlists (SSM); one freed
seat is never offered to two patients at once (see medislot_shared.py, section 8).

Every handler is safe to run twice: each change is a conditional write on the current status.
"""
import json
import logging
from datetime import datetime, timezone

import medislot_shared as shared
from medislot_shared import ApiError, log_event, logger

DEFAULT_HOLD_MINUTES = 15
DEFAULT_MAX_ACTIVE_WAITLISTS = 5
DEFAULT_MAX_UPCOMING_PER_DOCTOR = 3


def _utcnow():
    """Aware UTC now. Tests move the clock by replacing this."""
    return datetime.now(timezone.utc)


def hold_minutes():
    return shared.int_setting("WAITLIST_HOLD_MINUTES_PARAMETER", DEFAULT_HOLD_MINUTES)


def max_active_waitlists():
    return shared.int_setting("WAITLIST_MAX_ACTIVE_PARAMETER", DEFAULT_MAX_ACTIVE_WAITLISTS)


def _upcoming_limit():
    return shared.int_setting("MAX_UPCOMING_PARAMETER", DEFAULT_MAX_UPCOMING_PER_DOCTOR)


# ---------------------------------------------------------------------------- events

def slot_context(slot_id, slot=None):
    """Doctor, consultation, fee, time and time zone of a slot, for the notification e-mails."""
    slot = slot or shared.get_slot(slot_id)
    if not slot:
        return {"slot_id": slot_id}
    name = None
    conn = None
    try:
        conn = shared.db_connect()
        with conn.cursor() as cur:
            cur.execute("SELECT first_name, last_name FROM doctors WHERE user_id = %s", (slot["doctor_id"],))
            row = cur.fetchone() or {}
        conn.commit()
        name = " ".join(x for x in (row.get("first_name"), row.get("last_name")) if x) or None
    except Exception as exc:  # the e-mail is still sent, without the doctor's name
        log_event("slot_context_doctor_lookup_failed", logging.WARNING, slot_id=slot_id, error_type=type(exc).__name__)
    finally:
        if conn is not None:
            conn.close()
    return {"slot_id": slot_id, "doctor_id": slot["doctor_id"], "doctor_name": name,
            "consultation_name": slot.get("consultation_name"), "fee": slot.get("fee"),
            "timezone": slot.get("timezone"), "start_time_utc": slot.get("start_time_utc"),
            "end_time_utc": slot.get("end_time_utc")}


def publish_offer_events(issued, expired=(), context=None):
    """Events for offers created / expired."""
    context = {k: v for k, v in (context or {}).items() if v is not None}
    for offer in expired:
        shared.publish_event("WaitlistOfferExpired", {
            **context, "offer_id": str(offer["offer_id"]), "slot_id": offer["slot_id"],
            "patient_id": int(offer["patient_id"]), "expired_at_utc": offer.get("responded_at")})
        shared.emit_metric("OffersExpired", 1)
    for offer in issued:
        shared.publish_event("WaitlistOfferIssued", {
            **context, "offer_id": str(offer["offer_id"]), "slot_id": offer["slot_id"],
            "patient_id": int(offer["patient_id"]), "doctor_id": offer["doctor_id"],
            "consultation_type_id": offer["consultation_type_id"], "start_time_utc": offer["start_time_utc"],
            "expires_at_utc": offer["expires_at_utc"], "hold_minutes": hold_minutes()})
        shared.emit_metric("OffersIssued", 1)


def _with_patient_lock(patient_id, work):
    """Run `work(cursor)` while holding the patient's row lock (the booking engine takes the same lock)."""
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            if not shared.lock_patient(cur, patient_id):
                raise ApiError(409, "PROFILE_REQUIRED", "Create your patient profile first.")
            result = work(cur)
        conn.commit()
        return result
    except BaseException:
        conn.rollback()
        logger.warning(json.dumps({"event": "waitlist_patient_action_not_completed", "patient_id": patient_id}))
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------- API

def join(patient_id, slot_id):
    now = _utcnow()

    def work(cur):
        slot = shared.get_slot(slot_id)
        if not slot:
            raise ApiError(404, "SLOT_NOT_FOUND", "This slot does not exist.")
        if slot["status"] != shared.SLOT_AVAILABLE:
            raise ApiError(409, "SLOT_UNAVAILABLE", "This slot is no longer available.")
        if shared.parse_instant(slot["start_time_utc"]) <= now:
            raise ApiError(400, "SLOT_IN_PAST", "This slot has already started.")
        existing = shared.active_entry(slot_id, patient_id)
        if existing:
            return 200, {"message": "You are already on this waitlist", "entry_id": int(existing["waitlist_id"]),
                         "status": existing["status"],
                         "position": shared.position_in_line(slot_id, existing["waitlist_id"])}, None
        if slot["free_seats"] > 0 and not shared.patients_waiting(slot_id):
            raise ApiError(409, "SLOT_NOT_FULL", "This slot still has free seats. Book it directly.")
        if shared.active_in_slot(cur, patient_id, slot_id):
            raise ApiError(409, "ALREADY_BOOKED", "You already have an appointment in this slot.")
        limit = max_active_waitlists()
        if shared.count_active_for_patient(patient_id) >= limit:
            raise ApiError(409, "WAITLIST_LIMIT_REACHED", f"You can be on at most {limit} waitlists at once.")
        entry = shared.add_entry(slot_id, patient_id, now)
        position = shared.position_in_line(slot_id, entry["waitlist_id"])
        return 201, {"message": "You are on the waitlist", "entry_id": int(entry["waitlist_id"]),
                     "status": shared.WAITING, "position": position}, slot

    status, body, slot = _with_patient_lock(patient_id, work)
    if status == 201:
        shared.emit_metric("WaitlistJoins", 1)
        context = slot_context(slot_id, slot)
        shared.publish_event("WaitlistJoined", {**{k: v for k, v in context.items() if v is not None},
                                                "entry_id": body["entry_id"], "patient_id": int(patient_id),
                                                "position": body["position"], "hold_minutes": hold_minutes()})
        log_event("waitlist_joined", patient_id=patient_id, slot_id=slot_id, entry_id=body["entry_id"],
                  position=body["position"])
        # A seat freed just before the patient joined is offered to the line now.
        promote_slot(slot_id, now)
    return status, body


def leave(patient_id, slot_id):
    now = _utcnow()

    def work(cur):
        entry = shared.active_entry(slot_id, patient_id)
        if not entry:
            raise ApiError(404, "NOT_ON_WAITLIST", "You are not on the waitlist of this slot.")
        declined = False
        issued = []
        if entry["status"] == shared.OFFERED:
            offer_id = entry.get("offer_id")
            declined = bool(offer_id) and shared.resolve_offer(slot_id, offer_id, shared.OFFER_DECLINED, now)
            shared.set_entry_status(entry, shared.LEFT, shared.OFFERED)
            if declined:
                issued = shared.pass_seat_on(slot_id, now, hold_minutes())  # the seat goes to the next in line
        else:
            shared.set_entry_status(entry, shared.LEFT, shared.WAITING)
        return declined, issued

    declined, issued = _with_patient_lock(patient_id, work)
    if issued:
        publish_offer_events(issued, context=slot_context(slot_id))
    log_event("waitlist_left", patient_id=patient_id, slot_id=slot_id, declined_offer=declined,
              offers_passed_on=len(issued))
    return 200, {"message": "You have left the waitlist" + (" and declined your offer" if declined else ""),
                 "slot_id": slot_id}


def list_mine(patient_id):
    entries = [e for e in shared.entries_for_patient(patient_id) if e.get("status") in shared.ACTIVE_ENTRY_STATUSES]
    slots = shared.get_slots_by_id(e["slot_id"] for e in entries)
    names = {}
    if slots:
        conn = shared.db_connect()
        try:
            with conn.cursor() as cur:
                ids = sorted({s["doctor_id"] for s in slots.values()})
                cur.execute("SELECT user_id, first_name, last_name FROM doctors WHERE user_id IN ("
                            + ",".join(["%s"] * len(ids)) + ")", ids)
                names = {int(r["user_id"]): f"{r['first_name']} {r['last_name']}" for r in cur.fetchall()}
            conn.commit()
        finally:
            conn.close()
    waitlists = []
    for entry in entries:
        slot = slots.get(entry["slot_id"])
        if not slot:
            continue
        offer = None
        if entry["status"] == shared.OFFERED and entry.get("offer_id"):
            live = shared.get_offer(entry["slot_id"], entry["offer_id"])
            if live and live.get("status") == shared.OFFER_LIVE:
                offer = {"offer_id": str(live["offer_id"]),
                         "expires_at_utc": shared.iso_utc(datetime.fromtimestamp(int(live["expires_at"]), timezone.utc))}
        waitlists.append({
            "entry_id": int(entry["waitlist_id"]), "slot_id": entry["slot_id"], "status": entry["status"],
            "joined_at_utc": shared.iso_utc(shared.parse_instant(entry["created_at"])),
            "position": shared.position_in_line(entry["slot_id"], entry["waitlist_id"])
            if entry["status"] == shared.WAITING else None,
            "doctor_id": slot["doctor_id"], "doctor_name": names.get(slot["doctor_id"], ""),
            "consultation_type_id": slot["consultation_type_id"], "consultation_name": slot["consultation_name"],
            "fee": slot["fee"], "start_time_utc": slot["start_time_utc"], "end_time_utc": slot["end_time_utc"],
            "timezone": slot.get("timezone"), "offer": offer})
    waitlists.sort(key=lambda w: (w["start_time_utc"], w["entry_id"]))
    return 200, {"waitlists": waitlists, "limit": max_active_waitlists(), "hold_minutes": hold_minutes()}


def accept(patient_id, offer_id):
    """Turn a live hold offer into a CONFIRMED appointment. Returns (status, body).

    The offer already owns a counted seat of the slot, so no seat is claimed here. Order: patient
    lock -> checks -> appointment row inserted (not yet committed) -> offer OFFERED -> ACCEPTED
    (conditional DynamoDB write) -> commit -> entry PROMOTED. If the offer is no longer live the
    insert is rolled back, so an accepted offer always has exactly one appointment.
    """
    now = _utcnow()
    offer = shared.offer_for_patient(patient_id, offer_id)
    if not offer:
        raise ApiError(404, "OFFER_NOT_FOUND", "Offer not found.")
    slot_id = offer["slot_id"]

    def work(cur):
        current = shared.get_offer(slot_id, offer_id)
        if current.get("status") == shared.OFFER_ACCEPTED:
            row = shared.active_in_slot(cur, patient_id, slot_id)
            if row:
                return 200, {"message": "Offer already accepted", "appointment_id": str(row["appointment_id"])}, None
        if current.get("status") != shared.OFFER_LIVE:
            raise ApiError(409, "OFFER_NOT_LIVE", f"This offer is {str(current.get('status')).lower()} and can no longer be accepted.")
        if int(current["expires_at"]) <= int(now.timestamp()):
            raise ApiError(409, "OFFER_EXPIRED", "This offer has expired.")
        slot = shared.get_slot(slot_id)
        if not slot or slot["status"] != shared.SLOT_AVAILABLE or shared.parse_instant(slot["start_time_utc"]) <= now:
            raise ApiError(409, "SLOT_UNAVAILABLE", "This slot is no longer available.")
        if shared.active_in_slot(cur, patient_id, slot_id):
            raise ApiError(409, "ALREADY_BOOKED", "You already have an appointment in this slot.")
        limit = _upcoming_limit()
        if shared.count_upcoming_with_doctor(cur, patient_id, slot["doctor_id"], now) >= limit:
            raise ApiError(409, "DOCTOR_LIMIT_REACHED",
                           f"You can hold at most {limit} upcoming appointments with the same doctor.")
        appointment_id = shared.insert_appointment(cur, patient_id, slot)
        if not shared.resolve_offer(slot_id, offer_id, shared.OFFER_ACCEPTED, now):
            raise ApiError(409, "OFFER_NOT_LIVE", "This offer can no longer be accepted.")
        row = shared.get_appointment(cur, appointment_id)
        return 201, {"message": "Offer accepted. Your appointment is confirmed.",
                     "appointment_id": str(appointment_id)}, (row, slot)

    status, body, created = _with_patient_lock(patient_id, work)
    if created:
        row, slot = created
        entry = shared.find_entry(slot_id, offer.get("waitlist_id"))
        if entry:
            shared.set_entry_status(entry, shared.PROMOTED, shared.OFFERED)
        shared.publish_event("AppointmentBooked", {**shared.event_detail(row, slot), "booked_via": "WAITLIST_OFFER",
                                                   "offer_id": str(offer_id)})
        shared.emit_metric("WaitlistPromotions", 1)
        log_event("waitlist_offer_accepted", patient_id=patient_id, offer_id=str(offer_id),
                  appointment_id=body["appointment_id"])
    return status, body


# ---------------------------------------------------------------------------- workers

def promote_slot(slot_id, now=None):
    """Offer every free seat of one slot to the patients in line. Returns the offers issued."""
    now = now or _utcnow()
    issued = shared.issue_offers(slot_id, now, hold_minutes())
    if issued:
        publish_offer_events(issued, context=slot_context(slot_id))
        log_event("waitlist_promoted", slot_id=slot_id, offers_issued=len(issued))
    return issued


def seat_freed_handler(event, context):
    """SQS batch of SlotSeatFreed events (EventBridge -> SQS). Failed messages are retried, then go to the DLQ."""
    failures = []
    for record in event.get("Records", []):
        try:
            detail = json.loads(record["body"]).get("detail") or {}
            promote_slot(detail["slot_id"])
        except Exception as exc:
            logger.error(json.dumps({"event": "seat_freed_processing_failed", "message_id": record.get("messageId"),
                                     "error_type": type(exc).__name__, "error": str(exc)[:200]}))
            failures.append({"itemIdentifier": record.get("messageId")})
    return {"batchItemFailures": failures}


def expire_offer(offer, now):
    """Expire one due offer and pass its seat on. Returns (expired offer or None, offers issued)."""
    slot_id, offer_id = offer["slot_id"], offer["offer_id"]
    current = shared.get_offer(slot_id, offer_id)
    if not current or current.get("status") != shared.OFFER_LIVE or int(current["expires_at"]) > int(now.timestamp()):
        return None, []  # accepted, declined or already expired by another run
    if not shared.resolve_offer(slot_id, offer_id, shared.OFFER_EXPIRED, now):
        return None, []
    entry = shared.find_entry(slot_id, current.get("waitlist_id"))
    if entry:
        shared.set_entry_status(entry, shared.EXPIRED, shared.OFFERED)
    issued = shared.pass_seat_on(slot_id, now, hold_minutes())
    expired = {**current, "responded_at": shared.iso_utc(now)}
    publish_offer_events(issued, [expired], slot_context(slot_id))
    return expired, issued


def sweep(now=None):
    """One run of the expiry sweeper. Safe to run twice or concurrently."""
    now = now or _utcnow()
    expired = issued = 0
    for offer in shared.due_offers(now):
        gone, new_offers = expire_offer(offer, now)
        expired += 1 if gone else 0
        issued += len(new_offers)
    recheck = sorted({e["slot_id"] for e in shared.active_entries_everywhere()})
    for slot_id in recheck:
        issued += len(promote_slot(slot_id, now))  # also closes the line of a slot that started
    return {"offers_expired": expired, "offers_issued": issued, "slots_checked": len(recheck)}


def expiry_sweeper_handler(event, context):
    summary = sweep()
    log_event("offer_expiry_sweep_completed", logging.INFO, **summary)
    return summary
