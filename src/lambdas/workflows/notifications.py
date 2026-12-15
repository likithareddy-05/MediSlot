"""Notifications (Milestone 6): EventBridge -> SQS -> this Lambda -> SNS, plus the reminder dispatcher.

Two handlers share this module:
  * event_handler: SQS batch consumer. Each message is an EventBridge event; it becomes one SNS
    message per recipient. Failed messages are reported back (ReportBatchItemFailures), retried
    by SQS and finally moved to the consumer's dead-letter queue.
  * reminder_handler: runs every 5 minutes (EventBridge Scheduler) and sends the 24-hour and the
    2-hour reminder of every CONFIRMED appointment.

The eight notifications of the Frozen Rule Set
    AppointmentBooked                      patient and doctor
    AppointmentRescheduled                 patient and doctor
    AppointmentCancelled (by the patient)  patient and doctor
    AppointmentCancelled (by the doctor)   patient
    WaitlistOfferIssued                    patient
    WaitlistOfferExpired                   patient
    WaitlistClosed                         patient (removed from the line: blackout day or slot cancelled)
    (plus WaitlistJoined                   patient, a confirmation that they are in line)
    Reminder 24 hours before               patient
    Reminder 2 hours before                patient

Exactly once (DynamoDB table notification-log)
  Every notification has an event id built from the business event, e.g. "BOOKED#42" or
  "REMINDER_24H#42#2026-12-01T03:30:00Z", and a dispatch key <recipient_id>#<channel>, e.g.
  "PATIENT-201#EMAIL". Before publishing, the dispatcher claims (event_id, dispatch_key) with a
  conditional put. A second run, a redelivered SQS message or a duplicate event finds the item
  already SENT and does nothing. A publish that fails marks the item FAILED with attempt_count,
  last_error and next_attempt_epoch (index RetryQueueIndex), and SQS retries the message; a claim
  left by a crashed run is taken over after a few minutes. Items expire via TTL after 30 days.

Message format: a plain-text e-mail written for a person (subject line, greeting, what happened,
the appointment details, what to do next, sign-off). Details missing from the event (doctor,
consultation, fee) are read from the appointment (RDS) and its slot (DynamoDB slot-state). The patient's own name, e-mail address
and phone number are never included. Times are shown in the slot's time zone (DISPLAY_TIMEZONE,
default Asia/Kolkata, when the event has none). Real e-mail / SMS delivery to each patient is out
of scope: subscribe an address to the SNS topic to read them.
"""
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

import boto3

import medislot_shared as shared
from medislot_shared import emit_metric

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_sns = None
CHANNEL = "EMAIL"

LOG_TTL_SECONDS = 30 * 24 * 3600
STALE_CLAIM_SECONDS = 300
REMINDERS = (("REMINDER_24H", timedelta(hours=24), timedelta(hours=2)),
             ("REMINDER_2H", timedelta(hours=2), timedelta(0)))


class DispatchInProgress(Exception):
    """Another run is sending this notification right now; the message is retried later."""


def set_sns_client(client):
    """Tests inject a fake SNS client here."""
    global _sns
    _sns = client


def _sns_client():
    global _sns
    if _sns is None:
        _sns = boto3.client("sns")
    return _sns


def _log_event(event_name, level=logging.INFO, **fields):
    logger.log(level, json.dumps({"event": event_name, **fields}, default=str))


def _now():
    return datetime.now(timezone.utc)


def _iso(value):
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _log_table():
    return shared.table("notification_log")


def _error_code(exc):
    return getattr(exc, "response", {}).get("Error", {}).get("Code")


# ---------------------------------------------------------------- what to send

def notifications_for(detail_type, detail):
    """The notifications one business event produces: [(event_id, event_type, recipient_role, recipient_id)]."""
    appt = detail.get("appointment_id")
    patient, doctor = detail.get("patient_id"), detail.get("doctor_id")
    both = (("PATIENT", patient), ("DOCTOR", doctor))
    if detail_type == "AppointmentBooked":
        return [(f"BOOKED#{appt}", "APPOINTMENT_BOOKED", role, who) for role, who in both]
    if detail_type == "AppointmentRescheduled":
        n = detail.get("reschedule_count")
        return [(f"RESCHEDULED#{appt}#{n}", "APPOINTMENT_RESCHEDULED", role, who) for role, who in both]
    if detail_type == "AppointmentCancelled":
        if detail.get("cancelled_by") == "DOCTOR":
            return [(f"CANCELLED#{appt}", "APPOINTMENT_CANCELLED_BY_DOCTOR", "PATIENT", patient)]
        return [(f"CANCELLED#{appt}", "APPOINTMENT_CANCELLED_BY_PATIENT", role, who) for role, who in both]
    if detail_type == "WaitlistJoined":
        return [(f"WAITLIST_JOINED#{detail['entry_id']}", "WAITLIST_JOINED", "PATIENT", patient)]
    if detail_type == "WaitlistOfferIssued":
        return [(f"OFFER_ISSUED#{detail['offer_id']}", "WAITLIST_OFFER_ISSUED", "PATIENT", patient)]
    if detail_type == "WaitlistOfferExpired":
        return [(f"OFFER_EXPIRED#{detail['offer_id']}", "WAITLIST_OFFER_EXPIRED", "PATIENT", patient)]
    if detail_type == "WaitlistClosed":
        return [(f"WAITLIST_CLOSED#{detail['entry_id']}", "WAITLIST_CLOSED", "PATIENT", patient)]
    return []


def dispatch_key(recipient_role, recipient_id):
    return f"{recipient_role}-{recipient_id}#{CHANNEL}"


# ---------------------------------------------------------------- the e-mail text

# (subject for the patient, subject for the doctor, opening for the patient, opening for the doctor)
TEMPLATES = {
    "APPOINTMENT_BOOKED": (
        "Your appointment is confirmed", "New appointment booked",
        "Your appointment has been booked and confirmed. The details are below.",
        "A patient has booked an appointment with you. The details are below."),
    "APPOINTMENT_RESCHEDULED": (
        "Your appointment has been rescheduled", "An appointment has been rescheduled",
        "Your appointment has been moved to a new time. There is no change to the fee.",
        "A patient has moved their appointment with you to a new time."),
    "APPOINTMENT_CANCELLED_BY_PATIENT": (
        "Your appointment has been cancelled", "An appointment has been cancelled",
        "Your appointment has been cancelled as you requested.",
        "A patient has cancelled their appointment with you. The time is free again."),
    "APPOINTMENT_CANCELLED_BY_DOCTOR": (
        "Your appointment has been cancelled by the doctor", None,
        "We are sorry: your doctor is unable to see you at the time below, so the appointment has been "
        "cancelled. You will receive a full refund.", None),
    "WAITLIST_JOINED": (
        "You are on the waitlist", None,
        "You have joined the waitlist for the appointment slot below.", None),
    "WAITLIST_OFFER_ISSUED": (
        "A seat is being held for you - please confirm", None,
        "Good news: a seat has become free in the slot you were waiting for, and it is being held for you alone.",
        None),
    "WAITLIST_OFFER_EXPIRED": (
        "Your held seat has expired", None,
        "The seat we were holding for you was not confirmed in time, so it has been offered to the next "
        "patient in line.", None),
    "WAITLIST_CLOSED": (
        "You have been removed from a waitlist", None,
        "The doctor has cancelled the appointment slot you were waiting for, so its waitlist has been closed "
        "and you have been removed from it.", None),
    "REMINDER_24H": (
        "Reminder: your appointment is tomorrow", None,
        "This is a friendly reminder that your appointment starts in about 24 hours.", None),
    "REMINDER_2H": (
        "Reminder: your appointment starts in 2 hours", None,
        "This is a friendly reminder that your appointment starts in about 2 hours.", None),
}

NEXT_STEPS = {
    "APPOINTMENT_BOOKED": ("Please arrive 10 minutes early. You can reschedule (up to twice, and not within 6 hours "
                           "of the start) or cancel from My Appointments in the patient portal."),
    "APPOINTMENT_RESCHEDULED": "You can see the updated appointment under My Appointments in the patient portal.",
    "APPOINTMENT_CANCELLED_BY_PATIENT": "Any refund shown above is returned to your original payment method.",
    "APPOINTMENT_CANCELLED_BY_DOCTOR": "You can book another time with the same doctor in the patient portal.",
    "WAITLIST_JOINED": ("If a seat becomes free, it will be held for you and we will write to you straight away. "
                        "You can leave the waitlist at any time from Waitlists in the patient portal."),
    "WAITLIST_OFFER_ISSUED": ("To confirm, open Waitlists in the patient portal and choose Accept before the hold expires. "
                              "If you do not accept in time, the seat passes to the next patient in line."),
    "WAITLIST_OFFER_EXPIRED": "You can join another waitlist or book a different time in the patient portal.",
    "WAITLIST_CLOSED": ("You have not been charged. You can book a different time with the same doctor, or join "
                        "another waitlist, in the patient portal."),
    "REMINDER_24H": "If you can no longer attend, please cancel from My Appointments so the seat can go to someone else.",
    "REMINDER_2H": "Please plan to arrive 10 minutes early.",
}
DOCTOR_NEXT_STEP = "Your up-to-date schedule is in the doctor portal under My Schedule and Appointments."
DISPLAY_TIMEZONE = os.environ.get("DISPLAY_TIMEZONE", "Asia/Kolkata")


def _when(value, tz_name=None):
    """'Mon, 30 Nov 2026, 4:00 PM (Asia/Kolkata)' from an ISO UTC time, or None."""
    if not value:
        return None
    try:
        instant = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        zone = ZoneInfo(tz_name or DISPLAY_TIMEZONE)
    except (ValueError, KeyError) as exc:
        _log_event("notification_time_unreadable", logging.WARNING, value=str(value)[:40], error_type=type(exc).__name__)
        return str(value)
    local = instant.astimezone(zone)
    return f"{local:%a, %d %b %Y}, {local.strftime('%I:%M %p').lstrip('0')} ({zone.key})"


def _money(value):
    if value is None:
        return None
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        _log_event("notification_amount_unreadable", logging.WARNING, error_type=type(exc).__name__)
        return str(value)
    return f"₹{amount:,.2f}"


def _doctor(name):
    return f"Dr. {name}" if name and not str(name).startswith("Dr") else name


def compose_email(event_type, recipient_role, recipient_id, detail, appointment=None):
    """(subject, body) of one notification e-mail. `appointment` is the stored appointment, if any."""
    appointment = appointment or {}
    patient_subject, doctor_subject, patient_intro, doctor_intro = TEMPLATES[event_type]
    to_doctor = recipient_role == "DOCTOR"
    subject = f"MediSlot: {doctor_subject if to_doctor else patient_subject}"
    tz_name = detail.get("timezone") or appointment.get("timezone")

    def pick(*keys):
        for key in keys:
            for source in (detail, appointment):
                if source.get(key) not in (None, ""):
                    return source[key]
        return None

    rows = [("Appointment", f"#{detail['appointment_id']}" if detail.get("appointment_id") else None),
            ("Doctor", None if to_doctor else _doctor(pick("doctor_name"))),
            ("Patient", f"Patient #{pick('patient_id')}" if to_doctor else None),
            ("Consultation", pick("consultation_name")),
            ("New date and time" if event_type == "APPOINTMENT_RESCHEDULED" else "Date and time",
             _when(pick("start_time_utc"), tz_name)),
            ("Previous time", _when(detail.get("previous_start_time_utc"), tz_name)
             if event_type == "APPOINTMENT_RESCHEDULED" else None),
            ("Fee", _money(pick("fee")))]
    refund = detail.get("refund") or appointment.get("refund") or {}
    if event_type.startswith("APPOINTMENT_CANCELLED") and not to_doctor and refund.get("amount") is not None:
        percent = refund.get("percent")
        rows.append(("Refund", f"{_money(refund['amount'])} ({float(percent):g}% of the fee)" if percent is not None
                     else _money(refund["amount"])))
    if event_type == "WAITLIST_JOINED" and detail.get("position"):
        rows.append(("Your place in line", f"Number {detail['position']}"))
    if event_type == "WAITLIST_OFFER_ISSUED":
        rows.append(("Seat held until", _when(detail.get("expires_at_utc"), tz_name)))
    if event_type == "APPOINTMENT_RESCHEDULED" and detail.get("reschedule_count"):
        rows.append(("Reschedules used", f"{detail['reschedule_count']} of 2"))
    rows = [(label, value) for label, value in rows if value]
    width = max(len(label) for label, _ in rows) + 2 if rows else 0

    intro = doctor_intro if to_doctor else patient_intro
    if event_type == "APPOINTMENT_BOOKED" and not to_doctor and pick("booked_via") == "WAITLIST_OFFER":
        intro = "You accepted the seat that was held for you, and your appointment is now confirmed."
    blackout = detail.get("reason") == shared.CLOSE_REASON_BLACKOUT
    if event_type == "APPOINTMENT_CANCELLED_BY_DOCTOR" and blackout:
        intro = ("We are sorry: your doctor has marked the day of your appointment as unavailable (a blackout day), "
                 "so the appointment below has been cancelled. You will receive a full refund.")
    if event_type == "WAITLIST_CLOSED":
        intro = ("The doctor has marked the day of the slot you were waiting for as unavailable (a blackout day), "
                 "so the slot has been cancelled and you have been removed from its waitlist." if blackout else intro)
        if detail.get("had_offer"):
            intro += " The seat that was being held for you has been released as well."
    lines = ["Dear Doctor," if to_doctor else "Dear Patient,", "", intro, ""]
    if rows:
        lines += ["Appointment details", "-" * 19] + [f"  {label + ':':<{width}}{value}" for label, value in rows] + [""]
    lines += [DOCTOR_NEXT_STEP if to_doctor else NEXT_STEPS[event_type], "",
              "Kind regards,", "MediSlot Appointments Team", "",
              "-" * 60,
              "This is an automated message from MediSlot. Please do not reply to it.",
              f"Sent to: {'Doctor' if to_doctor else 'Patient'} #{recipient_id}"]
    return subject[:100], "\n".join(lines)


def _appointment_for(detail):
    """The stored appointment of an event with its slot's fee and time zone (an appointment view), or None."""
    appointment_id = detail.get("appointment_id")
    if not appointment_id:
        return None
    conn = None
    try:
        conn = shared.db_connect()
        with conn.cursor() as cur:
            row = shared.get_appointment(cur, appointment_id)
        conn.commit()
        return shared.appointment_view(row, shared.get_slot(row["slot_id"])) if row else None
    except Exception as exc:  # the e-mail is still sent, with the details the event carries
        _log_event("notification_appointment_lookup_failed", logging.WARNING, appointment_id=str(appointment_id),
                   error_type=type(exc).__name__)
        return None
    finally:
        if conn is not None:
            conn.close()


# ---------------------------------------------------------------- exactly-once dispatch

def dispatch(event_id, event_type, recipient_role, recipient_id, detail, appointment=None):
    """Publish one notification at most once. Returns True when it was sent by this call."""
    tbl = _log_table()
    key = {"event_id": event_id, "dispatch_key": dispatch_key(recipient_role, recipient_id)}
    dispatch_id = f"{event_id}#{key['dispatch_key']}"
    now = int(time.time())
    created = _iso(_now())
    try:
        tbl.put_item(
            Item={**key, "dispatch_id": dispatch_id, "recipient_id": f"{recipient_role}-{recipient_id}",
                  "channel": CHANNEL, "status": "PENDING", "attempt_count": 1, "next_attempt_epoch": now,
                  "next_attempt_key": f"{now:010d}#{dispatch_id}", "created_at": created, "updated_at": created,
                  "expires_at": now + LOG_TTL_SECONDS},
            ConditionExpression="attribute_not_exists(event_id) OR #s = :failed OR (#s = :pending AND next_attempt_epoch < :stale)",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":pending": "PENDING", ":failed": "FAILED", ":stale": now - STALE_CLAIM_SECONDS})
    except Exception as exc:
        if _error_code(exc) != "ConditionalCheckFailedException":
            _log_event("dispatch_claim_failed", logging.ERROR, dispatch_id=dispatch_id, error_type=type(exc).__name__)
            raise
        existing = tbl.get_item(Key=key, ConsistentRead=True).get("Item") or {}
        if existing.get("status") == "SENT":
            _log_event("notification_duplicate_skipped", dispatch_id=dispatch_id)
            return False
        _log_event("notification_dispatch_in_progress", logging.WARNING, dispatch_id=dispatch_id)
        raise DispatchInProgress(dispatch_id)
    subject, body = compose_email(event_type, recipient_role, recipient_id, detail, appointment)
    attributes = {"event_type": event_type, "recipient_role": recipient_role, "recipient_id": str(recipient_id),
                  "dispatch_id": dispatch_id}
    if detail.get("appointment_id"):
        attributes["appointment_id"] = str(detail["appointment_id"])
    try:
        result = _sns_client().publish(
            TopicArn=os.environ["NOTIFICATION_TOPIC_ARN"], Subject=subject, Message=body,
            MessageAttributes={k: {"DataType": "String", "StringValue": v} for k, v in attributes.items()})
    except Exception as exc:
        _log_event("notification_publish_failed", logging.ERROR, dispatch_id=dispatch_id, error_type=type(exc).__name__)
        retry_at = int(time.time()) + 60
        try:  # mark it FAILED so the retry (SQS redelivery) can claim and send it
            tbl.update_item(Key=key, UpdateExpression="SET #s = :failed, last_error = :err, next_attempt_epoch = :at, "
                                                      "next_attempt_key = :ak, updated_at = :now, "
                                                      "attempt_count = attempt_count + :one",
                            ConditionExpression="#s = :pending", ExpressionAttributeNames={"#s": "status"},
                            ExpressionAttributeValues={":failed": "FAILED", ":pending": "PENDING",
                                                       ":err": f"{type(exc).__name__}: {str(exc)[:200]}",
                                                       ":at": retry_at, ":ak": f"{retry_at:010d}#{dispatch_id}",
                                                       ":now": _iso(_now()), ":one": 1})
        except Exception as cleanup_error:
            _log_event("dispatch_failure_record_failed", logging.ERROR, dispatch_id=dispatch_id,
                       error_type=type(cleanup_error).__name__)
        raise
    tbl.update_item(Key=key, UpdateExpression="SET #s = :sent, updated_at = :at, next_attempt_key = :done "
                                              "REMOVE last_error",
                    ExpressionAttributeNames={"#s": "status"},
                    ExpressionAttributeValues={":sent": "SENT", ":at": _iso(_now()),
                                               ":done": f"SENT#{str(result.get('MessageId', ''))}"})
    emit_metric("NotificationsDispatched", 1, EventType=event_type)
    _log_event("notification_dispatched", dispatch_id=dispatch_id, event_type=event_type, recipient_role=recipient_role)
    return True


def handle_event(event):
    """One EventBridge event -> its notifications. Returns how many were sent now."""
    detail_type, detail = event.get("detail-type"), event.get("detail") or {}
    sent = 0
    planned = notifications_for(detail_type, detail)
    appointment = _appointment_for(detail) if planned else None
    for event_id, event_type, role, recipient in planned:
        if recipient is None:
            _log_event("notification_without_recipient", logging.WARNING, event_id=event_id)
            continue
        sent += 1 if dispatch(event_id, event_type, role, recipient, detail, appointment) else 0
    return sent


def event_handler(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            handle_event(json.loads(record["body"]))
        except Exception as exc:
            _log_event("notification_message_failed", logging.ERROR, message_id=record.get("messageId"),
                       error_type=type(exc).__name__, error=str(exc)[:200])
            failures.append({"itemIdentifier": record.get("messageId")})
    return {"batchItemFailures": failures}


# ---------------------------------------------------------------- reminders

def _confirmed_starting_between(first, last):
    """CONFIRMED appointments (RDS) starting in [first, last], as appointment views with their slot."""
    conn = shared.db_connect()
    try:
        with conn.cursor() as cur:
            rows = shared.appointments_by_status(cur, shared.CONFIRMED, first, last)
        conn.commit()
    finally:
        conn.close()
    slots = shared.get_slots_by_id(r["slot_id"] for r in rows)
    return [shared.appointment_view(r, slots.get(r["slot_id"])) for r in rows]


def send_reminders(now=None):
    """Send every reminder that is due. Safe to run any number of times."""
    now = now or _now()
    sent = skipped = 0
    for kind, window, floor in REMINDERS:
        # Due when the appointment starts within `window` (and more than `floor`) from now.
        for item in _confirmed_starting_between(now + floor + timedelta(seconds=1), now + window):
            event_id = f"{kind}#{item['appointment_id']}#{item['start_time_utc']}"
            detail = {"appointment_id": item["appointment_id"], "slot_id": item["slot_id"],
                      "start_time_utc": item["start_time_utc"], "end_time_utc": item["end_time_utc"]}
            try:
                if dispatch(event_id, kind, "PATIENT", item["patient_id"], detail, item):
                    sent += 1
                else:
                    skipped += 1
            except DispatchInProgress:
                _log_event("reminder_left_for_next_run", event_id=event_id)
    return {"reminders_sent": sent, "already_sent": skipped}


def reminder_handler(event, context):
    summary = send_reminders()
    _log_event("reminder_dispatch_completed", **summary)
    return summary
