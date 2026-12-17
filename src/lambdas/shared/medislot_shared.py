"""MediSlot shared helpers: the ONE module every domain Lambda packages next to its handler.

Where the data lives (see the ER diagram and infrastructure/data.yaml, database/schema.sql)

  Amazon RDS for MySQL (source of truth for accounts, doctors, appointments and refunds)
    users, patients, doctors, hospitals, specializations, consultation_types,
    doctor_consultation_types, availability_patterns, doctor_blackouts, appointments, refund_ledger

  Amazon DynamoDB
    medislot-<env>-slot-state        bookable slots and their seat counter (booked_count)
    medislot-<env>-waitlists         ordered queue of patients per slot
    medislot-<env>-offers            temporary offer of a released seat
    medislot-<env>-idempotency       a retried request returns the first result
    medislot-<env>-refresh-tokens    login sessions (used by the auth Lambdas)
    medislot-<env>-notification-log  notification dispatch status and retries

Sections of this file
  1. Logging, configuration, API helpers and the MySQL connection
  2. Business events (EventBridge), metrics (CloudWatch EMF) and X-Ray tracing
  3. Time zone helpers (DST-safe slot times)
  4. DynamoDB access
  5. Slot state (DynamoDB): view, create, claim and release seats
  6. Slot generation: availability patterns -> slot-state items
  7. Appointments (RDS)
  8. Waitlists and hold offers (DynamoDB)
  9. Idempotency records (DynamoDB)
 10. Reschedule rules
 11. Refunds (RDS table refund_ledger)

How a seat can never be oversold
  A seat is taken with ONE conditional DynamoDB update on the slot-state item:
      ADD booked_count 1  IF status = AVAILABLE AND booked_count < capacity
  DynamoDB evaluates the condition and the write atomically, so exactly `capacity` claims can
  succeed however many arrive at once. A seat is given back with ADD booked_count -1 IF
  booked_count > 0. A live waitlist offer keeps its seat counted in booked_count, so a seat
  held for a waitlisted patient can never be booked by anybody else.

Environment variables are read when a function runs, not at import time, so the module can be
imported in tests without any AWS configuration.
"""
import base64
import hashlib
import json
import logging
import os
import random
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

import boto3
import pymysql

logger = logging.getLogger()
logger.setLevel(logging.INFO)


# =====================================================================================
# 1. Logging, configuration, API helpers and the MySQL connection
# =====================================================================================

_ssm = boto3.client("ssm")
_secrets = boto3.client("secretsmanager")
_db_config = None
_config_cache = {}
CONFIG_TTL_SECONDS = 60


def log_event(event_name, level=logging.INFO, **fields):
    """Emit one structured JSON log line (searchable with CloudWatch Logs Insights).

    Only ids, counts and field names belong here. Never pass emails, phone
    numbers, names, addresses, passwords or tokens.
    """
    logger.log(level, json.dumps({"event": event_name, **fields}, default=str))


def get_config_value(name, default=None, ttl=CONFIG_TTL_SECONDS):
    """Read one SSM parameter, cached for about a minute per Lambda container.

    Changing the parameter therefore takes effect without a redeploy. If SSM cannot be
    reached the last good value is kept; with none yet the caller's default is used.
    """
    if not name:
        return default
    cached = _config_cache.get(name)
    now = time.monotonic()
    if cached and now - cached[0] < ttl:
        return cached[1]
    try:
        value = _ssm.get_parameter(Name=name)["Parameter"]["Value"]
    except Exception as exc:
        logger.warning(json.dumps({"event": "config_read_failed", "parameter": name, "error": str(exc)[:200]}))
        return cached[1] if cached else default
    _config_cache[name] = (now, value)
    return value


def int_setting(env_name, default):
    """A positive whole number from the SSM parameter named by an environment variable.

    Falls back to `default` when the variable is unset, SSM cannot be read, or the value is
    not a positive whole number (a typo in Parameter Store must not break the API).
    """
    raw = get_config_value(os.environ.get(env_name), None)
    try:
        value = int(str(raw).strip()) if raw is not None else default
    except ValueError:
        logger.warning(json.dumps({"event": "setting_not_a_number", "setting": env_name}))
        return default
    return value if value > 0 else default


class ApiError(Exception):
    """A business rule said no. Carries the HTTP status and a machine-readable code."""

    def __init__(self, status, code, message, **extra):
        super().__init__(message)
        self.status, self.code, self.message, self.extra = status, code, message, extra


def response(status_code, body):
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json",
            "Cache-Control": "no-store",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Authorization,Content-Type,X-Amz-Date,X-Api-Key,X-Amz-Security-Token,Idempotency-Key",
            "Access-Control-Allow-Methods": "GET,POST,PUT,PATCH,DELETE,OPTIONS",
        },
        "body": json.dumps(body, default=str),
    }


def error_response(exc):
    return response(exc.status, {"message": exc.message, "code": exc.code, **exc.extra})


def json_body(event):
    """Parse the JSON request body into a dict ({} when there is no body)."""
    raw = event.get("body")
    if not raw:
        return {}
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    body = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(body, dict):
        raise ValueError("Request body must be a JSON object")
    return body


def _db_settings():
    global _db_config
    if _db_config is None:
        names = [
            os.environ["DB_HOST_PARAMETER"],
            os.environ["DB_PORT_PARAMETER"],
            os.environ["DB_NAME_PARAMETER"],
            os.environ["DB_USERNAME_PARAMETER"],
        ]
        result = _ssm.get_parameters(Names=names, WithDecryption=False)
        values = {p["Name"]: p["Value"] for p in result.get("Parameters", [])}
        missing = [n for n in names if n not in values]
        if missing:
            raise RuntimeError("Missing DB SSM parameters: " + ", ".join(missing))
        _db_config = {"host": values[names[0]], "port": int(values[names[1]]),
                      "name": values[names[2]], "username": values[names[3]]}
    return _db_config


_db_password = {"value": None, "expires": 0.0}
TRANSIENT_DB_ERRORS = {1040, 1205, 1213, 2003, 2006, 2013}  # too many connections, lock timeout, deadlock, lost/refused


def is_transient_db_error(exc):
    """True for temporary database trouble (overload, deadlock, dropped connection) that a retry may fix."""
    code = exc.args[0] if getattr(exc, "args", None) and isinstance(exc.args[0], int) else None
    return isinstance(exc, pymysql.err.OperationalError) and code in TRANSIENT_DB_ERRORS


def _database_password():
    """The DB password from Secrets Manager, cached for 5 minutes per container (one call, not one per connection)."""
    now = time.monotonic()
    if _db_password["value"] is None or now >= _db_password["expires"]:
        secret = _secrets.get_secret_value(SecretId=os.environ["DB_SECRET_ARN"]).get("SecretString")
        if not secret:
            raise RuntimeError("Database secret is empty")
        _db_password["value"] = json.loads(secret)["password"]
        _db_password["expires"] = now + 300
    return _db_password["value"]


def db_connect():
    """Open a MySQL connection (transactions are explicit: autocommit is off).

    A burst of simultaneous requests can briefly exhaust the database's connection limit, so
    temporary connect errors are retried a few times with a short random delay.
    """
    cfg = _db_settings()
    last_error = None
    for attempt in range(1, 5):
        try:
            return pymysql.connect(
                host=cfg["host"], port=cfg["port"], user=cfg["username"], password=_database_password(),
                database=cfg["name"], connect_timeout=5, read_timeout=15, write_timeout=15,
                cursorclass=pymysql.cursors.DictCursor, autocommit=False, charset="utf8mb4",
            )
        except pymysql.err.OperationalError as exc:
            last_error = exc
            logger.warning(json.dumps({"event": "db_connect_retry", "attempt": attempt, "error": str(exc)[:200]}))
            if attempt == 4:
                break
            time.sleep(random.uniform(0.05, 0.25) * attempt)
    raise last_error


def money(value):
    """A fee as a Decimal with two places (text such as "500.00" keeps no float rounding)."""
    return Decimal(str(value if value is not None else 0)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


# =====================================================================================
# 2. Business events, metrics and tracing
# =====================================================================================
# Publishing is best effort: a failed event never fails or rolls back a booking or a
# cancellation, it is logged and counted in the EventPublishFailures metric. Metrics are
# written as EMF log lines, so no CloudWatch API permission or VPC endpoint is needed.
# Inside a Lambda with active X-Ray tracing, importing this module patches boto3/botocore and
# PyMySQL, so one booking shows every DynamoDB, RDS and EventBridge call in a single trace.

EVENT_SOURCE = "medislot.booking"
METRICS_NAMESPACE = os.environ.get("METRICS_NAMESPACE", "MediSlot")
_events_client_instance = None


def enable_tracing():
    """Patch the AWS SDK and PyMySQL for X-Ray when running in a traced Lambda. Returns True if patched."""
    if not os.environ.get("AWS_XRAY_DAEMON_ADDRESS") or os.environ.get("MEDISLOT_DISABLE_XRAY") == "1":
        return False
    try:
        from aws_xray_sdk.core import patch
        patch(("boto3", "botocore", "pymysql"), raise_errors=False)
        return True
    except Exception as exc:  # tracing must never break a request
        logger.warning(json.dumps({"event": "xray_patch_failed", "error": str(exc)[:200]}))
        return False


TRACING_ENABLED = enable_tracing()


def set_events_client(client):
    """Tests inject a fake EventBridge client here."""
    global _events_client_instance
    _events_client_instance = client


def _events_client():
    global _events_client_instance
    if _events_client_instance is None:
        _events_client_instance = boto3.client("events")
    return _events_client_instance


def emit_metric(name, value=1, unit="Count", **dimensions):
    """Write one CloudWatch metric data point as an EMF log line (Environment is always a dimension)."""
    dims = {"Environment": os.environ.get("ENVIRONMENT_NAME", "unknown")}
    dims.update({k: str(v) for k, v in dimensions.items()})
    record = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [{"Namespace": METRICS_NAMESPACE, "Dimensions": [sorted(dims)],
                                   "Metrics": [{"Name": name, "Unit": unit}]}],
        },
        name: value,
        **dims,
    }
    print(json.dumps(record, default=str))


def publish_event(detail_type, detail):
    """Put one event on the MediSlot bus. Returns True when EventBridge accepted it."""
    bus = os.environ.get("EVENT_BUS_NAME")
    if not bus:
        logger.warning(json.dumps({"event": "event_bus_not_configured", "detail_type": detail_type}))
        return False
    try:
        result = _events_client().put_events(Entries=[{
            "Source": EVENT_SOURCE, "DetailType": detail_type,
            "Detail": json.dumps(detail, default=str), "EventBusName": bus}])
        if int(result.get("FailedEntryCount", 0)):
            raise RuntimeError(json.dumps(result.get("Entries", []), default=str)[:300])
        return True
    except Exception as exc:  # never let an event problem break a booking
        logger.error(json.dumps({"event": "event_publish_failed", "detail_type": detail_type, "error": str(exc)[:300]}))
        emit_metric("EventPublishFailures", 1, DetailType=detail_type)
        return False


# =====================================================================================
# 3. Time zone helpers
# =====================================================================================

def utcnow():
    return datetime.now(timezone.utc)


def now_iso():
    """Now as ISO-8601 UTC text ending in Z (sorts correctly as text)."""
    return iso_utc(utcnow())


def iso_utc(value):
    """A datetime (aware, or naive UTC as MySQL returns it) as 2026-11-12T03:30:00Z. None stays None."""
    if value is None:
        return None
    if isinstance(value, str):
        return value if value.endswith("Z") else value.replace(" ", "T") + "Z"
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.replace(microsecond=0).isoformat() + "Z"


def parse_instant(text):
    """ISO text (with Z) or a naive-UTC datetime -> aware UTC datetime."""
    if isinstance(text, datetime):
        return text if text.tzinfo else text.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(text).replace("Z", "+00:00"))


def to_utc_naive(value):
    """An aware datetime or ISO text as naive UTC, the form MySQL stores."""
    if isinstance(value, str):
        value = parse_instant(value)
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def valid_local_time(local_naive, zone):
    """Resolve a wall time to a real instant; skip gaps (None) and choose fold=0 overlaps."""
    candidate = local_naive.replace(tzinfo=zone, fold=0)
    utc = candidate.astimezone(timezone.utc)
    if utc.astimezone(zone).replace(tzinfo=None) != local_naive:
        return None
    return candidate


def build_slots(day, start_time, end_time, duration_minutes, timezone_name):
    """Yield (local_start, local_end, utc_start, utc_end) aligned to the pattern's local start.

    Slot duration is elapsed time: end instants are calculated in UTC, so a consultation crossing a
    DST transition remains exactly duration_minutes. Nonexistent local start times are skipped;
    ambiguous starts use fold=0.
    """
    if not isinstance(day, date):
        raise TypeError("day must be a datetime.date")
    if isinstance(start_time, str):
        start_time = dtime.fromisoformat(start_time)
    if isinstance(end_time, str):
        end_time = dtime.fromisoformat(end_time)
    if not isinstance(start_time, dtime) or not isinstance(end_time, dtime):
        raise TypeError("start_time and end_time must be time values or ISO time strings")
    if end_time <= start_time:
        raise ValueError("end_time must be after start_time")
    if not isinstance(duration_minutes, int) or duration_minutes <= 0:
        raise ValueError("duration_minutes must be a positive integer")

    zone = ZoneInfo(timezone_name)
    cursor = datetime.combine(day, start_time)
    finish = datetime.combine(day, end_time)
    finish_local = valid_local_time(finish, zone)
    if finish_local is None:
        return  # a nonexistent pattern boundary cannot define a safe booking window
    finish_utc = finish_local.astimezone(timezone.utc)
    step = timedelta(minutes=duration_minutes)
    while cursor < finish:
        local_start = valid_local_time(cursor, zone)
        if local_start is not None:
            utc_start = local_start.astimezone(timezone.utc)
            utc_end = utc_start + step
            if utc_end <= finish_utc:
                yield local_start, utc_end.astimezone(zone), utc_start, utc_end
        cursor += step


def as_time(value):
    """Normalize MySQL TIME values (PyMySQL may return timedelta) to datetime.time."""
    if isinstance(value, dtime):
        return value
    if isinstance(value, timedelta):
        seconds = int(value.total_seconds()) % 86400
        return dtime(seconds // 3600, (seconds % 3600) // 60, seconds % 60)
    return dtime.fromisoformat(str(value))


# =====================================================================================
# 4. DynamoDB access
# =====================================================================================

CONDITIONAL_FAILED = "ConditionalCheckFailedException"
TABLE_ENV = {
    "slot_state": "SLOT_STATE_TABLE_NAME",
    "waitlists": "WAITLISTS_TABLE_NAME",
    "offers": "OFFERS_TABLE_NAME",
    "idempotency": "IDEMPOTENCY_TABLE_NAME",
    "notification_log": "NOTIFICATION_LOG_TABLE_NAME",
}
# Tests put in-memory tables here: TABLE_OVERRIDES["slot_state"] = FakeTable(...)
TABLE_OVERRIDES = {}
_ddb = None


def table(name):
    """The boto3 Table for one of the MediSlot DynamoDB tables (see TABLE_ENV)."""
    if name in TABLE_OVERRIDES:
        return TABLE_OVERRIDES[name]
    global _ddb
    if _ddb is None:
        _ddb = boto3.resource("dynamodb")
    return _ddb.Table(os.environ[TABLE_ENV[name]])


def error_code(exc):
    return getattr(exc, "response", {}).get("Error", {}).get("Code")


def conditional_write(write, event_name, **log_fields):
    """Run one conditional DynamoDB write. True when it happened, False when the condition said no."""
    try:
        write()
        return True
    except Exception as exc:
        if error_code(exc) == CONDITIONAL_FAILED:
            log_event(event_name + "_skipped", **log_fields)
            return False
        log_event(event_name + "_failed", logging.ERROR, error_code=error_code(exc),
                  error_type=type(exc).__name__, **log_fields)
        raise


def query_all(tbl, **kwargs):
    """Every item of a Query, following LastEvaluatedKey."""
    items = []
    while True:
        page = tbl.query(**kwargs)
        items.extend(page.get("Items", []))
        if not page.get("LastEvaluatedKey"):
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def scan_all(tbl, **kwargs):
    """Every item of a Scan (used only by the scheduled sweepers on small tables)."""
    items = []
    while True:
        page = tbl.scan(**kwargs)
        items.extend(page.get("Items", []))
        if not page.get("LastEvaluatedKey"):
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def new_numeric_id():
    """A unique, time-ordered numeric id (as text) that stays below 2^53, so browsers read it exactly."""
    return str(int(time.time() * 1000) * 1000 + random.randint(0, 999))


# =====================================================================================
# 5. Slot state (DynamoDB table slot-state)
# =====================================================================================
# status: AVAILABLE | CANCELLED (doctor cancelled it) | REMOVED | BLACKED_OUT

SLOT_AVAILABLE, SLOT_CANCELLED = "AVAILABLE", "CANCELLED"
VIEWER_DOCTOR, VIEWER_PATIENT = "DOCTOR", "PATIENT"


def _int(value, default=0):
    return int(value) if value is not None else default


def slot_view(item):
    """One slot-state item as the dict both dashboards and the booking engine use."""
    capacity, booked = _int(item.get("capacity"), 1), _int(item.get("booked_count"))
    local_date = item.get("local_date") or item.get("slot_date")
    local_start = item.get("local_start") or "00:00"
    return {
        "slot_id": item["slot_id"],
        "doctor_id": int(item["doctor_id"]),
        "slot_date": item["slot_date"],
        "consultation_type_id": int(item["consultation_type_id"]),
        "consultation_name": item.get("consultation_name"),
        "start_time_utc": item["start_time_utc"],
        "end_time_utc": item["end_time_utc"],
        "timezone": item.get("timezone") or item.get("timezone_name"),
        "local_date": local_date,
        "local_start": f"{local_date}T{local_start}:00" if len(local_start) == 5 else f"{local_date}T{local_start}",
        "duration_minutes": _int(item.get("duration_minutes")),
        "fee": float(money(item.get("fee"))),
        "capacity": capacity,
        "booked_count": booked,
        "free_seats": max(capacity - booked, 0),
        "status": item["status"],
        "availability_pattern_id": _int(item.get("availability_pattern_id"), None),
    }


def get_slot(slot_id):
    """One slot by id (any status, strongly consistent read), or None."""
    if not slot_id:
        return None
    item = table("slot_state").get_item(Key={"slot_id": slot_id}, ConsistentRead=True).get("Item")
    return slot_view(item) if item else None


def get_slots_by_id(slot_ids):
    """{slot_id: slot view} for a set of ids (missing ids are left out)."""
    found = {}
    for slot_id in sorted({s for s in slot_ids if s}):
        slot = get_slot(slot_id)
        if slot:
            found[slot_id] = slot
    return found


def _doctor_slot_items(doctor_id, first_day, last_day):
    return query_all(table("slot_state"), IndexName="DoctorDateIndex",
                     KeyConditionExpression="doctor_id = :d AND slot_date BETWEEN :a AND :b",
                     ExpressionAttributeValues={":d": str(doctor_id), ":a": str(first_day), ":b": str(last_day)})


def get_slots(doctor_id, first_day, last_day, viewer, consultation_type_id=None, now=None):
    """The ONE function that lists a doctor's slots for a range of local dates (inclusive).

    * PATIENT: only slots a patient could book right now (AVAILABLE and not yet started).
      Full slots are included so the patient sees they exist (and can join the waitlist).
    * DOCTOR: available and cancelled slots, plus any slot that still holds patients even if a
      blackout or an edit withdrew it. Past slots stay visible.
    """
    if viewer not in (VIEWER_DOCTOR, VIEWER_PATIENT):
        raise ValueError("viewer must be DOCTOR or PATIENT")
    now_text = iso_utc(now or utcnow())
    slots = []
    for item in _doctor_slot_items(doctor_id, first_day, last_day):
        if consultation_type_id is not None and int(item["consultation_type_id"]) != int(consultation_type_id):
            continue
        if viewer == VIEWER_PATIENT:
            if item["status"] != SLOT_AVAILABLE or item["start_time_utc"] <= now_text:
                continue
        elif item["status"] not in (SLOT_AVAILABLE, SLOT_CANCELLED) and _int(item.get("booked_count")) <= 0:
            continue
        slots.append(slot_view(item))
    slots.sort(key=lambda s: (s["start_time_utc"], s["consultation_type_id"]))
    return slots


def existing_slots(doctor_id, first_day, last_day):
    """Raw slot-state items of a doctor in a date range, keyed by slot_id (the materialiser)."""
    return {item["slot_id"]: item for item in _doctor_slot_items(doctor_id, first_day, last_day)}


def put_if_absent(tbl, item):
    """Conditionally insert a deterministic slot; return False if it exists (nothing is overwritten)."""
    try:
        tbl.put_item(Item=item, ConditionExpression="attribute_not_exists(slot_id)")
        return True
    except Exception as exc:
        if error_code(exc) == CONDITIONAL_FAILED:
            logger.info(json.dumps({"event": "slot_already_exists", "slot_id": item.get("slot_id")}))
            return False
        logger.error(json.dumps({"event": "slot_put_failed", "slot_id": item.get("slot_id"),
                                 "error_code": error_code(exc), "error_type": type(exc).__name__}))
        raise


def put_slot_if_absent(item):
    return put_if_absent(table("slot_state"), item)


def _update_slot(slot_id, update, condition, values, names=None, event="slot_update"):
    values = {**values, ":now": now_iso()}
    kwargs = {"Key": {"slot_id": slot_id}, "UpdateExpression": update + ", updated_at = :now"
              if update.startswith("SET") else update, "ConditionExpression": condition,
              "ExpressionAttributeValues": values}
    if names:
        kwargs["ExpressionAttributeNames"] = names
    return conditional_write(lambda: table("slot_state").update_item(**kwargs), event, slot_id=slot_id)


def set_status_if_unbooked(slot_id, new_status, expected_status):
    """Change a slot's status only while nobody holds a seat in it and it is in `expected_status`."""
    return _update_slot(slot_id, "SET #st = :new", "#st = :expected AND booked_count = :zero",
                        {":new": new_status, ":expected": expected_status, ":zero": 0}, {"#st": "status"},
                        "slot_status_change")


def sync_unbooked_slot(slot_id, pattern_id, fee):
    """Point an empty AVAILABLE slot at the pattern that produces it now, with the current fee."""
    return _update_slot(slot_id, "SET availability_pattern_id = :p, fee = :f",
                        "#st = :available AND booked_count = :zero",
                        {":p": int(pattern_id), ":f": str(money(fee)), ":available": SLOT_AVAILABLE, ":zero": 0},
                        {"#st": "status"}, "slot_sync")


def sync_slot_capacity(slot_id, capacity):
    """Give an AVAILABLE slot the doctor's current seat capacity (e.g. a Health Camp raised from 2 to 10).

    Booked slots are updated too: seats already taken stay valid because the write is refused when
    the new capacity would be below booked_count. Seat claims test `booked_count < capacity`
    atomically, so a booking racing with this update can never overbook the slot.
    """
    return _update_slot(slot_id, "SET #cap = :c",
                        "#st = :available AND booked_count <= :c",
                        {":c": int(capacity), ":available": SLOT_AVAILABLE},
                        {"#st": "status", "#cap": "capacity"}, "slot_capacity_sync")


def delete_if_unbooked(slot_id, statuses):
    """Delete an empty slot whose status is one of `statuses`. Refuses when anybody holds a seat in it."""
    names = {"#st": "status"}
    values = {":zero": 0, **{f":s{i}": s for i, s in enumerate(statuses)}}
    status_test = " OR ".join(f"#st = :s{i}" for i in range(len(statuses)))
    return conditional_write(lambda: table("slot_state").delete_item(
        Key={"slot_id": slot_id}, ConditionExpression=f"booked_count = :zero AND ({status_test})",
        ExpressionAttributeNames=names, ExpressionAttributeValues=values), "slot_delete", slot_id=slot_id)


def close_slot(slot_id):
    """The doctor cancels a slot: no seat can be claimed any more. True when it changed."""
    return _update_slot(slot_id, "SET #st = :cancelled", "attribute_exists(slot_id) AND #st <> :cancelled",
                        {":cancelled": SLOT_CANCELLED}, {"#st": "status"}, "slot_close")


def delete_empty_slots_on_day(doctor_id, day):
    """Delete every slot of a doctor on one local date that nobody has booked. Returns how many."""
    deleted = 0
    for item in _doctor_slot_items(doctor_id, day, day):
        if _int(item.get("booked_count")) == 0 and conditional_write(
                lambda sid=item["slot_id"]: table("slot_state").delete_item(
                    Key={"slot_id": sid}, ConditionExpression="booked_count = :zero",
                    ExpressionAttributeValues={":zero": 0}), "slot_delete", slot_id=item["slot_id"]):
            deleted += 1
    return deleted


def booked_slots_on_day(doctor_id, day):
    """Slots on one local date that still hold patients and are not cancelled: [(slot_id, end_iso)]."""
    items = [i for i in _doctor_slot_items(doctor_id, day, day)
             if _int(i.get("booked_count")) > 0 and i["status"] != SLOT_CANCELLED]
    return [(i["slot_id"], i["end_time_utc"]) for i in sorted(items, key=lambda i: i["start_time_utc"])]


def claim_seat(slot_id):
    """Take one seat with ONE conditional update. True means the seat is ours.

    False means the slot is full, closed or gone (the caller re-reads and decides).
    """
    # "capacity" and "status" are DynamoDB reserved words, so they are used through #names.
    return _update_slot(slot_id, "SET booked_count = booked_count + :one",
                        "#st = :available AND booked_count < #cap",
                        {":one": 1, ":available": SLOT_AVAILABLE}, {"#st": "status", "#cap": "capacity"}, "seat_claim")


def release_seat(slot_id):
    """Give one seat back (atomic decrement). Returns the slot afterwards, or None when nothing was released."""
    result = {}

    def write():
        result.update(table("slot_state").update_item(
            Key={"slot_id": slot_id},
            UpdateExpression="SET booked_count = booked_count - :one, updated_at = :now",
            ConditionExpression="booked_count > :zero",
            ExpressionAttributeValues={":one": 1, ":zero": 0, ":now": now_iso()}, ReturnValues="ALL_NEW"))

    if not conditional_write(write, "seat_release", slot_id=slot_id):
        return None
    attributes = result.get("Attributes")
    return slot_view(attributes) if attributes else get_slot(slot_id)


# =====================================================================================
# 6. Slot generation: availability patterns (RDS) -> slot-state items (DynamoDB)
# =====================================================================================
# Used by BOTH the doctor-domain Lambda (after an availability change) and the scheduled
# slot-materializer Lambda, so there is exactly one implementation.
#   * Idempotent: slot ids are deterministic (doctor#consultation#UTC start) and are written
#     with attribute_not_exists, so an existing slot and its booking counter are never touched.
#   * Nothing is created for dates before today (the doctor's local date) or for a start time
#     that has already passed.
#   * Unbooked slots from today on that no active pattern produces any more are deleted;
#     slots that hold patients are kept.
#   * Wall-clock times use the pattern's IANA zone: nonexistent spring-forward times are
#     skipped, ambiguous fall-back times use the first occurrence.

PATTERN_SQL = """SELECT a.availability_pattern_id,a.consultation_type_id,a.weekday,
    a.start_time,a.end_time,a.timezone_name,a.effective_from,a.effective_to,
    c.consultation_name,c.duration_minutes,d.fee,d.slot_capacity
    FROM availability_patterns a
    JOIN doctor_consultation_types d
      ON d.doctor_id=a.doctor_id AND d.consultation_type_id=a.consultation_type_id
    JOIN consultation_types c ON c.consultation_type_id=d.consultation_type_id
    WHERE a.doctor_id=%s AND a.is_active=1 AND d.is_active=1"""


def slot_item(doctor_id, pattern, day, cursor_time, start_utc, end_utc):
    """The slot-state item for one generated slot (attribute names as in the ER diagram)."""
    start_text, end_text = iso_utc(start_utc), iso_utc(end_utc)
    return {
        "slot_id": f"{doctor_id}#{pattern['consultation_type_id']}#{start_utc.strftime('%Y%m%dT%H%M%SZ')}",
        "doctor_id": str(doctor_id), "slot_date": day.isoformat(),
        "consultation_type_id": int(pattern["consultation_type_id"]),
        "consultation_name": pattern["consultation_name"],
        "availability_pattern_id": int(pattern["availability_pattern_id"]),
        "start_time_utc": start_text, "end_time_utc": end_text, "timezone": pattern["timezone_name"],
        "local_date": day.isoformat(), "local_start": cursor_time.strftime("%H:%M"),
        "duration_minutes": int(pattern["duration_minutes"]), "fee": str(money(pattern["fee"])),
        "capacity": int(pattern["slot_capacity"]), "booked_count": 0, "status": SLOT_AVAILABLE,
        "start_at_utc": start_text, "end_at_utc": end_text, "timezone_name": pattern["timezone_name"],
        "updated_at": now_iso(),
    }


def _as_date(value):
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def materialize_doctor_slots(conn, doctor_id, start_day=None, days=30):
    """Create or refresh one doctor's slots for `days` days from start_day. Returns a summary dict."""
    created = skipped = removed = restored = past_skipped = resized = 0
    with conn.cursor() as cur:
        cur.execute(PATTERN_SQL, (doctor_id,))
        patterns = cur.fetchall()
        local_today = datetime.now(ZoneInfo(patterns[0]["timezone_name"])).date() if patterns else date.today()
        if start_day is None or start_day < local_today:
            start_day = local_today  # never create slots for dates before today
        last_day = start_day + timedelta(days=days - 1)
        cur.execute("SELECT blackout_date FROM doctor_blackouts WHERE doctor_id=%s AND blackout_date BETWEEN %s AND %s",
                    (doctor_id, start_day, last_day))
        blackouts = {_as_date(r["blackout_date"]) for r in cur.fetchall()}
    conn.commit()
    stored = existing_slots(doctor_id, start_day, last_day)

    by_day = {}
    for sid, item in stored.items():
        by_day.setdefault(_as_date(item["slot_date"]), {})[sid] = item
    now_utc = utcnow()

    for offset in range(days):
        day = start_day + timedelta(days=offset)
        existing = by_day.get(day, {})
        desired = set()
        if day not in blackouts:
            for p in patterns:
                if day.weekday() != int(p["weekday"]):
                    continue
                if day < _as_date(p["effective_from"]) or (p["effective_to"] and day > _as_date(p["effective_to"])):
                    continue
                zone = ZoneInfo(p["timezone_name"])
                duration = int(p["duration_minutes"])
                local_end = datetime.combine(day, as_time(p["end_time"]))
                cursor_time = datetime.combine(day, as_time(p["start_time"]))
                while cursor_time + timedelta(minutes=duration) <= local_end:
                    aware_start = valid_local_time(cursor_time, zone)
                    aware_end = valid_local_time(cursor_time + timedelta(minutes=duration), zone)
                    if aware_start is None or aware_end is None:
                        skipped += 1
                        cursor_time += timedelta(minutes=duration)
                        continue
                    start_utc = aware_start.astimezone(timezone.utc)
                    end_utc = start_utc + timedelta(minutes=duration)  # elapsed time, DST safe
                    item = slot_item(doctor_id, p, day, cursor_time, start_utc, end_utc)
                    slot_id = item["slot_id"]
                    desired.add(slot_id)
                    current = existing.get(slot_id)
                    if start_utc <= now_utc:
                        past_skipped += 1  # start already passed: never create or restore it
                    elif current is not None:
                        if current["status"] in ("REMOVED", "BLACKED_OUT") and _int(current.get("booked_count")) == 0:
                            if set_status_if_unbooked(slot_id, SLOT_AVAILABLE, current["status"]):
                                restored += 1
                        if (current["status"] == SLOT_AVAILABLE and _int(current.get("booked_count")) == 0
                                and (_int(current.get("availability_pattern_id"), None) != int(p["availability_pattern_id"])
                                     or str(money(current.get("fee"))) != str(money(p["fee"])))):
                            sync_unbooked_slot(slot_id, p["availability_pattern_id"], p["fee"])
                        # A capacity change on the consultation type reaches slots generated earlier,
                        # including ones that already hold bookings (never below the seats taken).
                        if (current["status"] == SLOT_AVAILABLE
                                and _int(current.get("capacity"), 1) != int(p["slot_capacity"])
                                and _int(current.get("booked_count")) <= int(p["slot_capacity"])):
                            if sync_slot_capacity(slot_id, p["slot_capacity"]):
                                resized += 1
                    elif put_slot_if_absent(item):
                        created += 1
                    cursor_time += timedelta(minutes=duration)
        # Withdraw unbooked slots that no active pattern produces any more (e.g. after an edit).
        # Slots holding patients are always kept. Blackouts are handled by the blackout endpoint.
        for sid, item in existing.items():
            if sid in desired or item["status"] not in (SLOT_AVAILABLE, "REMOVED"):
                continue
            if _int(item.get("booked_count")) == 0 and delete_if_unbooked(sid, (SLOT_AVAILABLE, "REMOVED")):
                removed += 1

    log_event("materialize_doctor_completed", logging.WARNING if skipped else logging.INFO, doctor_id=doctor_id,
              start_date=start_day.isoformat(), days=days, patterns=len(patterns), blackout_days=len(blackouts),
              created=created, restored=restored, resized=resized, removed=removed, dst_wall_times_skipped=skipped,
              past_times_skipped=past_skipped)
    return {"doctor_id": doctor_id, "start_date": start_day.isoformat(), "days": days,
            "created": created, "restored": restored, "resized": resized, "removed": removed,
            "dst_wall_times_skipped": skipped, "past_times_skipped": past_skipped, "idempotent": True}


def doctors_with_timezones(cursor):
    """Every doctor and the time zone of their first active pattern (UTC when they have none)."""
    cursor.execute("""SELECT d.user_id AS doctor_id, COALESCE((SELECT a.timezone_name
        FROM availability_patterns a WHERE a.doctor_id=d.user_id AND a.is_active=1
        ORDER BY a.availability_pattern_id LIMIT 1), 'UTC') AS timezone_name FROM doctors d""")
    return cursor.fetchall()


# =====================================================================================
# 7. Appointments (RDS table appointments)
# =====================================================================================
# The functions take a cursor and never commit: the caller owns the transaction.

CONFIRMED = "CONFIRMED"
RESCHEDULING = "RESCHEDULING"
COMPLETED = "COMPLETED"
NO_SHOW = "NO_SHOW"
CANCELLED_BY_PATIENT = "CANCELLED_BY_PATIENT"
CANCELLED_BY_DOCTOR = "CANCELLED_BY_DOCTOR"
STATUSES = (CONFIRMED, RESCHEDULING, COMPLETED, NO_SHOW, CANCELLED_BY_PATIENT, CANCELLED_BY_DOCTOR)
ACTIVE_STATUSES = (CONFIRMED, RESCHEDULING)
CANCELLED_STATUSES = (CANCELLED_BY_PATIENT, CANCELLED_BY_DOCTOR)
CANCELLED_FILTER = "CANCELLED"  # a list filter: both kinds of cancellation together
STATUS_FILTERS = STATUSES + (CANCELLED_FILTER,)

APPOINTMENT_SELECT = """SELECT a.appointment_id, a.doctor_id, a.patient_id, a.slot_id, a.consultation_type_id,
    a.status, a.outcome, a.scheduled_start_utc, a.scheduled_end_utc, a.created_at, a.updated_at,
    c.consultation_name, d.first_name AS doctor_first_name, d.last_name AS doctor_last_name,
    r.tier AS refund_tier, r.refund_percent, r.refund_amount, r.deduction_amount, r.fee_amount AS refund_fee,
    r.currency AS refund_currency, r.trigger_type AS refund_trigger
    FROM appointments a
    JOIN consultation_types c ON c.consultation_type_id = a.consultation_type_id
    JOIN doctors d ON d.user_id = a.doctor_id
    LEFT JOIN refund_ledger r ON r.appointment_id = a.appointment_id"""


def status_matches(item_status, wanted):
    """True when an appointment status passes a list filter (empty filter = everything)."""
    if not wanted:
        return True
    if wanted == CANCELLED_FILTER:
        return item_status in CANCELLED_STATUSES
    return item_status == wanted


def _marks(values):
    return ",".join(["%s"] * len(values))


def lock_patient(cursor, patient_id):
    """Lock an ACTIVE patient's row for the rest of the transaction. False when there is no such patient.

    A patient's own bookings, waitlist actions and offer acceptances queue up behind this lock, so
    their per-doctor limit and "one appointment per slot" checks cannot be raced by themselves.
    """
    cursor.execute("""SELECT p.user_id FROM patients p JOIN users u ON u.user_id = p.user_id
        WHERE p.user_id = %s AND u.role = 'PATIENT' AND u.account_status = 'ACTIVE' FOR UPDATE""", (patient_id,))
    return cursor.fetchone() is not None


def insert_appointment(cursor, patient_id, slot):
    """Create a CONFIRMED appointment for one seat of `slot` (a slot view). Returns the new id."""
    cursor.execute("""INSERT INTO appointments (doctor_id, patient_id, slot_id, consultation_type_id, status,
        scheduled_start_utc, scheduled_end_utc) VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                   (slot["doctor_id"], patient_id, slot["slot_id"], slot["consultation_type_id"], CONFIRMED,
                    to_utc_naive(slot["start_time_utc"]), to_utc_naive(slot["end_time_utc"])))
    return int(cursor.lastrowid)


def get_appointment(cursor, appointment_id, for_update=False):
    """One appointment (with consultation and doctor names), or None."""
    if not str(appointment_id or "").isdigit():
        return None
    cursor.execute(APPOINTMENT_SELECT + " WHERE a.appointment_id = %s" + (" FOR UPDATE" if for_update else ""),
                   (int(appointment_id),))
    return cursor.fetchone()


def appointments_for_patient(cursor, patient_id, newest_first=False):
    cursor.execute(APPOINTMENT_SELECT + " WHERE a.patient_id = %s ORDER BY a.scheduled_start_utc "
                   + ("DESC" if newest_first else "ASC") + ", a.appointment_id", (patient_id,))
    return cursor.fetchall()


def appointments_for_doctor(cursor, doctor_id, first, last):
    """A doctor's appointments that start in [first, last) (naive UTC datetimes or ISO text)."""
    cursor.execute(APPOINTMENT_SELECT + """ WHERE a.doctor_id = %s AND a.scheduled_start_utc >= %s
        AND a.scheduled_start_utc < %s ORDER BY a.scheduled_start_utc, a.appointment_id""",
                   (doctor_id, to_utc_naive(first), to_utc_naive(last)))
    return cursor.fetchall()


def appointments_for_slot(cursor, slot_id, statuses=None):
    sql, args = APPOINTMENT_SELECT + " WHERE a.slot_id = %s", [slot_id]
    if statuses:
        sql += f" AND a.status IN ({_marks(statuses)})"
        args += list(statuses)
    cursor.execute(sql + " ORDER BY a.appointment_id", args)
    return cursor.fetchall()


def appointments_by_status(cursor, status, first, last):
    """Appointments in one status starting in [first, last] (the scheduled jobs)."""
    cursor.execute(APPOINTMENT_SELECT + """ WHERE a.status = %s AND a.scheduled_start_utc BETWEEN %s AND %s
        ORDER BY a.scheduled_start_utc, a.appointment_id""", (status, to_utc_naive(first), to_utc_naive(last)))
    return cursor.fetchall()


def active_in_slot(cursor, patient_id, slot_id):
    """The patient's active (CONFIRMED / RESCHEDULING) appointment in one slot, or None."""
    cursor.execute(f"""SELECT appointment_id, status FROM appointments WHERE patient_id = %s AND slot_id = %s
        AND status IN ({_marks(ACTIVE_STATUSES)}) LIMIT 1""", (patient_id, slot_id, *ACTIVE_STATUSES))
    return cursor.fetchone()


def count_upcoming_with_doctor(cursor, patient_id, doctor_id, now=None):
    """How many active appointments in the future this patient has with one doctor."""
    cursor.execute(f"""SELECT COUNT(*) AS n FROM appointments WHERE patient_id = %s AND doctor_id = %s
        AND status IN ({_marks(ACTIVE_STATUSES)}) AND scheduled_start_utc > %s""",
                   (patient_id, doctor_id, *ACTIVE_STATUSES, to_utc_naive(now or utcnow())))
    return int((cursor.fetchone() or {}).get("n") or 0)


def has_upcoming_or_history(cursor, patient_id, now=None):
    """(has_upcoming_active, has_any_history) for account deletion."""
    cursor.execute(f"""SELECT COUNT(*) AS total,
        SUM(CASE WHEN status IN ({_marks(ACTIVE_STATUSES)}) AND scheduled_end_utc > %s THEN 1 ELSE 0 END) AS upcoming
        FROM appointments WHERE patient_id = %s""", (*ACTIVE_STATUSES, to_utc_naive(now or utcnow()), patient_id))
    row = cursor.fetchone() or {}
    return bool(int(row.get("upcoming") or 0)), bool(int(row.get("total") or 0))


def set_appointment_status(cursor, appointment_id, expected, new_status, outcome="keep"):
    """Move an appointment from one of the `expected` statuses to `new_status`. True when it changed.

    `outcome` is written in the same statement ("keep" leaves it as it is).
    """
    expected = (expected,) if isinstance(expected, str) else tuple(expected)
    sets, args = ["status = %s"], [new_status]
    if outcome != "keep":
        sets.append("outcome = %s")
        args.append(outcome)
    cursor.execute(f"UPDATE appointments SET {', '.join(sets)} WHERE appointment_id = %s "
                   f"AND status IN ({_marks(expected)})", (*args, int(appointment_id), *expected))
    return cursor.rowcount == 1


def move_appointment(cursor, appointment_id, from_slot, to_slot, start_utc, end_utc, expected_status):
    """Point an appointment at another slot (reschedule). True when it changed."""
    cursor.execute("""UPDATE appointments SET slot_id = %s, scheduled_start_utc = %s, scheduled_end_utc = %s
        WHERE appointment_id = %s AND slot_id = %s AND status = %s""",
                   (to_slot, to_utc_naive(start_utc), to_utc_naive(end_utc), int(appointment_id), from_slot,
                    expected_status))
    return cursor.rowcount == 1


def lock_for_reschedule(cursor, appointment_id, slot_id, stale_before):
    """CONFIRMED -> RESCHEDULING (or take over a RESCHEDULING lock older than `stale_before`)."""
    # updated_at is set explicitly: taking over a stale lock leaves the status unchanged, and the row
    # must still count as changed (and carry the new lock time).
    cursor.execute("""UPDATE appointments SET status = %s, updated_at = %s WHERE appointment_id = %s AND slot_id = %s
        AND (status = %s OR (status = %s AND updated_at < %s))""",
                   (RESCHEDULING, to_utc_naive(utcnow()), int(appointment_id), slot_id, CONFIRMED, RESCHEDULING,
                    to_utc_naive(stale_before)))
    return cursor.rowcount == 1


def patient_names(cursor, patient_ids):
    """{patient_id: row with first_name, last_name, phone} (the appointment itself only stores ids)."""
    ids = sorted({int(i) for i in patient_ids})
    if not ids:
        return {}
    cursor.execute(f"SELECT user_id, first_name, last_name, phone FROM patients WHERE user_id IN ({_marks(ids)})", ids)
    return {int(r["user_id"]): r for r in cursor.fetchall()}


def appointment_view(row, slot=None, reschedules=None):
    """One appointment row as the API returns it. `slot` adds the fee and time zone of its slot."""
    slot = slot or {}
    reschedules = reschedules or []
    status = row["status"]
    refund = None
    if row.get("refund_tier") is not None:
        refund = {"tier": row["refund_tier"], "trigger": row.get("refund_trigger"),
                  "percent": float(money(row["refund_percent"])), "amount": float(money(row["refund_amount"])),
                  "deduction": float(money(row["deduction_amount"])), "currency": row.get("refund_currency") or "INR"}
    fee = slot.get("fee")
    if fee is None and row.get("refund_fee") is not None:
        fee = float(money(row["refund_fee"]))
    return {
        "appointment_id": str(row["appointment_id"]),
        "status": status,
        "outcome": row.get("outcome"),
        "slot_id": row["slot_id"],
        "doctor_id": int(row["doctor_id"]),
        "patient_id": int(row["patient_id"]),
        "doctor_name": " ".join(x for x in (row.get("doctor_first_name"), row.get("doctor_last_name")) if x),
        "consultation_type_id": int(row["consultation_type_id"]),
        "consultation_name": row.get("consultation_name") or slot.get("consultation_name") or "",
        "start_time_utc": iso_utc(row["scheduled_start_utc"]),
        "end_time_utc": iso_utc(row["scheduled_end_utc"]),
        "timezone": slot.get("timezone"),
        "fee": fee,
        "refund": refund,
        "booked_at": iso_utc(row.get("created_at")),
        "updated_at": iso_utc(row.get("updated_at")),
        "cancelled_at": iso_utc(row.get("updated_at")) if status in CANCELLED_STATUSES else None,
        "reschedule_count": len(reschedules),
        "previous_slot_id": (reschedules[-1].get("from_slot_id") if reschedules else None),
    }


def event_detail(row, slot=None):
    """The common fields of an appointment event (EventBridge)."""
    view = appointment_view(row, slot)
    return {"appointment_id": view["appointment_id"], "patient_id": view["patient_id"],
            "doctor_id": view["doctor_id"], "doctor_name": view["doctor_name"] or None,
            "slot_id": view["slot_id"], "consultation_type_id": view["consultation_type_id"],
            "consultation_name": view["consultation_name"] or None, "start_time_utc": view["start_time_utc"],
            "end_time_utc": view["end_time_utc"], "fee": view["fee"], "timezone": view["timezone"]}


def publish_seat_freed(slot_after, appointment_id=None, reason=None):
    """Tell the waitlist worker a seat is free (never for a closed slot: nobody can take that seat)."""
    if slot_after is None or slot_after["status"] != SLOT_AVAILABLE:
        return False
    detail = {"slot_id": slot_after["slot_id"], "doctor_id": slot_after["doctor_id"],
              "consultation_type_id": slot_after["consultation_type_id"],
              "start_time_utc": slot_after["start_time_utc"], "capacity": slot_after["capacity"],
              "booked_count": slot_after["booked_count"], "free_seats": slot_after["free_seats"]}
    if appointment_id is not None:
        detail["appointment_id"] = str(appointment_id)
    if reason:
        detail["reason"] = reason
    return publish_event("SlotSeatFreed", detail)


# =====================================================================================
# 8. Waitlists and hold offers (DynamoDB tables waitlists and offers)
# =====================================================================================
# Waitlist entry status: WAITING -> OFFERED -> PROMOTED (accepted) | EXPIRED (not accepted in time)
#                        WAITING / OFFERED -> LEFT (the patient left) | CLOSED (slot cancelled or started)
# Offer status:          OFFERED -> ACCEPTED | EXPIRED | DECLINED | CANCELLED
#
# Exclusivity: an offer is only created after its seat was claimed with claim_seat (or it inherits
# the still-counted seat of an offer that just ended), and the entry moves WAITING -> OFFERED with a
# conditional write. So every live offer owns exactly one counted seat, and one freed seat is never
# offered to two patients at the same time.

WAITING, OFFERED, PROMOTED, EXPIRED, LEFT, CLOSED = "WAITING", "OFFERED", "PROMOTED", "EXPIRED", "LEFT", "CLOSED"
ACTIVE_ENTRY_STATUSES = (WAITING, OFFERED)
OFFER_LIVE, OFFER_ACCEPTED, OFFER_EXPIRED = "OFFERED", "ACCEPTED", "EXPIRED"
OFFER_DECLINED, OFFER_CANCELLED = "DECLINED", "CANCELLED"
OFFER_TTL_SECONDS = 30 * 24 * 3600  # resolved offers stay readable for 30 days


def _micro_iso(value=None):
    return (value or utcnow()).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _epoch(value):
    return int(parse_instant(value).timestamp())


def waitlist_entries(slot_id):
    """Every waitlist entry of one slot, first in line first (strongly consistent)."""
    items = query_all(table("waitlists"), KeyConditionExpression="slot_id = :s",
                      ExpressionAttributeValues={":s": slot_id}, ConsistentRead=True)
    return sorted(items, key=lambda i: i["queue_key"])


def waiting_line(slot_id):
    """Entries still WAITING for a slot, first in line first."""
    return [e for e in waitlist_entries(slot_id) if e.get("status") == WAITING]


def position_in_line(slot_id, waitlist_id):
    line = [str(e["waitlist_id"]) for e in waiting_line(slot_id)]
    return line.index(str(waitlist_id)) + 1 if str(waitlist_id) in line else None


def active_entry(slot_id, patient_id):
    for entry in waitlist_entries(slot_id):
        if str(entry.get("patient_id")) == str(patient_id) and entry.get("status") in ACTIVE_ENTRY_STATUSES:
            return entry
    return None


def entries_for_patient(patient_id):
    return query_all(table("waitlists"), IndexName="PatientWaitlistIndex",
                     KeyConditionExpression="patient_id = :p", ExpressionAttributeValues={":p": str(patient_id)})


def count_active_for_patient(patient_id):
    return sum(1 for e in entries_for_patient(patient_id) if e.get("status") in ACTIVE_ENTRY_STATUSES)


def add_entry(slot_id, patient_id, now=None):
    """Put a patient at the end of the line. Returns the new entry."""
    created = _micro_iso(now)
    waitlist_id = new_numeric_id()
    item = {"slot_id": slot_id, "queue_key": f"{created}#{waitlist_id}", "waitlist_id": waitlist_id,
            "patient_id": str(patient_id), "queue_slot": f"{slot_id}#{WAITING}", "status": WAITING,
            "created_at": created, "updated_at": created}
    table("waitlists").put_item(Item=item, ConditionExpression="attribute_not_exists(queue_key)")
    return item


def set_entry_status(entry, new_status, expected_status, fields=None):
    """Move one entry between statuses with a conditional write. False when it was no longer `expected_status`.

    queue_slot is kept only while the entry is WAITING (it is the key of the sparse WaitingQueueIndex).
    """
    names, values = {"#st": "status"}, {":new": new_status, ":expected": expected_status, ":now": now_iso()}
    sets = ["#st = :new", "updated_at = :now"]
    for index, (name, value) in enumerate((fields or {}).items()):
        names[f"#f{index}"], values[f":f{index}"] = name, value
        sets.append(f"#f{index} = :f{index}")
    if new_status == WAITING:
        values[":queue"] = f"{entry['slot_id']}#{WAITING}"
        sets.append("queue_slot = :queue")
        expression = "SET " + ", ".join(sets)
    else:
        expression = "SET " + ", ".join(sets) + " REMOVE queue_slot"
    return conditional_write(lambda: table("waitlists").update_item(
        Key={"slot_id": entry["slot_id"], "queue_key": entry["queue_key"]}, UpdateExpression=expression,
        ConditionExpression="#st = :expected", ExpressionAttributeNames=names, ExpressionAttributeValues=values),
        "waitlist_entry_transition", slot_id=entry["slot_id"], waitlist_id=entry.get("waitlist_id"),
        new_status=new_status)


def find_entry(slot_id, waitlist_id):
    for entry in waitlist_entries(slot_id):
        if str(entry.get("waitlist_id")) == str(waitlist_id):
            return entry
    return None


def active_entries_everywhere():
    """Every WAITING / OFFERED entry (the sweeper; the table only holds live and recent lines)."""
    return scan_all(table("waitlists"), FilterExpression="#st = :w OR #st = :o",
                    ExpressionAttributeNames={"#st": "status"}, ExpressionAttributeValues={":w": WAITING, ":o": OFFERED})


def get_offer(slot_id, offer_id):
    return table("offers").get_item(Key={"slot_id": slot_id, "offer_id": str(offer_id)}, ConsistentRead=True).get("Item")


def offers_for_patient(patient_id):
    return query_all(table("offers"), IndexName="PatientOffersIndex", KeyConditionExpression="patient_id = :p",
                     ExpressionAttributeValues={":p": str(patient_id)})


def offer_for_patient(patient_id, offer_id):
    """A patient's own offer by id (strongly consistent re-read), or None."""
    for offer in offers_for_patient(patient_id):
        if str(offer.get("offer_id")) == str(offer_id):
            return get_offer(offer["slot_id"], offer_id)
    return None


def live_offers(slot_id):
    items = query_all(table("offers"), KeyConditionExpression="slot_id = :s",
                      ExpressionAttributeValues={":s": slot_id}, ConsistentRead=True)
    return [o for o in items if o.get("status") == OFFER_LIVE]


def due_offers(now=None):
    """Live offers whose hold time is over, oldest first (the expiry sweeper)."""
    now_epoch = int((now or utcnow()).timestamp())
    items = scan_all(table("offers"), FilterExpression="#st = :live AND expires_at <= :now",
                     ExpressionAttributeNames={"#st": "status"},
                     ExpressionAttributeValues={":live": OFFER_LIVE, ":now": now_epoch})
    return sorted(items, key=lambda o: (int(o["expires_at"]), str(o["offer_id"])))


def resolve_offer(slot_id, offer_id, new_status, now=None):
    """End a live offer (ACCEPTED / EXPIRED / DECLINED / CANCELLED). False when it was not live any more."""
    responded = iso_utc(now or utcnow())
    return conditional_write(lambda: table("offers").update_item(
        Key={"slot_id": slot_id, "offer_id": str(offer_id)},
        UpdateExpression="SET #st = :new, responded_at = :at, expires_at = :ttl",
        ConditionExpression="#st = :live", ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={":new": new_status, ":at": responded, ":live": OFFER_LIVE,
                                   ":ttl": int(time.time()) + OFFER_TTL_SECONDS}),
        "offer_resolve", slot_id=slot_id, offer_id=str(offer_id), new_status=new_status)


def _offer_to(entry, slot, now, hold_minutes):
    """Move one WAITING entry to OFFERED and create its offer. The caller already owns a counted seat.

    Returns the offer, or None when the entry was taken by somebody else meanwhile.
    """
    start = parse_instant(slot["start_time_utc"])
    expires = min(now + timedelta(minutes=hold_minutes), start)
    offer_id = new_numeric_id()
    offered_at = iso_utc(now)
    if not set_entry_status(entry, OFFERED, WAITING, {"offer_id": offer_id, "offered_at": offered_at}):
        return None
    offer = {"slot_id": slot["slot_id"], "offer_id": offer_id, "waitlist_id": str(entry["waitlist_id"]),
             "patient_id": str(entry["patient_id"]), "status": OFFER_LIVE, "created_at": offered_at,
             "expires_at": int(expires.timestamp()), "responded_at": None}
    table("offers").put_item(Item={k: v for k, v in offer.items() if v is not None})
    return {**offer, "doctor_id": slot["doctor_id"], "consultation_type_id": slot["consultation_type_id"],
            "start_time_utc": slot["start_time_utc"], "expires_at_utc": iso_utc(expires)}


def _slot_still_open(slot, now):
    return slot is not None and slot["status"] == SLOT_AVAILABLE and parse_instant(slot["start_time_utc"]) > now


def issue_offers(slot_id, now, hold_minutes):
    """Offer every free seat of a slot to the patients WAITING for it, first in line first.

    Each offer first claims its seat (claim_seat), so offers can never exceed the free seats.
    Returns the offers issued. A closed or started slot ends its waitlist instead.
    """
    slot = get_slot(slot_id)
    if not _slot_still_open(slot, now):
        close_waitlist(slot_id, now)
        return []
    issued = []
    for entry in waiting_line(slot_id):
        if not claim_seat(slot_id):
            break  # no free seat left
        offer = _offer_to(entry, slot, now, hold_minutes)
        if offer is None:
            release_seat(slot_id)  # somebody else handled this entry: give the seat back
            continue
        issued.append(offer)
    return issued


def pass_seat_on(slot_id, now, hold_minutes):
    """The offer that owned a counted seat ended: give that seat to the next patient, or back to booking.

    Returns the offers issued (zero or one). The seat stays counted while it moves to the next
    patient, so it is never bookable in between.
    """
    slot = get_slot(slot_id)
    if not _slot_still_open(slot, now):
        close_waitlist(slot_id, now)
        return []
    for entry in waiting_line(slot_id):
        offer = _offer_to(entry, slot, now, hold_minutes)
        if offer is not None:
            return [offer]
    release_seat(slot_id)
    return []


def close_waitlist(slot_id, now):
    """The slot was cancelled or has started: cancel its live offers and close its line.

    Returns the entries closed by THIS call (each with its status before closing, so the caller
    can tell a patient who only waited from one whose held seat was taken away). A second call
    closes nothing and returns [], so notifications built from the result are sent only once.
    """
    for offer in live_offers(slot_id):
        resolve_offer(slot_id, offer["offer_id"], OFFER_CANCELLED, now)
    closed = []
    for entry in waitlist_entries(slot_id):
        if entry.get("status") in ACTIVE_ENTRY_STATUSES and set_entry_status(entry, CLOSED, entry["status"]):
            closed.append(entry)
    return closed


# Why a waitlist was ended by the doctor (carried by the WaitlistClosed event and the e-mail).
CLOSE_REASON_BLACKOUT, CLOSE_REASON_SLOT_CANCELLED = "DOCTOR_BLACKOUT", "SLOT_CANCELLED"


def publish_waitlist_closed(entries, slot, reason, doctor_name=None):
    """One WaitlistClosed event per removed patient, so each is told they are no longer in line."""
    if not entries:
        return 0
    context = {k: v for k, v in {
        "slot_id": (slot or {}).get("slot_id") or entries[0]["slot_id"], "doctor_id": (slot or {}).get("doctor_id"),
        "doctor_name": doctor_name, "consultation_name": (slot or {}).get("consultation_name"),
        "fee": (slot or {}).get("fee"), "timezone": (slot or {}).get("timezone"),
        "start_time_utc": (slot or {}).get("start_time_utc"), "end_time_utc": (slot or {}).get("end_time_utc"),
    }.items() if v is not None}
    for entry in entries:
        publish_event("WaitlistClosed", {**context, "entry_id": int(entry["waitlist_id"]),
                                         "patient_id": int(entry["patient_id"]), "reason": reason,
                                         "had_offer": entry.get("status") == OFFERED})
    emit_metric("WaitlistEntriesClosed", len(entries), Reason=reason)
    return len(entries)


def slots_on_day(doctor_id, day):
    """Every slot of a doctor on one local date (any status), as slot views."""
    return [slot_view(item) for item in _doctor_slot_items(doctor_id, day, day)]


def patients_waiting(slot_id):
    """True when patients are WAITING for the slot: a free seat goes to them first, not to a direct booking."""
    return any(e.get("status") == WAITING for e in waitlist_entries(slot_id))


# =====================================================================================
# 9. Idempotency records (DynamoDB table idempotency)
# =====================================================================================

IDEMPOTENCY_TTL_SECONDS = 24 * 3600
IN_PROGRESS_STALE_SECONDS = 120
IDEM_IN_PROGRESS, IDEM_COMPLETED, IDEM_RESCHEDULED = "IN_PROGRESS", "COMPLETED", "RESCHEDULED"


def key_hash(text):
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()


def _idem_key(user_id, key_digest):
    return {"user_id": str(user_id), "idempotency_key_hash": key_digest}


def idempotency_begin(user_id, key_digest, request_hash, slot_id=None):
    """Claim a request key. Returns None for a first request, or the stored COMPLETED item to replay."""
    tbl = table("idempotency")
    for _ in range(3):
        now = utcnow()
        item = {**_idem_key(user_id, key_digest), "request_hash": request_hash, "status": IDEM_IN_PROGRESS,
                "created_at": iso_utc(now), "updated_at": iso_utc(now),
                "expires_at": int(now.timestamp()) + IDEMPOTENCY_TTL_SECONDS}
        if slot_id:
            item["slot_id"] = slot_id
        try:
            tbl.put_item(Item=item, ConditionExpression="attribute_not_exists(idempotency_key_hash)")
            return None
        except Exception as exc:
            if error_code(exc) != CONDITIONAL_FAILED:
                log_event("idempotency_claim_failed", logging.ERROR, error_type=type(exc).__name__,
                          error_code=error_code(exc))
                raise
            log_event("idempotency_key_exists")
        existing = tbl.get_item(Key=_idem_key(user_id, key_digest), ConsistentRead=True).get("Item")
        if not existing:
            continue  # deleted between our two calls: try to claim again
        if existing.get("request_hash") != request_hash:
            raise ApiError(422, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was already used with a different request.")
        if existing.get("status") == IDEM_COMPLETED:
            return existing
        age = (now - parse_instant(existing.get("updated_at") or iso_utc(now))).total_seconds()
        if age > IN_PROGRESS_STALE_SECONDS and conditional_write(lambda: tbl.update_item(
                Key=_idem_key(user_id, key_digest), UpdateExpression="SET updated_at = :now",
                ConditionExpression="#st = :ip AND updated_at = :old", ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":now": iso_utc(now), ":ip": IDEM_IN_PROGRESS,
                                           ":old": existing["updated_at"]}), "idempotency_takeover"):
            log_event("idempotency_key_taken_over", logging.WARNING)
            return None  # the first request died without finishing: take the key over
        raise ApiError(409, "REQUEST_IN_PROGRESS",
                       "A request with this Idempotency-Key is still being processed. Retry shortly.")
    raise ApiError(409, "REQUEST_IN_PROGRESS", "Could not claim the Idempotency-Key. Retry shortly.")


def idempotency_complete(user_id, key_digest, status_code, body, appointment_id=None):
    names, values = {"#st": "status"}, {":done": IDEM_COMPLETED, ":now": now_iso(),
                                        ":snap": {"status_code": int(status_code), "body": json.dumps(body, default=str)}}
    expression = "SET #st = :done, response_snapshot = :snap, updated_at = :now"
    if appointment_id is not None:
        values[":appt"] = int(appointment_id)
        expression += ", appointment_id = :appt"
    table("idempotency").update_item(Key=_idem_key(user_id, key_digest), UpdateExpression=expression,
                                     ExpressionAttributeNames=names, ExpressionAttributeValues=values)


def idempotency_abort(user_id, key_digest):
    """The request did not produce a result: free the key so the client can try again."""
    try:
        table("idempotency").delete_item(Key=_idem_key(user_id, key_digest))
    except Exception as exc:
        log_event("idempotency_release_failed", logging.ERROR, error_type=type(exc).__name__, error=str(exc)[:200])


def record_reschedule(user_id, execution, appointment_id, from_slot_id, to_slot_id):
    """Remember one completed reschedule (no TTL: it counts towards the reschedule limit). Idempotent."""
    now = now_iso()
    item = {**_idem_key(user_id, key_hash(f"reschedule:{execution}")), "request_hash": key_hash(
        f"{appointment_id}:{from_slot_id}:{to_slot_id}"), "status": IDEM_RESCHEDULED, "slot_id": to_slot_id,
        "appointment_id": int(appointment_id), "created_at": now, "updated_at": now,
        "response_snapshot": {"from_slot_id": from_slot_id, "to_slot_id": to_slot_id}}
    return conditional_write(lambda: table("idempotency").put_item(
        Item=item, ConditionExpression="attribute_not_exists(idempotency_key_hash)"),
        "reschedule_record", appointment_id=str(appointment_id))


def reschedules_by_appointment(user_id):
    """{appointment_id (text): [snapshot, ...] oldest first} of a patient's completed reschedules."""
    items = query_all(table("idempotency"), KeyConditionExpression="user_id = :u",
                      FilterExpression="#st = :r", ExpressionAttributeNames={"#st": "status"},
                      ExpressionAttributeValues={":u": str(user_id), ":r": IDEM_RESCHEDULED})
    grouped = {}
    for item in sorted(items, key=lambda i: i.get("created_at") or ""):
        grouped.setdefault(str(item["appointment_id"]), []).append(dict(item.get("response_snapshot") or {}))
    return grouped


# =====================================================================================
# 10. Reschedule rules (PATCH /appointments/{id} and the Step Functions saga)
# =====================================================================================
# * At most 2 reschedules per appointment (SSM /medislot/<env>/reschedule/max-reschedules).
# * No reschedule within 6 hours of the start (SSM .../reschedule/cutoff-hours).
# * The target is a slot of the same doctor and consultation type (no fee change).
# * While a saga runs the appointment is RESCHEDULING: a second reschedule or a cancellation is
#   refused until it ends. A RESCHEDULING lock older than 5 minutes is considered abandoned.

DEFAULT_MAX_RESCHEDULES = 2
DEFAULT_CUTOFF_HOURS = 6
LOCK_STALE_SECONDS = 300


def max_reschedules():
    return int_setting("RESCHEDULE_MAX_PARAMETER", DEFAULT_MAX_RESCHEDULES)


def cutoff_hours():
    return int_setting("RESCHEDULE_CUTOFF_HOURS_PARAMETER", DEFAULT_CUTOFF_HOURS)


def reschedule_problem(appointment, target, now, used, own_lock=False):
    """Why this reschedule is not allowed, as (status, code, message), or None when it is allowed.

    `appointment` is an appointment_view, `target` a slot view (or None), `used` the number of
    completed reschedules. `own_lock` is True inside the saga, after it set RESCHEDULING itself.
    """
    status = appointment.get("status")
    if status == RESCHEDULING and not own_lock:
        updated = appointment.get("updated_at")
        if updated and (now - parse_instant(updated)).total_seconds() < LOCK_STALE_SECONDS:
            return 409, "RESCHEDULE_IN_PROGRESS", "A reschedule of this appointment is already in progress."
    elif status != CONFIRMED and not (own_lock and status == RESCHEDULING):
        return 409, "NOT_RESCHEDULABLE", f"This appointment is {status} and cannot be rescheduled."
    limit = max_reschedules()
    if used >= limit:
        return 409, "RESCHEDULE_LIMIT_REACHED", f"An appointment can be rescheduled at most {limit} times."
    hours = cutoff_hours()
    if parse_instant(appointment["start_time_utc"]) - now < timedelta(hours=hours):
        return 409, "RESCHEDULE_TOO_LATE", f"Appointments cannot be rescheduled within {hours} hours of the start."
    if not target:
        return 404, "SLOT_NOT_FOUND", "The target slot does not exist."
    if target["slot_id"] == appointment["slot_id"]:
        return 400, "SAME_SLOT", "The appointment is already in this slot."
    if int(target["doctor_id"]) != int(appointment["doctor_id"]) \
            or int(target["consultation_type_id"]) != int(appointment["consultation_type_id"]):
        return 400, "DIFFERENT_DOCTOR", "Pick a slot of the same doctor and consultation type."
    if target["status"] != SLOT_AVAILABLE:
        return 409, "SLOT_UNAVAILABLE", "The target slot is no longer available."
    if parse_instant(target["start_time_utc"]) <= now:
        return 400, "SLOT_IN_PAST", "The target slot has already started."
    if int(target["free_seats"]) <= 0:
        return 409, "SLOT_FULL", "The target slot is full."
    return None


# =====================================================================================
# 11. Refunds (RDS table refund_ledger)
# =====================================================================================
# Pure calculation plus the ledger writes. The policy comes from SSM Parameter Store as JSON;
# DEFAULT_POLICY mirrors the product rules:
#
#     more than 48 h before start       100 %
#     24 h up to and including 48 h      75 %
#     6 h up to 24 h                     50 %
#     less than 6 h                       0 %
#     cancelled by the doctor           100 % regardless of timing
#     patient marked NO_SHOW              0 % regardless of timing
#
# Boundary rule: a tier matches when the time left is at least its min_hours, or strictly more
# than min_hours when the tier has "inclusive": false. So exactly 48 h before the start is in the
# 75 % tier, exactly 24 h is in the 75 % tier, exactly 6 h is in the 50 % tier, and 5 h 59 m 59 s
# is in the 0 % tier. Refunds are only recorded in the ledger; no money moves. Appointments and the
# ledger are both RDS tables, so a status change and its ledger row are written in ONE transaction.

from dataclasses import dataclass  # noqa: E402

DEFAULT_POLICY = {
    "currency": "INR",
    "tiers": [
        {"name": "GT_48H", "min_hours": 48, "inclusive": False, "percent": 100},
        {"name": "24H_TO_48H", "min_hours": 24, "inclusive": True, "percent": 75},
        {"name": "6H_TO_24H", "min_hours": 6, "inclusive": True, "percent": 50},
        {"name": "LT_6H", "min_hours": 0, "inclusive": True, "percent": 0},
    ],
}
DOCTOR_CANCEL_TIER = "DOCTOR_CANCELLED"
NO_SHOW_TIER = "NO_SHOW"
PATIENT_CANCELLATION, DOCTOR_CANCELLATION, NO_SHOW_TRIGGER = "PATIENT_CANCELLATION", "DOCTOR_CANCELLATION", "NO_SHOW"


class PolicyError(ValueError):
    """The refund policy in configuration is not usable."""


@dataclass(frozen=True)
class RefundResult:
    tier: str
    percent: Decimal
    fee_amount: Decimal
    refund_amount: Decimal
    deduction_amount: Decimal
    hours_before_start: Decimal


def parse_policy(text):
    """Parse and validate the JSON policy. Raises PolicyError when it is unusable."""
    try:
        policy = json.loads(text) if isinstance(text, str) else dict(text)
    except (TypeError, ValueError) as exc:
        logger.warning(json.dumps({"event": "refund_policy_unreadable", "error": str(exc)[:200]}))
        raise PolicyError(f"refund policy is not valid JSON: {exc}") from exc
    tiers = policy.get("tiers")
    if not isinstance(tiers, list) or not tiers:
        raise PolicyError("refund policy needs at least one tier")
    cleaned, previous = [], None
    for tier in tiers:
        try:
            name = str(tier["name"]).strip()
            min_hours = Decimal(str(tier["min_hours"]))
            percent = Decimal(str(tier["percent"]))
        except (KeyError, ArithmeticError, TypeError) as exc:
            logger.warning(json.dumps({"event": "refund_policy_tier_invalid", "error_type": type(exc).__name__}))
            raise PolicyError(f"invalid refund tier {tier!r}") from exc
        if not name or min_hours < 0 or not Decimal(0) <= percent <= Decimal(100):
            raise PolicyError(f"invalid refund tier {tier!r}")
        if previous is not None and min_hours >= previous:
            raise PolicyError("refund tiers must be listed from the longest to the shortest notice")
        previous = min_hours
        cleaned.append({"name": name, "min_hours": min_hours, "percent": percent,
                        "inclusive": bool(tier.get("inclusive", True))})
    if cleaned[-1]["min_hours"] != 0 or not cleaned[-1]["inclusive"]:
        raise PolicyError("the last refund tier must start at 0 hours (inclusive) so every cancellation matches")
    return {"currency": str(policy.get("currency", "INR")), "tiers": cleaned}


def refund_policy():
    """The refund policy from SSM (REFUND_POLICY_PARAMETER); the default when it is missing or broken."""
    raw = get_config_value(os.environ.get("REFUND_POLICY_PARAMETER"), None)
    if raw is None:
        return parse_policy(DEFAULT_POLICY)
    try:
        return parse_policy(raw)
    except PolicyError as exc:
        # A broken policy in Parameter Store must not make cancellations fail or pay out wrongly.
        logger.error(json.dumps({"event": "refund_policy_invalid_using_default", "error": str(exc)[:200]}))
        return parse_policy(DEFAULT_POLICY)


def calculate_refund(fee_amount, appointment_start, cancelled_at, policy):
    """Refund for a patient cancellation. Datetimes must both be UTC (naive or aware alike).

    The tier is chosen on the exact time left (to the microsecond); the amount is
    fee * percent / 100, rounded half-up to two decimals, and the deduction is the rest.
    """
    if getattr(appointment_start, "tzinfo", None) is not None:
        appointment_start = appointment_start.replace(tzinfo=None)
    if getattr(cancelled_at, "tzinfo", None) is not None:
        cancelled_at = cancelled_at.replace(tzinfo=None)
    fee = money(fee_amount)
    time_left = appointment_start - cancelled_at
    hours = Decimal(str(round(time_left.total_seconds() / 3600, 2)))
    for tier in policy["tiers"]:
        limit = timedelta(hours=float(tier["min_hours"]))
        matched = time_left >= limit if tier["inclusive"] else time_left > limit
        if matched:
            refund = money(fee * tier["percent"] / Decimal(100))
            return RefundResult(tier["name"], tier["percent"], fee, refund, fee - refund, hours)
    # Only reachable when the appointment already started (negative time left).
    last = policy["tiers"][-1]
    refund = money(fee * last["percent"] / Decimal(100))
    return RefundResult(last["name"], last["percent"], fee, refund, fee - refund, hours)


def full_refund(fee_amount, tier=DOCTOR_CANCEL_TIER, hours_before_start=None):
    fee = money(fee_amount)
    return RefundResult(tier, Decimal(100), fee, fee, Decimal("0.00"),
                        Decimal(str(hours_before_start)) if hours_before_start is not None else Decimal("0.00"))


def no_show_refund(fee_amount):
    fee = money(fee_amount)
    return RefundResult(NO_SHOW_TIER, Decimal(0), fee, Decimal("0.00"), fee, Decimal("0.00"))


def appointment_fee(cursor, row):
    """The fee of an appointment: its slot's fee (slot-state), else the doctor's current fee."""
    slot = get_slot(row["slot_id"])
    if slot is not None:
        return money(slot["fee"])
    cursor.execute("SELECT fee FROM doctor_consultation_types WHERE doctor_id = %s AND consultation_type_id = %s",
                   (row["doctor_id"], row["consultation_type_id"]))
    found = cursor.fetchone() or {}
    return money(found.get("fee") or 0)


LEDGER_INSERT = """INSERT INTO refund_ledger
    (appointment_id, patient_id, doctor_id, slot_id, scheduled_start_utc, trigger_type, tier, refund_percent,
     fee_amount, refund_amount, deduction_amount, hours_before_start, currency)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE refund_id = refund_id"""


def record_refund(cursor, row, trigger_type, result, currency="INR"):
    """Write the ledger row for one appointment (an RDS appointments row). Replaying it is harmless.

    The ledger has one row per appointment (unique key), so cancelling twice never refunds twice.
    """
    cursor.execute(LEDGER_INSERT, (
        int(row["appointment_id"]), int(row["patient_id"]), int(row["doctor_id"]), row["slot_id"],
        to_utc_naive(row["scheduled_start_utc"]) if isinstance(row["scheduled_start_utc"], str)
        else row["scheduled_start_utc"], trigger_type, result.tier, result.percent, result.fee_amount,
        result.refund_amount, result.deduction_amount, result.hours_before_start, currency))


def delete_ledger_row(cursor, appointment_id, trigger_type):
    """Remove a ledger row of one trigger type (a corrected no-show). Other trigger types are never touched."""
    cursor.execute("DELETE FROM refund_ledger WHERE appointment_id = %s AND trigger_type = %s",
                   (int(appointment_id), trigger_type))
    return cursor.rowcount


def refund_summary(result, currency="INR"):
    """A refund result as the API and the events show it."""
    return {"tier": result.tier, "percent": float(result.percent), "amount": float(result.refund_amount),
            "deduction": float(result.deduction_amount), "currency": currency}
