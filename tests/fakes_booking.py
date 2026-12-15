"""In-memory stand-ins for DynamoDB and RDS MySQL used by the tests. Nothing touches AWS.

FakeTable is a thread-safe DynamoDB table (hash key + optional range key, global secondary
indexes) that really evaluates the condition, key-condition, filter and update expressions the
Lambdas send: attribute_exists / attribute_not_exists, = <> < <= > >=, BETWEEN, AND, OR,
parentheses, attribute-to-attribute comparisons (booked_count < capacity), SET with + / -,
if_not_exists, REMOVE and ADD. One lock makes every call atomic, which is the guarantee
DynamoDB gives for a single-item write. Index queries only return items that have the index's
key attributes (sparse indexes), ordered by the range key.

SqliteRds runs the Lambdas' real SQL on SQLite: the eleven RDS tables of database/schema.sql
(written in SQLite syntax below) loaded with the sample data INSERTs of schema.sql itself.
Statements are translated minimally (%s -> ?, FOR UPDATE removed, INSERT IGNORE and ON DUPLICATE KEY UPDATE x = x -> INSERT OR
IGNORE). A connection holds one global lock from its first statement until it commits, rolls
back or closes, so concurrent transactions are serialised (stricter than InnoDB row locks,
which is enough to check the business rules).
"""
import copy
import json
import re
import sqlite3
import threading
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pymysql
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]


def client_error(code):
    return ClientError({"Error": {"Code": code, "Message": code}}, "op")


# =============================================================================== DynamoDB
_TOKEN = re.compile(r"\s*(attribute_not_exists|attribute_exists|if_not_exists|BETWEEN|AND|OR|NOT|\(|\)|,|<=|>=|<>|=|<|>|\+|-|[#:]?[A-Za-z_][A-Za-z0-9_]*)")


def _tokens(text):
    out, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m:
            raise ValueError(f"cannot parse {text[pos:]!r}")
        out.append(m.group(1))
        pos = m.end()
        while pos < len(text) and text[pos].isspace():
            pos += 1
    return out


def _cmp(value):
    return float(value) if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool) else value


# DynamoDB reserved words (AWS docs, "Reserved words in DynamoDB"). A plain attribute name in an
# expression must not be one of them; real DynamoDB rejects it with a ValidationException.
RESERVED_WORDS = frozenset("""
    ABORT ABSOLUTE ACTION ADD AFTER AGENT AGGREGATE ALL ALLOCATE ALTER ANALYZE AND ANY ARCHIVE ARE ARRAY AS
    ASC ASCII ASENSITIVE ASSERTION ASYMMETRIC AT ATOMIC ATTACH ATTRIBUTE AUTH AUTHORIZATION AUTHORIZE AUTO
    AVG BACK BACKUP BASE BATCH BEFORE BEGIN BETWEEN BIGINT BINARY BIT BLOB BLOCK BOOLEAN BOTH BREADTH BUCKET
    BULK BY BYTE CALL CALLED CALLING CAPACITY CASCADE CASCADED CASE CAST CATALOG CHAR CHARACTER CHECK CLASS
    CLOB CLOSE CLUSTER CLUSTERED CLUSTERING CLUSTERS COALESCE COLLATE COLLATION COLLECTION COLUMN COLUMNS
    COMBINE COMMENT COMMIT COMPACT COMPILE COMPRESS CONDITION CONFLICT CONNECT CONNECTION CONSISTENCY
    CONSISTENT CONSTRAINT CONSTRAINTS CONSTRUCTOR CONSUMED CONTINUE CONVERT COPY CORRESPONDING COUNT COUNTER
    CREATE CROSS CUBE CURRENT CURSOR CYCLE DATA DATABASE DATE DATETIME DAY DEALLOCATE DEC DECIMAL DECLARE
    DEFAULT DEFERRABLE DEFERRED DEFINE DEFINED DEFINITION DELETE DELIMITED DEPTH DEREF DESC DESCRIBE
    DESCRIPTOR DETACH DETERMINISTIC DIAGNOSTICS DIRECTORIES DISABLE DISCONNECT DISTINCT DISTRIBUTE DO DOMAIN
    DOUBLE DROP DUMP DURATION DYNAMIC EACH ELEMENT ELSE ELSEIF EMPTY ENABLE END EQUAL EQUALS ERROR ESCAPE
    ESCAPED EVAL EVALUATE EXCEEDED EXCEPT EXCEPTION EXCEPTIONS EXCLUSIVE EXEC EXECUTE EXISTS EXIT EXPLAIN
    EXPLODE EXPORT EXPRESSION EXTENDED EXTERNAL EXTRACT FAIL FALSE FAMILY FETCH FIELDS FILE FILTER FILTERING
    FINAL FINISH FIRST FIXED FLATTERN FLOAT FOR FORCE FOREIGN FORMAT FORWARD FOUND FREE FROM FULL FUNCTION
    FUNCTIONS GENERAL GENERATE GET GLOB GLOBAL GO GOTO GRANT GREATER GROUP GROUPING HANDLER HASH HAVE HAVING
    HEAP HIDDEN HOLD HOUR IDENTIFIED IDENTITY IF IGNORE IMMEDIATE IMPORT IN INCLUDING INCLUSIVE INCREMENT
    INCREMENTAL INDEX INDEXED INDEXES INDICATOR INFINITE INITIALLY INLINE INNER INNTER INOUT INPUT
    INSENSITIVE INSERT INSTEAD INT INTEGER INTERSECT INTERVAL INTO INVALIDATE IS ISOLATION ITEM ITEMS ITERATE
    JOIN KEY KEYS LAG LANGUAGE LARGE LAST LATERAL LEAD LEADING LEAVE LEFT LENGTH LESS LEVEL LIKE LIMIT
    LIMITED LINES LIST LOAD LOCAL LOCALTIME LOCALTIMESTAMP LOCATION LOCATOR LOCK LOCKS LOG LOGED LONG LOOP
    LOWER MAP MATCH MATERIALIZED MAX MAXLEN MEMBER MERGE METHOD METRICS MIN MINUS MINUTE MISSING MOD MODE
    MODIFIES MODIFY MODULE MONTH MULTI MULTISET NAME NAMES NATIONAL NATURAL NCHAR NCLOB NEW NEXT NO NONE NOT
    NULL NULLIF NUMBER NUMERIC OBJECT OF OFFLINE OFFSET OLD ON ONLINE ONLY OPAQUE OPEN OPERATOR OPTION OR
    ORDER ORDINALITY OTHER OTHERS OUT OUTER OUTPUT OVER OVERLAPS OVERRIDE OWNER PAD PARALLEL PARAMETER
    PARAMETERS PARTIAL PARTITION PARTITIONED PARTITIONS PATH PERCENT PERCENTILE PERMISSION PERMISSIONS PIPE
    PIPELINED PLAN POOL POSITION PRECISION PREPARE PRESERVE PRIMARY PRIOR PRIVATE PRIVILEGES PROCEDURE
    PROCESSED PROJECT PROJECTION PROPERTY PROVISIONING PUBLIC PUT QUERY QUIT QUORUM RAISE RANDOM RANGE RANK
    RAW READ READS REAL REBUILD RECORD RECURSIVE REDUCE REF REFERENCE REFERENCES REFERENCING REGEXP REGION
    REINDEX RELATIVE RELEASE REMAINDER RENAME REPEAT REPLACE REQUEST RESET RESIGNAL RESOURCE RESPONSE RESTORE
    RESTRICT RESULT RETURN RETURNING RETURNS REVERSE REVOKE RIGHT ROLE ROLES ROLLBACK ROLLUP ROUTINE ROW ROWS
    RULE RULES SAMPLE SATISFIES SAVE SAVEPOINT SCAN SCHEMA SCOPE SCROLL SEARCH SECOND SECTION SEGMENT
    SEGMENTS SELECT SELF SEMI SENSITIVE SEPARATE SEQUENCE SERIALIZABLE SESSION SET SETS SHARD SHARE SHARED
    SHORT SHOW SIGNAL SIMILAR SIZE SKEWED SMALLINT SNAPSHOT SOME SOURCE SPACE SPACES SPARSE SPECIFIC
    SPECIFICTYPE SPLIT SQL SQLCODE SQLERROR SQLEXCEPTION SQLSTATE SQLWARNING START STATE STATIC STATUS
    STORAGE STORE STORED STREAM STRING STRUCT STYLE SUB SUBMULTISET SUBPARTITION SUBSTRING SUBTYPE SUM SUPER
    SYMMETRIC SYNONYM SYSTEM TABLE TABLESAMPLE TEMP TEMPORARY TERMINATED TEXT THAN THEN THROUGHPUT TIME
    TIMESTAMP TIMEZONE TINYINT TO TOKEN TOTAL TOUCH TRAILING TRANSACTION TRANSFORM TRANSLATE TRANSLATION
    TREAT TRIGGER TRIM TRUE TRUNCATE TTL TUPLE TYPE UNDER UNDO UNION UNIQUE UNIT UNKNOWN UNLOGGED UNNEST
    UNPROCESSED UNSIGNED UNTIL UPDATE UPPER URL USAGE USE USER USERS USING UUID VACUUM VALUE VALUED VALUES
    VARCHAR VARIABLE VARIANCE VARINT VARYING VIEW VIEWS VIRTUAL VOID WAIT WHEN WHENEVER WHERE WHILE WINDOW
    WITH WITHIN WITHOUT WORK WRAPPED WRITE YEAR ZONE
""".split())
SYNTAX_WORDS = {"AND", "OR", "NOT", "BETWEEN", "SET", "REMOVE", "ADD", "DELETE", "IN"}
FUNCTIONS = {"attribute_not_exists", "attribute_exists", "if_not_exists"}


def check_reserved(*expressions):
    """Raise ValidationException like DynamoDB when an expression uses a reserved word unescaped."""
    for text in filter(None, expressions):
        for token in re.findall(r"[#:]?[A-Za-z_][A-Za-z0-9_]*", text):
            if token[0] in "#:" or token in SYNTAX_WORDS or token in FUNCTIONS:
                continue
            if token.upper() in RESERVED_WORDS:
                raise AssertionError(f"reserved keyword used unescaped in a DynamoDB expression: {token!r} in {text!r}")


def check_types(*values):
    """boto3 refuses Python floats ("Float types are not supported. Use Decimal types instead.")."""
    for value in values:
        if isinstance(value, float):
            raise TypeError("Float types are not supported. Use Decimal types instead.")
        if isinstance(value, dict):
            check_types(*value.values())
        elif isinstance(value, (list, tuple, set)):
            check_types(*value)


class _Eval:
    def __init__(self, item, names, values):
        self.item, self.names, self.values = item, names or {}, values or {}
        self.used_values = set()

    def name(self, tok):
        return self.names.get(tok, tok)

    def operand(self, tok):
        if tok.startswith(":"):
            self.used_values.add(tok)
            return self.values[tok]
        return self.item.get(self.name(tok))

    def condition(self, text):
        self.t, self.i = _tokens(text), 0
        result = self._or()
        assert self.i == len(self.t), f"trailing tokens in {text!r}"
        return result

    def _peek(self):
        return self.t[self.i] if self.i < len(self.t) else None

    def _next(self):
        tok = self.t[self.i]
        self.i += 1
        return tok

    def _or(self):
        value = self._and()
        while self._peek() == "OR":
            self._next()
            other = self._and()
            value = value or other
        return value

    def _and(self):
        value = self._term()
        while self._peek() == "AND":
            self._next()
            other = self._term()
            value = value and other
        return value

    def _term(self):
        tok = self._next()
        if tok == "NOT":
            return not self._term()
        if tok == "(":
            value = self._or()
            assert self._next() == ")"
            return value
        if tok in ("attribute_not_exists", "attribute_exists"):
            assert self._next() == "("
            attr = self.name(self._next())
            assert self._next() == ")"
            return (attr in self.item) == (tok == "attribute_exists")
        left = self.operand(tok)
        op = self._next()
        if op == "BETWEEN":
            low = self.operand(self._next())
            assert self._next() == "AND"
            high = self.operand(self._next())
            return left is not None and _cmp(low) <= _cmp(left) <= _cmp(high)
        right = self.operand(self._next())
        if op == "=":
            return _cmp(left) == _cmp(right)
        if op == "<>":
            return _cmp(left) != _cmp(right)
        if left is None or right is None:
            return False
        left, right = _cmp(left), _cmp(right)
        return {"<": left < right, ">": left > right, "<=": left <= right, ">=": left >= right}[op]

    def apply_update(self, text):
        add = re.match(r"^\s*ADD\s+(\S+)\s+(:\w+)\s*$", text)
        if add:
            attr = self.name(add.group(1))
            self.item[attr] = self.item.get(attr, 0) + self.operand(add.group(2))
            return
        removed = []
        removal = re.search(r"\sREMOVE\s+(.*)$", text, flags=re.I)
        if removal:
            text = text[:removal.start()]
            removed = [self.name(token.strip()) for token in removal.group(1).split(",")]
        body = re.sub(r"^\s*SET\s+", "", text, flags=re.I)
        parts, depth, cur = [], 0, ""
        for ch in body:
            depth += (ch == "(") - (ch == ")")
            if ch == "," and depth == 0:
                parts.append(cur)
                cur = ""
            else:
                cur += ch
        parts.append(cur)
        updates = {}
        for part in parts:
            if not part.strip():
                continue
            target, expr = part.split("=", 1)
            self.t, self.i = _tokens(expr), 0
            value = self._value()
            if self._peek() in ("+", "-"):
                op = self._next()
                other = self._value()
                if value is None:
                    raise client_error("ValidationException")  # arithmetic on a missing attribute
                value = value + other if op == "+" else value - other
            updates[self.name(target.strip())] = value
        self.item.update(updates)
        for attr in removed:
            self.item.pop(attr, None)

    def _value(self):
        tok = self._next()
        if tok == "if_not_exists":
            assert self._next() == "("
            attr = self.name(self._next())
            assert self._next() == ","
            default = self.operand(self._next())
            assert self._next() == ")"
            return self.item.get(attr, default)
        return self.operand(tok)


class FakeTable:
    def __init__(self, hash_key, range_key=None, indexes=None, items=None):
        self.hash_key, self.range_key = hash_key, range_key
        self.indexes = indexes or {}          # name -> (hash attr, range attr or None)
        self.items, self.lock = {}, threading.Lock()
        self.fail_next = {}                   # operation -> how many of the next calls raise
        self.calls = {"update_item": 0, "conflicts": 0}
        for item in items or []:
            self.items[self._key(item)] = copy.deepcopy(item)

    def _key(self, item):
        return (item[self.hash_key], item.get(self.range_key) if self.range_key else None)

    def _maybe_fail(self, operation):
        if self.fail_next.get(operation):
            self.fail_next[operation] -= 1
            raise client_error("InternalServerError")

    def get_item(self, Key, ConsistentRead=False):
        with self.lock:
            self._maybe_fail("get_item")
            item = self.items.get(self._key(Key))
            return {"Item": copy.deepcopy(item)} if item is not None else {}

    def put_item(self, Item, ConditionExpression=None, ExpressionAttributeNames=None, ExpressionAttributeValues=None):
        check_reserved(ConditionExpression)
        check_types(Item, ExpressionAttributeValues)
        with self.lock:
            self._maybe_fail("put_item")
            existing = self.items.get(self._key(Item))
            if ConditionExpression and not _Eval(existing or {}, ExpressionAttributeNames,
                                                  ExpressionAttributeValues).condition(ConditionExpression):
                raise client_error("ConditionalCheckFailedException")
            self.items[self._key(Item)] = copy.deepcopy(Item)

    def update_item(self, Key, UpdateExpression, ConditionExpression=None, ExpressionAttributeNames=None,
                    ExpressionAttributeValues=None, ReturnValues=None):
        check_reserved(UpdateExpression, ConditionExpression)
        check_types(ExpressionAttributeValues)
        with self.lock:
            self._maybe_fail("update_item")
            self.calls["update_item"] += 1
            key = self._key(Key)
            item = copy.deepcopy(self.items.get(key)) or {}
            ev = _Eval(item, ExpressionAttributeNames, ExpressionAttributeValues)
            if ConditionExpression and not ev.condition(ConditionExpression):
                self.calls["conflicts"] += 1
                raise client_error("ConditionalCheckFailedException")
            ev.apply_update(UpdateExpression)
            unused = set(ExpressionAttributeValues or {}) - ev.used_values
            assert not unused, f"unused expression values {unused} (DynamoDB rejects them)"
            item.update(Key)
            self.items[key] = item
            return {"Attributes": copy.deepcopy(item)} if ReturnValues else {}

    def delete_item(self, Key, ConditionExpression=None, ExpressionAttributeNames=None,
                    ExpressionAttributeValues=None):
        check_reserved(ConditionExpression)
        with self.lock:
            self._maybe_fail("delete_item")
            key = self._key(Key)
            if ConditionExpression and not _Eval(self.items.get(key) or {}, ExpressionAttributeNames,
                                                  ExpressionAttributeValues).condition(ConditionExpression):
                raise client_error("ConditionalCheckFailedException")
            self.items.pop(key, None)

    def query(self, KeyConditionExpression, IndexName=None, ExpressionAttributeValues=None,
              ExpressionAttributeNames=None, FilterExpression=None, ScanIndexForward=True, ConsistentRead=False,
              ExclusiveStartKey=None, **kw):
        check_reserved(KeyConditionExpression, FilterExpression)
        if IndexName:
            assert not ConsistentRead, "global secondary indexes do not support consistent reads"
            hash_attr, range_attr = self.indexes[IndexName]
        else:
            hash_attr, range_attr = self.hash_key, self.range_key
        names, values = ExpressionAttributeNames or {}, ExpressionAttributeValues or {}
        with self.lock:
            self._maybe_fail("query")
            rows = [copy.deepcopy(i) for i in self.items.values()
                    if hash_attr in i and (range_attr is None or range_attr in i)]
        rows = [r for r in rows if _Eval(r, names, values).condition(KeyConditionExpression)]
        if FilterExpression:
            rows = [r for r in rows if _Eval(r, names, values).condition(FilterExpression)]
        if range_attr:
            rows.sort(key=lambda r: (r[range_attr], str(r[self.hash_key])), reverse=not ScanIndexForward)
        return {"Items": rows}

    def scan(self, FilterExpression=None, ExpressionAttributeNames=None, ExpressionAttributeValues=None,
             ExclusiveStartKey=None, **kw):
        check_reserved(FilterExpression)
        with self.lock:
            self._maybe_fail("scan")
            rows = [copy.deepcopy(i) for i in self.items.values()]
        if FilterExpression:
            rows = [r for r in rows if _Eval(r, ExpressionAttributeNames, ExpressionAttributeValues).condition(FilterExpression)]
        return {"Items": rows}

    def all(self):
        with self.lock:
            return [copy.deepcopy(i) for i in self.items.values()]


def make_tables():
    """The DynamoDB tables of infrastructure/data.yaml, keyed like medislot_shared.TABLE_ENV."""
    return {
        "slot_state": FakeTable("slot_id", indexes={"DoctorDateIndex": ("doctor_id", "slot_date")}),
        "waitlists": FakeTable("slot_id", "queue_key", indexes={
            "WaitingQueueIndex": ("queue_slot", "queue_key"), "PatientWaitlistIndex": ("patient_id", "queue_key")}),
        "offers": FakeTable("slot_id", "offer_id", indexes={"PatientOffersIndex": ("patient_id", "created_at")}),
        "idempotency": FakeTable("user_id", "idempotency_key_hash"),
        "notification_log": FakeTable("event_id", "dispatch_key", indexes={"RetryQueueIndex": ("status", "next_attempt_key")}),
    }


def slot_item(slot_id=None, doctor_id=102, ctype=4, capacity=3, booked=0, hours_ahead=72, status="AVAILABLE",
              fee="300.00", start=None, duration=60, name=None, pattern_id=6, tz="Asia/Kolkata"):
    """One slot-state item (attribute names of the ER diagram). Default: doctor 102, Health Camp Session."""
    start = start or (datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(hours=hours_ahead))
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    end = start + timedelta(minutes=duration)
    local = start.astimezone(__import__("zoneinfo").ZoneInfo(tz))
    iso = lambda v: v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
    slot_id = slot_id or f"{doctor_id}#{ctype}#{start.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}"
    names = {1: "Quick Consult", 2: "Standard Consult", 3: "Detailed Consult", 4: "Health Camp Session"}
    return {"slot_id": slot_id, "doctor_id": str(doctor_id), "slot_date": local.date().isoformat(),
            "consultation_type_id": ctype, "consultation_name": name or names.get(ctype, "Consult"),
            "availability_pattern_id": pattern_id, "start_time_utc": iso(start), "end_time_utc": iso(end),
            "timezone": tz, "local_date": local.date().isoformat(), "local_start": local.strftime("%H:%M"),
            "duration_minutes": duration, "fee": fee, "capacity": capacity, "booked_count": booked,
            "status": status, "start_at_utc": iso(start), "end_at_utc": iso(end), "timezone_name": tz,
            "updated_at": iso(datetime.now(timezone.utc))}


# =============================================================================== RDS (SQLite)
SQLITE_SCHEMA = """
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT NOT NULL UNIQUE, password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('DOCTOR','PATIENT')), account_status TEXT NOT NULL DEFAULT 'ACTIVE',
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')));
CREATE TABLE patients (
    user_id INTEGER PRIMARY KEY REFERENCES users (user_id), first_name TEXT NOT NULL, last_name TEXT NOT NULL,
    phone TEXT NOT NULL, date_of_birth date NOT NULL, gender TEXT NOT NULL, address TEXT NOT NULL,
    city TEXT NULL, emergency_contact_name TEXT NULL, emergency_contact_phone TEXT NULL,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')));
CREATE TABLE hospitals (
    hospital_id INTEGER PRIMARY KEY AUTOINCREMENT, hospital_name TEXT NOT NULL, city TEXT NOT NULL,
    state TEXT NOT NULL, is_active BOOLEAN NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')), UNIQUE (hospital_name, city));
CREATE TABLE specializations (
    specialization_id INTEGER PRIMARY KEY AUTOINCREMENT, specialization_name TEXT NOT NULL UNIQUE,
    is_active BOOLEAN NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')));
CREATE TABLE doctors (
    user_id INTEGER PRIMARY KEY REFERENCES users (user_id), first_name TEXT NOT NULL, last_name TEXT NOT NULL,
    phone TEXT NOT NULL, date_of_birth date NOT NULL, gender TEXT NOT NULL, address TEXT NOT NULL,
    specialization_id INTEGER NOT NULL REFERENCES specializations (specialization_id),
    hospital_id INTEGER NOT NULL REFERENCES hospitals (hospital_id), license_number TEXT NOT NULL UNIQUE,
    years_of_experience INTEGER NOT NULL, clinic_address TEXT NOT NULL, photo_key TEXT NULL,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')));
CREATE TABLE consultation_types (
    consultation_type_id INTEGER PRIMARY KEY, consultation_name TEXT NOT NULL UNIQUE, duration_minutes INTEGER NOT NULL,
    min_capacity INTEGER NOT NULL DEFAULT 1, max_capacity INTEGER NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')));
CREATE TABLE doctor_consultation_types (
    doctor_id INTEGER NOT NULL REFERENCES doctors (user_id),
    consultation_type_id INTEGER NOT NULL REFERENCES consultation_types (consultation_type_id),
    fee DECIMAL(10,2) NOT NULL DEFAULT 0, slot_capacity INTEGER NOT NULL DEFAULT 1, is_active BOOLEAN NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    PRIMARY KEY (doctor_id, consultation_type_id));
CREATE TABLE availability_patterns (
    availability_pattern_id INTEGER PRIMARY KEY AUTOINCREMENT, doctor_id INTEGER NOT NULL REFERENCES doctors (user_id),
    consultation_type_id INTEGER NULL, weekday INTEGER NOT NULL, start_time time NOT NULL, end_time time NOT NULL,
    timezone_name TEXT NOT NULL, effective_from date NOT NULL, effective_to date NULL, is_active BOOLEAN NOT NULL DEFAULT 1,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    FOREIGN KEY (doctor_id, consultation_type_id) REFERENCES doctor_consultation_types (doctor_id, consultation_type_id));
CREATE TABLE doctor_blackouts (
    blackout_id INTEGER PRIMARY KEY AUTOINCREMENT, doctor_id INTEGER NOT NULL REFERENCES doctors (user_id),
    blackout_date date NOT NULL, reason TEXT NULL,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')), UNIQUE (doctor_id, blackout_date));
CREATE TABLE appointments (
    appointment_id INTEGER PRIMARY KEY AUTOINCREMENT, doctor_id INTEGER NOT NULL REFERENCES doctors (user_id),
    patient_id INTEGER NOT NULL REFERENCES patients (user_id), slot_id TEXT NOT NULL,
    consultation_type_id INTEGER NOT NULL REFERENCES consultation_types (consultation_type_id),
    status TEXT NOT NULL DEFAULT 'CONFIRMED' CHECK (status IN ('CONFIRMED','RESCHEDULING','COMPLETED','NO_SHOW',
        'CANCELLED_BY_PATIENT','CANCELLED_BY_DOCTOR')),
    outcome TEXT NULL CHECK (outcome IS NULL OR outcome IN ('COMPLETED','NO_SHOW')),
    scheduled_start_utc timestamp NOT NULL, scheduled_end_utc timestamp NOT NULL,
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    updated_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    FOREIGN KEY (doctor_id, consultation_type_id) REFERENCES doctor_consultation_types (doctor_id, consultation_type_id),
    CHECK (scheduled_start_utc < scheduled_end_utc));
CREATE TABLE refund_ledger (
    refund_id INTEGER PRIMARY KEY AUTOINCREMENT,
    appointment_id INTEGER NOT NULL UNIQUE REFERENCES appointments (appointment_id),
    patient_id INTEGER NOT NULL REFERENCES patients (user_id), doctor_id INTEGER NOT NULL REFERENCES doctors (user_id),
    slot_id TEXT NOT NULL, scheduled_start_utc timestamp NOT NULL,
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('PATIENT_CANCELLATION','DOCTOR_CANCELLATION','NO_SHOW')),
    tier TEXT NOT NULL, refund_percent DECIMAL(5,2) NOT NULL, fee_amount DECIMAL(10,2) NOT NULL,
    refund_amount DECIMAL(10,2) NOT NULL, deduction_amount DECIMAL(10,2) NOT NULL, hours_before_start DECIMAL(10,2) NULL,
    currency TEXT NOT NULL DEFAULT 'INR',
    created_at timestamp NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f','now')),
    CHECK (refund_amount >= 0 AND deduction_amount >= 0 AND refund_amount <= fee_amount));
CREATE TRIGGER appointments_updated_at AFTER UPDATE ON appointments FOR EACH ROW
    WHEN NEW.updated_at IS OLD.updated_at
    BEGIN UPDATE appointments SET updated_at = strftime('%Y-%m-%d %H:%M:%f','now')
          WHERE appointment_id = NEW.appointment_id; END;
"""


def _parse_timestamp(raw):
    return datetime.fromisoformat(raw.decode().replace("T", " "))


sqlite3.register_adapter(datetime, lambda d: (d.astimezone(timezone.utc).replace(tzinfo=None) if d.tzinfo else d)
                         .strftime("%Y-%m-%d %H:%M:%S.%f"))
sqlite3.register_adapter(date, lambda d: d.isoformat())
sqlite3.register_adapter(time, lambda t: t.isoformat())
sqlite3.register_adapter(Decimal, str)
sqlite3.register_converter("timestamp", _parse_timestamp)
sqlite3.register_converter("date", lambda raw: date.fromisoformat(raw.decode()[:10]))


def sample_inserts():
    """The sample-data INSERT statements of database/schema.sql, in SQLite syntax."""
    text = "\n".join(line for line in (ROOT / "database" / "schema.sql").read_text().splitlines()
                     if not line.strip().startswith("--"))
    return [s.strip().replace("INSERT IGNORE", "INSERT OR IGNORE") for s in text.split(";")
            if s.strip().upper().startswith("INSERT IGNORE")]


class SqliteRds:
    """The fake MySQL database. connect() hands out connections like db_connect() does."""

    def __init__(self, seed=True):
        self.db = sqlite3.connect(":memory:", detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False,
                                  isolation_level=None)
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.executescript(SQLITE_SCHEMA)
        if seed:
            for statement in sample_inserts():
                self.db.execute(statement)
        self.lock = threading.RLock()
        self.connections = 0

    def connect(self):
        self.connections += 1
        return SqliteConn(self)

    def rows(self, sql, args=()):
        """Read rows directly (test assertions)."""
        with self.lock:
            cur = self.db.execute(sql.replace("%s", "?"), args)
            names = [c[0] for c in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]

    def execute(self, sql, args=()):
        with self.lock:
            return self.db.execute(sql.replace("%s", "?"), args)

    def appointments(self, **where):
        sql = "SELECT * FROM appointments"
        if where:
            sql += " WHERE " + " AND ".join(f"{k} = ?" for k in where)
        return self.rows(sql + " ORDER BY appointment_id", tuple(where.values()))


def translate(sql):
    sql = re.sub(r"\s+FOR UPDATE(\s+OF\s+\w+)?", "", sql)
    if re.search(r"ON DUPLICATE KEY UPDATE \w+ = \w+\s*$", sql):  # MySQL "insert unless it exists"
        sql = re.sub(r"\s*ON DUPLICATE KEY UPDATE \w+ = \w+\s*$", "", sql).replace("INSERT INTO", "INSERT OR IGNORE INTO", 1)
    sql = sql.replace("INSERT IGNORE", "INSERT OR IGNORE")
    return sql.replace("%s", "?")


class SqliteConn:
    def __init__(self, rds):
        self.rds, self.active, self.owner, self.closed = rds, False, False, False
        self.rowcount, self.lastrowid, self._rows, self._names = 0, None, [], []

    # pymysql-style API: conn.cursor() is a context manager; this fake uses the connection as cursor
    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def _begin(self):
        if not self.active:
            self.rds.lock.acquire()
            self.active = True
            if not self.rds.db.in_transaction:
                self.rds.db.execute("BEGIN")
                self.owner = True

    def _end(self, statement):
        if self.active:
            if self.owner and self.rds.db.in_transaction:
                self.rds.db.execute(statement)
            self.owner = self.active = False
            self.rds.lock.release()

    def execute(self, sql, args=None):
        self._begin()
        try:
            cur = self.rds.db.execute(translate(sql), tuple(args or ()))
        except sqlite3.IntegrityError as exc:
            raise pymysql.err.IntegrityError(1062, str(exc))
        self.rowcount, self.lastrowid = cur.rowcount, cur.lastrowid
        if cur.description:
            names = [c[0] for c in cur.description]
            self._rows = [dict(zip(names, r)) for r in cur.fetchall()]
        else:
            self._rows = []
        return self.rowcount

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def commit(self):
        self._end("COMMIT")

    def rollback(self):
        self._end("ROLLBACK")

    def close(self):
        self._end("ROLLBACK")
        self.closed = True


# =============================================================================== EventBridge
class FakeEvents:
    """Stands in for the EventBridge client: records every published event."""

    def __init__(self):
        self.events, self.lock, self.fail_next = [], threading.Lock(), 0

    def put_events(self, Entries):
        with self.lock:
            if self.fail_next:
                self.fail_next -= 1
                raise RuntimeError("eventbridge unavailable")
            for entry in Entries:
                self.events.append((entry["DetailType"], json.loads(entry["Detail"])))
        return {"FailedEntryCount": 0, "Entries": [{"EventId": "e"} for _ in Entries]}

    def of(self, kind):
        with self.lock:
            return [d for k, d in self.events if k == kind]
