"""Doctor API on the new layout: slot cancel, blackouts, appointment status changes, appointment
lists, consultation-type protection, availability and slot materialisation.

Slots are DynamoDB slot-state items; appointments are RDS rows (SQLite fake with the sample data
of database/schema.sql). All tests run on in-memory fakes: nothing touches a real database or AWS.
"""
import json
import unittest
from datetime import date, datetime, time, timedelta, timezone
from unittest import mock
from zoneinfo import ZoneInfo

from fakes_workflows import Harness, ROOT  # noqa: I001 (sets up paths and stubs)
import doctor_domain as dd
import medislot_shared as shared

UTC = timezone.utc
TZ = ZoneInfo("Asia/Kolkata")
TODAY = datetime.now(TZ).date()


class DoctorHarness(Harness):
    doctor = 101

    def setUp(self):
        super().setUp()
        patches = [mock.patch.object(dd, "db_connect", self.rds.connect),
                   mock.patch.object(dd, "emit_metric", self.capture_metric),
                   mock.patch.object(dd, "_sleep", lambda s: None)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def doctor_call(self, method, path, body=None, query=None, doctor=None, extra=None):
        event = {"httpMethod": method, "path": path, "resource": path, "body": json.dumps(body or {}),
                 "queryStringParameters": query,
                 "requestContext": {"authorizer": {"userId": str(doctor or self.doctor), "role": "DOCTOR"}},
                 **(extra or {})}
        result = dd.lambda_handler(event, None)
        return result["statusCode"], json.loads(result["body"])

    def doctor_slot(self, hours=48, capacity=2, **kw):
        """A slot of doctor 101 (Standard Consult, 1200.00)."""
        return self.add_slot(doctor_id=101, ctype=2, fee="1200.00", capacity=capacity, hours_ahead=hours, **kw)

    def booked(self, slot_id, *patients):
        for patient in patients:
            self.assertEqual(self.book(patient, slot_id)[0], 201)
        return [a["appointment_id"] for a in self.appointments() if a["slot_id"] == slot_id]

    def status_of(self, appointment_id):
        return self.rds.rows("SELECT status, outcome FROM appointments WHERE appointment_id = %s", (appointment_id,))[0]


class SlotCancelTests(DoctorHarness):
    def test_cancel_slot_closes_it_and_cancels_every_booking(self):
        slot_id = self.doctor_slot()
        ids = self.booked(slot_id, 201, 202)
        status, body = self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual((status, body["affected_appointments"]), (200, 2))
        self.assertEqual(self.slot(slot_id)["status"], "CANCELLED")
        self.assertEqual({self.status_of(i)["status"] for i in ids}, {"CANCELLED_BY_DOCTOR"})
        cancelled = self.events_of("AppointmentCancelled")
        self.assertEqual(len(cancelled), 2)
        self.assertEqual({c["cancelled_by"] for c in cancelled}, {"DOCTOR"})
        self.assertEqual(self.events_of("SlotSeatFreed"), [])  # closed slot: no seat to free
        self.assertEqual(self.book(203, slot_id)[1]["code"], "SLOT_UNAVAILABLE")

    def test_cancelling_the_slot_twice_cancels_nobody_twice(self):
        slot_id = self.doctor_slot()
        self.booked(slot_id, 201)
        self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        status, body = self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual((status, body["affected_appointments"]), (200, 0))
        self.assertEqual(len(self.events_of("AppointmentCancelled")), 1)

    def test_cancel_slot_of_another_doctor_is_404(self):
        slot_id = self.add_slot(doctor_id=102)
        status, _ = self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual(status, 404)
        self.assertEqual(self.slot(slot_id)["status"], "AVAILABLE")

    def test_cancel_slot_in_the_past_is_rejected(self):
        slot_id = self.doctor_slot(hours=-5)
        status, body = self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual(status, 400)
        self.assertIn("already ended", body["message"])

    def test_cancel_slot_uses_the_api_gateway_path_parameter(self):
        slot_id = self.doctor_slot()
        status, _ = self.doctor_call("DELETE", "/doctors/me/slots/ignored",
                                     extra={"pathParameters": {"slotId": slot_id.replace("#", "%23")}})
        self.assertEqual(status, 200)


class BlackoutTests(DoctorHarness):
    def test_unbooked_slots_of_that_day_are_deleted_and_booked_ones_cancelled(self):
        day_start = datetime.combine(TODAY + timedelta(days=3), time(10, 0), TZ)
        empty = self.doctor_slot(start=day_start)
        full = self.doctor_slot(start=day_start + timedelta(hours=2))
        other_day = self.doctor_slot(start=day_start + timedelta(days=1))
        [appointment_id] = self.booked(full, 201)
        status, body = self.doctor_call("POST", "/doctors/me/blackouts",
                                        {"blackout_date": (TODAY + timedelta(days=3)).isoformat(), "reason": "Leave"})
        self.assertEqual(status, 201, body)
        self.assertEqual((body["slots_deleted"], body["slots_cancelled"], body["appointments_cancelled"]), (1, 1, 1))
        self.assertIsNone(self.slot(empty))
        self.assertEqual(self.slot(full)["status"], "CANCELLED")
        self.assertEqual(self.slot(other_day)["status"], "AVAILABLE")
        self.assertEqual(self.status_of(appointment_id)["status"], "CANCELLED_BY_DOCTOR")

    def test_a_duplicate_blackout_changes_nothing(self):
        body = {"blackout_date": (TODAY + timedelta(days=5)).isoformat()}
        self.assertEqual(self.doctor_call("POST", "/doctors/me/blackouts", body)[0], 201)
        self.assertEqual(self.doctor_call("POST", "/doctors/me/blackouts", body)[0], 409)


class DoctorStatusChangeTests(DoctorHarness):
    def setUp(self):
        super().setUp()
        self.slot_id = self.doctor_slot(capacity=2)
        [self.appointment_id] = self.booked(self.slot_id, 201)

    def set_status(self, value, appointment_id=None, doctor=None):
        return self.doctor_call("POST", f"/doctors/me/appointments/{appointment_id or self.appointment_id}/outcome",
                                {"outcome": value}, doctor=doctor)

    def test_cancelling_one_appointment_frees_its_seat(self):
        status, body = self.set_status("CANCELLED")
        self.assertEqual((status, body["status"]), (200, "CANCELLED_BY_DOCTOR"))
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 0)
        self.assertEqual(self.slot(self.slot_id)["status"], "AVAILABLE")  # the slot stays open for others
        self.assertEqual(self.events_of("SlotSeatFreed")[0]["slot_id"], self.slot_id)

    def test_pressing_cancel_twice_frees_one_seat(self):
        self.booked(self.slot_id, 202)
        self.set_status("CANCELLED_BY_DOCTOR")
        self.assertEqual(self.set_status("CANCELLED")[0], 200)
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)

    def test_every_status_can_be_corrected_among_confirmed_completed_no_show(self):
        for value, outcome in (("COMPLETED", "COMPLETED"), ("NO_SHOW", "NO_SHOW"), ("CONFIRMED", None),
                               ("NO_SHOW", "NO_SHOW"), ("COMPLETED", "COMPLETED")):
            self.assertEqual(self.set_status(value)[0], 200, value)
            self.assertEqual(self.status_of(self.appointment_id), {"status": value, "outcome": outcome})

    def test_a_no_show_can_still_be_cancelled(self):
        self.set_status("NO_SHOW")
        self.assertEqual(self.set_status("CANCELLED")[0], 200)
        self.assertEqual(self.status_of(self.appointment_id), {"status": "CANCELLED_BY_DOCTOR", "outcome": None})

    def test_a_cancelled_appointment_cannot_be_reopened(self):
        self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual(self.set_status("COMPLETED")[0], 400)
        self.assertEqual(self.set_status("CANCELLED")[0], 400)  # a patient's cancellation stays theirs
        self.assertEqual(self.status_of(self.appointment_id)["status"], "CANCELLED_BY_PATIENT")

    def test_an_appointment_that_already_ended_cannot_be_cancelled(self):
        past = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=2)
        self.rds.execute("UPDATE appointments SET scheduled_start_utc = %s, scheduled_end_utc = %s",
                         (past, past + timedelta(minutes=30)))
        status, body = self.set_status("CANCELLED")
        self.assertEqual(status, 400)
        self.assertIn("already ended", body["message"])

    def test_unknown_status_is_refused(self):
        self.assertEqual(self.set_status("LOST")[0], 400)

    def test_another_doctors_appointment_is_not_found(self):
        self.assertEqual(self.set_status("COMPLETED", doctor=102)[0], 404)


class DoctorRefundTests(DoctorHarness):
    def ledger(self):
        return {r["appointment_id"]: r for r in self.rds.rows("SELECT * FROM refund_ledger")}

    def test_cancelling_a_slot_refunds_every_patient_in_full(self):
        slot_id = self.doctor_slot()
        ids = self.booked(slot_id, 201, 202)
        status, body = self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual(body["refunded_in_full"], 2)
        ledger = self.ledger()
        for appointment_id in ids:
            self.assertEqual((ledger[appointment_id]["trigger_type"], ledger[appointment_id]["tier"],
                              ledger[appointment_id]["refund_amount"]), ("DOCTOR_CANCELLATION", "DOCTOR_CANCELLED", 1200))
        self.assertEqual(self.events_of("AppointmentCancelled")[0]["refund"]["percent"], 100.0)
        self.doctor_call("DELETE", f"/doctors/me/slots/{slot_id.replace('#', '%23')}")
        self.assertEqual(len(self.ledger()), 2)  # never refunded twice

    def test_no_show_writes_a_zero_row_that_a_correction_removes(self):
        [appointment_id] = self.booked(self.doctor_slot(), 201)
        path = f"/doctors/me/appointments/{appointment_id}/outcome"
        self.doctor_call("POST", path, {"outcome": "NO_SHOW"})
        row = self.ledger()[appointment_id]
        self.assertEqual((row["trigger_type"], row["refund_amount"], row["tier"]), ("NO_SHOW", 0, "NO_SHOW"))
        self.doctor_call("POST", path, {"outcome": "NO_SHOW"})
        self.assertEqual(len(self.ledger()), 1)
        self.doctor_call("POST", path, {"outcome": "COMPLETED"})
        self.assertEqual(self.ledger(), {})

    def test_cancelling_a_no_show_replaces_its_row_with_a_full_refund(self):
        [appointment_id] = self.booked(self.doctor_slot(), 201)
        path = f"/doctors/me/appointments/{appointment_id}/outcome"
        self.doctor_call("POST", path, {"outcome": "NO_SHOW"})
        status, body = self.doctor_call("POST", path, {"outcome": "CANCELLED"})
        self.assertEqual(body["message"], "Appointment cancelled and refunded in full")
        row = self.ledger()[appointment_id]
        self.assertEqual((row["trigger_type"], row["refund_amount"]), ("DOCTOR_CANCELLATION", 1200))

    def test_doctor_list_shows_the_refund(self):
        [appointment_id] = self.booked(self.doctor_slot(), 201)
        self.doctor_call("POST", f"/doctors/me/appointments/{appointment_id}/outcome", {"outcome": "CANCELLED"})
        body = self.doctor_call("GET", "/doctors/me/appointments",
                                query={"from": TODAY.isoformat(), "to": (TODAY + timedelta(days=5)).isoformat()})[1]
        self.assertEqual(body["appointments"][0]["refund"]["amount"], 1200.0)


class AppointmentListTests(DoctorHarness):
    def test_doctor_list_and_cancelled_filter(self):
        slot_id = self.doctor_slot(capacity=3)
        ids = self.booked(slot_id, 201, 202)
        self.call("POST", f"/appointments/{ids[0]}/cancel", 201, {})
        first, last = TODAY.isoformat(), (TODAY + timedelta(days=5)).isoformat()
        status, body = self.doctor_call("GET", "/doctors/me/appointments", query={"from": first, "to": last})
        self.assertEqual(status, 200)
        self.assertEqual(len(body["appointments"]), 2)
        row = [a for a in body["appointments"] if a["status"] == "CONFIRMED"][0]
        self.assertEqual((row["first_name"], row["fee"], row["consultation_name"]), ("Ishita", 1200.0, "Standard Consult"))
        status, body = self.doctor_call("GET", "/doctors/me/appointments",
                                        query={"from": first, "to": last, "status": "CANCELLED"})
        self.assertEqual([a["status"] for a in body["appointments"]], ["CANCELLED_BY_PATIENT"])
        self.assertIsNotNone(body["appointments"][0]["cancelled_at"])


class ConsultationTypeProtectionTests(DoctorHarness):
    def test_deactivate_is_blocked_while_availability_exists(self):
        status, body = self.doctor_call("DELETE", "/doctors/me/consultation-types/2")
        self.assertEqual(status, 409)
        self.assertIn("until its slots are deleted", body["message"])

    def test_deactivate_is_blocked_while_future_bookings_exist(self):
        self.rds.execute("UPDATE availability_patterns SET is_active = 0 WHERE doctor_id = 101 AND consultation_type_id = 2")
        self.booked(self.doctor_slot(), 201)
        status, body = self.doctor_call("DELETE", "/doctors/me/consultation-types/2")
        self.assertEqual(status, 409)
        self.assertIn("upcoming booked", body["message"])

    def test_deactivate_works_once_nothing_depends_on_it(self):
        self.rds.execute("UPDATE availability_patterns SET is_active = 0 WHERE doctor_id = 101 AND consultation_type_id = 2")
        [appointment_id] = self.booked(self.doctor_slot(), 201)
        self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})
        self.assertEqual(self.doctor_call("DELETE", "/doctors/me/consultation-types/2")[0], 200)
        self.assertEqual(self.rds.rows("SELECT is_active FROM doctor_consultation_types WHERE doctor_id = 101 "
                                       "AND consultation_type_id = 2")[0]["is_active"], 0)


class MaterialiserTests(DoctorHarness):
    def test_materialise_creates_slot_state_items_from_the_sample_patterns(self):
        summary = dd.materialize_doctor(101, None, 14)
        self.assertGreater(summary["created"], 0)
        items = [i for i in self.tables["slot_state"].all() if i["doctor_id"] == "101"]
        self.assertEqual(len(items), summary["created"])
        item = items[0]
        for attribute in ("slot_id", "doctor_id", "slot_date", "consultation_type_id", "consultation_name",
                          "availability_pattern_id", "start_time_utc", "end_time_utc", "timezone", "local_date",
                          "local_start", "duration_minutes", "fee", "capacity", "booked_count", "status",
                          "start_at_utc", "end_at_utc", "timezone_name", "updated_at"):
            self.assertIn(attribute, item)   # exactly the attributes of the ER diagram
        self.assertEqual(set(item), {"slot_id", "doctor_id", "slot_date", "consultation_type_id", "consultation_name",
                                     "availability_pattern_id", "start_time_utc", "end_time_utc", "timezone",
                                     "local_date", "local_start", "duration_minutes", "fee", "capacity",
                                     "booked_count", "status", "start_at_utc", "end_at_utc", "timezone_name",
                                     "updated_at"})

    def test_materialise_is_idempotent_and_never_touches_booked_counters(self):
        dd.materialize_doctor(101, None, 14)
        some = sorted(i["slot_id"] for i in self.tables["slot_state"].all())[0]
        self.assertEqual(self.book(201, some)[0], 201)
        again = dd.materialize_doctor(101, None, 14)
        self.assertEqual(again["created"], 0)
        self.assertEqual(self.slot(some)["booked_count"], 1)

    def _first_slot_with_type(self):
        dd.materialize_doctor(101, None, 14)
        slot_id = sorted(i["slot_id"] for i in self.tables["slot_state"].all())[0]
        return slot_id, int(self.slot(slot_id)["consultation_type_id"])

    def test_capacity_change_reaches_existing_slots_even_when_booked(self):
        # e.g. a Health Camp Session saved with capacity 2, later raised to 10
        slot_id, type_id = self._first_slot_with_type()
        self.assertEqual(self.book(201, slot_id)[0], 201)
        self.rds.execute("UPDATE doctor_consultation_types SET slot_capacity = 10 WHERE doctor_id = 101 "
                         "AND consultation_type_id = %s", (type_id,))
        summary = dd.materialize_doctor(101, None, 14)
        self.assertGreater(summary["resized"], 0)
        slot = self.slot(slot_id)
        self.assertEqual((slot["capacity"], slot["booked_count"]), (10, 1))
        self.assertTrue(all(i["capacity"] == 10 for i in self.tables["slot_state"].all()
                            if int(i["consultation_type_id"]) == type_id))

    def test_capacity_is_never_lowered_below_the_seats_already_booked(self):
        slot_id, type_id = self._first_slot_with_type()
        self.rds.execute("UPDATE doctor_consultation_types SET slot_capacity = 3 WHERE doctor_id = 101 "
                         "AND consultation_type_id = %s", (type_id,))
        dd.materialize_doctor(101, None, 14)
        for patient in (201, 202):
            self.assertEqual(self.book(patient, slot_id)[0], 201)
        self.rds.execute("UPDATE doctor_consultation_types SET slot_capacity = 1 WHERE doctor_id = 101 "
                         "AND consultation_type_id = %s", (type_id,))
        dd.materialize_doctor(101, None, 14)
        self.assertEqual((self.slot(slot_id)["capacity"], self.slot(slot_id)["booked_count"]), (3, 2))

    def test_materialise_never_starts_before_today(self):
        result = shared.materialize_doctor_slots(self.rds.connect(), 101, TODAY - timedelta(days=5), 3)
        self.assertGreaterEqual(date.fromisoformat(result["start_date"]), TODAY)

    def test_a_removed_pattern_withdraws_its_unbooked_slots(self):
        dd.materialize_doctor(101, None, 14)
        before = len(self.tables["slot_state"].all())
        self.rds.execute("UPDATE availability_patterns SET is_active = 0 WHERE availability_pattern_id = 1")
        summary = dd.materialize_doctor(101, None, 14)
        self.assertGreater(summary["removed"], 0)
        self.assertEqual(len(self.tables["slot_state"].all()), before - summary["removed"])

    def test_availability_post_through_the_api(self):
        status, body = self.doctor_call("POST", "/doctors/me/availability", {
            "weekday": 6, "start_time": "09:00", "end_time": "10:00", "timezone_name": "Asia/Kolkata",
            "consultation_type_id": 2})
        self.assertEqual(status, 201, body)
        self.assertTrue(self.rds.rows("SELECT 1 FROM availability_patterns WHERE doctor_id = 101 AND weekday = 6"))

    def test_overlapping_availability_is_rejected(self):
        status, body = self.doctor_call("POST", "/doctors/me/availability", {
            "weekday": 0, "start_time": "10:00", "end_time": "11:00", "timezone_name": "Asia/Kolkata",
            "consultation_type_id": 3})
        self.assertEqual(status, 400)
        self.assertIn("overlaps", body["message"])


class WeekScheduleTests(DoctorHarness):
    def test_week_returns_one_entry_per_day_with_slots_and_appointments(self):
        first = TODAY + timedelta(days=1)
        slot_id = self.doctor_slot(start=datetime.combine(first, time(10, 0), TZ))
        self.booked(slot_id, 201)
        status, body = self.doctor_call("GET", "/doctors/me/schedule",
                                        query={"from": first.isoformat(), "to": (first + timedelta(days=6)).isoformat()})
        self.assertEqual(status, 200, body)
        self.assertEqual(len(body["days"]), 7)
        day = body["days"][0]
        self.assertEqual([s["slot_id"] for s in day["slots"]], [slot_id])
        self.assertEqual(day["slots"][0]["booked_count"], 1)
        self.assertEqual([a["first_name"] for a in day["appointments"]], ["Aarav"])
        self.assertEqual(body["summary"]["appointments"], 1)

    def test_range_view_uses_the_shared_slot_function(self):
        with mock.patch.object(shared, "get_slots", return_value=[]) as get_slots:
            self.doctor_call("GET", "/doctors/me/schedule", query={"from": TODAY.isoformat()})
        self.assertEqual(get_slots.call_args.args[-1], shared.VIEWER_DOCTOR)

    def test_reversed_or_long_ranges_are_rejected(self):
        self.assertEqual(self.doctor_call("GET", "/doctors/me/schedule",
                                          query={"from": "2026-11-08", "to": "2026-11-02"})[0], 400)
        self.assertEqual(self.doctor_call("GET", "/doctors/me/schedule",
                                          query={"from": "2026-11-01", "to": "2026-12-31"})[0], 400)

    def test_past_day_shows_only_slots_that_held_patients(self):
        yesterday = TODAY - timedelta(days=1)
        kept = self.doctor_slot(start=datetime.combine(yesterday, time(9, 0), TZ), booked=1)
        self.doctor_slot(start=datetime.combine(yesterday, time(11, 0), TZ))
        status, body = self.doctor_call("GET", "/doctors/me/schedule", query={"date": yesterday.isoformat()})
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "PAST")
        self.assertEqual([s["slot_id"] for s in body["slots"]], [kept])


class TemplateTests(unittest.TestCase):
    def test_the_templates_define_the_dynamodb_tables_of_the_er_diagram(self):
        data = (ROOT / "infrastructure" / "data.yaml").read_text()
        for table in ("refresh-tokens", "slot-state", "idempotency", "waitlists", "offers", "notification-log"):
            self.assertIn(f'TableName: !Sub "medislot-${{EnvironmentName}}-{table}"', data)
        self.assertNotIn('-appointments"', data)
        self.assertNotIn("notification-dispatch-log", data)
        for index in ("DoctorDateIndex", "WaitingQueueIndex", "PatientWaitlistIndex", "PatientOffersIndex",
                      "RetryQueueIndex", "RefreshTokenHashIndex"):
            self.assertIn(f"IndexName: {index}", data)


if __name__ == "__main__":
    unittest.main()
