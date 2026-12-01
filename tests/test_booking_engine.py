"""Booking engine: seats in DynamoDB slot-state, appointments in RDS, idempotency records in DynamoDB.

All tests run on in-memory fakes (tests/fakes_booking.py): nothing touches a real database or AWS.
"""
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import pymysql

from fakes_workflows import Harness, bd, shared


class BookingTests(Harness):
    def test_booking_takes_one_seat_and_saves_the_appointment_in_rds(self):
        slot_id = self.add_slot(capacity=3)
        status, body = self.book(201, slot_id)
        self.assertEqual(status, 201, body)
        appointment = body["appointment"]
        self.assertEqual(appointment["status"], "CONFIRMED")
        self.assertEqual(appointment["doctor_name"], "Rohit Sharma")
        self.assertEqual(appointment["consultation_name"], "Health Camp Session")
        self.assertEqual(appointment["fee"], 300.0)
        rows = self.appointments(patient=201)
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["slot_id"], rows[0]["doctor_id"], rows[0]["consultation_type_id"]), (slot_id, 102, 4))
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)
        booked = self.events_of("AppointmentBooked")
        self.assertEqual(len(booked), 1)
        self.assertEqual(booked[0]["appointment_id"], appointment["appointment_id"])

    def test_same_idempotency_key_replays_the_first_answer(self):
        slot_id = self.add_slot()
        first = self.book(201, slot_id, key="retry-key-0001")
        again = bd.lambda_handler(__import__("fakes_workflows").make_event(
            "POST", "/appointments", 201, {"slot_id": slot_id}, "retry-key-0001"), mock.Mock(aws_request_id="r"))
        self.assertEqual(again["statusCode"], 201)
        self.assertEqual(again["headers"].get("Idempotent-Replayed"), "true")
        self.assertIn(first[1]["appointment"]["appointment_id"], again["body"])
        self.assertEqual(len(self.appointments()), 1)
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)
        record = self.tables["idempotency"].all()[0]
        self.assertEqual(record["status"], "COMPLETED")
        self.assertEqual(record["user_id"], "201")
        self.assertEqual(len(record["idempotency_key_hash"]), 64)  # the key itself is never stored

    def test_reusing_a_key_for_another_slot_is_refused(self):
        a, b = self.add_slot(hours_ahead=72), self.add_slot(hours_ahead=96)
        self.book(201, a, key="same-key-0001")
        status, body = self.book(201, b, key="same-key-0001")
        self.assertEqual((status, body["code"]), (422, "IDEMPOTENCY_KEY_REUSED"))

    def test_key_is_required(self):
        slot_id = self.add_slot()
        status, body = self.call("POST", "/appointments", 201, {"slot_id": slot_id})
        self.assertEqual((status, body["code"]), (400, "IDEMPOTENCY_KEY_REQUIRED"))

    def test_full_slot_is_refused(self):
        slot_id = self.add_slot(capacity=1)
        self.assertEqual(self.book(201, slot_id)[0], 201)
        status, body = self.book(202, slot_id)
        self.assertEqual((status, body["code"]), (409, "SLOT_FULL"))
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)
        self.assertEqual(self.tables["idempotency"].all()[-1]["status"], "COMPLETED")  # the refused key was released
        self.assertEqual(len(self.tables["idempotency"].all()), 1)

    def test_one_active_appointment_per_patient_per_slot(self):
        slot_id = self.add_slot(capacity=3)
        self.book(201, slot_id, key="first-key-0001")
        status, body = self.book(201, slot_id, key="second-key-001")
        self.assertEqual((status, body["code"]), (409, "ALREADY_BOOKED"))
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)

    def test_at_most_three_upcoming_appointments_with_one_doctor(self):
        slots = [self.add_slot(hours_ahead=48 + 24 * i) for i in range(4)]
        for slot_id in slots[:3]:
            self.assertEqual(self.book(201, slot_id)[0], 201)
        status, body = self.book(201, slots[3])
        self.assertEqual((status, body["code"]), (409, "DOCTOR_LIMIT_REACHED"))

    def test_unbookable_slots(self):
        past = self.add_slot(hours_ahead=-2)
        closed = self.add_slot(hours_ahead=50, status="CANCELLED")
        self.assertEqual(self.book(201, past)[1]["code"], "SLOT_IN_PAST")
        self.assertEqual(self.book(201, closed)[1]["code"], "SLOT_UNAVAILABLE")
        self.assertEqual(self.book(201, "102#4#20991231T000000Z")[1]["code"], "SLOT_NOT_FOUND")
        self.assertEqual(self.appointments(), [])

    def test_patient_without_profile_cannot_book(self):
        slot_id = self.add_slot()
        status, body = self.book(999, slot_id)
        self.assertEqual((status, body["code"]), (409, "PROFILE_REQUIRED"))

    def test_concurrent_bookings_never_oversell(self):
        slot_id = self.add_slot(capacity=3)
        results = []

        def attempt(patient):
            results.append(self.book(patient, slot_id)[0])

        threads = [threading.Thread(target=attempt, args=(p,)) for p in range(201, 207)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(results).count(201), 3)
        self.assertEqual(self.slot(slot_id)["booked_count"], 3)
        self.assertEqual(len(self.appointments(status="CONFIRMED")), 3)

    def test_seat_is_given_back_when_the_appointment_cannot_be_saved(self):
        slot_id = self.add_slot(capacity=2)
        with mock.patch.object(shared, "insert_appointment", side_effect=RuntimeError("db down")):
            status, body = self.book(201, slot_id)
        self.assertEqual(status, 500)
        self.assertEqual(self.slot(slot_id)["booked_count"], 0)
        self.assertEqual(self.appointments(), [])
        self.assertEqual(self.tables["idempotency"].all(), [])  # the key can be used again

    def test_patients_on_the_waitlist_get_a_free_seat_first(self):
        slot_id = self.add_slot(capacity=1, booked=1)
        shared.add_entry(slot_id, 203)
        self.tables["slot_state"].update_item(Key={"slot_id": slot_id}, UpdateExpression="SET booked_count = :z",
                                              ExpressionAttributeValues={":z": 0})
        status, body = self.book(201, slot_id)
        self.assertEqual((status, body["code"]), (409, "SLOT_FULL"))

    def test_slot_cancelled_by_the_doctor_during_the_booking(self):
        slot_id = self.add_slot(capacity=2)
        original = shared.insert_appointment

        def insert_then_doctor_cancels(cursor, patient_id, slot):
            new_id = original(cursor, patient_id, slot)
            shared.close_slot(slot["slot_id"])
            return new_id

        with mock.patch.object(shared, "insert_appointment", insert_then_doctor_cancels):
            status, body = self.book(201, slot_id)
        self.assertEqual((status, body["code"]), (409, "SLOT_CANCELLED"))
        self.assertEqual(self.appointments()[0]["status"], "CANCELLED_BY_DOCTOR")

    def test_transient_database_error_is_a_503(self):
        slot_id = self.add_slot()
        with mock.patch.object(shared, "db_connect", side_effect=pymysql.err.OperationalError(1040, "too many")):
            status, body = self.book(201, slot_id)
        self.assertEqual((status, body["code"]), (503, "TEMPORARILY_UNAVAILABLE"))

    def test_only_patients_may_book(self):
        slot_id = self.add_slot()
        result = bd.lambda_handler(__import__("fakes_workflows").make_event(
            "POST", "/appointments", 102, {"slot_id": slot_id}, "doctor-key-001", role="DOCTOR"), None)
        self.assertEqual(result["statusCode"], 403)


class ListAndViewTests(Harness):
    def setUp(self):
        super().setUp()
        self.near, self.far = self.add_slot(hours_ahead=30), self.add_slot(hours_ahead=200)
        self.book(201, self.near)
        self.book(201, self.far)

    def test_list_upcoming_and_by_status(self):
        event = __import__("fakes_workflows").make_event("GET", "/appointments", 201)
        event["queryStringParameters"] = {"upcoming": "true"}
        body = __import__("json").loads(bd.lambda_handler(event, None)["body"])
        self.assertEqual([a["slot_id"] for a in body["appointments"]], [self.near, self.far])
        event["queryStringParameters"] = {"status": "CANCELLED"}
        body = __import__("json").loads(bd.lambda_handler(event, None)["body"])
        self.assertEqual(body["appointments"], [])
        event["queryStringParameters"] = {"status": "BOGUS"}
        self.assertEqual(bd.lambda_handler(event, None)["statusCode"], 400)

    def test_pagination(self):
        event = __import__("fakes_workflows").make_event("GET", "/appointments", 201)
        event["queryStringParameters"] = {"page": "2", "page_size": "1"}
        body = __import__("json").loads(bd.lambda_handler(event, None)["body"])
        self.assertEqual(body["pagination"], {"page": 2, "page_size": 1, "total": 2, "total_pages": 2})
        self.assertEqual(len(body["appointments"]), 1)

    def test_a_patient_only_sees_their_own_appointment(self):
        appointment_id = self.appointments(patient=201)[0]["appointment_id"]
        self.assertEqual(self.call("GET", f"/appointments/{appointment_id}", 201)[0], 200)
        status, body = self.call("GET", f"/appointments/{appointment_id}", 202)
        self.assertEqual((status, body["code"]), (404, "APPOINTMENT_NOT_FOUND"))

    def test_unknown_routes(self):
        self.assertEqual(self.call("PUT", "/appointments", 201)[0], 405)
        self.assertEqual(self.call("POST", "/patients/me/refunds", 201)[0], 405)


class CancellationTests(Harness):
    def setUp(self):
        super().setUp()
        self.slot_id = self.add_slot(capacity=2)
        self.assertEqual(self.book(201, self.slot_id)[0], 201)
        self.appointment_id = self.appointments(patient=201)[0]["appointment_id"]

    def test_cancel_gives_the_seat_back(self):
        status, body = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual(status, 200, body)
        self.assertEqual(body["appointment"]["status"], "CANCELLED_BY_PATIENT")
        self.assertEqual(self.appointments()[0]["status"], "CANCELLED_BY_PATIENT")
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 0)
        self.assertEqual(len(self.events_of("AppointmentCancelled")), 1)
        self.assertEqual(self.events_of("SlotSeatFreed")[0]["slot_id"], self.slot_id)
        self.assertEqual(self.metric_total("CancellationsByTier"), 1)

    def test_cancelling_twice_releases_one_seat(self):
        self.book(202, self.slot_id)
        self.call("DELETE", f"/appointments/{self.appointment_id}", 201)
        status, body = self.call("DELETE", f"/appointments/{self.appointment_id}", 201)
        self.assertEqual((status, body["message"]), (200, "Appointment already cancelled"))
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)

    def test_failed_seat_release_rolls_the_cancel_back(self):
        self.tables["slot_state"].fail_next["update_item"] = 1
        status, _ = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual(status, 500)
        self.assertEqual(self.appointments()[0]["status"], "CONFIRMED")
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)
        status, _ = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})  # repeating works
        self.assertEqual(status, 200)
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 0)

    def test_a_started_appointment_cannot_be_cancelled(self):
        self.rds.execute("UPDATE appointments SET scheduled_start_utc = %s WHERE appointment_id = %s",
                         (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=5), self.appointment_id))
        status, body = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual((status, body["code"]), (409, "ALREADY_STARTED"))

    def test_another_patient_cannot_cancel(self):
        status, body = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 202, {})
        self.assertEqual((status, body["code"]), (404, "APPOINTMENT_NOT_FOUND"))
        self.assertEqual(self.appointments()[0]["status"], "CONFIRMED")

    def test_cancelled_appointment_frees_the_slot_for_a_new_booking(self):
        self.book(202, self.slot_id)
        self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual(self.book(203, self.slot_id)[0], 201)
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 2)


class RefundTests(Harness):
    """Refunds are rows of the RDS refund_ledger, written in the same transaction as the cancellation."""

    def booked(self, hours_ahead, patient=201, fee="300.00"):
        slot_id = self.add_slot(hours_ahead=hours_ahead, fee=fee)
        self.assertEqual(self.book(patient, slot_id)[0], 201)
        return self.appointments(patient=patient)[-1]["appointment_id"]

    def ledger(self):
        return self.rds.rows("SELECT * FROM refund_ledger ORDER BY refund_id")

    def test_cancelling_early_refunds_in_full(self):
        appointment_id = self.booked(72)
        status, body = self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})
        self.assertEqual(status, 200)
        refund = body["appointment"]["refund"]
        self.assertEqual((refund["tier"], refund["percent"], refund["amount"], refund["deduction"]), ("GT_48H", 100.0, 300.0, 0.0))
        [row] = self.ledger()
        self.assertEqual((row["appointment_id"], row["trigger_type"], row["tier"]), (appointment_id, "PATIENT_CANCELLATION", "GT_48H"))
        self.assertEqual(self.events_of("AppointmentCancelled")[0]["refund"]["amount"], 300.0)
        self.assertEqual(self.metrics[-1][2], {"Tier": "GT_48H"})

    def test_tiers_follow_the_notice_given(self):
        for hours, tier, amount in ((30, "24H_TO_48H", 225.0), (10, "6H_TO_24H", 150.0), (3, "LT_6H", 0.0)):
            appointment_id = self.booked(hours, patient=202 + [30, 10, 3].index(hours))
            refund = self.call("POST", f"/appointments/{appointment_id}/cancel", 202 + [30, 10, 3].index(hours), {})[1]["appointment"]["refund"]
            self.assertEqual((refund["tier"], refund["amount"]), (tier, amount), hours)

    def test_preview_before_cancelling(self):
        appointment_id = self.booked(30)
        preview = self.call("GET", f"/appointments/{appointment_id}", 201)[1]["appointment"]["cancellation_preview"]
        self.assertEqual((preview["tier"], preview["refund_percent"], preview["refund_amount"]), ("24H_TO_48H", 75.0, 225.0))

    def test_cancelling_twice_never_refunds_twice(self):
        appointment_id = self.booked(72)
        self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})
        self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})
        self.assertEqual(len(self.ledger()), 1)

    def test_a_failed_cancel_leaves_no_refund_row(self):
        appointment_id = self.booked(72)
        self.tables["slot_state"].fail_next["update_item"] = 1
        self.assertEqual(self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})[0], 500)
        self.assertEqual(self.ledger(), [])

    def test_refund_list_and_total(self):
        first, second = self.booked(72), self.booked(30, patient=201)
        self.call("POST", f"/appointments/{first}/cancel", 201, {})
        self.call("POST", f"/appointments/{second}/cancel", 201, {})
        status, body = self.call("GET", "/patients/me/refunds", 201)
        self.assertEqual(status, 200)
        self.assertEqual(body["total_refunded"], 525.0)
        self.assertEqual(len(body["refunds"]), 2)
        self.assertEqual(body["refunds"][0]["doctor_name"], "Rohit Sharma")
        self.assertEqual(self.call("GET", "/patients/me/refunds", 202)[1]["refunds"], [])  # only your own

    def test_broken_policy_in_parameter_store_falls_back_to_the_default(self):
        self.settings["refund"] = "{not json"
        with mock.patch.dict("os.environ", {"REFUND_POLICY_PARAMETER": "refund"}):
            appointment_id = self.booked(72)
            refund = self.call("POST", f"/appointments/{appointment_id}/cancel", 201, {})[1]["appointment"]["refund"]
        self.assertEqual(refund["percent"], 100.0)


if __name__ == "__main__":
    unittest.main()
