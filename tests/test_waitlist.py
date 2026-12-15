"""Waitlists and hold offers (DynamoDB waitlists / offers tables, seat counter in slot-state).

Invariant checked throughout: every live offer owns exactly one counted seat, so a slot never has
more booked seats + live offers than its capacity, and one freed seat is never offered twice.
"""
import json
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from fakes_workflows import Harness, make_event, shared, wd


class WaitlistHarness(Harness):
    config = {"hold": "15", "maxwl": "5"}

    def setUp(self):
        super().setUp()
        self.slot_id = self.add_slot(capacity=1)
        self.assertEqual(self.book(201, self.slot_id)[0], 201)   # the slot is now full
        self.holder = self.appointments(patient=201)[0]["appointment_id"]

    def join(self, patient, slot_id=None):
        return self.call("POST", f"/slots/{slot_id or self.slot_id}/waitlist", patient)

    def leave(self, patient, slot_id=None):
        return self.call("DELETE", f"/slots/{slot_id or self.slot_id}/waitlist", patient)

    def free_the_seat(self):
        """The holder cancels; the SlotSeatFreed event goes through SQS to the waitlist worker."""
        self.assertEqual(self.call("POST", f"/appointments/{self.holder}/cancel", 201, {})[0], 200)
        event = {"detail-type": "SlotSeatFreed", "detail": self.events_of("SlotSeatFreed")[-1]}
        result = wd.seat_freed_handler({"Records": [{"messageId": "m1", "body": json.dumps(event)}]}, None)
        self.assertEqual(result["batchItemFailures"], [])

    def live(self):
        return self.offers(self.slot_id, "OFFERED")

    def assert_seats_consistent(self):
        slot = self.slot(self.slot_id)
        confirmed = len(self.appointments(status="CONFIRMED"))
        self.assertEqual(slot["booked_count"], confirmed + len(self.live()))
        self.assertLessEqual(slot["booked_count"], slot["capacity"])


class JoinAndLeaveTests(WaitlistHarness):
    def test_join_a_full_slot(self):
        status, body = self.join(202)
        self.assertEqual(status, 201, body)
        self.assertEqual((body["status"], body["position"]), ("WAITING", 1))
        self.assertEqual(self.join(203)[1]["position"], 2)
        entry = self.entries(self.slot_id)[0]
        self.assertEqual(entry["queue_slot"], f"{self.slot_id}#WAITING")  # in the sparse WaitingQueueIndex
        self.assertEqual(self.events_of("WaitlistJoined")[0]["position"], 1)

    def test_joining_twice_returns_the_same_entry(self):
        first = self.join(202)[1]
        status, body = self.join(202)
        self.assertEqual((status, body["entry_id"]), (200, first["entry_id"]))
        self.assertEqual(len(self.entries()), 1)

    def test_join_rules(self):
        free = self.add_slot(capacity=2, hours_ahead=100)
        self.assertEqual(self.join(202, free)[1]["code"], "SLOT_NOT_FULL")
        self.assertEqual(self.join(201)[1]["code"], "ALREADY_BOOKED")
        self.assertEqual(self.join(202, "102#4#20991231T000000Z")[1]["code"], "SLOT_NOT_FOUND")

    def test_at_most_five_waitlists(self):
        for i in range(5):
            slot_id = self.add_slot(capacity=1, hours_ahead=100 + i * 24, doctor_id=101, ctype=2, fee="1200.00")
            self.book(203 + (i % 2), slot_id)
            self.assertEqual(self.join(202, slot_id)[0], 201)
        status, body = self.join(202)
        self.assertEqual((status, body["code"]), (409, "WAITLIST_LIMIT_REACHED"))

    def test_leave(self):
        self.join(202)
        status, _ = self.leave(202)
        self.assertEqual(status, 200)
        entry = self.entries()[0]
        self.assertEqual(entry["status"], "LEFT")
        self.assertNotIn("queue_slot", entry)
        self.assertEqual(self.leave(202)[1]["code"], "NOT_ON_WAITLIST")

    def test_list_my_waitlists(self):
        self.join(202)
        status, body = self.call("GET", "/patients/me/waitlists", 202)
        self.assertEqual(status, 200)
        self.assertEqual(len(body["waitlists"]), 1)
        listed = body["waitlists"][0]
        self.assertEqual((listed["slot_id"], listed["position"], listed["doctor_name"]), (self.slot_id, 1, "Rohit Sharma"))
        self.assertIsNone(listed["offer"])


class OfferTests(WaitlistHarness):
    def test_freed_seat_is_offered_to_the_first_in_line(self):
        self.join(202)
        self.join(203)
        self.free_the_seat()
        live = self.live()
        self.assertEqual(len(live), 1)
        self.assertEqual(live[0]["patient_id"], "202")
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)   # the seat stays held for the offer
        self.assertEqual([e["status"] for e in self.entries()], ["OFFERED", "WAITING"])
        self.assertEqual(self.events_of("WaitlistOfferIssued")[0]["patient_id"], 202)
        self.assert_seats_consistent()

    def test_held_seat_cannot_be_booked_by_anybody_else(self):
        self.join(202)
        self.free_the_seat()
        status, body = self.book(204, self.slot_id)
        self.assertEqual((status, body["code"]), (409, "SLOT_FULL"))

    def test_accepting_creates_the_appointment(self):
        self.join(202)
        self.free_the_seat()
        offer_id = self.live()[0]["offer_id"]
        status, body = self.call("POST", f"/waitlist-offers/{offer_id}/accept", 202)
        self.assertEqual(status, 201, body)
        self.assertEqual(body["appointment"]["status"], "CONFIRMED")
        self.assertEqual(len(self.appointments(patient=202, status="CONFIRMED")), 1)
        self.assertEqual(self.offers(self.slot_id)[0]["status"], "ACCEPTED")
        self.assertEqual(self.entries()[0]["status"], "PROMOTED")
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)
        self.assertEqual(self.events_of("AppointmentBooked")[-1]["booked_via"], "WAITLIST_OFFER")
        again = self.call("POST", f"/waitlist-offers/{offer_id}/accept", 202)
        self.assertEqual(again[0], 200)
        self.assertEqual(len(self.appointments(patient=202)), 1)
        self.assert_seats_consistent()

    def test_only_the_offered_patient_can_accept(self):
        self.join(202)
        self.free_the_seat()
        offer_id = self.live()[0]["offer_id"]
        status, body = self.call("POST", f"/waitlist-offers/{offer_id}/accept", 203)
        self.assertEqual((status, body["code"]), (404, "OFFER_NOT_FOUND"))

    def test_expired_offer_passes_the_seat_to_the_next_patient(self):
        self.join(202)
        self.join(203)
        self.free_the_seat()
        later = datetime.now(timezone.utc) + timedelta(minutes=16)
        summary = wd.sweep(later)
        self.assertEqual(summary["offers_expired"], 1)
        live = self.live()
        self.assertEqual([o["patient_id"] for o in live], ["203"])
        self.assertEqual([e["status"] for e in self.entries()], ["EXPIRED", "OFFERED"])
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 1)
        self.assertEqual(self.events_of("WaitlistOfferExpired")[0]["patient_id"], 202)
        with mock.patch.object(wd, "_utcnow", lambda: later):
            status, body = self.call("POST", f"/waitlist-offers/{self.offers(self.slot_id, 'EXPIRED')[0]['offer_id']}/accept", 202)
        self.assertEqual((status, body["code"]), (409, "OFFER_NOT_LIVE"))

    def test_expired_offer_with_nobody_left_frees_the_seat(self):
        self.join(202)
        self.free_the_seat()
        wd.sweep(datetime.now(timezone.utc) + timedelta(minutes=16))
        self.assertEqual(self.slot(self.slot_id)["booked_count"], 0)
        self.assertEqual(self.book(204, self.slot_id)[0], 201)

    def test_leaving_with_a_live_offer_declines_it_and_passes_the_seat_on(self):
        self.join(202)
        self.join(203)
        self.free_the_seat()
        status, body = self.leave(202)
        self.assertIn("declined", body["message"])
        self.assertEqual(self.offers(self.slot_id, "DECLINED")[0]["patient_id"], "202")
        self.assertEqual([o["patient_id"] for o in self.live()], ["203"])
        self.assert_seats_consistent()

    def test_concurrent_workers_never_offer_one_seat_twice(self):
        for patient in (202, 203, 204):
            self.join(patient)
        self.call("POST", f"/appointments/{self.holder}/cancel", 201, {})
        threads = [threading.Thread(target=wd.promote_slot, args=(self.slot_id,)) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(self.live()), 1)
        self.assert_seats_consistent()

    def test_lost_event_is_caught_by_the_sweeper(self):
        self.join(202)
        # The immediate offer after the cancel fails and the SlotSeatFreed event is never processed.
        with mock.patch.object(wd, "promote_slot", side_effect=RuntimeError("down")):
            self.assertEqual(self.call("POST", f"/appointments/{self.holder}/cancel", 201, {})[0], 200)
        self.assertEqual(self.live(), [])
        wd.sweep()
        self.assertEqual([o["patient_id"] for o in self.live()], ["202"])

    def test_doctor_cancelling_the_slot_closes_the_waitlist(self):
        self.join(202)
        self.join(203)
        self.free_the_seat()
        shared.close_slot(self.slot_id)
        shared.close_waitlist(self.slot_id, datetime.now(timezone.utc))
        self.assertEqual(self.live(), [])
        self.assertEqual({e["status"] for e in self.entries()}, {"CLOSED"})

    def test_started_slot_closes_its_line(self):
        self.join(202)
        start = datetime.fromisoformat(self.slot(self.slot_id)["start_time_utc"].replace("Z", "+00:00"))
        wd.sweep(start + timedelta(minutes=1))
        self.assertEqual(self.entries()[0]["status"], "CLOSED")

    def test_failed_sqs_message_is_reported_for_retry(self):
        bad = {"Records": [{"messageId": "m9", "body": "not json"}]}
        self.assertEqual(wd.seat_freed_handler(bad, None)["batchItemFailures"], [{"itemIdentifier": "m9"}])


if __name__ == "__main__":
    unittest.main()
