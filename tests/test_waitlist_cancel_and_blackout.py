"""Waitlist rules added in December 2026.

1. Cancel cut-off: when patients are WAITING for a slot, the booked patient can only cancel at
   least 3 hours before the start; the freed seat is then offered to the FIRST patient in line
   straight away, and that patient is e-mailed (WaitlistOfferIssued).
2. Blackout: when the doctor blacks out a day, every patient on the waitlists of that day's slots
   is removed from the line and e-mailed (WaitlistClosed, reason DOCTOR_BLACKOUT), and every booked
   patient is e-mailed that the appointment was cancelled because of the blackout.
"""
import json
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from fakes_workflows import nt, wd  # noqa: I001 (sets up paths and stubs)
import medislot_shared as shared
from test_doctor_changes import DoctorHarness

TZ = ZoneInfo("Asia/Kolkata")
TODAY = datetime.now(TZ).date()


def deliver(harness, *kinds):
    """Send every captured bus event of these kinds through the notification Lambda (as SQS would)."""
    records = [{"messageId": f"m{i}", "body": json.dumps({"source": "medislot.booking", "detail-type": kind,
                                                            "detail": detail})}
               for i, (kind, detail) in enumerate((k, d) for k in kinds for d in harness.events_of(k))]
    harness.assertEqual(nt.event_handler({"Records": records}, None), {"batchItemFailures": []})


class CancelCutoffTests(DoctorHarness):
    config = {"hold": "15", "maxwl": "5"}

    def slot_with_line(self, hours, waiting=(202, 203)):
        slot_id = self.doctor_slot(hours=hours, capacity=1)
        [appointment_id] = self.booked(slot_id, 201)
        for patient in waiting:
            self.assertEqual(self.call("POST", f"/slots/{slot_id}/waitlist", patient)[0], 201)
        return slot_id, appointment_id

    def cancel(self, appointment_id, patient=201):
        return self.call("POST", f"/appointments/{appointment_id}/cancel", patient, {})

    def test_cancel_within_3_hours_is_refused_when_patients_are_waiting(self):
        slot_id, appointment_id = self.slot_with_line(hours=2)
        status, body = self.cancel(appointment_id)
        self.assertEqual((status, body["code"]), (409, "CANCEL_CUTOFF_WAITLIST"), body)
        self.assertEqual(self.status_of(appointment_id)["status"], "CONFIRMED")
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)
        self.assertEqual(self.offers(slot_id), [])
        preview = self.call("GET", f"/appointments/{appointment_id}", 201)[1]["appointment"]["cancellation_preview"]
        self.assertEqual((preview["cancellable"], preview["code"]), (False, "CANCEL_CUTOFF_WAITLIST"))

    def test_cancel_within_3_hours_is_allowed_without_a_waitlist(self):
        _, appointment_id = self.slot_with_line(hours=2, waiting=())
        self.assertEqual(self.cancel(appointment_id)[0], 200)
        self.assertEqual(self.status_of(appointment_id)["status"], "CANCELLED_BY_PATIENT")

    def test_cutoff_hours_come_from_the_optional_setting(self):
        self.settings["wlcut"] = "1"
        import os
        os.environ["WAITLIST_CANCEL_CUTOFF_HOURS_PARAMETER"] = "wlcut"
        self.addCleanup(os.environ.pop, "WAITLIST_CANCEL_CUTOFF_HOURS_PARAMETER", None)
        _, appointment_id = self.slot_with_line(hours=2)
        self.assertEqual(self.cancel(appointment_id)[0], 200)

    def test_cancel_3_hours_or_more_before_offers_the_seat_to_the_first_in_line_and_emails_them(self):
        slot_id, appointment_id = self.slot_with_line(hours=5)
        status, body = self.cancel(appointment_id)
        self.assertEqual(status, 200, body)
        live = self.offers(slot_id, "OFFERED")
        self.assertEqual([o["patient_id"] for o in live], ["202"])          # first in line only
        self.assertEqual(self.slot(slot_id)["booked_count"], 1)             # the seat is held for 202
        self.assertEqual([e["patient_id"] for e in self.events_of("WaitlistOfferIssued")], [202])
        # The SlotSeatFreed worker runs afterwards and must not offer the seat again.
        event = {"detail-type": "SlotSeatFreed", "detail": self.events_of("SlotSeatFreed")[-1]}
        wd.seat_freed_handler({"Records": [{"messageId": "x", "body": json.dumps(event)}]}, None)
        self.assertEqual(len(self.offers(slot_id, "OFFERED")), 1)
        deliver(self, "WaitlistOfferIssued")
        [mail] = self.sns.of_type("WAITLIST_OFFER_ISSUED")
        self.assertEqual(mail["recipient_id"], "202")
        self.assertIn("being held for you", mail["body"])


class BlackoutWaitlistTests(DoctorHarness):
    config = {"hold": "15", "maxwl": "5"}

    def setUp(self):
        super().setUp()
        self.day = TODAY + timedelta(days=3)
        start = datetime.combine(self.day, time(10, 0), TZ)
        self.full = self.doctor_slot(start=start, capacity=1)
        [self.appointment_id] = self.booked(self.full, 201)
        for patient in (202, 203):
            self.assertEqual(self.call("POST", f"/slots/{self.full}/waitlist", patient)[0], 201)
        self.other_day = self.doctor_slot(start=start + timedelta(days=1), capacity=1)
        self.booked(self.other_day, 204)
        self.assertEqual(self.call("POST", f"/slots/{self.other_day}/waitlist", 205)[0], 201)

    def blackout(self):
        status, body = self.doctor_call("POST", "/doctors/me/blackouts",
                                        {"blackout_date": self.day.isoformat(), "reason": "Leave"})
        self.assertEqual(status, 201, body)
        return body

    def test_waitlisted_patients_are_removed_and_notified_and_the_booked_patient_is_notified(self):
        body = self.blackout()
        self.assertEqual((body["appointments_cancelled"], body["waitlist_patients_removed"]), (1, 2))
        self.assertEqual({e["status"] for e in self.entries(self.full)}, {"CLOSED"})
        self.assertEqual({e["status"] for e in self.entries(self.other_day)}, {"WAITING"})  # other days untouched
        closed = self.events_of("WaitlistClosed")
        self.assertEqual(sorted(e["patient_id"] for e in closed), [202, 203])
        self.assertEqual({e["reason"] for e in closed}, {"DOCTOR_BLACKOUT"})
        [cancelled] = self.events_of("AppointmentCancelled")
        self.assertEqual((cancelled["patient_id"], cancelled["reason"]), (201, "DOCTOR_BLACKOUT"))

        deliver(self, "WaitlistClosed", "AppointmentCancelled")
        removed = self.sns.of_type("WAITLIST_CLOSED")
        self.assertEqual(sorted(m["recipient_id"] for m in removed), ["202", "203"])
        self.assertIn("blackout day", removed[0]["body"])
        self.assertIn("removed from its waitlist", removed[0]["body"])
        [booked] = self.sns.of_type("APPOINTMENT_CANCELLED_BY_DOCTOR")
        self.assertEqual(booked["recipient_id"], "201")
        self.assertIn("blackout day", booked["body"])
        self.assertIn("full refund", booked["body"])

    def test_a_patient_holding_an_offer_is_removed_and_told_the_seat_was_released(self):
        # 201 cancels early: 202 now holds the seat (OFFERED), 203 still waits.
        self.assertEqual(self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})[0], 200)
        self.assertEqual([o["patient_id"] for o in self.offers(self.full, "OFFERED")], ["202"])
        body = self.blackout()
        self.assertEqual(body["waitlist_patients_removed"], 2)
        self.assertEqual(self.offers(self.full, "OFFERED"), [])
        self.assertEqual({e["status"] for e in self.entries(self.full)}, {"CLOSED"})
        by_patient = {e["patient_id"]: e for e in self.events_of("WaitlistClosed")}
        self.assertTrue(by_patient[202]["had_offer"])
        self.assertFalse(by_patient[203]["had_offer"])
        deliver(self, "WaitlistClosed")
        mail = {m["recipient_id"]: m["body"] for m in self.sns.of_type("WAITLIST_CLOSED")}
        self.assertIn("held for you has been released", mail["202"])
        self.assertNotIn("held for you", mail["203"])

    def test_an_unbooked_slot_with_a_line_is_deleted_and_its_line_notified(self):
        # 201 cancels and 202, 203 leave the line, then 206 joins: booked_count is 0 again but 206 waits
        # (as when the SlotSeatFreed event has not been processed yet).
        self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.call("DELETE", f"/slots/{self.full}/waitlist", 202)
        self.call("DELETE", f"/slots/{self.full}/waitlist", 203)
        self.assertEqual(self.slot(self.full)["booked_count"], 0)
        shared.add_entry(self.full, 206, datetime.now(TZ))
        body = self.blackout()
        self.assertEqual((body["slots_deleted"], body["waitlist_patients_removed"]), (1, 1))
        self.assertIsNone(self.slot(self.full))
        self.assertEqual([e["patient_id"] for e in self.events_of("WaitlistClosed")], [206])

    def test_cancel_slot_also_notifies_the_line_with_its_own_reason(self):
        status, _ = self.doctor_call("DELETE", f"/doctors/me/slots/{self.full.replace('#', '%23')}")
        self.assertEqual(status, 200)
        closed = self.events_of("WaitlistClosed")
        self.assertEqual({e["reason"] for e in closed}, {"SLOT_CANCELLED"})
        deliver(self, "WaitlistClosed")
        body = self.sns.of_type("WAITLIST_CLOSED")[0]["body"]
        self.assertIn("cancelled the appointment slot you were waiting for", body)
        self.assertNotIn("blackout", body)

    def test_a_second_run_notifies_nobody_twice(self):
        self.blackout()
        self.doctor_call("DELETE", f"/doctors/me/slots/{self.full.replace('#', '%23')}")
        self.assertEqual(len(self.events_of("WaitlistClosed")), 2)
