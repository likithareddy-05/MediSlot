"""Reschedule saga: PATCH /appointments/{id} runs infrastructure/statemachines/reschedule-saga.asl.json
(interpreted by AslRunner) with the real saga Lambda for every step.

The appointment is an RDS row (locked with status RESCHEDULING while the saga runs), the seats are
slot-state items in DynamoDB, and every completed reschedule is recorded in the idempotency table.
"""
import unittest
from datetime import datetime, timedelta, timezone

from fakes_workflows import DEFINITION, Harness, shared


class SagaHarness(Harness):
    config = {"maxres": "2", "cutoff": "6", "force": "false"}

    def setUp(self):
        super().setUp()
        self.original = self.add_slot(capacity=2, hours_ahead=72)
        self.target = self.add_slot(capacity=2, hours_ahead=96)
        self.assertEqual(self.book(201, self.original)[0], 201)
        self.appointment_id = self.appointments(patient=201)[0]["appointment_id"]

    def reschedule(self, target=None, patient=201):
        return self.call("PATCH", f"/appointments/{self.appointment_id}", patient,
                         {"target_slot_id": target or self.target})

    def row(self):
        return self.appointments()[0]


class SuccessTests(SagaHarness):
    def test_success_moves_the_appointment_and_both_seats(self):
        status, body = self.reschedule()
        self.assertEqual(status, 200, body)
        row = self.row()
        self.assertEqual((row["slot_id"], row["status"]), (self.target, "CONFIRMED"))
        self.assertEqual(row["scheduled_start_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"), self.slot(self.target)["start_time_utc"])
        self.assertEqual(self.slot(self.original)["booked_count"], 0)
        self.assertEqual(self.slot(self.target)["booked_count"], 1)
        self.assertEqual(body["appointment"]["reschedule_count"], 1)
        self.assertEqual(body["appointment"]["previous_slot_id"], self.original)
        self.assertEqual(body["appointment"]["fee"], 300.0)  # same doctor and consultation: no fee change
        event = self.events_of("AppointmentRescheduled")[0]
        self.assertEqual((event["from_slot_id"], event["to_slot_id"], event["reschedule_count"]),
                         (self.original, self.target, 1))
        self.assertEqual(self.events_of("SlotSeatFreed")[-1]["slot_id"], self.original)
        record = [i for i in self.tables["idempotency"].all() if i["status"] == "RESCHEDULED"]
        self.assertEqual(len(record), 1)
        self.assertNotIn("expires_at", record[0])  # it counts towards the limit for good

    def test_at_most_two_reschedules(self):
        third = self.add_slot(capacity=2, hours_ahead=120)
        self.assertEqual(self.reschedule(self.target)[0], 200)
        self.assertEqual(self.reschedule(third)[0], 200)
        status, body = self.reschedule(self.original)
        self.assertEqual((status, body["code"]), (409, "RESCHEDULE_LIMIT_REACHED"))
        self.assertEqual(self.row()["slot_id"], third)

    def test_reschedules_in_the_same_millisecond_are_counted_separately(self):
        from unittest import mock
        import booking_domain as bd
        third = self.add_slot(capacity=2, hours_ahead=120)
        with mock.patch.object(bd.time, "time", lambda: 1796126541.957):  # a fast runner: same clock reading
            self.assertEqual(self.reschedule(self.target)[0], 200)
            self.assertEqual(self.reschedule(third)[0], 200)
            status, body = self.reschedule(self.original)
        self.assertEqual((status, body.get("code")), (409, "RESCHEDULE_LIMIT_REACHED"))

    def test_limit_is_configurable(self):
        self.settings["maxres"] = "1"
        self.assertEqual(self.reschedule()[0], 200)
        self.assertEqual(self.reschedule(self.original)[1]["code"], "RESCHEDULE_LIMIT_REACHED")


class RuleTests(SagaHarness):
    def test_not_within_six_hours_of_the_start(self):
        soon = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=5)
        self.rds.execute("UPDATE appointments SET scheduled_start_utc = %s, scheduled_end_utc = %s",
                         (soon, soon + timedelta(hours=1)))
        self.assertEqual(self.reschedule()[1]["code"], "RESCHEDULE_TOO_LATE")

    def test_target_must_be_the_same_doctor_and_consultation(self):
        other = self.add_slot(doctor_id=101, ctype=2, capacity=1, hours_ahead=90, fee="1200.00")
        self.assertEqual(self.reschedule(other)[1]["code"], "DIFFERENT_DOCTOR")

    def test_full_target_is_refused_and_nothing_changes(self):
        self.book(202, self.target)
        self.book(203, self.target)
        status, body = self.reschedule()
        self.assertEqual((status, body["code"]), (409, "SLOT_FULL"))
        self.assertEqual((self.row()["slot_id"], self.row()["status"]), (self.original, "CONFIRMED"))

    def test_target_filling_up_after_the_api_check_ends_the_saga_with_nothing_changed(self):
        original_claim = shared.claim_seat

        def full_by_now(slot_id):
            if slot_id == self.target:
                self.tables["slot_state"].update_item(Key={"slot_id": self.target}, UpdateExpression="SET booked_count = :c",
                                                      ExpressionAttributeValues={":c": 2})
            return original_claim(slot_id)

        from unittest import mock
        with mock.patch.object(shared, "claim_seat", full_by_now):
            status, body = self.reschedule()
        self.assertEqual((status, body["code"]), (409, "SLOT_FULL"))
        row = self.row()
        self.assertEqual((row["slot_id"], row["status"]), (self.original, "CONFIRMED"))  # lock released
        self.assertEqual(self.slot(self.original)["booked_count"], 1)

    def test_another_patient_cannot_reschedule_my_appointment(self):
        self.assertEqual(self.reschedule(patient=202)[1]["code"], "APPOINTMENT_NOT_FOUND")

    def test_cancel_is_refused_while_a_reschedule_holds_the_lock(self):
        self.rds.execute("UPDATE appointments SET status = 'RESCHEDULING'")
        status, body = self.call("POST", f"/appointments/{self.appointment_id}/cancel", 201, {})
        self.assertEqual((status, body["code"]), (409, "RESCHEDULE_IN_PROGRESS"))
        self.assertEqual(self.reschedule()[1]["code"], "RESCHEDULE_IN_PROGRESS")

    def test_an_abandoned_lock_is_taken_over(self):
        old = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=10)
        self.rds.execute("UPDATE appointments SET status = 'RESCHEDULING', updated_at = %s", (old,))
        self.assertEqual(self.reschedule()[0], 200)
        self.assertEqual(self.row()["status"], "CONFIRMED")


class CompensationTests(SagaHarness):
    def test_forced_release_failure_runs_compensation_and_keeps_exactly_one_appointment(self):
        self.settings["force"] = "true"
        status, body = self.reschedule()
        self.assertEqual((status, body["code"]), (409, "RESCHEDULE_COMPENSATED"))
        history = self.sfn.last()["history"]
        for step in ("CompensateRevertAppointment", "CompensateReleaseTarget", "MarkCompensated"):
            self.assertIn(step, history)
        row = self.row()
        self.assertEqual((row["slot_id"], row["status"]), (self.original, "CONFIRMED"))
        self.assertEqual(self.slot(self.original)["booked_count"], 1)
        self.assertEqual(self.slot(self.target)["booked_count"], 0)
        self.assertEqual(len(self.appointments()), 1)
        self.assertEqual(self.metric_total("ReschedulesCompensated"), 1)
        self.assertEqual([i for i in self.tables["idempotency"].all() if i["status"] == "RESCHEDULED"], [])

    def test_a_real_storage_failure_during_the_release_is_compensated_too(self):
        original_release = shared.release_seat

        def failing(slot_id):
            if slot_id == self.original:
                return None
            return original_release(slot_id)

        from unittest import mock
        with mock.patch.object(shared, "release_seat", failing):
            status, body = self.reschedule()
        self.assertEqual(body["code"], "RESCHEDULE_COMPENSATED")
        self.assertEqual(self.row()["slot_id"], self.original)
        self.assertEqual(self.slot(self.target)["booked_count"], 0)

    def test_after_a_compensated_attempt_the_same_reschedule_succeeds(self):
        self.settings["force"] = "true"
        self.reschedule()
        self.settings["force"] = "false"
        status, body = self.reschedule()
        self.assertEqual(status, 200, body)
        self.assertEqual(body["appointment"]["reschedule_count"], 1)  # the compensated attempt does not count


class StateMachineDefinitionTests(unittest.TestCase):
    def test_every_transition_points_at_a_state(self):
        states = DEFINITION["States"]
        for name, spec in states.items():
            targets = [spec.get("Next")] + [c["Next"] for c in spec.get("Catch", [])]
            for target in filter(None, targets):
                self.assertIn(target, states, f"{name} -> {target}")

    def test_release_failure_is_routed_to_the_compensation_branch(self):
        release = DEFINITION["States"]["ReleaseOriginalSeat"]
        self.assertEqual(release["Catch"][0]["Next"], "CompensateRevertAppointment")
        self.assertEqual(DEFINITION["States"]["CompensateRevertAppointment"]["Next"], "CompensateReleaseTarget")
        self.assertEqual(DEFINITION["States"]["SwitchAppointment"]["Catch"][0]["Next"], "CompensateReleaseTarget")

    def test_non_idempotent_steps_only_retry_errors_raised_before_the_lambda_ran(self):
        for name in ("ClaimTargetSeat", "ReleaseOriginalSeat", "CompensateReleaseTarget"):
            for rule in DEFINITION["States"][name]["Retry"]:
                self.assertNotIn("States.ALL", rule["ErrorEquals"], name)


if __name__ == "__main__":
    unittest.main()
