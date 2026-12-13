
import unittest
from simulator.validator import validate_event


def create_valid_event():
    return {
        "event_id": "event-test-001",
        "patient_id": "P-0001",
        "device_id": "D-0001",
        "ts": "2026-10-28T10:00:00+00:00",
        "heart_rate": 80,
        "spo2": 98.0,
        "temperature": 36.8,
        "bp_sys": 120,
        "bp_dia": 80,
        "resp_rate": 16,
        "ward": "cardiologie",
        "battery": 90,
        "scenario": "normal",
    }


class TestValidator(unittest.TestCase):

    def test_valid_event_is_accepted(self):
        valid, message = validate_event(create_valid_event())
        self.assertTrue(valid, message)

    def test_out_of_range_value_is_rejected(self):
        event = create_valid_event()
        event["spo2"] = 150.0

        valid, message = validate_event(event)

        self.assertFalse(valid)
        self.assertIn("spo2", message)

    def test_missing_field_is_rejected(self):
        event = create_valid_event()
        del event["event_id"]

        valid, message = validate_event(event)

        self.assertFalse(valid)
        self.assertIn("Champs manquants", message)

    def test_invalid_timestamp_is_rejected(self):
        event = create_valid_event()
        event["ts"] = "not-a-timestamp"
        valid, message = validate_event(event)
        self.assertFalse(valid)
        self.assertIn("ISO-8601", message)


if __name__ == "__main__":
    unittest.main()
