# Description: Unit tests for the downtime status of the activities of a DDM endpoint
import unittest

from pandaserver.taskbuffer.DdmSpec import (
    ACTIVITY_READ_LAN,
    ACTIVITY_WRITE_WAN,
    get_downtime_status,
)


class TestGetDowntimeStatus(unittest.TestCase):
    def test_off(self) -> None:
        self.assertEqual(get_downtime_status({ACTIVITY_READ_LAN: "OFF"}, ACTIVITY_READ_LAN), "OFF")

    def test_test(self) -> None:
        self.assertEqual(get_downtime_status({ACTIVITY_READ_LAN: "TEST"}, ACTIVITY_READ_LAN), "TEST")

    def test_on(self) -> None:
        self.assertIsNone(get_downtime_status({ACTIVITY_READ_LAN: "ON"}, ACTIVITY_READ_LAN))

    def test_other_activity_down(self) -> None:
        self.assertIsNone(get_downtime_status({ACTIVITY_WRITE_WAN: "OFF"}, ACTIVITY_READ_LAN))

    def test_empty(self) -> None:
        self.assertIsNone(get_downtime_status({}, ACTIVITY_READ_LAN))

    def test_none(self) -> None:
        self.assertIsNone(get_downtime_status(None, ACTIVITY_READ_LAN))


if __name__ == "__main__":
    unittest.main()
