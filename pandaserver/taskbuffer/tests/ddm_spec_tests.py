# Description: Unit tests for the downtime status of the activities of a DDM endpoint and for the input endpoints jobs can read
import unittest
from typing import Any

from pandaserver.taskbuffer.DdmSpec import (
    ACTIVITY_READ_LAN,
    ACTIVITY_READ_WAN,
    ACTIVITY_WRITE_WAN,
    DdmSpec,
    get_downtime_status,
    get_read_activity,
)
from pandaserver.taskbuffer.SiteSpec import SiteSpec


def make_endpoint(name: str, is_local: str = "Y", is_tape: str = "N", **status: str) -> dict[str, Any]:
    """An endpoint as DdmSpec.all holds it, with only the keys the readability check reads"""
    return {"ddm_endpoint_name": name, "is_local": is_local, "is_tape": is_tape, "detailed_status": dict(status)}


def make_ddm_spec(*endpoints: dict[str, Any]) -> DdmSpec:
    ddm_spec = DdmSpec()
    for endpoint in endpoints:
        ddm_spec.all[endpoint["ddm_endpoint_name"]] = endpoint
    return ddm_spec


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


class TestGetReadActivity(unittest.TestCase):
    def test_local(self) -> None:
        self.assertEqual(get_read_activity({"is_local": "Y"}), ACTIVITY_READ_LAN)

    def test_remote(self) -> None:
        self.assertEqual(get_read_activity({"is_local": "N"}), ACTIVITY_READ_WAN)

    def test_missing_counts_as_local(self) -> None:
        self.assertEqual(get_read_activity({}), ACTIVITY_READ_LAN)


class TestGetReadableEndpoints(unittest.TestCase):
    def test_local_read_lan_down(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("OFF_LAN", read_lan="OFF"), make_endpoint("TEST_LAN", read_lan="TEST"), make_endpoint("ON"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["ON"])

    def test_local_read_wan_down_is_readable(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("LOCAL", read_lan="ON", read_wan="OFF"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["LOCAL"])

    def test_remote_read_wan_down(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("REMOTE", is_local="N", read_lan="ON", read_wan="OFF"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), [])

    def test_remote_read_lan_down_is_readable(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("REMOTE", is_local="N", read_lan="OFF", read_wan="ON"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["REMOTE"])

    def test_tape_is_kept(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("TAPE", is_tape="Y", read_lan="OFF", read_wan="OFF"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["TAPE"])

    def test_no_status_is_readable(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("SITE_VP_DISK"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["SITE_VP_DISK"])

    def test_order_is_kept(self) -> None:
        ddm_spec = make_ddm_spec(make_endpoint("B"), make_endpoint("DOWN", read_lan="OFF"), make_endpoint("A"))
        self.assertEqual(ddm_spec.get_readable_endpoints(), ["B", "A"])


class TestSiteSpecReadableInputEndpoints(unittest.TestCase):
    def test_scope(self) -> None:
        site_spec = SiteSpec()
        site_spec.ddm_endpoints_input = {"default": make_ddm_spec(make_endpoint("UP"), make_endpoint("DOWN", read_lan="OFF"))}
        self.assertEqual(site_spec.get_readable_input_endpoints("default"), ["UP"])

    def test_unknown_scope(self) -> None:
        site_spec = SiteSpec()
        site_spec.ddm_endpoints_input = {"default": make_ddm_spec(make_endpoint("UP"))}
        with self.assertRaises(KeyError):
            site_spec.get_readable_input_endpoints("analysis")


if __name__ == "__main__":
    unittest.main()
