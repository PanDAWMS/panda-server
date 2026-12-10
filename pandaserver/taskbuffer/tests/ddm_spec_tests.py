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


def make_destination_spec(*endpoints: dict[str, Any], default_read: str | None = "IN0") -> DdmSpec:
    """Endpoints with a type and an order_read; the default read endpoint is read_lan/0"""
    ddm_spec = make_ddm_spec(*endpoints)
    ddm_spec.default_read = default_read
    return ddm_spec


def endpoint_at(order: int, name: str, endpoint_type: str = "DATADISK", **kwargs: Any) -> dict[str, Any]:
    status = {key: value for key, value in kwargs.items() if key not in ("is_local", "is_tape")}
    endpoint = make_endpoint(name, is_local=kwargs.get("is_local", "Y"), is_tape=kwargs.get("is_tape", "N"), **status)
    endpoint["type"] = endpoint_type
    endpoint["order_read"] = order
    return endpoint


class TestGetTransferDestination(unittest.TestCase):
    def test_default_read(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0"), endpoint_at(2, "IN1"))
        self.assertEqual(ddm_spec.get_transfer_destination(), "IN0")

    def test_default_read_not_readable(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0", read_lan="OFF"), endpoint_at(2, "IN1"))
        self.assertEqual(ddm_spec.get_transfer_destination(), "IN1")

    def test_default_read_cannot_receive(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0", write_wan="TEST"), endpoint_at(2, "IN1"))
        self.assertEqual(ddm_spec.get_transfer_destination(), "IN1")

    def test_default_read_with_read_wan_off(self) -> None:
        # a local endpoint is read over LAN, so read_wan does not matter
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0", read_wan="OFF"), endpoint_at(2, "IN1"))
        self.assertEqual(ddm_spec.get_transfer_destination(), "IN0")

    def test_other_type_and_tape_are_skipped(self) -> None:
        ddm_spec = make_destination_spec(
            endpoint_at(1, "IN0", read_lan="OFF"),
            endpoint_at(2, "SCRATCH", "SCRATCHDISK"),
            endpoint_at(3, "TAPE", is_tape="Y"),
            endpoint_at(4, "IN3"),
        )
        self.assertEqual(ddm_spec.get_transfer_destination(), "IN3")

    def test_remote_judged_by_read_wan(self) -> None:
        ddm_spec = make_destination_spec(
            endpoint_at(1, "IN0", read_lan="OFF"),
            endpoint_at(2, "REMOTE_DOWN", is_local="N", read_lan="ON", read_wan="OFF"),
            endpoint_at(3, "REMOTE_UP", is_local="N", read_lan="OFF", read_wan="ON"),
        )
        self.assertEqual(ddm_spec.get_transfer_destination(), "REMOTE_UP")

    def test_read_order_not_insertion_order(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(3, "LATE"), endpoint_at(1, "IN0", read_lan="OFF"), endpoint_at(2, "EARLY"))
        self.assertEqual(ddm_spec.get_transfer_destination(), "EARLY")

    def test_none_can_serve(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0", read_lan="OFF"), endpoint_at(2, "IN1", write_wan="OFF"))
        self.assertIsNone(ddm_spec.get_transfer_destination())

    def test_no_default_read(self) -> None:
        ddm_spec = make_destination_spec(endpoint_at(1, "IN0"), default_read=None)
        self.assertIsNone(ddm_spec.get_transfer_destination())

    def test_site_spec(self) -> None:
        site_spec = SiteSpec()
        site_spec.ddm_endpoints_input = {"default": make_destination_spec(endpoint_at(1, "IN0", read_lan="TEST"), endpoint_at(2, "IN1"))}
        self.assertEqual(site_spec.get_input_transfer_destination("default"), "IN1")
        with self.assertRaises(KeyError):
            site_spec.get_input_transfer_destination("analysis")


if __name__ == "__main__":
    unittest.main()
