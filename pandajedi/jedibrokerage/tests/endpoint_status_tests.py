# Description: Unit tests for the check of the DDM endpoints of a site against their downtime status
import unittest
from typing import Any

from pandajedi.jedibrokerage.AtlasBrokerUtils import (
    check_endpoints_with_blacklist,
    get_input_endpoints_unreadable_everywhere,
    get_sites_with_data,
    getSiteInputStorageEndpointMap,
)
from pandaserver.taskbuffer.DdmSpec import DdmSpec
from pandaserver.taskbuffer.SiteSpec import SiteSpec

SITE = "SITE_A"
SCOPE = "default"


def make_endpoint(name: str, endpoint_type: str = "DATADISK", is_local: str = "Y", **status: str) -> dict[str, Any]:
    """An endpoint as DdmSpec.all holds it, with only the keys the checks read"""
    return {"ddm_endpoint_name": name, "type": endpoint_type, "is_local": is_local, "is_tape": "N", "detailed_status": dict(status)}


def make_ddm_spec(*endpoints: dict[str, Any]) -> DdmSpec:
    """The endpoints in their read order: the first one is the default read endpoint (read_lan/0)"""
    ddm_spec = DdmSpec()
    for order, endpoint in enumerate(endpoints, start=1):
        endpoint.setdefault("order_read", order)
        ddm_spec.all[endpoint["ddm_endpoint_name"]] = endpoint
    if endpoints:
        ddm_spec.default_read = endpoints[0]["ddm_endpoint_name"]
    return ddm_spec


def make_site(inputs: list[dict[str, Any]], outputs: list[dict[str, Any]]) -> SiteSpec:
    site_spec = SiteSpec()
    site_spec.sitename = SITE
    site_spec.ddm_endpoints_input = {SCOPE: make_ddm_spec(*inputs)}
    site_spec.ddm_endpoints_output = {SCOPE: make_ddm_spec(*outputs)}
    site_spec.ddm_input = {SCOPE: site_spec.ddm_endpoints_input[SCOPE].default_read}
    return site_spec


def make_site_spec(inputs: list[dict[str, Any]], name: str = SITE) -> SiteSpec:
    """A real SiteSpec, for the code that calls its methods"""
    site_spec = SiteSpec()
    site_spec.sitename = name
    site_spec.ddm_endpoints_input = {SCOPE: make_ddm_spec(*inputs)}
    site_spec.ddm_endpoints_output = {SCOPE: make_ddm_spec(make_endpoint("OUT"))}
    return site_spec


class FakeSiteMapper:
    def __init__(self, *site_specs: SiteSpec) -> None:
        self.site_specs = {site_spec.sitename: site_spec for site_spec in site_specs}

    def checkSite(self, site_name: str) -> bool:
        return site_name in self.site_specs

    def getSite(self, site_name: str) -> SiteSpec:
        return self.site_specs[site_name]

    def is_readable_locally(self, endpoint_name: str) -> bool:
        return True

    def is_readable_remotely(self, endpoint_name: str) -> bool:
        return True


class FakeDDM:
    """Every endpoint holds a complete disk replica"""

    def __init__(self, *endpoints: str) -> None:
        self.endpoints = endpoints

    def listDatasetReplicas(self, dataset_name: str, **kwargs: Any) -> dict[str, list[dict[str, Any]]]:
        return {endpoint: [{"found": 3, "total": 3}] for endpoint in self.endpoints}

    def getSiteProperty(self, endpoint: str, key: str) -> bool:
        return False


def check(site: Any, sites_in_nucleus: list[str] | None = None, remote_source_available: bool = True, **kwargs: Any) -> str | None:
    return check_endpoints_with_blacklist(site, SCOPE, SCOPE, sites_in_nucleus or [], remote_source_available, **kwargs)


class TestCheckEndpointsWithBlacklist(unittest.TestCase):
    def test_all_on(self) -> None:
        site = make_site([make_endpoint("IN", read_lan="ON", write_wan="ON")], [make_endpoint("OUT", write_lan="ON", read_wan="ON")])
        self.assertIsNone(check(site))

    def test_no_status_counts_as_on(self) -> None:
        site = make_site([make_endpoint("IN")], [make_endpoint("OUT")])
        self.assertIsNone(check(site))

    def test_input_read_lan_off(self) -> None:
        site = make_site([make_endpoint("IN", read_lan="OFF")], [make_endpoint("OUT")])
        self.assertIn("criteria=-read_lan_blacklist", check(site) or "")

    def test_input_read_lan_test(self) -> None:
        site = make_site([make_endpoint("IN", read_lan="TEST")], [make_endpoint("OUT")])
        self.assertIn("criteria=-read_lan_blacklist", check(site) or "")

    def test_one_readable_input_is_enough(self) -> None:
        site = make_site([make_endpoint("IN0", read_lan="OFF"), make_endpoint("IN1", read_lan="ON")], [make_endpoint("OUT")])
        self.assertIsNone(check(site))

    def test_input_scope_undefined(self) -> None:
        site = make_site([], [make_endpoint("OUT")])
        site.ddm_endpoints_input = {}
        self.assertIn("criteria=-read_lan_blacklist", check(site) or "")

    def test_output_write_lan_off(self) -> None:
        site = make_site([make_endpoint("IN")], [make_endpoint("OUT", write_lan="OFF")])
        self.assertIn("criteria=-write_lan_blacklist", check(site) or "")

    def test_satellite_input_write_wan_off(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT")])
        self.assertIn("criteria=-write_wan_blacklist", check(site) or "")

    def test_satellite_output_read_wan_off(self) -> None:
        site = make_site([make_endpoint("IN")], [make_endpoint("OUT", read_wan="TEST")])
        self.assertIn("criteria=-read_wan_blacklist", check(site) or "")

    def test_read_lan_reported_before_the_others(self) -> None:
        site = make_site([make_endpoint("IN", read_lan="OFF", write_wan="OFF")], [make_endpoint("OUT", write_lan="OFF", read_wan="OFF")])
        self.assertIn("criteria=-read_lan_blacklist", check(site) or "")

    def test_satellite_without_remote_source(self) -> None:
        site = make_site([make_endpoint("IN")], [make_endpoint("OUT")])
        self.assertIn("criteria=-source_blacklist", check(site, remote_source_available=False) or "")

    def test_nucleus_skips_wan_checks(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT", read_wan="OFF")])
        self.assertIsNone(check(site, sites_in_nucleus=[SITE], remote_source_available=False))

    def test_nucleus_endpoint_without_complete_replica(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT")])
        message = check(site, sites_in_nucleus=[SITE], complete_replica_locations={"ELSEWHERE"})
        self.assertIn("criteria=-write_wan_blacklist", message or "")

    def test_nucleus_endpoint_with_complete_replica(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT")])
        self.assertIsNone(check(site, sites_in_nucleus=[SITE], complete_replica_locations={"IN"}))

    def test_storage_type_filter(self) -> None:
        site = make_site(
            [make_endpoint("IN_DATA", read_lan="OFF"), make_endpoint("IN_SCRATCH", "SCRATCHDISK", read_lan="ON")],
            [make_endpoint("OUT")],
        )
        # the scratch disk can be read, but input would be sent to the data disk, which is down
        self.assertIn("criteria=-write_wan_blacklist", check(site) or "")
        self.assertIn("criteria=-read_lan_blacklist", check(site, storage_type="DATADISK") or "")

    def test_remote_input_read_wan_off(self) -> None:
        site = make_site([make_endpoint("REMOTE", is_local="N", read_lan="ON", read_wan="OFF")], [make_endpoint("OUT")])
        self.assertIn("criteria=-read_lan_blacklist", check(site) or "")

    def test_remote_input_read_lan_off_is_readable(self) -> None:
        site = make_site([make_endpoint("REMOTE", is_local="N", read_lan="OFF", read_wan="ON")], [make_endpoint("OUT")])
        self.assertIsNone(check(site))

    def test_local_down_remote_up(self) -> None:
        site = make_site(
            [make_endpoint("LOCAL", read_lan="OFF", read_wan="OFF"), make_endpoint("REMOTE", is_local="N", read_wan="ON")],
            [make_endpoint("OUT")],
        )
        self.assertIsNone(check(site))

    def test_local_down_remote_of_other_type(self) -> None:
        # the remote endpoint can be read, but input is sent only to endpoints of the default read type
        site = make_site(
            [make_endpoint("LOCAL", read_lan="OFF", write_wan="OFF"), make_endpoint("REMOTE", "SCRATCHDISK", is_local="N")],
            [make_endpoint("OUT")],
        )
        self.assertIn("criteria=-write_wan_blacklist", check(site) or "")

    def test_default_read_cannot_receive_but_next_can(self) -> None:
        site = make_site([make_endpoint("IN0", write_wan="TEST"), make_endpoint("IN1")], [make_endpoint("OUT")])
        self.assertIsNone(check(site))

    def test_receive_judged_on_destination_not_any_endpoint(self) -> None:
        # IN1 could receive, but it is a scratch disk, and the data disk IN0 cannot
        site = make_site([make_endpoint("IN0", write_wan="OFF"), make_endpoint("IN1", "SCRATCHDISK")], [make_endpoint("OUT")])
        self.assertIn("criteria=-write_wan_blacklist", check(site) or "")

    def test_satellite_with_all_input_in_place(self) -> None:
        # the data disk holds complete replicas of all input: jobs read them there and nothing is sent to the site
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT")])
        self.assertIsNone(check(site, sites_in_nucleus=["NUCLEUS_SITE"], storage_type="DATADISK", complete_replica_locations={"IN"}))

    def test_satellite_with_all_input_in_place_without_remote_source(self) -> None:
        site = make_site([make_endpoint("IN")], [make_endpoint("OUT")])
        self.assertIsNone(check(site, remote_source_available=False, complete_replica_locations={"IN"}))

    def test_satellite_with_all_input_at_remote_endpoint(self) -> None:
        site = make_site(
            [make_endpoint("IN", write_wan="OFF"), make_endpoint("REMOTE", is_local="N", read_lan="OFF", read_wan="ON", write_wan="OFF")],
            [make_endpoint("OUT")],
        )
        self.assertIsNone(check(site, complete_replica_locations={"REMOTE"}))

    def test_satellite_with_all_input_at_unreadable_endpoint(self) -> None:
        # jobs cannot read IN0, so its files have to be sent to IN1, which cannot receive them
        site = make_site([make_endpoint("IN0", read_lan="OFF", write_wan="OFF"), make_endpoint("IN1", write_wan="OFF")], [make_endpoint("OUT")])
        self.assertIn("criteria=-write_wan_blacklist", check(site, complete_replica_locations={"IN0"}) or "")

    def test_satellite_with_all_input_on_tape(self) -> None:
        # files on tape are staged to disk first
        tape = make_endpoint("TAPE", "DATATAPE")
        tape["is_tape"] = "Y"
        site = make_site([make_endpoint("IN", write_wan="OFF"), tape], [make_endpoint("OUT")])
        self.assertIn("criteria=-write_wan_blacklist", check(site, complete_replica_locations={"TAPE"}) or "")

    def test_satellite_with_all_input_elsewhere(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT")])
        self.assertIn("criteria=-write_wan_blacklist", check(site, complete_replica_locations={"ELSEWHERE"}) or "")

    def test_satellite_with_all_input_in_place_still_sends_output(self) -> None:
        site = make_site([make_endpoint("IN", write_wan="OFF")], [make_endpoint("OUT", read_wan="OFF")])
        self.assertIn("criteria=-read_wan_blacklist", check(site, complete_replica_locations={"IN"}) or "")


class TestReadableEndpointsInDataLocality(unittest.TestCase):
    def setUp(self) -> None:
        self.site_spec = make_site_spec(
            [make_endpoint("UP"), make_endpoint("LAN_DOWN", read_lan="TEST"), make_endpoint("REMOTE_DOWN", is_local="N", read_wan="OFF")]
        )

    def test_site_input_storage_endpoint_map(self) -> None:
        site_mapper: Any = FakeSiteMapper(self.site_spec)
        self.assertEqual(getSiteInputStorageEndpointMap([SITE], site_mapper, None, None), {SITE: ["UP"]})

    def test_site_input_storage_endpoint_map_without_scope(self) -> None:
        self.site_spec.ddm_endpoints_input = {}
        site_mapper: Any = FakeSiteMapper(self.site_spec)
        self.assertEqual(getSiteInputStorageEndpointMap([SITE], site_mapper, None, None), {})

    def test_sites_with_data(self) -> None:
        site_mapper: Any = FakeSiteMapper(self.site_spec)
        ddm_if: Any = FakeDDM("UP", "LAN_DOWN", "REMOTE_DOWN")
        site_map = get_sites_with_data([SITE], site_mapper, ddm_if, "ds", None, 0, 100)[1]
        assert isinstance(site_map, dict), site_map
        self.assertEqual(set(site_map[SITE]), {"UP"})

    def test_sites_with_data_only_at_down_endpoints(self) -> None:
        site_mapper: Any = FakeSiteMapper(self.site_spec)
        ddm_if: Any = FakeDDM("LAN_DOWN", "REMOTE_DOWN")
        site_map = get_sites_with_data([SITE], site_mapper, ddm_if, "ds", None, 0, 100)[1]
        self.assertEqual(site_map, {})


class TestInputEndpointsUnreadableEverywhere(unittest.TestCase):
    def test_readable_somewhere(self) -> None:
        # R is unreadable at one site, e.g. a remote one with read_wan OFF, but readable at another
        site_endpoints = [(["R", "A"], ["A"]), (["R", "B"], ["R", "B"])]
        self.assertEqual(get_input_endpoints_unreadable_everywhere(site_endpoints), set())

    def test_unreadable_everywhere(self) -> None:
        site_endpoints = [(["R", "A"], ["A"]), (["R"], [])]
        self.assertEqual(get_input_endpoints_unreadable_everywhere(site_endpoints), {"R"})

    def test_no_site(self) -> None:
        self.assertEqual(get_input_endpoints_unreadable_everywhere([]), set())


if __name__ == "__main__":
    unittest.main()
