# Description: Unit tests for the check of the DDM endpoints of a site against their downtime status
import types
import unittest
from typing import Any

from pandajedi.jedibrokerage.AtlasBrokerUtils import check_endpoints_with_blacklist
from pandaserver.taskbuffer.DdmSpec import DdmSpec

SITE = "SITE_A"
SCOPE = "default"


def make_endpoint(name: str, endpoint_type: str = "DATADISK", **status: str) -> dict[str, Any]:
    """An endpoint as DdmSpec.all holds it, with only the keys the check reads"""
    return {"ddm_endpoint_name": name, "type": endpoint_type, "detailed_status": dict(status)}


def make_ddm_spec(*endpoints: dict[str, Any]) -> DdmSpec:
    ddm_spec = DdmSpec()
    for endpoint in endpoints:
        ddm_spec.all[endpoint["ddm_endpoint_name"]] = endpoint
    return ddm_spec


def make_site(inputs: list[dict[str, Any]], outputs: list[dict[str, Any]]) -> Any:
    """Typed as Any since it stands in for SiteSpec"""
    return types.SimpleNamespace(
        sitename=SITE,
        ddm_endpoints_input={SCOPE: make_ddm_spec(*inputs)},
        ddm_endpoints_output={SCOPE: make_ddm_spec(*outputs)},
    )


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
        self.assertIsNone(check(site))
        self.assertIn("criteria=-read_lan_blacklist", check(site, storage_type="DATADISK") or "")


if __name__ == "__main__":
    unittest.main()
