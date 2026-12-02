# Description: Unit tests for SiteMapper.getSite, which raises for a name that is not a queue in schedconfig
import unittest
from typing import Any

from pandaserver.brokerage.SiteMapper import SiteMapper
from pandaserver.srvcore.exceptions import UnknownSiteError
from pandaserver.taskbuffer.SiteSpec import SiteSpec


def _make_site_spec(site_name: str) -> SiteSpec:
    site_spec = SiteSpec()
    site_spec.sitename = site_name
    site_spec.type = "production"
    site_spec.cloud = "US"
    site_spec.status = "online"
    site_spec.ddm_input = {"default": "SOME_DATADISK"}
    site_spec.ddm_output = {"default": "SOME_DATADISK"}
    site_spec.setokens_input = {"default": {}}
    site_spec.setokens_output = {"default": {}}
    site_spec.ddm_endpoints_input = {}
    site_spec.ddm_endpoints_output = {}
    return site_spec


class _FakeTaskBuffer:
    def __init__(self, site_specs: dict[str, SiteSpec]) -> None:
        self.site_specs = site_specs

    def load_resource_types(self) -> list[Any]:
        return []

    def getSiteInfo(self) -> tuple[dict[str, SiteSpec], dict[str, Any]]:
        return self.site_specs, {}

    def get_cloud_list(self) -> list[str]:
        return ["US", "WORLD"]


class TestSiteMapperGetSite(unittest.TestCase):
    def setUp(self) -> None:
        self.site_spec = _make_site_spec("SOME_QUEUE")
        self.site_mapper = SiteMapper(_FakeTaskBuffer({"SOME_QUEUE": self.site_spec}))  # type: ignore[arg-type]

    def test_known_site(self) -> None:
        self.assertTrue(self.site_mapper.checkSite("SOME_QUEUE"))
        self.assertIs(self.site_mapper.getSite("SOME_QUEUE"), self.site_spec)

    def test_unknown_site_raises(self) -> None:
        self.assertFalse(self.site_mapper.checkSite("GONE_QUEUE"))
        with self.assertRaises(UnknownSiteError):
            self.site_mapper.getSite("GONE_QUEUE")

    def test_null_and_unknown_nucleus_raise(self) -> None:
        for site_name in ("NULL", "nucleus:NO_SUCH_NUCLEUS"):
            with self.subTest(site_name=site_name):
                self.assertFalse(self.site_mapper.checkSite(site_name))
                with self.assertRaises(UnknownSiteError):
                    self.site_mapper.getSite(site_name)

    def test_ddm_endpoint_of_unknown_site(self) -> None:
        self.assertIsNone(self.site_mapper.getDdmEndpoint("GONE_QUEUE", "", "managed", "managed"))


if __name__ == "__main__":
    unittest.main()
