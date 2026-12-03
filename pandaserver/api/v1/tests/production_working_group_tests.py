# Description: Unit tests for the working groups with production role the API reads from the FQANs
# of the caller, for killing the jobs of a group and setting their debug mode
import unittest

from pandaserver.api.v1.common import (
    extract_primary_production_working_group,
    extract_production_working_groups,
)

FQANS = [
    "/atlas/Role=NULL",
    "/atlas/usatlas/Role=production",
    "/atlas/phys-hdbs/Role=production",
    "/atlas/perf-muons/Role=production/Capability=NULL",
    "/atlas/lcg1",
]


class TestProductionWorkingGroups(unittest.TestCase):
    def test_all_with_prefixed_variants(self) -> None:
        self.assertEqual(extract_production_working_groups(FQANS), ["phys-hdbs", "gr_phys-hdbs", "perf-muons", "gr_perf-muons"])

    def test_primary_is_the_last_in_short_form(self) -> None:
        self.assertEqual(extract_primary_production_working_group(FQANS), "muons")

    def test_none_without_working_group(self) -> None:
        fqans = ["/atlas/Role=production", "/atlas/usatlas/Role=production"]
        self.assertEqual(extract_production_working_groups(fqans), [])
        self.assertIsNone(extract_primary_production_working_group(fqans))


if __name__ == "__main__":
    unittest.main()
