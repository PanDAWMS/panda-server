# Description: Unit tests for CoreUtils.get_production_working_groups and select_working_group, which
# tell the working groups a submitter holds the production role of and the one a task may take
import unittest
from typing import Any

from pandaserver.srvcore.CoreUtils import (
    get_production_working_groups,
    select_working_group,
)

HIGGS = "/atlas/phys-higgs/Role=production"
SUSY = "/atlas/phys-susy/Role=production"


class TestGetProductionWorkingGroups(unittest.TestCase):
    def test_in_order_without_duplicates(self) -> None:
        fqans = ["/atlas/Role=NULL", SUSY, "/atlas/perf-muons/Role=production/Capability=NULL", SUSY]
        self.assertEqual(get_production_working_groups(fqans), ["phys-susy", "perf-muons"])

    def test_vo_production_and_usatlas_left_out(self) -> None:
        fqans = ["/atlas/Role=production", "/atlas/usatlas/Role=production", "/atlas/lcg1", "/atlas/phys-higgs/Role=NULL"]
        self.assertEqual(get_production_working_groups(fqans), [])


class TestSelectWorkingGroup(unittest.TestCase):
    def test_official_named(self) -> None:
        self.assertEqual(select_working_group([HIGGS, SUSY], {"official": True, "workingGroup": "phys-susy"}), ("phys-susy", None))

    def test_official_named_spelled_otherwise(self) -> None:
        self.assertEqual(select_working_group([HIGGS], {"official": True, "workingGroup": "Phys-Higgs"}), ("phys-higgs", None))

    def test_official_named_not_held(self) -> None:
        working_group, message = select_working_group([HIGGS], {"official": True, "workingGroup": "phys-susy", "taskName": "group.phys-higgs.x/"})
        self.assertIsNone(working_group)
        self.assertIn("phys-susy given by workingGroup", message or "")

    def test_official_from_output_name(self) -> None:
        for task_name in ["group.phys-susy.test/", "group25.phys-susy.test/"]:
            with self.subTest(task_name=task_name):
                self.assertEqual(select_working_group([HIGGS, SUSY], {"official": True, "taskName": task_name}), ("phys-susy", None))

    def test_official_output_name_not_held(self) -> None:
        working_group, message = select_working_group([HIGGS], {"official": True, "taskName": "group.phys-susy.test/"})
        self.assertIsNone(working_group)
        self.assertIn("phys-susy given by the output name", message or "")

    def test_official_unnamed_with_one(self) -> None:
        self.assertEqual(select_working_group(["/atlas/Role=NULL", HIGGS], {"official": True, "taskName": "user.someone.test/"}), ("phys-higgs", None))

    def test_official_unnamed_with_none(self) -> None:
        working_group, message = select_working_group(["/atlas/Role=NULL"], {"official": True, "workingGroup": "NULL"})
        self.assertIsNone(working_group)
        self.assertIsNotNone(message)

    def test_official_unnamed_with_several(self) -> None:
        working_group, message = select_working_group([HIGGS, SUSY], {"official": True, "taskName": "user.someone.test/"})
        self.assertIsNone(working_group)
        self.assertIn("ambiguous", message or "")

    def test_not_official_unnamed(self) -> None:
        unnamed: list[dict[str, Any]] = [
            {},
            {"workingGroup": None},
            {"workingGroup": ""},
            {"workingGroup": "NULL"},
            {"official": False, "taskName": "group.phys-higgs.x/"},
        ]
        for task_params in unnamed:
            with self.subTest(task_params=task_params):
                self.assertEqual(select_working_group([HIGGS], task_params), (None, None))

    def test_not_official_named(self) -> None:
        self.assertEqual(select_working_group([HIGGS], {"workingGroup": "PHYS-HIGGS"}), ("phys-higgs", None))

    def test_not_official_named_not_held(self) -> None:
        for fqans in [[], ["/atlas/Role=NULL"], [HIGGS]]:
            with self.subTest(fqans=fqans):
                working_group, message = select_working_group(fqans, {"workingGroup": "AP_HMBS"})
                self.assertIsNone(working_group)
                self.assertIn("AP_HMBS", message or "")


if __name__ == "__main__":
    unittest.main()
