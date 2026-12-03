# Description: Unit tests for the working group checks of the DB proxy: the one a task submitted
# without the production role may take, which is only warned about for now, and who may set the debug
# mode of a job. No database is used; the cursor is a fake
import logging
import unittest
from collections.abc import Callable
from typing import Any
from unittest import mock

from pandaserver.taskbuffer.db_proxy_mods.job_standalone_module import (
    JobStandaloneModule,
)
from pandaserver.taskbuffer.db_proxy_mods.task_event_module import TaskEventModule

_logger = logging.getLogger("working_group_db_tests")

DN = "/DC=ch/DC=cern/OU=Organic Units/OU=Users/CN=someone/CN=123456/CN=Some One"
USER = "Some One"
HIGGS = "/atlas/phys-higgs/Role=production"

# answers a statement with the rows it selects and the row count
Answer = Callable[[str, dict[str, Any]], tuple[list[tuple[Any, ...]], int]]


class FakeCursor:
    def __init__(self, answer: Answer) -> None:
        self.answer = answer
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.rows: list[tuple[Any, ...]] = []
        self.rowcount = 0
        self.arraysize = 0

    def execute(self, sql: str, binds: dict[str, Any] | None = None) -> None:
        self.executed.append((sql, dict(binds or {})))
        self.rows, self.rowcount = self.answer(sql, binds or {})

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self.rows)


def make_proxy(module_class: type, answer: Answer) -> Any:
    proxy = module_class(_logger)
    proxy.conn = mock.Mock()
    proxy.cur = FakeCursor(answer)
    proxy.getConfigValue = mock.Mock(return_value=None)
    return proxy


def stop_at_first_statement(sql: str, binds: dict[str, Any]) -> tuple[list[tuple[Any, ...]], int]:
    # the checks under test come before the transaction, after which the insert is not followed further
    raise RuntimeError("stop")


class TestInsertTaskParamsWorkingGroup(unittest.TestCase):
    def _insert(self, task_params: dict[str, Any], prod_role: bool, fqans: list[str]) -> tuple[dict[str, Any], bool, list[str]]:
        # the task parameters as the insert left them, whether it went on to the transaction, i.e. the
        # checks let the task through, and the warnings about the working group
        proxy = make_proxy(TaskEventModule, stop_at_first_statement)
        task_params.setdefault("vo", "atlas")
        task_params.setdefault("prodSourceLabel", "managed" if prod_role else "user")
        # the insert stopped at the transaction always logs an error
        with self.assertLogs(_logger.name, level="WARNING") as logs:
            proxy.insert_task_params_panda_db(task_params, DN, prod_role, fqans, None, properErrorCode=True, decode=False)
        warnings = [record.getMessage() for record in logs.records if record.levelno == logging.WARNING and "invalid working group" in record.getMessage()]
        return task_params, proxy.conn.begin.called, warnings

    def test_working_group_not_held_is_warned(self) -> None:
        task_params, went_on, warnings = self._insert({"taskName": "user.someone.test/", "workingGroup": "AP_HMBS"}, False, [HIGGS])
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "AP_HMBS")
        self.assertEqual(len(warnings), 1)
        self.assertIn("AP_HMBS", warnings[0])

    def test_official_without_the_role_is_warned(self) -> None:
        task_params, went_on, warnings = self._insert({"taskName": "group.phys-higgs.test/", "official": True}, False, ["/atlas/Role=NULL"])
        self.assertTrue(went_on)
        self.assertNotIn("workingGroup", task_params)
        self.assertEqual(len(warnings), 1)

    def test_official_of_group_not_held_takes_the_one_held(self) -> None:
        task_params, went_on, warnings = self._insert({"taskName": "group.phys-susy.test/", "official": True, "workingGroup": "phys-susy"}, False, [HIGGS])
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "phys-higgs")
        self.assertEqual(len(warnings), 1)

    def test_working_group_held(self) -> None:
        task_params, went_on, warnings = self._insert({"taskName": "user.someone.test/", "workingGroup": "Phys-Higgs"}, False, [HIGGS])
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "phys-higgs")
        self.assertEqual(task_params["userName"], USER)
        self.assertEqual(warnings, [])

    def test_official_takes_the_working_group(self) -> None:
        task_params, went_on, warnings = self._insert(
            {"taskName": "group.phys-susy.test/", "official": True}, False, [HIGGS, "/atlas/phys-susy/Role=production"]
        )
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "phys-susy")
        self.assertEqual(warnings, [])

    def test_production_role_is_not_checked(self) -> None:
        task_params = {"taskName": "mc23.test", "taskType": "prod", "userName": "prod user", "workingGroup": "AP_HMBS"}
        task_params, went_on, warnings = self._insert(task_params, True, ["/atlas/Role=production"])
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "AP_HMBS")
        self.assertEqual(warnings, [])

    def test_production_role_official_takes_the_first(self) -> None:
        fqans = ["/atlas/usatlas/Role=production", "/atlas/phys-susy/Role=production", HIGGS]
        task_params, went_on, warnings = self._insert({"taskName": "group.phys-higgs.test/", "official": True}, True, fqans)
        self.assertTrue(went_on)
        self.assertEqual(task_params["workingGroup"], "phys-susy")
        self.assertEqual(warnings, [])


class TestSetDebugModePermission(unittest.TestCase):
    PANDA_ID = 1234

    def _set(self, owner: str, job_working_group: str | None, prod_manager: bool, working_group: str | None) -> tuple[str | None, Any]:
        def answer(sql: str, binds: dict[str, Any]) -> tuple[list[tuple[Any, ...]], int]:
            if sql.startswith("SELECT"):
                return [(owner, "running", None, job_working_group)], 1
            return [], 1

        proxy = make_proxy(JobStandaloneModule, answer)
        ret = proxy.setDebugMode(DN, self.PANDA_ID, prod_manager, True, working_group)
        return ret, proxy.cur.executed

    def _updated(self, executed: list[tuple[str, dict[str, Any]]]) -> bool:
        return any(sql.startswith("UPDATE") for sql, _ in executed)

    def test_owner_with_production_role_of_working_group(self) -> None:
        ret, executed = self._set(USER, None, False, "hdbs")
        self.assertEqual(ret, "Succeeded")
        self.assertTrue(self._updated(executed))

    def test_job_of_the_working_group(self) -> None:
        ret, executed = self._set("Another One", "GP_HDBS", False, "hdbs")
        self.assertEqual(ret, "Succeeded")

    def test_job_of_another_working_group(self) -> None:
        ret, executed = self._set("Another One", "AP_Higgs", False, "hdbs")
        self.assertEqual(ret, "Permission denied. Not the owner or production manager for workingGroup=higgs")
        self.assertFalse(self._updated(executed))

    def test_job_of_another_user(self) -> None:
        ret, executed = self._set("Another One", None, False, None)
        self.assertEqual(ret, "Permission denied. Not the owner or production manager")
        self.assertFalse(self._updated(executed))

    def test_production_manager(self) -> None:
        ret, executed = self._set("Another One", "AP_Higgs", True, None)
        self.assertEqual(ret, "Succeeded")


if __name__ == "__main__":
    unittest.main()
