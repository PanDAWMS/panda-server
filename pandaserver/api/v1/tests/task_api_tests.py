# Description: Unit tests for the Task API methods
import os
import unittest
from datetime import datetime, timedelta

from pandaserver.api.v1.http_client import HttpClient, api_url_ssl

# to run the tests with a real JEDI Task ID by setting the environment variable
JEDI_TASK_ID = os.environ.get("JEDI_TASK_ID_TEST", -1)


class TestTaskAPI(unittest.TestCase):
    def setUp(self) -> None:
        self.http_client = HttpClient()

    def test_retry(self) -> None:
        url = f"{api_url_ssl}/task/retry"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        output["message"] = ""

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False, "data": 2, "message": ""}
        else:
            # Real task
            expected_response = {"status": 0, "success": True, "data": 0, "message": ""}
        self.assertEqual(output, expected_response)

    def test_enable_jumbo_jobs(self) -> None:
        url = f"{api_url_ssl}/task/enable_jumbo_jobs"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "jumbo_jobs_total": 1}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_enable_job_cloning(self) -> None:
        url = f"{api_url_ssl}/task/enable_job_cloning"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_disable_job_cloning(self) -> None:
        url = f"{api_url_ssl}/task/disable_job_cloning"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_increase_attempts(self) -> None:
        url = f"{api_url_ssl}/task/increase_attempts"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_resume(self) -> None:
        url = f"{api_url_ssl}/task/resume"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_release(self) -> None:
        url = f"{api_url_ssl}/task/release"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_reassign(self) -> None:
        # reassign(req: PandaRequest, task_id: int, site: str = None, cloud: str = None, nucleus: str = None, soft: bool = None, mode: str = None):
        url = f"{api_url_ssl}/task/reassign"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "site": "CERN"}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_pause(self) -> None:
        url = f"{api_url_ssl}/task/pause"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_kill(self) -> None:
        url = f"{api_url_ssl}/task/kill"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_finish(self) -> None:
        # def finish(req: PandaRequest, task_id: int, soft: bool = False, broadcast: bool = False) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/finish"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "soft": False, "broadcast": False}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_reactivate(self) -> None:
        # def reactivate(req: PandaRequest, task_id: int, keep_attempt_nr: bool = False, trigger_job_generation: bool = False) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/reactivate"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        # This method does not distinguish between real and fake tasks
        expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_avalanche(self) -> None:
        url = f"{api_url_ssl}/task/avalanche"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_reload_input(self) -> None:
        url = f"{api_url_ssl}/task/reload_input"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_reassign_global_share(self) -> None:
        url = f"{api_url_ssl}/task/reassign_global_share"
        print(f"Testing URL: {url}")
        data = {"task_id_list": [JEDI_TASK_ID], "share": "Test", "reassign_running_jobs": False}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_status_history(self) -> None:
        url = f"{api_url_ssl}/task/get_status_history"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertEqual(set(output["data"]), {"rows", "as_of", "retained_from"})
        # an unknown task has no rows rather than failing the call
        if JEDI_TASK_ID == -1:
            self.assertEqual(output["data"]["rows"], [])
        for row in output["data"]["rows"]:
            self.assertEqual(row["jediTaskID"], int(JEDI_TASK_ID))

    def test_get_job_rows(self) -> None:
        url = f"{api_url_ssl}/task/get_job_rows"
        print(f"Testing URL: {url}")
        # a window of a few days fits the budget also where jobsArchived4 keeps years of daily partitions
        since = (datetime.utcnow() - timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
        data = {"task_id": JEDI_TASK_ID, "since": since}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        keys = {"rows", "truncated", "max_rows", "after_panda_id", "counts", "as_of", "since", "until", "retained_from", "partitions", "probes", "budget"}
        self.assertEqual(set(output["data"]), keys)
        self.assertIsNotNone(output["data"]["since"])
        self.assertLessEqual(output["data"]["probes"], output["data"]["budget"])
        columns = {
            "PandaID",
            "jobStatus",
            "jobSubStatus",
            "creationTime",
            "modificationTime",
            "stateChangeTime",
            "endTime",
            "prodSourceLabel",
            "currentPriority",
            "computingSite",
            "attemptNr",
        }
        for row in output["data"]["rows"]:
            self.assertEqual(set(row), columns)
        if JEDI_TASK_ID == -1:
            self.assertEqual(output["data"]["rows"], [])
            self.assertEqual(output["data"]["counts"], {})

    def test_get_job_rows_page(self) -> None:
        url = f"{api_url_ssl}/task/get_job_rows"
        print(f"Testing URL: {url}")
        since = (datetime.utcnow() - timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
        data = {"task_id": JEDI_TASK_ID, "since": since, "after_panda_id": 1}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertEqual(output["data"]["after_panda_id"], 1)
        for row in output["data"]["rows"]:
            self.assertGreater(row["PandaID"], 1)

    def test_get_job_rows_default_window(self) -> None:
        url = f"{api_url_ssl}/task/get_job_rows"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        if JEDI_TASK_ID == -1:
            # an unknown task is read without a window, which the budget may refuse
            if output["success"]:
                self.assertIsNone(output["data"]["since"])
            else:
                self.assertEqual(output["data"]["rejected"], "probe_budget")
        else:
            self.assertTrue(output["success"])
            self.assertIsNotNone(output["data"]["since"])

    def test_get_job_rows_invalid_since(self) -> None:
        url = f"{api_url_ssl}/task/get_job_rows"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "since": "yesterday"}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertFalse(output["success"])
        self.assertEqual(output["data"], {"rejected": "invalid_window"})

    def test_get_dataset_rows(self) -> None:
        url = f"{api_url_ssl}/task/get_dataset_rows"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertEqual(set(output["data"]), {"rows", "truncated", "max_rows", "as_of"})
        if JEDI_TASK_ID == -1:
            self.assertEqual(output["data"]["rows"], [])
        for row in output["data"]["rows"]:
            self.assertEqual(row["jediTaskID"], int(JEDI_TASK_ID))
            self.assertIn("masterID", row)

    def test_get_dataset_rows_page(self) -> None:
        url = f"{api_url_ssl}/task/get_dataset_rows"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "after_dataset_id": 1}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertEqual(set(output["data"]), {"rows", "truncated", "max_rows", "as_of"})
        for row in output["data"]["rows"]:
            self.assertGreater(row["datasetID"], 1)

    def test_get_command_history(self) -> None:
        url = f"{api_url_ssl}/task/get_command_history"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertEqual(set(output["data"]), {"rows", "as_of", "retained_from"})
        statuses = {"received", "responded", "error", "queued", "accepted", "rejected", "superseded"}
        for row in output["data"]["rows"]:
            # the other tests send commands for the fake task too, so it may have rows
            self.assertEqual(row["jediTaskID"], int(JEDI_TASK_ID))
            self.assertIn(row["status"], statuses)
            self.assertIsInstance(row["parameters"], dict)

    def test_get_status(self) -> None:
        url = f"{api_url_ssl}/task/get_status"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_details(self) -> None:
        url = f"{api_url_ssl}/task/get_details"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "include_parameters": False, "include_status": False}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_change_attribute(self) -> None:
        url = f"{api_url_ssl}/task/change_attribute"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "attribute_name": "coreCount", "value": 8}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_change_modification_time(self) -> None:
        url = f"{api_url_ssl}/task/change_modification_time"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "positive_hour_offset": 1}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_change_priority(self) -> None:
        url = f"{api_url_ssl}/task/change_priority"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "priority": 1}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_change_split_rule(self) -> None:
        url = f"{api_url_ssl}/task/change_split_rule"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "attribute_name": "AI", "value": 1}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_tasks_modified_since(self) -> None:
        # def get_tasks_modified_since(req, since: str, dn: str = "", full: bool = False, min_task_id: int = None, prod_source_label: str = "user") -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_tasks_modified_since"
        print(f"Testing URL: {url}")

        # generate the date one week ago
        one_week_ago = datetime.now() - timedelta(weeks=1)
        one_week_ago_str = one_week_ago.strftime("%Y-%m-%d %H:%M:%S")

        data = {"since": one_week_ago_str, "dn": "test", "full": False, "min_task_id": 1, "prod_source_label": "user"}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_datasets_and_files(self) -> None:
        # def get_datasets_and_files(req, task_id, dataset_types: List = ("input", "pseudo_input")) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_datasets_and_files"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID, "dataset_types": ["input", "inexisting_type"]}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_job_ids(self) -> None:
        # def get_job_ids(req: PandaRequest, task_id: int) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_job_ids"
        print(f"Testing URL: {url}")
        data = {"task_id": [JEDI_TASK_ID]}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        # This method does not distinguish between real and fake tasks
        expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_insert_task_parameters(self) -> None:
        # def insert_task_parameters(req: PandaRequest, task_parameters: Dict, parent_tid: int = None) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/insert_task_parameters"
        print(f"Testing URL: {url}")
        data = {"task_parameters": {"test": 1, "taskName": "test_task"}, "parent_tid": 1}
        status, output = self.http_client.post(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_task_parameters(self) -> None:
        # def get_task_parameters(req: PandaRequest, task_id: int) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_task_parameters"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status
        del output["data"]
        del output["message"]

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            expected_response = {"status": 0, "success": False}
        else:
            # Real task
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_detailed_info(self) -> None:
        # def get_detailed_info(req: PandaRequest, task_id: int) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_detailed_info"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            del output["data"]
            del output["message"]
            expected_response = {"status": 0, "success": False}
        else:
            # Real task - verify the returned dict contains expected keys
            task_info = output.get("data", {})
            self.assertIn("jediTaskID", task_info)
            self.assertIn("status", task_info)
            self.assertIn("jobParamsTemplate", task_info)
            self.assertIn("taskParams", task_info)
            self.assertEqual(task_info["jediTaskID"], JEDI_TASK_ID)
            del output["data"]
            del output["message"]
            expected_response = {"status": 0, "success": True}
        self.assertEqual(output, expected_response)

    def test_get_parent_detailed_info(self) -> None:
        # def get_parent_detailed_info(req: PandaRequest, task_id: int) -> Dict[str, Any]:
        url = f"{api_url_ssl}/task/get_parent_detailed_info"
        print(f"Testing URL: {url}")
        data = {"task_id": JEDI_TASK_ID}
        status, output = self.http_client.get(url, data)
        print(output)
        output["status"] = status

        if JEDI_TASK_ID == -1:
            # Fake task should not be found
            del output["data"]
            del output["message"]
            expected_response = {"status": 0, "success": False}
            self.assertEqual(output, expected_response)
            return

        # For real tasks, parent may or may not exist. Validate shape and consistency.
        if output.get("success"):
            task_info = output.get("data", {})
            self.assertIn("jediTaskID", task_info)
            self.assertIn("status", task_info)
        else:
            self.assertIn(
                output.get("message"),
                {
                    "Child task not found",
                    "No parent task found",
                    "Parent task not found",
                    "Error resolving parent task",
                    "Parent task details not found or retrieval error",
                },
            )

        del output["data"]
        del output["message"]
        expected_response = {"status": 0, "success": output["success"]}
        self.assertEqual(output, expected_response)

    def test_get_tasks_detailed_info_since(self) -> None:
        url = f"{api_url_ssl}/task/get_tasks_detailed_info_since"
        print(f"Testing URL: {url}")

        one_week_ago = datetime.now() - timedelta(weeks=1)
        since_str = one_week_ago.strftime("%Y-%m-%d %H:%M:%S")

        # Basic call without filters: always succeeds; data is a list
        data = {"since": since_str}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertIsInstance(output["data"], list)

        # Plain-value filter pushed to SQL
        import json

        data = {"since": since_str, "filters": json.dumps({"prodSourceLabel": "user"})}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertIsInstance(output["data"], list)

        # Regex filter applied in Python
        data = {"since": since_str, "filters": json.dumps({"status": "finished|done"})}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertIsInstance(output["data"], list)

        # Invalid JSON filters → success=False
        data = {"since": since_str, "filters": "not_valid_json"}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertFalse(output["success"])

        # Date-only since: read as midnight, succeeds
        data = {"since": one_week_ago.strftime("%Y-%m-%d")}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertIsInstance(output["data"], list)

        # Invalid since (e.g. a number of days) → success=False with a message naming the format
        for bad_since in ["14", "2026-12-04T00:00:00", "yesterday"]:
            data = {"since": bad_since}
            status, output = self.http_client.get(url, data)
            print(output)
            self.assertEqual(status, 0)
            self.assertFalse(output["success"])
            self.assertIn("YYYY-MM-DD", output["message"])

        # No since: time-window cap removed, still succeeds and returns a list
        data = {}
        status, output = self.http_client.get(url, data)
        print(output)
        self.assertEqual(status, 0)
        self.assertTrue(output["success"])
        self.assertIsInstance(output["data"], list)

        if JEDI_TASK_ID != -1:
            # Real task: verify each returned dict has expected keys
            data = {"since": since_str}
            status, output = self.http_client.get(url, data)
            for task_info in output.get("data", []):
                self.assertIn("jediTaskID", task_info)
                self.assertIn("status", task_info)
                # file-progress fields injected by get_task_details_json
                self.assertIn("nFiles", task_info)
                self.assertIn("nFilesFinished", task_info)
                self.assertIn("nFilesFailed", task_info)
                self.assertIn("pctFinished", task_info)
                self.assertIn("pctFailed", task_info)

            # No since but by-ID filter: returns the task regardless of age
            # (e.g. last modified more than 30 days ago)
            data = {"filters": json.dumps({"jediTaskID": int(JEDI_TASK_ID)})}
            status, output = self.http_client.get(url, data)
            print(output)
            self.assertEqual(status, 0)
            self.assertTrue(output["success"])
            self.assertIsInstance(output["data"], list)
            returned_ids = [task_info.get("jediTaskID") for task_info in output["data"]]
            self.assertIn(int(JEDI_TASK_ID), returned_ids)

    def test_get_job_descriptions(self) -> None:
        # def get_job_descriptions(req: PandaRequest, task_id: int, unsuccessful_only: bool = False) -> Dict:
        url = f"{api_url_ssl}/task/get_job_descriptions"
        print(f"Testing URL: {url}")

        for unsuccessful_only in [False, True]:
            data = {"task_id": JEDI_TASK_ID, "unsuccessful_only": unsuccessful_only}
            status, output = self.http_client.get(url, data)
            print(output)
            output["status"] = status

            if JEDI_TASK_ID == -1:
                # Fake task has no jobs, returns empty list
                output["message"] = ""
                expected_response = {"status": 0, "success": True, "data": [], "message": ""}
                self.assertEqual(output, expected_response)
            else:
                # Real task: success with a list of job descriptions
                self.assertEqual(status, 0)
                self.assertTrue(output["success"])
                self.assertIsInstance(output["data"], list)


# Run tests
if __name__ == "__main__":
    unittest.main()
