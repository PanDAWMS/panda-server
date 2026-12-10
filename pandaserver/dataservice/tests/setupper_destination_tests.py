# Description: Unit tests for where setupper sends the input of jobs. No Rucio nor database is used
import logging
import unittest
from typing import Any
from unittest import mock

from pandaserver.dataservice.setupper_atlas_plugin import SetupperAtlasPlugin
from pandaserver.taskbuffer.DdmSpec import DdmSpec
from pandaserver.taskbuffer.JobSpec import JobSpec
from pandaserver.taskbuffer.SiteSpec import SiteSpec

SITE = "SITE_A"


def make_site(*endpoints: tuple[str, dict[str, str]]) -> SiteSpec:
    """A queue whose input endpoints are data disks in this read order; the first is read_lan/0"""
    ddm_spec = DdmSpec()
    for order, (name, status) in enumerate(endpoints, start=1):
        ddm_spec.all[name] = {"ddm_endpoint_name": name, "type": "DATADISK", "is_local": "Y", "is_tape": "N", "order_read": order, "detailed_status": status}
    ddm_spec.default_read = endpoints[0][0]
    site_spec = SiteSpec()
    site_spec.sitename = SITE
    site_spec.ddm_endpoints_input = {"default": ddm_spec}
    site_spec.ddm_endpoints_output = {"default": DdmSpec()}
    site_spec.ddm_input = {"default": ddm_spec.default_read}
    return site_spec


def make_job() -> JobSpec:
    job = JobSpec()
    job.PandaID = 1
    job.jobStatus = "assigned"
    job.dispatchDBlock = "panda.dis.1"
    job.computingSite = SITE
    job.prodSourceLabel = "managed"
    job.job_label = "managed"
    job.processingType = "simul"
    job.currentPriority = 100
    job.jediTaskID = 2
    return job


def make_plugin(site_spec: SiteSpec, job: JobSpec) -> Any:
    """The plugin without its constructor, with only what subscribe_dispatch_data_block uses"""
    plugin: Any = object.__new__(SetupperAtlasPlugin)
    plugin.logger = logging.getLogger("setupper_destination_tests")
    plugin.jobs = [job]
    plugin.site_mapper = mock.MagicMock()
    plugin.site_mapper.getSite.return_value = site_spec
    plugin.update_failed_jobs = mock.MagicMock()
    return plugin


class TestSubscribeDispatchDataBlock(unittest.TestCase):
    def subscribe(self, site_spec: SiteSpec) -> tuple[JobSpec, Any, mock.MagicMock]:
        job = make_job()
        plugin = make_plugin(site_spec, job)
        with mock.patch("pandaserver.dataservice.setupper_atlas_plugin.rucioAPI") as rucio_api:
            rucio_api.register_dataset_subscription.return_value = True
            plugin.subscribe_dispatch_data_block()
        return job, plugin, rucio_api.register_dataset_subscription

    def test_default_read(self) -> None:
        job, plugin, register = self.subscribe(make_site(("IN0", {}), ("IN1", {})))
        self.assertEqual(register.call_args.args, ("panda.dis.1", ["IN0"]))
        self.assertEqual(job.jobStatus, "assigned")
        plugin.update_failed_jobs.assert_called_once_with([])

    def test_next_endpoint_while_default_read_is_down(self) -> None:
        job, plugin, register = self.subscribe(make_site(("IN0", {"read_lan": "OFF", "write_wan": "OFF"}), ("IN1", {})))
        self.assertEqual(register.call_args.args, ("panda.dis.1", ["IN1"]))
        self.assertEqual(job.jobStatus, "assigned")

    def test_no_destination(self) -> None:
        job, plugin, register = self.subscribe(make_site(("IN0", {"write_wan": "TEST"}), ("IN1", {"read_lan": "OFF"})))
        register.assert_not_called()
        self.assertEqual(job.jobStatus, "failed")
        self.assertIn("no RSE to transfer input to for computingSite=SITE_A scope=default", job.ddmErrorDiag)
        self.assertIn("default read RSE IN0", job.ddmErrorDiag)
        plugin.update_failed_jobs.assert_called_once_with([job])


if __name__ == "__main__":
    unittest.main()
