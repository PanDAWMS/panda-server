# Description: Unit tests for the limits on the running and queued jobs and cores of a user or working group
import unittest
from typing import Any

from pandajedi.jedibrokerage.AtlasBrokerUtils import (
    DEFAULT_BASE_QUEUED_CORES,
    DEFAULT_BASE_QUEUED_JOBS,
    USER_QUEUE_FACTOR,
    UserJobLimit,
    check_user_job_limits,
    get_user_job_limits,
)


class FakeTaskBuffer:
    """Answers getConfigValue from a dict and records which keys were asked"""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.asked: list[tuple[str, str]] = []

    def getConfigValue(self, component: str, key: str, app: str = "pandaserver", vo: str | None = None) -> Any:
        self.asked.append((component, key))
        return self.config.get(key)


def fake_task_buffer(config: dict[str, Any]) -> Any:
    """Typed as Any since it stands in for JediTaskBufferInterface"""
    return FakeTaskBuffer(config)


def make_stat(n_run_jobs: int = 0, n_queued_jobs: int = 0, n_run_cores: int | None = None, n_queued_cores: int | None = None) -> dict[str, int]:
    """Counts as countJobsPerTarget_JEDI returns them; cores default to single-core jobs"""
    return {
        "nRunJobs": n_run_jobs,
        "nQueuedJobs": n_queued_jobs,
        "nRunCores": n_run_jobs if n_run_cores is None else n_run_cores,
        "nQueuedCores": n_queued_jobs if n_queued_cores is None else n_queued_cores,
    }


def make_limits(cap_jobs: int | None = None, cap_cores: int | None = None, base_jobs: int = 1000, base_cores: int = 8000) -> tuple[UserJobLimit, ...]:
    return (
        UserJobLimit(kind="jobs", cap_key="CAP_RUNNING_USER_JOBS", cap=cap_jobs, base_key="BASE_QUEUED_USER_JOBS", base=base_jobs),
        UserJobLimit(kind="cores", cap_key="CAP_RUNNING_USER_CORES", cap=cap_cores, base_key="BASE_QUEUED_USER_CORES", base=base_cores),
    )


class TestGetUserJobLimits(unittest.TestCase):
    def test_user_keys(self) -> None:
        tb = fake_task_buffer({})
        jobs, cores = get_user_job_limits(tb, True)
        self.assertEqual((jobs.kind, jobs.cap_key, jobs.base_key), ("jobs", "CAP_RUNNING_USER_JOBS", "BASE_QUEUED_USER_JOBS"))
        self.assertEqual((cores.kind, cores.cap_key, cores.base_key), ("cores", "CAP_RUNNING_USER_CORES", "BASE_QUEUED_USER_CORES"))
        self.assertEqual({component for component, _ in tb.asked}, {"prio_mgr"})

    def test_group_keys(self) -> None:
        jobs, cores = get_user_job_limits(fake_task_buffer({}), False)
        self.assertEqual((jobs.cap_key, jobs.base_key), ("CAP_RUNNING_GROUP_JOBS", "BASE_QUEUED_GROUP_JOBS"))
        self.assertEqual((cores.cap_key, cores.base_key), ("CAP_RUNNING_GROUP_CORES", "BASE_QUEUED_GROUP_CORES"))

    def test_defaults_when_not_set(self) -> None:
        jobs, cores = get_user_job_limits(fake_task_buffer({}), True)
        self.assertIsNone(jobs.cap)
        self.assertIsNone(cores.cap)
        self.assertEqual(jobs.base, DEFAULT_BASE_QUEUED_JOBS)
        self.assertEqual(cores.base, DEFAULT_BASE_QUEUED_CORES)

    def test_config_values(self) -> None:
        config = {"CAP_RUNNING_GROUP_JOBS": 5000, "CAP_RUNNING_GROUP_CORES": 20000, "BASE_QUEUED_GROUP_JOBS": 300, "BASE_QUEUED_GROUP_CORES": 2400}
        jobs, cores = get_user_job_limits(fake_task_buffer(config), False)
        self.assertEqual((jobs.cap, jobs.base), (5000, 300))
        self.assertEqual((cores.cap, cores.base), (20000, 2400))

    def test_zero_base_is_kept(self) -> None:
        jobs, cores = get_user_job_limits(fake_task_buffer({"BASE_QUEUED_USER_JOBS": 0, "BASE_QUEUED_USER_CORES": 0}), True)
        self.assertEqual(jobs.base, 0)
        self.assertEqual(cores.base, 0)


class TestCheckUserJobLimits(unittest.TestCase):
    def test_within_limits(self) -> None:
        self.assertIsNone(check_user_job_limits(make_stat(100, 200), make_limits()))

    def test_ramping_up_below_floor(self) -> None:
        # nothing running yet, but the queue stays within the floor
        self.assertIsNone(check_user_job_limits(make_stat(0, 1000), make_limits()))

    def test_ramping_up_above_floor(self) -> None:
        reason = check_user_job_limits(make_stat(0, 1001), make_limits())
        self.assertEqual(reason, "too many queued jobs 1001 > max(BASE_QUEUED_USER_JOBS=1000, 2x0 running jobs)")

    def test_queued_above_factor_times_running(self) -> None:
        self.assertIsNone(check_user_job_limits(make_stat(2000, 4000), make_limits()))
        reason = check_user_job_limits(make_stat(2000, 4001), make_limits())
        self.assertEqual(reason, f"too many queued jobs 4001 > max(BASE_QUEUED_USER_JOBS=1000, {USER_QUEUE_FACTOR}x2000 running jobs)")

    def test_zero_floor(self) -> None:
        self.assertIsNotNone(check_user_job_limits(make_stat(0, 1), make_limits(base_jobs=0)))

    def test_cores_only(self) -> None:
        # 8-core jobs: 1000 jobs fill both floors exactly
        reason = check_user_job_limits(make_stat(0, 1000, 0, 8000), make_limits())
        self.assertIsNone(reason)
        # one more job is within a larger jobs floor but not within the cores floor
        reason = check_user_job_limits(make_stat(0, 1001, 0, 8008), make_limits(base_jobs=2000))
        self.assertEqual(reason, "too many queued cores 8008 > max(BASE_QUEUED_USER_CORES=8000, 2x0 running cores)")

    def test_running_cap(self) -> None:
        self.assertIsNone(check_user_job_limits(make_stat(500, 0), make_limits(cap_jobs=500)))
        reason = check_user_job_limits(make_stat(501, 0), make_limits(cap_jobs=500))
        self.assertEqual(reason, "too many running jobs 501 > CAP_RUNNING_USER_JOBS=500")

    def test_queued_cap(self) -> None:
        # the queue is within the factor times the running ones, but not within the factor times the cap
        reason = check_user_job_limits(make_stat(400, 801), make_limits(cap_jobs=400, base_jobs=0))
        self.assertEqual(reason, "too many queued jobs 801 > CAP_RUNNING_USER_JOBS=400x2")

    def test_no_cap_when_zero_or_none(self) -> None:
        for cap in (None, 0):
            self.assertIsNone(check_user_job_limits(make_stat(100000, 0), make_limits(cap_jobs=cap, cap_cores=cap)))

    def test_running_cores_cap(self) -> None:
        reason = check_user_job_limits(make_stat(10, 0, 801, 0), make_limits(cap_cores=800))
        self.assertEqual(reason, "too many running cores 801 > CAP_RUNNING_USER_CORES=800")

    def test_order_jobs_before_cores(self) -> None:
        reason = check_user_job_limits(make_stat(0, 2000, 0, 16000), make_limits())
        self.assertTrue(reason is not None and reason.startswith("too many queued jobs"), reason)

    def test_order_cap_before_ratio(self) -> None:
        reason = check_user_job_limits(make_stat(0, 3000), make_limits(cap_jobs=1000))
        self.assertEqual(reason, "too many queued jobs 3000 > CAP_RUNNING_USER_JOBS=1000x2")

    def test_thresholds(self) -> None:
        # the hysteresis of AtlasAnalWatchDog: throttle above 0.95, release below 0.85
        limits = make_limits(cap_jobs=1000)
        stat = make_stat(900, 0)
        self.assertIsNone(check_user_job_limits(stat, limits, 0.95))
        self.assertEqual(check_user_job_limits(stat, limits, 0.85), "too many running jobs 900 > CAP_RUNNING_USER_JOBS=1000x0.85")
        stat = make_stat(951, 0)
        self.assertEqual(check_user_job_limits(stat, limits, 0.95), "too many running jobs 951 > CAP_RUNNING_USER_JOBS=1000x0.95")

    def test_thresholds_on_ratio(self) -> None:
        limits = make_limits()
        # limit max(1000, 2x500) = 1000: 900 is between 850 and 950
        stat = make_stat(500, 900)
        self.assertIsNone(check_user_job_limits(stat, limits, 0.95))
        self.assertEqual(
            check_user_job_limits(stat, limits, 0.85),
            "too many queued jobs 900 > max(BASE_QUEUED_USER_JOBS=1000, 2x500 running jobs)x0.85",
        )
        self.assertIsNotNone(check_user_job_limits(make_stat(500, 951), limits, 0.95))


if __name__ == "__main__":
    unittest.main()
