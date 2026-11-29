# Description: Unit tests for CoreUtils.CacheDict, in particular that the object is made outside the lock
import datetime
import threading
import unittest
from typing import Any
from unittest import mock

from pandaserver.srvcore.CoreUtils import CacheDict


class TestCacheDict(unittest.TestCase):
    def setUp(self) -> None:
        self.cache = CacheDict()
        self.log = mock.Mock()
        self.calls: list[Any] = []

    def _make(self, value: Any) -> Any:
        self.calls.append(value)
        return value

    def test_reused_within_interval(self) -> None:
        self.assertEqual(self.cache.get("k", self.log, self._make, 1), 1)
        self.assertEqual(self.cache.get("k", self.log, self._make, 2), 1)
        self.assertEqual(self.calls, [1])

    def test_updated_with_first_arguments_when_old(self) -> None:
        self.cache.get("k", self.log, self._make, 1)
        self.cache.cache_dict["k"]["last_updated"] -= datetime.timedelta(minutes=11)
        self.assertEqual(self.cache.get("k", self.log, self._make, 2), 1)
        self.assertEqual(self.calls, [1, 1])

    def test_delete(self) -> None:
        self.cache.get("k", self.log, self._make, 1)
        self.cache.delete("k")
        self.cache.delete("not-there")
        self.assertEqual(self.cache.get("k", self.log, self._make, 2), 2)

    def test_made_outside_the_lock(self) -> None:
        def make() -> bool:
            # the lock is free while the object is made
            acquired = self.cache.lock.acquire(blocking=False)
            if acquired:
                self.cache.lock.release()
            return acquired

        self.assertTrue(self.cache.get("k", self.log, make))
        self.cache.cache_dict["k"]["last_updated"] -= datetime.timedelta(minutes=11)
        self.assertTrue(self.cache.get("k", self.log, make))

    def test_slow_update_does_not_block_other_names(self) -> None:
        self.cache.get("cached", self.log, self._make, "cached-value")
        started = threading.Event()
        release = threading.Event()

        def slow() -> str:
            started.set()
            release.wait(10)
            return "slow-value"

        results: dict[str, Any] = {}
        thread = threading.Thread(target=lambda: results.setdefault("slow", self.cache.get("slow", self.log, slow)))
        thread.start()
        try:
            self.assertTrue(started.wait(10))
            # answered while the other thread is still making its object
            done = threading.Event()

            def get_cached() -> None:
                results["cached"] = self.cache.get("cached", self.log, self._make, "x")
                done.set()

            threading.Thread(target=get_cached).start()
            self.assertTrue(done.wait(5), "blocked by the slow update")
            self.assertEqual(results["cached"], "cached-value")
        finally:
            release.set()
            thread.join(10)
        self.assertEqual(results["slow"], "slow-value")
        self.assertEqual(self.cache.get("slow", self.log, slow), "slow-value")


if __name__ == "__main__":
    unittest.main()
