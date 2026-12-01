"""
Offline check of how JobGenerator puts a task on hold when its datasets fail in the job brokerage.

A dataset which fails waits by itself, marked with its own lastFrozenTime, while the other datasets of
the task are evaluated in the next cycle without waiting. The task is put on hold only when none
of its datasets is left to evaluate, or when the brokerage says the whole task is waiting. The
inputs of one task come with shallow copies of the task spec, which share one map of changed
attributes, so a later input must not write back the stale status its copy holds.

Run from the repository root:  python3 pandajedi/jediorder/tests/dataset_pending_test.py
"""

import copy
import datetime
import importlib.abc
import importlib.machinery
import os
import sys
import types
import warnings
from typing import Any, cast

warnings.filterwarnings("ignore", category=SyntaxWarning)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))

AUTO_STUB_ROOTS = ("pandacommon", "idds", "pandaclient", "ruamel", "requests", "rucio", "numpy")


class AutoStubFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in AUTO_STUB_ROOTS:
            return importlib.machinery.ModuleSpec(name, self, is_package=True)
        return None

    def create_module(self, spec):
        module = types.ModuleType(spec.name)
        module.__path__ = []
        return module

    def exec_module(self, module):
        class Anything:
            def __init__(self, *a, **k):
                pass

            def __call__(self, *a, **k):
                return self

        module.__getattr__ = lambda name: Anything


sys.meta_path.insert(0, AutoStubFinder())


def stub(name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module
    return module


class Log:
    def __getattr__(self, name):
        return lambda *a, **k: None


stub("pandacommon.pandalogger").__path__ = []
stub("pandacommon.pandalogger.PandaLogger", PandaLogger=lambda *a, **k: types.SimpleNamespace(getLogger=lambda n: Log()))
stub("pandacommon.pandautils").__path__ = []
stub("pandacommon.pandautils.base", SpecBase=object)
stub("pandacommon.pandautils.PandaUtils", naive_utcnow=datetime.datetime.utcnow, get_sql_IN_bind_variables=lambda *a, **k: (None, None))


class _AnyConfig:
    """Answers any attribute, so importing a module that reads a cfg file does not need one"""

    def __getattr__(self, name):
        return _AnyConfig()

    def __bool__(self):
        return False


stub("pandaserver.config", panda_config=_AnyConfig())
stub("pandajedi.jediconfig", jedi_config=_AnyConfig())

from pandajedi.jedicore import Interaction  # noqa: E402
from pandajedi.jedicore.ThreadUtils import ListWithLock  # noqa: E402
from pandajedi.jediorder import JobGenerator  # noqa: E402
from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec  # noqa: E402

TASK_ID = 123
OLD_TIME = datetime.datetime(2026, 1, 1)


class ErrorLog(Log):
    """Keeps the crashes, since runImpl logs an exception and goes on rather than raising it"""

    def __init__(self):
        self.errors = []

    def error(self, msg, *a, **k):
        if "crashed" in msg or "failed with" in msg:
            self.errors.append(msg)


class FakeChunk:
    """An input chunk for one master dataset"""

    def __init__(self, dataset_id, is_merging=False, frozen_time=None):
        self.masterDataset = types.SimpleNamespace(datasetID=dataset_id, frozenTime=frozen_time)
        self.masterIndexName = dataset_id
        self.isMerging = is_merging
        self.useJumbo = None
        self.readBlock = None
        self.ramCount = 0

    def hasCandidatesForJumbo(self):
        return False

    def useScout(self):
        return False


class FakeTaskBuffer:
    """Records what JobGenerator writes for the task"""

    def __init__(self, n_datasets_to_evaluate, mark_ok):
        self.n_datasets_to_evaluate = n_datasets_to_evaluate
        self.mark_ok = mark_ok
        self.updates = []
        self.frozen_calls = []
        self.count_calls = []

    def lockTask_JEDI(self, *a, **k):
        return True

    def resetUnusedFiles_JEDI(self, *a, **k):
        return 0

    def set_dataset_frozen_time_JEDI(self, jedi_task_id, dataset_id, frozen):
        self.frozen_calls.append((dataset_id, frozen))
        return self.mark_ok

    def count_datasets_to_evaluate_JEDI(self, jedi_task_id, excluded_dataset_ids):
        self.count_calls.append(list(excluded_dataset_ids))
        return self.n_datasets_to_evaluate

    def updateTask_JEDI(self, task_spec, criteria, **kwargs):
        written = {key[1:]: value for key, value in task_spec.valuesMap(onlyChanged=True).items()}
        self.updates.append({"status": task_spec.status, "task_old_status": task_spec.oldStatus, "written": written, **kwargs})
        return True, 1

    def storeJobs(self, jobs, *a, **k):
        return [(str(1000 + i), None) for i in range(len(jobs))], {}, {}


def make_broker_class(results):
    """A JobBroker answering for each dataset as told"""

    class FakeBrokerCore:
        def __getattr__(self, name):
            return lambda *a, **k: None

    class FakeJobBroker:
        def __init__(self, *a, **k):
            pass

        def initializeMods(self, *a, **k):
            return True

        def requireImpl(self, *a, **k):
            return FakeBrokerCore()

        def getClassName(self, *a, **k):
            return "FakeJobBroker"

        def getBaseLockID(self, *a, **k):
            return None

        def doBrokerage(self, task_spec, cloud_name, input_chunk, task_param_map):
            return results[input_chunk.masterDataset.datasetID], input_chunk

    return FakeJobBroker


class FakeSplitter:
    def doSplit(self, task_spec, input_chunk, *a, **k):
        return Interaction.SC_SUCCEEDED, [{"siteName": "SITE_A", "subChunks": [object()]}], False


def run_task(results, n_datasets_to_evaluate=3, status="running", chunks=None, mark_ok=True):
    """Run one cycle of JobGenerator for a task whose datasets get the given brokerage results"""
    orig_task_spec = JediTaskSpec()
    for attr, value in {"jediTaskID": TASK_ID, "vo": "atlas", "prodSourceLabel": "user", "status": status, "frozenTime": OLD_TIME}.items():
        object.__setattr__(orig_task_spec, attr, value)
    if chunks is None:
        chunks = [FakeChunk(dataset_id) for dataset_id in results]
    # one shallow copy per dataset, as getTasksToBeProcessed_JEDI makes them
    input_list = [(copy.copy(orig_task_spec), "WORLD", chunk) for chunk in chunks]
    task_buffer = FakeTaskBuffer(n_datasets_to_evaluate, mark_ok)
    error_log = ErrorLog()
    JobGenerator.logger = error_log
    setattr(JobGenerator, "JobBroker", make_broker_class(results))
    setattr(JobGenerator, "JobSplitter", FakeSplitter)
    thread = JobGenerator.JobGeneratorThread(
        ListWithLock([(TASK_ID, input_list)]),
        None,
        cast(Any, task_buffer),
        cast(Any, types.SimpleNamespace(getInterface=lambda *a, **k: None)),
        cast(Any, None),
        False,
        cast(Any, types.SimpleNamespace(doSetup=lambda *a, **k: Interaction.SC_SUCCEEDED, getClassName=lambda *a, **k: "FakeSetupper")),
        "pid",
        cast(Any, types.SimpleNamespace(queue_name="queue", VO="atlas", queue_type="analysis")),
        "SCORE",
        "WORLD",
        None,
        None,
        False,
        [],
    )
    setattr(thread, "doGenerate", lambda *a, **k: (Interaction.SC_SUCCEEDED, [types.SimpleNamespace(computingSite="SITE_A")], {}, [None], {}, {}))
    thread.runImpl()
    return task_buffer, error_log.errors


def check(label, condition, detail=""):
    print(f"  {'PASS' if condition else 'FAIL'}  {label}{'  ' + str(detail) if detail and not condition else ''}")
    return condition


def main():
    failures = 0
    failed = Interaction.SC_FAILED
    succeeded = Interaction.SC_SUCCEEDED

    print("\n=== datasets fail while others are left to evaluate ===")
    tb, errors = run_task({1: failed, 2: failed, 3: failed}, n_datasets_to_evaluate=5)
    last = tb.updates[-1]
    failures += not check("no crash", not errors, errors)
    failures += not check("each dataset waits by itself", tb.frozen_calls == [(1, True), (2, True), (3, True)], tb.frozen_calls)
    failures += not check("the datasets of this cycle are not counted", tb.count_calls == [[1, 2, 3]], tb.count_calls)
    failures += not check("the task is not put on hold", all(u["status"] == "running" for u in tb.updates), [u["status"] for u in tb.updates])
    failures += not check("the next cycle comes without waiting", last["setOldModTime"] is True, last)
    # also by the updates for the inputs before the last one, or the time would restart every cycle
    kept = [u["set_frozen_time_without_pending"] for u in tb.updates]
    failures += not check("the time since the task has been failing is kept by every update", all(kept), kept)

    print("\n=== datasets fail and none is left to evaluate ===")
    tb, errors = run_task({1: failed, 2: failed}, n_datasets_to_evaluate=0)
    last = tb.updates[-1]
    failures += not check("no crash", not errors, errors)
    failures += not check("the task is put on hold", last["status"] == "pending" and last["task_old_status"] == "running", last)
    failures += not check("...only after all inputs are done", tb.updates[0]["status"] == "running", tb.updates[0])
    failures += not check("...and waits as a pending task does", last["setOldModTime"] is False, last)

    print("\n=== the datasets cannot be counted ===")
    tb, errors = run_task({1: failed}, n_datasets_to_evaluate=None)
    failures += not check("the task is put on hold as before", tb.updates[-1]["status"] == "pending", tb.updates[-1])

    print("\n=== a failed dataset cannot be marked ===")
    # the next cycle would read the same datasets again at once, so the task waits as a whole as before
    tb, errors = run_task({1: failed, 2: failed}, n_datasets_to_evaluate=5, mark_ok=False)
    failures += not check("the task is put on hold at once", tb.updates[0]["status"] == "pending", tb.updates[0])
    failures += not check("...and stays on hold", tb.updates[-1]["status"] == "pending", tb.updates[-1])

    print("\n=== the brokerage says the whole task is waiting ===")
    tb, errors = run_task({1: Interaction.SC_WAITING, 2: failed}, n_datasets_to_evaluate=5)
    failures += not check("no crash", not errors, errors)
    failures += not check("the task is put on hold at once", tb.updates[0]["status"] == "pending", tb.updates[0])
    failures += not check("...without the pending timeout running", tb.updates[0]["setFrozenTime"] is False, tb.updates[0])
    failures += not check("...and the waiting dataset is not marked", (1, True) not in tb.frozen_calls, tb.frozen_calls)
    failures += not check("...and stays on hold", tb.updates[-1]["status"] == "pending", tb.updates[-1])
    failures += not check("no datasets are counted", tb.count_calls == [], tb.count_calls)

    print("\n=== a merging input fails ===")
    tb, errors = run_task({1: failed}, chunks=[FakeChunk(1, is_merging=True)])
    failures += not check("the task is put on hold as before", tb.updates[-1]["status"] == "pending", tb.updates[-1])
    failures += not check("...and the merge dataset is not marked", tb.frozen_calls == [], tb.frozen_calls)

    print("\n=== jobs are submitted for one dataset and another fails ===")
    tb, errors = run_task({1: succeeded, 2: failed}, chunks=[FakeChunk(1, frozen_time=OLD_TIME), FakeChunk(2)])
    failures += not check("no crash", not errors, errors)
    failures += not check("the dataset which failed long ago is evaluated as usual again", (1, False) in tb.frozen_calls, tb.frozen_calls)
    failures += not check("the failing dataset waits by itself", (2, True) in tb.frozen_calls, tb.frozen_calls)
    failures += not check("no datasets are counted", tb.count_calls == [], tb.count_calls)
    failures += not check("the task stays running", tb.updates[-1]["status"] == "running", tb.updates[-1])
    failures += not check("...and is not failing any more", tb.updates[-1]["set_frozen_time_without_pending"] is False, tb.updates[-1])

    print("\n=== a later input does not write back the stale status of its copy ===")
    # the task starts as ready. The first input submits jobs and the task becomes running, then the second
    # input fails. Its copy still holds ready, and the status column is in the shared map of changes
    tb, errors = run_task({1: succeeded, 2: failed}, status="ready")
    failures += not check("no crash", not errors, errors)
    failures += not check("the first input sets running", tb.updates[0]["written"].get("status") == "running", tb.updates[0])
    failures += not check("the second input keeps running", tb.updates[-1]["written"].get("status") == "running", tb.updates[-1]["written"])
    failures += not check("...and the next cycle comes without waiting", tb.updates[-1]["setOldModTime"] is True, tb.updates[-1])

    print("\n=== jobs are submitted after an earlier input put the task on hold ===")
    # the merging input fails and puts the task on hold, then the next input submits jobs
    tb, errors = run_task({1: failed, 2: succeeded}, chunks=[FakeChunk(1, is_merging=True), FakeChunk(2)])
    failures += not check("no crash", not errors, errors)
    failures += not check("the first input puts the task on hold", tb.updates[0]["written"].get("oldStatus") == "running", tb.updates[0])
    written = tb.updates[-1]["written"]
    failures += not check("the task is running again", written.get("status") == "running", written)
    failures += not check("...without keeping the status before the hold", "oldStatus" in written and written["oldStatus"] is None, written)

    print("\n=== a copy takes over what another copy changed ===")
    orig_task_spec = JediTaskSpec()
    object.__setattr__(orig_task_spec, "status", "ready")
    object.__setattr__(orig_task_spec, "frozenTime", OLD_TIME)
    first, second = copy.copy(orig_task_spec), copy.copy(orig_task_spec)
    first.status = "running"
    first.frozenTime = None
    failures += not check("the copies share the map of changes", ":status" in second.valuesMap(onlyChanged=True))
    failures += not check("...so the stale values would be written", second.valuesMap(onlyChanged=True)[":frozenTime"] == OLD_TIME)
    second.take_over_changes(first)
    written = second.valuesMap(onlyChanged=True)
    failures += not check("the taken over values are written", written[":status"] == "running" and written[":frozenTime"] is None, written)
    failures += not check("columns nobody changed are not written", ":taskName" not in written, written)

    print(f"\n{'ALL PASSED' if failures == 0 else f'{failures} FAILED'}")
    return failures


if __name__ == "__main__":
    sys.exit(1 if main() else 0)
