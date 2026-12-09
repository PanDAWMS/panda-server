"""
Offline check of how ContentsFeeder holds a workflow step for its siblings' brokerage.

A step with no input is held (WH bit 2) until its data-bound siblings are brokered. The hold has
to be decided before any of the task's datasets is fed. A defined task is picked up by the feeder
only through a dataset still in defined/toupdate (or a mutable one), so if the datasets were set to
ready before the task went to pending, the task comes back to defined after the hold and is never
fed again. That is how task 54035446 of workflow 150 got stuck.

Run from the repository root:  python3 pandajedi/jediorder/tests/workflow_brokerage_holdup_test.py
"""

import datetime
import importlib.abc
import importlib.machinery
import json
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

from pandajedi.jediorder import ContentsFeeder  # noqa: E402
from pandaserver.taskbuffer.JediDatasetSpec import JediDatasetSpec  # noqa: E402
from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec  # noqa: E402

TASK_ID = 54035446
WAIT_MINUTES = 60

# the pending cycle the hold expires with
ContentsFeeder.jedi_config = cast(Any, types.SimpleNamespace(watchdog=types.SimpleNamespace(waitForPending=WAIT_MINUTES)))


class Recorder:
    """Answers any call with None, and remembers which were made"""

    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        def call(*a, **k):
            self.calls.append(name)
            return None

        return call


class FakeDDM(Recorder):
    def getDatasetMetaData(self, *a, **k):
        self.calls.append("getDatasetMetaData")
        # stop the loop here: whether it was entered is all this harness asks
        raise RuntimeError("dataset loop entered")


class FakeDDMInterface:
    def __init__(self):
        self.client = FakeDDM()
        self.lookups = 0

    def getInterface(self, *a, **k):
        self.lookups += 1
        return self.client


class FakeTaskBuffer(Recorder):
    def __init__(self, task_spec):
        super().__init__()
        self.task_spec = task_spec
        self.status_updates = []
        self.task_updates = []

    def getTaskWithID_JEDI(self, *a, **k):
        return True, self.task_spec

    def getDatasetsWithJediTaskID_JEDI(self, *a, **k):
        return True, []

    def getTaskParamsWithID_JEDI(self, *a, **k):
        return json.dumps({"taskName": "generate_some", "vo": "atlas"})

    def updateTaskStatusByContFeeder_JEDI(self, jedi_task_id, task_spec=None, **kwargs):
        self.status_updates.append({"status": None if task_spec is None else task_spec.status, **kwargs})
        return True, "ready"

    def updateTask_JEDI(self, task_spec, criteria, **kwargs):
        written = {key[1:]: value for key, value in task_spec.valuesMap(onlyChanged=True).items()}
        self.task_updates.append(written)
        return True, 1


def make_task(age_minutes, split_rule="WK=150,WH=2"):
    task_spec = JediTaskSpec()
    values = {
        "jediTaskID": TASK_ID,
        "vo": "atlas",
        "prodSourceLabel": "user",
        "status": "defined",
        "gshare": "User Analysis",
        "splitRule": split_rule,
        "creationDate": datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - datetime.timedelta(minutes=age_minutes),
    }
    for attr, value in values.items():
        object.__setattr__(task_spec, attr, value)
    return task_spec


def make_dataset():
    dataset_spec = JediDatasetSpec()
    for attr, value in {
        "jediTaskID": TASK_ID,
        "datasetID": 1,
        "datasetName": "user.flin:user.flin.workflow_test.signal",
        "type": "input",
        "status": "defined",
    }.items():
        object.__setattr__(dataset_spec, attr, value)
    return dataset_spec


def run_feeder(task_spec):
    task_buffer = FakeTaskBuffer(task_spec)
    ddm = FakeDDMInterface()
    thread = ContentsFeeder.ContentsFeederThread(None, None, cast(Any, task_buffer), cast(Any, ddm), "pid")
    thread.feed_contents_to_tasks([(TASK_ID, [make_dataset()])])
    return task_buffer, ddm


def check(label, condition, detail=""):
    print(f"  {'PASS' if condition else 'FAIL'}  {label}{'  ' + str(detail) if detail and not condition else ''}")
    return condition


def main():
    failures = 0

    print("\n=== a free step within the wait window is held before any dataset is fed ===")
    task_spec = make_task(age_minutes=1)
    tb, ddm = run_feeder(task_spec)
    failures += not check("the task goes to pending", [u["status"] for u in tb.status_updates] == ["pending"], tb.status_updates)
    failures += not check("...keeping defined to come back to", task_spec.oldStatus == "defined", task_spec.oldStatus)
    failures += not check("...with the hold in its errorDialog", "data-bound steps of workflow 150" in (task_spec.errorDialog or ""), task_spec.errorDialog)
    failures += not check("no DDM client is looked up", ddm.lookups == 0, ddm.lookups)
    failures += not check("no dataset is read", ddm.client.calls == [], ddm.client.calls)
    failures += not check("no dataset is written", "insertFilesForDataset_JEDI" not in tb.calls and "updateDataset_JEDI" not in tb.calls, tb.calls)
    failures += not check("the hold stays in the split rule", task_spec.is_workflow_brokerage_holdup(), task_spec.splitRule)
    failures += not check("...and is not mistaken for the missing DDM case", "no DDM interface" not in (task_spec.errorDialog or ""), task_spec.errorDialog)

    print("\n=== the same step past the pending cycle is let go and fed ===")
    task_spec = make_task(age_minutes=WAIT_MINUTES + 5)
    tb, ddm = run_feeder(task_spec)
    failures += not check("the brokerage hold is cleared", not task_spec.is_workflow_brokerage_holdup(), task_spec.splitRule)
    failures += not check("...and written", tb.task_updates and "WH" not in (tb.task_updates[0].get("splitRule") or ""), tb.task_updates)
    failures += not check(
        "...without the feeder's own changes", tb.task_updates and set(tb.task_updates[0]) <= {"jediTaskID", "status", "splitRule"}, tb.task_updates
    )
    failures += not check("the dataset loop runs", ddm.client.calls == ["getDatasetMetaData"], ddm.client.calls)

    print("\n=== a step with the input hold only is fed as before ===")
    task_spec = make_task(age_minutes=1, split_rule="WK=150,WH=1")
    tb, ddm = run_feeder(task_spec)
    failures += not check("the dataset loop runs", ddm.client.calls == ["getDatasetMetaData"], ddm.client.calls)
    failures += not check("the input hold is kept", task_spec.is_workflow_holdup(), task_spec.splitRule)

    print("\n=== an ordinary task is fed as before ===")
    task_spec = make_task(age_minutes=1, split_rule="MD=1")
    tb, ddm = run_feeder(task_spec)
    failures += not check("the dataset loop runs", ddm.client.calls == ["getDatasetMetaData"], ddm.client.calls)
    failures += not check("nothing about a workflow hold", "held until" not in (task_spec.errorDialog or ""), task_spec.errorDialog)

    print(f"\n{'ALL PASSED' if failures == 0 else f'{failures} FAILED'}")
    return failures


if __name__ == "__main__":
    sys.exit(1 if main() else 0)
