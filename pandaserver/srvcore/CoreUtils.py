import copy
import datetime
import json
import math
import os
import re
import reprlib
import subprocess
from collections.abc import Callable, Sequence
from threading import Lock
from typing import TYPE_CHECKING, Any, Generator, TypedDict, TypeVar, overload

from pandacommon.pandautils.PandaUtils import naive_utcnow

if TYPE_CHECKING:
    # Importing these for real makes this module read a configuration file at import time,
    # and it has no other reason to need one. Annotations are evaluated at runtime in this
    # tree, so the uses below are quoted.
    from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec
    from pandaserver.taskbuffer.JobSpec import JobSpec
    from pandaserver.taskbuffer.SiteSpec import SiteSpec

# create_shards passes its elements straight through, so the shard type follows the input
_ShardElement = TypeVar("_ShardElement")


# shortened representation of values for logging, so that large payloads do not flood the logs.
# The limits apply at every nesting level: strings keep their first and last characters, dicts and
# lists keep their first entries, and anything nested deeper than maxlevel is shown as {...} or [...]
_log_repr = reprlib.Repr()
_log_repr.maxstring = 200
_log_repr.maxother = 200
_log_repr.maxdict = 10
_log_repr.maxlist = 10
_log_repr.maxtuple = 10
_log_repr.maxset = 10
_log_repr.maxlevel = 3
# the limits above multiply with nesting, so cap the total length as well
_LOG_REPR_MAX_LENGTH = 1000


def shorten_for_log(value: Any) -> str:
    text = _log_repr.repr(value)
    if len(text) > _LOG_REPR_MAX_LENGTH:
        text = text[:_LOG_REPR_MAX_LENGTH] + f"... ({len(text)} chars shortened to {_LOG_REPR_MAX_LENGTH})"
    return text


# replacement for commands
def commands_get_status_output(com: str) -> tuple[int, str]:
    data = ""
    try:
        p = subprocess.Popen(
            com,
            shell=True,
            universal_newlines=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        data, unused_err = p.communicate()
        retcode = p.poll()
        if retcode:
            ex = subprocess.CalledProcessError(retcode, com)
            raise ex
        status = 0
    except subprocess.CalledProcessError as ex:
        status = ex.returncode
    if data[-1:] == "\n":
        data = data[:-1]
    return status, data


# extract name from DN
@overload
def clean_user_id(id: str) -> str: ...
@overload
def clean_user_id(id: None) -> None: ...
@overload
def clean_user_id(id: str | None) -> str | None: ...
def clean_user_id(id: str | None) -> str | None:
    if id is None:
        # the bare except below already returned the argument unchanged for anything the
        # regexes could not be applied to; saying so up front is the same answer
        return None
    try:
        up = re.compile(r"/(DC|O|OU|C|L)=[^\/]+")
        username = up.sub("", id)
        up2 = re.compile("/CN=[0-9]+")
        username = up2.sub("", username)
        up3 = re.compile(" [0-9]+")
        username = up3.sub("", username)
        up4 = re.compile("_[0-9]+")
        username = up4.sub("", username)
        username = username.replace("/CN=proxy", "")
        username = username.replace("/CN=limited proxy", "")
        username = username.replace("limited proxy", "")
        username = re.sub("/CN=Robot:[^/]+", "", username)
        username = re.sub("/CN=nickname:[^/]+", "", username)
        pat = re.compile(r".*/CN=([^\/]+)/CN=([^\/]+)")
        mat = pat.match(username)
        if mat:
            username = mat.group(2)
        else:
            username = username.replace("/CN=", "")
        if username.lower().find("/email") > 0:
            username = username[: username.lower().find("/email")]
        pat = re.compile(".*(limited.*proxy).*")
        mat = pat.match(username)
        if mat:
            username = mat.group(1)
        username = username.replace("(", "")
        username = username.replace(")", "")
        username = username.replace("'", "")
        name_wo_email = re.sub(r" [a-z][\w\.-]+@[\w\.-]+(?:\.\w+)+", "", username).strip()
        if " " in name_wo_email:
            username = name_wo_email
        return username
    except Exception:
        return id


# extract bare string from DN
def get_bare_dn(dn: str, keep_proxy: bool = False, keep_digits: bool = True) -> str:
    dn = re.sub("/CN=limited proxy", "", dn)
    if keep_proxy:
        dn = re.sub("/CN=proxy(/CN=proxy)+", "/CN=proxy", dn)
    else:
        dn = re.sub("(/CN=proxy)+", "", dn)
    if not keep_digits:
        dn = re.sub(r"(/CN=\d+)+$", "", dn)
    return dn


# extract id string from DN
def get_id_from_dn(dn: str, keep_proxy: bool = False, keep_digits: bool = True) -> str:
    m = re.search("/CN=nickname:([^/]+)", dn)
    if m:
        return m.group(1)
    return get_bare_dn(dn, keep_proxy, keep_digits)


def get_distinguished_name_list(distinguished_name: str) -> list[str]:
    """
    Get a list of possible distinguished names from a string, including legacy and RFC formats.

    Args:
        distinguished_name (str): The distinguished name string.

    Returns:
        list: A list of possible distinguished names.
    """
    name_list = []
    # characters to be escaped in RFC format
    trans_table = str.maketrans({",": r"\,", "+": r"\+", '"': r"\"", "\\": r"\\", "<": r"\<", ">": r"\>", ";": r"\;"})
    # loop over distinguished name and without-CN form
    for tmp_name in [distinguished_name, get_bare_dn(distinguished_name, keep_digits=False)]:
        name_list.append(tmp_name)
        # replace backslashes with commas and reverse substrings to be converted to RFC format
        tmp_list = [s.translate(trans_table) for s in tmp_name.split("/") if s]
        name_list.append(",".join(tmp_list[::-1]))
    return name_list


# names of the output of official tasks, group.<working group>.* or the old group<yy>.<working group>.*
_OFFICIAL_OUTPUT_NAME_PATTERN = re.compile(r"^group(\d{2})?\.([^.]+)\.")


def get_production_working_groups(fqans: list[str]) -> list[str]:
    """
    Get the working groups whose production role the FQANs hold, e.g. phys-hdbs for
    /atlas/phys-hdbs/Role=production. The production role of the VO itself, /atlas/Role=production,
    is not of a working group, and usatlas is left out since its production role is taken as that
    of the VO.

    Args:
        fqans (list): VOMS FQANs, from x509 or made from the groups claim of a token

    Returns:
        list: names of the working groups, in the order of the FQANs without duplicates
    """
    working_groups: list[str] = []
    for fqan in fqans:
        match = re.search("/[^/]+/([^/]+)/Role=production", fqan)
        if match is None:
            continue
        working_group = match.group(1)
        if working_group != "usatlas" and working_group not in working_groups:
            working_groups.append(working_group)
    return working_groups


def select_working_group(fqans: list[str], task_params: dict[str, Any]) -> tuple[str | None, str | None]:
    """
    Select the working group of a task submitted without the production role, which has to be one
    whose production role the submitter holds. An official task takes the one named in workingGroup,
    else the one in the name of its output, group.<working group>.*, else the only one the submitter
    holds. Any other task has a working group only when workingGroup names one.

    Args:
        fqans (list): VOMS FQANs of the submitter
        task_params (dict): task parameters, of which workingGroup, official and taskName are read

    Returns:
        tuple: (working group, None) with the name as the FQANs spell it, (None, None) when the task
            has no working group, or (None, message) when the submitter is not entitled to one
    """
    working_groups = get_production_working_groups(fqans)
    is_official = task_params.get("official") is True
    requested = task_params.get("workingGroup")
    source = "workingGroup"
    if requested in ["", None, "NULL"]:
        requested = None
        if is_official:
            match = _OFFICIAL_OUTPUT_NAME_PATTERN.search(str(task_params.get("taskName", "")))
            if match is not None:
                requested = match.group(2)
                source = "the output name"
    if requested is None:
        if not is_official:
            return None, None
        if len(working_groups) == 1:
            return working_groups[0], None
        if not working_groups:
            return None, "an official task requires the production role of a working group"
        return None, f"the working group of the official task is ambiguous among {working_groups}. Set workingGroup (--workingGroup) to one of them"
    for working_group in working_groups:
        if working_group.lower() == str(requested).lower():
            return working_group, None
    return None, f"the working group {requested} given by {source} is not one with the production role {working_groups}"


def normalize_cpu_model(cpu_model: str) -> str:
    cpu_model = cpu_model.upper()
    # Remove GHz, cache sizes, and redundant words
    cpu_model = re.sub(r"@\s*\d+(\.\d+)?\s*GHZ", "", cpu_model)
    cpu_model = re.sub(r"\d+\s*KB", "", cpu_model)
    cpu_model = re.sub(r"CORE PROCESSOR\s*\([^)]*\)", "", cpu_model)
    cpu_model = re.sub(r"\b\d+-CORE\b", "", cpu_model)
    cpu_model = re.sub(r"CPU|CORE|PROCESSOR|SCALABLE|\(R\)|\(TM\)", "", cpu_model)
    cpu_model = re.sub(r"\s+", " ", cpu_model)
    cpu_model = cpu_model.strip()
    return cpu_model


def clean_host_name(host_name: str) -> str:
    # If the worker node comes in the slot1@worker1.example.com format, we remove the slot1@ part
    match = re.search(r"@(.+)", host_name)
    host_name = match.group(1) if match else host_name

    # Special handling for ATLAS worker nodes to extract the third field of the hostname, since the first 2 fields are not unique
    # e.g. atlprd55-xyz-<third_field>.cern.ch
    match = re.match(r"^atlprd\d+-[^-]+-([^.]+\.cern\.ch)$", host_name)
    host_name = match.group(1) if match else host_name

    return host_name


# resolve string bool
def resolve_bool(param: Any) -> Any:
    if isinstance(param, bool):
        return param
    if param == "True":
        return True
    if param == "False":
        return False
    return param


# cached object
class CachedObject:
    # whatever update_func returns, which differs per cache, and None until the first
    # successful update
    cachedObj: Any

    # constructor
    def __init__(self, name: str, time_interval: int, update_func: Callable[[], tuple[Any, Any]], log_stream: Any) -> None:
        # name
        self.name = name
        # cached object
        self.cachedObj = None
        # datetime of last updated
        self.lastUpdated = naive_utcnow()
        # update frequency
        self.timeInterval = datetime.timedelta(seconds=time_interval)
        # lock
        self.lock = Lock()
        # function to update object
        self.updateFunc = update_func
        # log
        self.log_stream = log_stream

    # update obj
    def update(self) -> None:
        # lock
        self.lock.acquire()
        # get current datetime
        current = naive_utcnow()
        # update if old
        if self.cachedObj is None or current - self.lastUpdated > self.timeInterval:
            self.log_stream.debug(f"PID={os.getpid()} renewing {self.name} cache")
            try:
                tmp_stat, tmp_out = self.updateFunc()
                self.log_stream.debug(f"PID={os.getpid()} got for {self.name} {tmp_stat}")
                if tmp_stat:
                    self.cachedObj = tmp_out
            except Exception as e:
                self.log_stream.error(f"PID={os.getpid()} failed to renew {self.name} due to {str(e)}")
            self.lastUpdated = current
        # release
        self.lock.release()
        # return
        return

    # contains
    def __contains__(self, item: Any) -> bool:
        self.update()
        contains = False
        try:
            contains = item in self.cachedObj
        except TypeError:
            pass
        return contains

    # get item
    def __getitem__(self, name: Any) -> Any:
        self.update()
        return self.cachedObj[name]

    # get method
    def get(self, *var: Any) -> Any:
        return self.cachedObj.get(*var)

    # get object
    def get_object(self) -> Any:
        self.lock.acquire()
        return self.cachedObj

    # release object
    def release_object(self) -> None:
        self.lock.release()


# dictionary of caches
class CacheDict:
    """
    Dictionary of caches with periodic cleanup
    """

    # constructor
    def __init__(self, update_interval: int = 10, cleanup_interval: int = 60) -> None:
        self.idx = 0
        self.lock = Lock()
        self.cache_dict: dict[Any, dict[str, Any]] = {}
        self.update_interval = datetime.timedelta(minutes=update_interval)
        self.cleanup_interval = datetime.timedelta(minutes=cleanup_interval)
        self.last_cleanup = naive_utcnow()

    def cleanup(self, tmp_log: Any) -> None:
        """
        Cleanup caches
        :param tmp_log: logger
        """
        with self.lock:
            current = naive_utcnow()
            if current - self.last_cleanup > self.cleanup_interval:
                for name in list(self.cache_dict):
                    cache = self.cache_dict[name]
                    if current - cache["last_updated"] > self.cleanup_interval:
                        tmp_log.debug(f"""deleting cache #{self.cache_dict[name]["idx"]}""")
                        del self.cache_dict[name]
                self.last_cleanup = current

    def get(self, name: Any, tmp_log: Any, update_func: Callable[..., Any], *update_args: Any, **update_kwargs: Any) -> Any:
        """
        Get updated object
        :param name: name of cache
        :param tmp_log: logger
        :param update_func: function to update object
        :param update_args: arguments for update function
        :param update_kwargs: keyword arguments for update function
        :return: object or None
        """
        self.cleanup(tmp_log)
        with self.lock:
            obj = self.cache_dict.get(name)
            if obj and naive_utcnow() - obj["last_updated"] <= self.update_interval:
                tmp_log.debug(f"""reusing cache #{obj["idx"]}""")
                return obj["obj"]
            if obj:
                # update if old
                tmp_log.debug(f"""updating cache #{obj["idx"]}""")
                func, args, kwargs = obj["update_func"], obj["update_args"], obj["update_kwargs"]
            else:
                func, args, kwargs = update_func, update_args, update_kwargs
        # made outside the lock, so that a slow update function, e.g. one asking an IdP, does not hold
        # up the other threads of the process. Threads missing the same name at once each make the
        # object, and the last one is kept
        new_obj = func(*args, **kwargs)
        with self.lock:
            obj = self.cache_dict.get(name)
            if obj is None:
                tmp_log.debug(f"creating new cache #{self.idx}")
                self.cache_dict[name] = {
                    "obj": new_obj,
                    "last_updated": naive_utcnow(),
                    "update_func": update_func,
                    "update_args": update_args,
                    "update_kwargs": update_kwargs,
                    "idx": self.idx,
                }
                self.idx += 1
            else:
                obj["obj"] = new_obj
                obj["last_updated"] = naive_utcnow()
        return new_obj

    def delete(self, name: Any) -> None:
        """
        Delete a cache, so that the next get makes the object again
        :param name: name of cache
        """
        with self.lock:
            self.cache_dict.pop(name, None)


# convert datetime to string
class NonJsonObjectEncoder(json.JSONEncoder):
    def default(self, obj: Any) -> Any:
        if isinstance(obj, datetime.datetime):
            return {"_datetime_object": obj.strftime("%Y-%m-%d %H:%M:%S.%f")}
        return json.JSONEncoder.default(self, obj)


# hook for json decoder
def as_python_object(dct: dict[str, Any]) -> Any:
    if "_datetime_object" in dct:
        return datetime.datetime.strptime(str(dct["_datetime_object"]), "%Y-%m-%d %H:%M:%S.%f")
    return dct


# get effective file size
def getEffectiveFileSize(fsize: int | None, startEvent: int | None, endEvent: int | None, nEvents: int | None) -> float:
    inMB = 1024 * 1024
    if fsize in [None, 0]:
        # use dummy size for pseudo input
        effectiveFsize: float = inMB
    elif nEvents is not None and startEvent is not None and endEvent is not None:
        # take event range into account
        effectiveFsize = int(float(fsize) * float(endEvent - startEvent + 1) / float(nEvents))
    else:
        effectiveFsize = fsize
    # use dummy size if input is too small
    if effectiveFsize == 0:
        effectiveFsize = inMB
    # in MB
    effectiveFsize = float(effectiveFsize) / inMB
    # return
    return effectiveFsize


# get effective number of events
def getEffectiveNumEvents(startEvent: int | None, endEvent: int | None, nEvents: int | None) -> int:
    if endEvent is not None and startEvent is not None:
        evtCounts = endEvent - startEvent + 1
        if evtCounts > 0:
            return evtCounts
        return 1
    if nEvents is not None:
        return nEvents
    return 1


# get memory usage
def getMemoryUsage() -> int | None:
    try:
        t = open(f"/proc/{os.getpid()}/status")
        v = t.read()
        t.close()
        value: float = 0
        for line in v.split("\n"):
            if line.startswith("VmRSS"):
                items = line.split()
                value = int(items[1])
                if items[2] in ["kB", "KB"]:
                    value /= 1024
                elif items[2] in ["mB", "MB"]:
                    pass
                break
        return int(value)
    except Exception:
        return None


# check process
def checkProcess(pid: int) -> bool:
    return os.path.exists(f"/proc/{pid}/status")


# offset for walltime
wallTimeOffset = 10 * 60


# convert config parameters
def convert_config_params(itemStr: str) -> list[Any]:
    items = itemStr.split(":")
    newItems: list[Any] = []
    for item in items:
        if item == "":
            newItems.append(None)
        elif "," in item:
            newItems.append(item.split(","))
        else:
            try:
                newItems.append(int(item))
            except Exception:
                newItems.append(item)
    return newItems


# parse init params
def parse_init_params(par: str | list[Any] | None) -> list[Any]:
    if isinstance(par, list):
        return par
    try:
        return par.split("|")  # type: ignore[union-attr]  # None is what the except is for
    except Exception:
        return [par]


# get config param for vo and prodSourceLabel
def getConfigParam(configStr: str, vo: str | None, sourceLabel: str | None) -> str | None:
    try:
        for _ in configStr.split(","):
            items = configStr.split(":")
            vos = items[0].split("|")
            sourceLabels = items[1].split("|")
            if vo not in ["", "any"] and vo not in vos and None not in vos and "any" not in vos and "" not in vos:
                continue
            if (
                sourceLabel not in ["", "any"]
                and sourceLabel not in sourceLabels
                and None not in sourceLabels
                and "any" not in sourceLabels
                and "" not in sourceLabels
            ):
                continue
            return ",".join(items[2:])
    except Exception:
        pass
    return None


# get percentile until numpy 1.5.X becomes available
def percentile(inList: Sequence[float], percent: float, idMap: dict[Any, Any]) -> tuple[float, list[float]]:
    inList = sorted(copy.copy(inList))
    k = (len(inList) - 1) * float(percent) / 100
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        retVal = inList[int(f)]
        return retVal, [retVal]
    val0 = inList[int(f)]
    val1 = inList[int(c)]
    d0 = val0 * (c - k)
    d1 = val1 * (k - f)
    retVal = d0 + d1
    return retVal, [val0, val1]


# get max walltime and cpu count
def getJobMaxWalltime(taskSpec: "JediTaskSpec", inputChunk: Any, totalMasterEvents: int, jobSpec: "JobSpec", siteSpec: "SiteSpec") -> None:
    try:
        # read once: the guard below is on this value, and the arithmetic that follows it needs
        # to be known to have a number rather than calling the getter a second time
        cpu_time = taskSpec.getCpuTime()
        if cpu_time is None:
            # use PQ maxtime when CPU time is not defined
            jobSpec.maxWalltime = siteSpec.maxtime
            jobSpec.maxCpuCount = siteSpec.maxtime
        else:
            # the walltime is built up in a local: the column it lands in reads back as the
            # string "NULL" when unset, which none of the arithmetic below can take
            max_walltime = cpu_time
            if max_walltime > 0:
                max_walltime *= totalMasterEvents
                if siteSpec.coreCount > 0:
                    max_walltime /= float(siteSpec.coreCount)
                if siteSpec.corepower not in [0, None]:
                    max_walltime /= siteSpec.corepower
            if taskSpec.cpuEfficiency not in [None, 0]:
                max_walltime /= float(taskSpec.cpuEfficiency) / 100.0
            if taskSpec.baseWalltime is not None:
                max_walltime += taskSpec.baseWalltime
            jobSpec.maxWalltime = int(max_walltime)
            if taskSpec.useHS06():
                jobSpec.maxCpuCount = jobSpec.maxWalltime
    except Exception:
        pass


# use direct IO for job
def use_direct_io_for_job(task_spec: "JediTaskSpec", site_spec: "SiteSpec", input_chunk: Any) -> bool:
    # not for merging
    if input_chunk and input_chunk.isMerging:
        return False
    # always
    if site_spec.always_use_direct_io():
        return True
    # force copy-to-scratch
    if task_spec.useLocalIO():
        return False
    # depends on task and site specs
    if task_spec.allowInputLAN() is not None and site_spec.isDirectIO():
        return True
    return False


# stopwatch
class StopWatch:
    """Utility class to measure timing information."""

    def __init__(self, identifier: str | None = None):
        self.start_time = datetime.datetime.now()
        self.checkpoint = self.start_time
        # name of the step being timed, unset until the first get_elapsed_time() call
        self.step_name: str | None = None
        self.identifier = identifier

    def reset(self) -> None:
        """Reset the stopwatch."""
        self.start_time = datetime.datetime.now()
        self.checkpoint = self.start_time
        self.step_name = None

    def get_elapsed_time(self, new_step_name: str) -> str:
        """Get the elapsed time since the stopwatch was started and the duration since the last checkpoint.
        :param new_step_name: The name of the next step.
        Returns:
            str: A string with the elapsed time and the duration since the last checkpoint.
        """
        now = datetime.datetime.now()
        total_delta = now - self.start_time
        duration_delta = now - self.checkpoint
        return_str = ""
        if self.identifier:
            return_str += f"{self.identifier}: "
        return_str += f"elapsed {total_delta.seconds}.{int(total_delta.microseconds / 1000):03d} sec. "
        if self.step_name is not None:
            return_str += f"{self.step_name} took {duration_delta.seconds}.{int(duration_delta.microseconds / 1000):03d} sec. "
        if new_step_name:
            return_str += f"{new_step_name} started."
        else:
            return_str += "done."
        self.checkpoint = now
        self.step_name = new_step_name
        return return_str


# construct execution comment to reassign a task
def make_reassign_comment(site: str | None = None, cloud: str | None = None, nucleus: str | None = None, mode: str | None = None) -> str:
    """
    Construct execution comment to reassign a task to a site, cloud or nucleus with different modes.

    :param site: target site for reassignment
    :param cloud: target cloud for reassignment
    :param nucleus: target nucleus for reassignment
    :param mode: can be "nokill" to avoid killing running jobs and "soft" to trigger rebrokerage without killing running jobs

    :return: execution comment for task reassignment
    """
    # reassign to site, nucleus or cloud. Note that Prodsys use blah="" to trigger rebrokerage
    if site is not None:
        comment = f"site:{site}:y"  # set 'y' to go back to oldStatus bypassing rebrokerage
    else:
        if nucleus is not None:
            comment = f"nucleus:{nucleus}"
        else:
            comment = f"cloud:{cloud}"
        # set 'y' to trigger rebrokerage
        comment += ":n"

    # set additional modes
    if mode == "nokill":
        comment += ":nokill reassign"
    elif mode == "soft":
        comment += ":soft reassign"

    return comment


class ReassignInstructions(TypedDict):
    """What parse_reassign_comment() reads out of a task reassignment comment.

    A per-key type rather than a dict[str, ...] union: the callers assign "value" to
    spec columns typed str, and a union wide enough to also cover the bool would make
    every one of those a type error for a value the parser never puts there.
    """

    target: str
    value: str | None
    back_to_old_status: bool
    mode: str | None


# parse execution comment to get task reassignment instructions
def parse_reassign_comment(comment: str) -> ReassignInstructions:
    """
    Parse execution comment to get task reassignment instructions, including target site/cloud/nucleus, whether to go back to old status and additional modes.

    :param comment: execution comment for task reassignment

    :return: a dictionary with keys "target", "value", "back_to_old_status" and "mode" (if any)
    """
    info: ReassignInstructions = {"target": "site", "value": None, "back_to_old_status": False, "mode": None}
    try:
        items = comment.split(":")
        if len(items) >= 3:
            info["target"] = items[0]
            info["value"] = items[1]
            info["back_to_old_status"] = items[2] == "y"
            if len(items) > 3:
                info["mode"] = items[3]
    except Exception:
        pass
    return info


def create_shards(input_list: list[_ShardElement], size: int) -> Generator[list[_ShardElement], None, None]:
    """
    Partitions input into shards of a given size for bulk operations.
    @author: Miguel Branco in DQ2 Site Services code

    Args:
        input_list (list): list to be partitioned
        size (int): size of the shards

    Returns:
        list: list of shards

    """
    shard, i = [], 0
    for element in input_list:
        shard.append(element)
        i += 1
        if i == size:
            yield shard
            shard, i = [], 0

    if i > 0:
        yield shard
