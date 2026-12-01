"""
API endpoints for submitting and polling async processing requests.
Currently supports grep (rg) on log files and listing them; extensible to other request types.
"""

import datetime
import json
import os
import uuid
from threading import Lock
from typing import Any, Dict, List, Sequence

from pandacommon.pandalogger.LogWrapper import LogWrapper
from pandacommon.pandalogger.PandaLogger import PandaLogger

from pandaserver.api.v1.common import (
    generate_response,
    get_dn,
    is_authorized_to_read,
    parse_utc_time,
    request_validation,
    set_owner_info,
)
from pandaserver.asyncprocess.db_read.request_shape import MAX_QUERIES
from pandaserver.asyncprocess.db_read_handlers import REQUEST_TYPE as DB_READ_REQUEST_TYPE
from pandaserver.asyncprocess.log_files import is_log_file
from pandaserver.srvcore import CoreUtils
from pandaserver.srvcore.CoreUtils import clean_user_id
from pandaserver.srvcore.panda_request import PandaRequest
from pandaserver.taskbuffer.db_proxy_mods.async_request_module import (
    ANY_MACHINE,
    SERVICE_SERVER,
    STRUCTURED_RESULT_KEY,
)
from pandaserver.taskbuffer.TaskBuffer import TaskBuffer

_logger = PandaLogger().getLogger("api_async_process")

# Installed by init_task_buffer() before any handler runs, so these are declared
# non-Optional for the same reason as BaseModule.conn/cur: an Optional type would
# only push a None check onto every handler without making any of them safer.
global_task_buffer: TaskBuffer = None  # type: ignore[assignment]
global_dispatch_parameter_cache: CoreUtils.CachedObject = None  # type: ignore[assignment]

global_lock = Lock()


def init_task_buffer(task_buffer: TaskBuffer) -> None:
    """Initialize the task buffer. Must be called before any other method."""
    with global_lock:
        global global_task_buffer
        global_task_buffer = task_buffer

        global global_dispatch_parameter_cache
        global_dispatch_parameter_cache = CoreUtils.CachedObject("dispatcher_params", 60 * 10, task_buffer.get_special_dispatch_params, _logger)


def _is_authorized_with_allowlist(req: PandaRequest) -> tuple[bool, str]:
    """Check whether the caller's DN is in the allowAsyncRequest list."""
    compact_dn = clean_user_id(get_dn(req))
    global global_dispatch_parameter_cache
    with global_lock:
        global_dispatch_parameter_cache.update()
    if global_dispatch_parameter_cache is None:
        return False, "authorization cache not ready"
    allowed = global_dispatch_parameter_cache.get("allowAsyncRequest", [])
    if compact_dn not in allowed:
        return False, f"'{compact_dn}' is not authorized"
    return True, f"'{compact_dn}' is authorized"


# bounds for the sleep+echo request
MAX_SLEEP_SECONDS = 60  # cap below the processor's subprocess timeout (240s)
MAX_MESSAGE_LENGTH = 100  # cap echoed message size

# terminal statuses of a result row
TERMINAL_STATUSES = ("done", "failed")
# bounds for the grep request.  The processor stops the matcher once it keeps
# the 1 MB a result can store, so neither bound is about the daemon's memory.
# MAX_MATCH_LIMIT only ever removes output the caller could not have received
# anyway.  MAX_TAIL_BYTES is about time: a grep is stopped after 240 s, and the
# disks of the production servers read their live logs cold at 7 to 33 MB/s
# (2026-10 and 11), which reads 3 GiB in 100 to 460 s, so on a slow day the
# widest tail does not finish.  3 GiB is about five hours of panda-DBProxy.log.
# A grep without tail_bytes reads the whole file, under the same 240 s.  For a
# plain file, since and until read only the bytes of a time window instead.
MAX_MATCH_LIMIT = 200000  # ceiling on max_matches
MAX_TAIL_BYTES = 3 << 30  # 3 GiB
# most fixed strings one grep may look for, and the longest of them. Each goes on the command line of
# the matcher, which this keeps under a megabyte
MAX_FIXED_STRINGS = 1000
MAX_FIXED_STRING_LENGTH = 1000
# most log names one listing may be limited to, and the longest of them. A log kept 180 days has about
# 180 files, 18 KB of the list, so about fifty fill the 1 MB a result can store
MAX_LOG_NAMES = 100
MAX_LOG_NAME_LENGTH = 255
# most bytes of the queries of a db_read request, as JSON: room for every query to have an "in" of
# a thousand job IDs. The handler checks everything else when the queries run
MAX_DB_READ_REQUEST_BYTES = 200_000


def _structured_result_response(req_row: Dict[str, Any], results: list[dict[str, Any]]) -> Dict[str, Any]:
    """
    Build the response of a request whose handler stores a {"success", "message", "data"} payload.

    Such requests target a single machine (the ANY_MACHINE sentinel), so there is at most one
    result row and the per-machine shape would only bury the payload. Instead the payload is
    reported at the top level, exactly as the synchronous flavour of the operation would return
    it, and the polling metadata goes into "async_meta".

    Args:
        req_row(dict): the row from global_task_buffer.get_async_request()
        results(list): the rows from global_task_buffer.get_async_results()

    Returns:
        dict: {"success": bool, "message": str, "data": <payload data>, "async_meta": {...}}
    """
    result_row = next((row for row in results if row["machine_name"] == ANY_MACHINE), None)

    # the stored payload, which exists only once a machine has produced a terminal result
    result_json = None
    if result_row is None:
        # not claimed by any machine yet
        async_meta = {"status": "pending", "attempts": 0, "started_at": None, "finished_at": None, "error_msg": None}
    else:
        result_json = result_row["result"]
        async_meta = {
            "status": result_row["status"],
            "attempts": result_row["attempts"],
            "started_at": str(result_row["started_at"]) if result_row["started_at"] is not None else None,
            "finished_at": str(result_row["finished_at"]) if result_row["finished_at"] is not None else None,
            "error_msg": result_row["error_msg"],
        }

    if async_meta["status"] not in TERMINAL_STATUSES:
        # no outcome yet; success stays False so a caller reading it alone never mistakes an
        # unfinished request for a successful one
        response = generate_response(False, f"""request is {async_meta["status"]}""")
    elif async_meta["status"] == "failed":
        # the handler itself crashed, so there is no payload; the reason is in async_meta
        response = generate_response(False, "request failed before producing a result")
    else:
        try:
            payload = json.loads(result_json or "{}")
        except json.JSONDecodeError as e:
            return generate_response(False, f"failed to decode stored result : {e}")
        # a payload missing its success key must never look unfinished
        response = generate_response(payload.get("success", False), payload.get("message", ""), payload.get("data"))

    response["async_meta"] = async_meta
    return response


def _expected_machines(service_name: str | None, machine_name: str | None, tmp_logger: LogWrapper) -> tuple[Sequence[str | None] | None, str]:
    """
    Get the machines a request for a service, or for one machine, is expected to run on.

    Args:
        service_name(str or None): every alive machine of this service
        machine_name(str or None): this machine alone, alive or not
        tmp_logger(LogWrapper): logger

    Returns:
        the machines, or None with the reason when the request cannot go anywhere
    """
    if bool(service_name) == bool(machine_name):
        return None, "exactly one of service_name or machine_name must be provided"
    if service_name:
        expected = global_task_buffer.get_alive_machines(service_name)
        if not expected:
            return None, f"no alive machines found for service '{service_name}'"
        return expected, ""
    # get_alive_machines matches on service_name; for a specific machine check heartbeat directly
    alive = global_task_buffer.get_alive_machines(machine_name)
    # warn but don't block — machine may have started after last heartbeat window
    if not alive:
        tmp_logger.warning(f"machine '{machine_name}' has no recent heartbeat; request submitted anyway")
    return [machine_name], ""


@request_validation(_logger, secure=True, request_method="POST")
def submit_grep_request(
    req: PandaRequest,
    log_filename: str,
    pattern: str | None = None,
    fixed_strings: List[str] | None = None,
    service_name: str | None = None,
    machine_name: str | None = None,
    max_matches: int | None = None,
    tail_bytes: int | None = None,
    whole_records: bool = False,
    since: str | None = None,
    until: str | None = None,
) -> Dict[str, Any]:
    """
    Submit a grep request

    Submit a grep request to be processed asynchronously on the target service or machine. A line matches either a
    regular expression or any of a list of fixed strings.

    API details:
        HTTP Method: POST
        Path: /v1/async_process/submit_grep_request

    Args:
        req(PandaRequest): request object
        log_filename(str): filename (not full path) of the log file under panda_config.logdir: a log of the services,
            panda-*.log, or the standard output or error of their processes, panda_<service>_stdout.log or
            panda_<service>_stderr.log, or a file rotated from one, e.g. panda-*.log-YYYYMMDD.gz. A .gz is refused
            while the file it is compressed from is still there, as logrotate removes that file only once the .gz
            is complete: the machine's result is then failed with an error_msg ending in "Being compressed", and
            the .gz may be asked about again later, as compressing a large log takes tens of minutes
        pattern(str): regular expression to search for, in the syntax of rg whether the file is compressed or not;
            mutually exclusive with fixed_strings
        fixed_strings(list of str): strings to search for as they are, a line matching when it holds any of them
            (1..1000 strings, each 1..1000 characters and without a line break); mutually exclusive with pattern
        service_name(str): target service (e.g. "server", "jedi"); mutually exclusive with machine_name
        machine_name(str): target specific machine hostname; mutually exclusive with service_name
        max_matches(int): stop after this many matching lines (1..200000). Defaults to a
            bound that leaves the stored result unchanged; results that hit the cap come
            back with truncated set, so an incomplete answer is never read as an absent one
        tail_bytes(int): search only the last this many bytes of the file (1..3221225472),
            which is how to ask about recent activity in a multi-gigabyte log. The search starts
            with the first whole line there. Ignored for .gz files, where an arbitrary offset is
            not a valid stream. Cold disks read 7 to 33 MB/s, so on a slow day the widest window
            does not finish in the 240 s a grep may run; since and until read fewer bytes
        whole_records(bool): give each matching line with the rest of its log record: the lines after it that do not
            start with a time stamp (YYYY-MM-DD HH:MM:SS), such as those of a traceback, up to the next line that
            does. A record comes with at most 200 lines after its matching line. The result of each machine is then
            JSON instead of the lines: {"records": [...], "window": {...} or null}
            - records: in the order of the file, each {"offset": int, "head": bool, "lines": [str, ...], "cut": bool}.
              offset is the byte offset in the file, decompressed for a .gz, where the first line given starts, the
              same in any request until the file is rotated. head is false when that line matched within the lines
              of a record whose first line did not match, and so is not the start of its record. cut is true when
              the record has more lines than were given, which sets truncated too. lines come without line breaks
            - window: for tail_bytes, since or until, the bytes searched:
              {"offset": int, "first_stamp": str or None, "end": int or None, "end_stamp": str or None, "cut": bool}.
              offset is where the search started, and first_stamp the time stamp of the first line from there that
              starts with one. end is where it stopped, the start of a record that was not searched, and end_stamp
              the time stamp of that record; both are null when the search ran to the end of the file as it was when
              read, as it always does for tail_bytes. Every record starting at or after offset and before end was
              searched whole. cut is true when a time window was cut at 1 GiB, so that it covers less than was asked:
              ask again with since set to end_stamp. A cut window does not set truncated, which keeps meaning that
              the result over the bytes searched is not whole, as it calls for asking differently rather than further.
              null without tail_bytes, since or until, or from a machine whose processor predates them
            Defaults to False, the matching lines alone as they are in the file
        since(str): search only the bytes of the file that hold the records at or after this time, in UTC, e.g.
            `2026-11-02 13:02:12` (ISO 8601 is accepted, and a time with a UTC offset is converted). The time stamps
            of the logs are in UTC. The file is bisected on its time stamps, so a narrow window of a log of many
            gigabytes reads a few megabytes. The bytes searched start at a record stamped at least 60 s before
            since, for records written out of order. That covers the order within the file only: a difference
            between the clock the time comes from and the machine's clock is for the caller to widen the window
            by. Only for a plain file, together with whole_records, and not with tail_bytes. Without until, the
            search runs to the end of the file. A window of more than 1 GiB is cut, as window tells
        until(str): search only the bytes that hold the records before this time, in the same format; they end at a
            record stamped at least 60 s after until. Without since, the search starts at the beginning of the file.
            When both are given, since must be before until

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The ID to poll /v1/async_process/get_result with. request_id repeats async_id under
            the name this field had before the rename, for callers that have not moved yet; it goes
            away once they have, so read async_id.
            {"async_id": str, "request_id": str}
    """
    tmp_logger = LogWrapper(_logger, "submit_grep_request")
    tmp_logger.debug("Start")

    ok, msg = _is_authorized_with_allowlist(req)
    if not ok:
        tmp_logger.warning(msg)
        return generate_response(False, msg)
    tmp_logger.debug(msg)

    if (pattern is None) == (fixed_strings is None):
        msg = "exactly one of pattern or fixed_strings must be provided"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # an empty string matches every line, and no line holds a line break
    if fixed_strings is not None and not (
        1 <= len(fixed_strings) <= MAX_FIXED_STRINGS
        and all(1 <= len(fixed_string) <= MAX_FIXED_STRING_LENGTH and "\n" not in fixed_string and "\r" not in fixed_string for fixed_string in fixed_strings)
    ):
        msg = f"invalid fixed_strings: must be 1 to {MAX_FIXED_STRINGS} strings of 1 to {MAX_FIXED_STRING_LENGTH} characters without a line break"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # prevent directory traversal — only bare filenames are accepted
    if os.sep in log_filename or ".." in log_filename:
        msg = "invalid log_filename: must not contain path separators"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # log_filename is expected to be something like "panda-*.log", "panda_*_stdout.log" or "panda-*.log-YYYYMMDD.gz"
    if not (is_log_file(log_filename) and (log_filename.endswith(".log") or log_filename.endswith(".gz"))):
        msg = "invalid log_filename: must start with 'panda-', 'panda_<service>_stdout.log' or 'panda_<service>_stderr.log' and end with '.log' or '.gz'"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    if max_matches is not None and not 1 <= int(max_matches) <= MAX_MATCH_LIMIT:
        msg = f"invalid max_matches: must be between 1 and {MAX_MATCH_LIMIT}"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    if tail_bytes is not None and not 1 <= int(tail_bytes) <= MAX_TAIL_BYTES:
        msg = f"invalid tail_bytes: must be between 1 and {MAX_TAIL_BYTES}"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # a time window, which only whole_records can say how much of was searched, as it may be cut
    window_times: dict[str, datetime.datetime] = {}
    if since is not None or until is not None:
        msg = ""
        if tail_bytes is not None:
            msg = "since and until cannot be given together with tail_bytes"
        elif log_filename.endswith(".gz"):
            msg = "since and until are only for a plain file, not a .gz"
        elif not whole_records:
            msg = "since and until need whole_records, whose window says which bytes were searched"
        else:
            try:
                window_times = {name: parse_utc_time(value) for name, value in (("since", since), ("until", until)) if value is not None}
            except ValueError as e:
                msg = f"invalid since or until: {e}"
            if not msg and len(window_times) == 2 and window_times["since"] >= window_times["until"]:
                msg = f"since={since} must be before until={until}"
        if msg:
            tmp_logger.warning(msg)
            return generate_response(False, msg)

    # determine expected machines from liveness snapshot
    expected, msg = _expected_machines(service_name, machine_name, tmp_logger)
    if expected is None:
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    async_id = str(uuid.uuid4())
    grep_parameters: dict[str, Any] = {"log_filename": log_filename}
    if fixed_strings is not None:
        grep_parameters["fixed_strings"] = fixed_strings
    else:
        grep_parameters["pattern"] = pattern
    if max_matches is not None:
        grep_parameters["max_matches"] = int(max_matches)
    if tail_bytes is not None:
        grep_parameters["tail_bytes"] = int(tail_bytes)
    if whole_records:
        grep_parameters["whole_records"] = True
    # in UTC without an offset, as the processor compares them with the time stamps of the log
    for name, value in window_times.items():
        grep_parameters[name] = value.isoformat(sep=" ")
    parameters = set_owner_info(grep_parameters, req)  # grep results stay owner-only
    parameters_json = json.dumps(parameters)
    expected_machines_json = json.dumps(expected)

    ok = global_task_buffer.insert_async_request(
        async_id,
        "grep",
        parameters_json,
        service_name,
        machine_name,
        expected_machines_json,
    )
    if not ok:
        msg = "failed to insert request into DB"
        tmp_logger.error(msg)
        return generate_response(False, msg)

    tmp_logger.debug(f"Done async_id={async_id}")
    # request_id carries the same value under the pre-rename name, so callers polling with it
    # keep working; it is dropped once they have moved to async_id
    return generate_response(True, "", {"async_id": async_id, "request_id": async_id})


@request_validation(_logger, secure=True, request_method="POST")
def submit_log_list_request(
    req: PandaRequest,
    service_name: str | None = None,
    machine_name: str | None = None,
    log_names: List[str] | None = None,
) -> Dict[str, Any]:
    """
    Submit a log list request

    Submit a request to list the log files under panda_config.logdir on the target service or machine: every log of the
    services, whose name starts with "panda-", and the standard output and error of their processes,
    panda_<service>_stdout.log and panda_<service>_stderr.log, the rotated ones too, so that a caller can choose the
    files to grep by their names and times rather than guess how the logs are rotated.

    The result of each machine in /v1/async_process/get_result is a JSON list of its files, in the order of their
    names, `[{"name": str, "size": int, "mtime": "YYYY-MM-DD HH:MM:SS"}, ...]` with mtime in UTC. It comes back
    truncated when the list does not fit in 1 MB, which a machine keeping its logs for months reaches; log_names
    limits the list to the logs asked about. A .gz still being compressed, which a grep refuses, is left out, while
    the file it is compressed from is listed.

    API details:
        HTTP Method: POST
        Path: /v1/async_process/submit_log_list_request

    Args:
        req(PandaRequest): request object
        service_name(str): target service (e.g. "server", "jedi"); mutually exclusive with machine_name
        machine_name(str): target specific machine hostname; mutually exclusive with service_name
        log_names(list of str): list only these logs and the files rotated from them: a file whose name is one of
            them, or is one of them followed by "-", so that panda-a.log takes in panda-a.log-20261012.gz but not
            panda-ab.log (1..100 names, each 1..255 characters starting with "panda-", panda_<service>_stdout.log or
            panda_<service>_stderr.log, and without "/"). A name with no file is left out of the list. Defaults to
            every file

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The ID to poll /v1/async_process/get_result with. request_id repeats async_id, as for the other
            requests; read async_id.
            {"async_id": str, "request_id": str}
    """
    tmp_logger = LogWrapper(_logger, "submit_log_list_request")
    tmp_logger.debug("Start")

    ok, msg = _is_authorized_with_allowlist(req)
    if not ok:
        tmp_logger.warning(msg)
        return generate_response(False, msg)
    tmp_logger.debug(msg)

    # a name is matched against the files of the log directory, so a path would match nothing
    if log_names is not None and not (
        1 <= len(log_names) <= MAX_LOG_NAMES
        and all(1 <= len(log_name) <= MAX_LOG_NAME_LENGTH and is_log_file(log_name) and "/" not in log_name for log_name in log_names)
    ):
        msg = (
            f"invalid log_names: must be 1 to {MAX_LOG_NAMES} names of 1 to {MAX_LOG_NAME_LENGTH} characters starting with 'panda-', "
            "'panda_<service>_stdout.log' or 'panda_<service>_stderr.log', and without '/'"
        )
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    expected, msg = _expected_machines(service_name, machine_name, tmp_logger)
    if expected is None:
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    async_id = str(uuid.uuid4())
    list_parameters: dict[str, Any] = {} if log_names is None else {"log_names": log_names}
    parameters = set_owner_info(list_parameters, req)  # like a grep, owner-only
    ok = global_task_buffer.insert_async_request(
        async_id,
        "log_list",
        json.dumps(parameters),
        service_name,
        machine_name,
        json.dumps(expected),
    )
    if not ok:
        msg = "failed to insert request into DB"
        tmp_logger.error(msg)
        return generate_response(False, msg)

    tmp_logger.debug(f"Done async_id={async_id}")
    return generate_response(True, "", {"async_id": async_id, "request_id": async_id})


@request_validation(_logger, secure=True, request_method="POST")
def submit_db_read_request(req: PandaRequest, queries: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Submit a read of the database

    Submit a batch of queries reading tables of the database, to be run asynchronously by one machine of the server, on its
    read-only account and in one read-only transaction. The queries are structured, not SQL: each reads one or more tables
    of an allowlist with conditions on their columns, and an `in` may take its values from the answer to an earlier query
    of the batch. Only the number and the size of the queries are checked here. The queries themselves are checked when
    they run, each on its own, so a query refused or failed comes back with its reason while the others are answered.
    A query must look up an index, and its index lookups, keys x partitions touched, must be within the server's
    db_read_probe_budget, and those of the whole batch within three times it. The form of a query is described in pandaserver/asyncprocess/db_read/request_shape.py and the
    form of the answers in pandaserver/asyncprocess/db_read_handlers.py. Requires a secure connection and a DN in the
    allowAsyncRequest list.

    API details:
        HTTP Method: POST
        Path: /v1/async_process/submit_db_read_request

    Args:
        req(PandaRequest): internally generated request object containing the env variables
        queries(list of dict): the queries, at most 10, e.g.
            `[{"tables": ["jobsActive4", "jobsArchived4"], "where": [["jediTaskID", "=", 123]], "columns": ["PandaID", "jobStatus"]}]`

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The ID to poll /v1/async_process/get_result with. Once done, get_result returns
            `{"success", "message", "data": {"as_of", "answers"}}` with one answer per query, whose status is done,
            rejected, deadline or error. Only the submitter may read it.
            {"async_id": str}
    """
    tmp_logger = LogWrapper(_logger, "submit_db_read_request")
    tmp_logger.debug("Start")

    ok, msg = _is_authorized_with_allowlist(req)
    if not ok:
        tmp_logger.warning(msg)
        return generate_response(False, msg)
    tmp_logger.debug(msg)

    if not 1 <= len(queries) <= MAX_QUERIES:
        msg = f"invalid queries: must be 1 to {MAX_QUERIES} queries"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    n_bytes = len(json.dumps(queries))
    if n_bytes > MAX_DB_READ_REQUEST_BYTES:
        msg = f"invalid queries: {n_bytes} bytes as JSON, over the limit of {MAX_DB_READ_REQUEST_BYTES}"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    if not global_task_buffer.get_alive_machines(SERVICE_SERVER):
        msg = f"no alive machines found for service '{SERVICE_SERVER}'"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    async_id = str(uuid.uuid4())
    # results stay owner-only, and get_result reports the handler's success/message/data at the top level
    parameters = set_owner_info({"queries": queries}, req, structured_result=True)
    ok = global_task_buffer.insert_async_request(
        async_id,
        DB_READ_REQUEST_TYPE,
        json.dumps(parameters),
        SERVICE_SERVER,
        ANY_MACHINE,
        None,  # expected_machines auto-derived to ["any"] for the sentinel
    )
    if not ok:
        msg = "failed to insert request into DB"
        tmp_logger.error(msg)
        return generate_response(False, msg)

    tmp_logger.debug(f"Done async_id={async_id}")
    return generate_response(True, "", {"async_id": async_id})


@request_validation(_logger, secure=True, production=True, request_method="POST")
def submit_sleep_echo_request(
    req: PandaRequest,
    service_name: str,
    message: str,
    seconds: int = 10,
) -> Dict[str, Any]:
    """
    Submit sleep+echo request

    Submit a sleep+echo request, run on any one machine in the target service.
    Results are readable by the requester or any production-role caller (access="production").

    API details:
        HTTP Method: POST
        Path: /v1/async_process/submit_sleep_echo_request

    Args:
        req(PandaRequest): request object
        service_name(str): target service; the job runs on exactly one of its alive machines
        message(str): text echoed back as the result
        seconds(int): seconds to sleep before echoing (0..60)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The ID to poll /v1/async_process/get_result with. request_id repeats async_id under
            the name this field had before the rename, for callers that have not moved yet; it goes
            away once they have, so read async_id.
            {"async_id": str, "request_id": str}
    """
    tmp_logger = LogWrapper(_logger, "submit_sleep_echo_request")
    tmp_logger.debug("Start")

    if not 0 <= seconds <= MAX_SLEEP_SECONDS:
        msg = f"invalid seconds: must be between 0 and {MAX_SLEEP_SECONDS}"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    if len(message) > MAX_MESSAGE_LENGTH:
        msg = f"invalid message: must be at most {MAX_MESSAGE_LENGTH} characters"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    if not service_name:
        msg = "service_name must be provided"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # the "any" job needs at least one alive machine in the service to run on
    expected = global_task_buffer.get_alive_machines(service_name)
    if not expected:
        msg = f"no alive machines found for service '{service_name}'"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    async_id = str(uuid.uuid4())
    parameters = set_owner_info({"seconds": seconds, "message": message}, req, access="production")

    ok = global_task_buffer.insert_async_request(
        async_id,
        "sleep_echo",
        json.dumps(parameters),
        service_name,
        ANY_MACHINE,
        None,  # expected_machines auto-derived to ["any"] for the sentinel
    )
    if not ok:
        msg = "failed to insert request into DB"
        tmp_logger.error(msg)
        return generate_response(False, msg)

    tmp_logger.debug(f"Done async_id={async_id}")
    # request_id carries the same value under the pre-rename name, so callers polling with it
    # keep working; it is dropped once they have moved to async_id
    return generate_response(True, "", {"async_id": async_id, "request_id": async_id})


@request_validation(_logger, secure=True, request_method="GET")
def get_result(req: PandaRequest, async_id: str | None = None, request_id: str | None = None) -> Dict[str, Any]:
    """
    Get async request result

    Poll for the results of an async request, of any type and from any submitting module.

    The response has two shapes, depending on what the request's handler stores.

    Handlers writing raw output (grep, log_list, sleep_echo) report one entry per machine:

    ```
    {
        "success": bool,        # whether this poll succeeded
        "message": str,
        "data": {
            "overall_status": "complete" | "pending",
            "expected_machines": [str, ...],
            "results": [{"machine_name": str, "status": str, "result": str,
                          "truncated": int, "error_msg": str, "attempts": int,
                          "started_at": str, "finished_at": str,
                          "stderr": str, "return_code": int}, ...]
        }
    }
    ```

    overall_status is "complete" when all expected machines have a terminal result (done/failed).

    Handlers writing a structured payload (e.g. the Data Carousel operations submitted by
    pandaserver.api.v1.data_carousel_api) report that payload at the top level instead:

    ```
    {
        "success": bool,        # whether the OPERATION succeeded
        "message": str,         # the operation's message
        "data": <the operation's data>,
        "async_meta": {"status": "pending" | "running" | "done" | "failed",
                       "attempts": int, "started_at": str, "finished_at": str,
                       "error_msg": str}
    }
    ```

    Poll on async_meta.status, not on success: success is False while the request is still
        pending or running, and False again when the handler crashed (status "failed", reason in
        async_meta.error_msg), so it only tells the operation's outcome once status is "done".
        async_meta is present whenever the poll itself succeeded, so a response without it is a
        failure of this call (not found, not authorized) rather than a report about the request.

    API details:
        HTTP Method: GET
        Path: /v1/async_process/get_result

    Args:
        req(PandaRequest): request object
        async_id(str): UUID returned by a submit_* endpoint
        request_id(str): the name async_id had before the rename, still accepted so callers
            that have not moved keep working; ignored when async_id is given

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: Depends on the request's handler, see the two shapes above. For handlers writing raw
            output (grep, log_list, sleep_echo), the overall_status ("complete" or "pending"), the
            expected_machines and one result per machine. For handlers writing a structured payload
            (e.g. Data Carousel operations), the operation's own data, with success and message also
            the operation's own and an extra top-level async_meta field carrying the request's status
            ("pending", "running", "done" or "failed").
        On failure: not set when the poll itself fails (async_id not found, not authorized); the
            message field contains the reason.
    """
    # request_id is what async_id used to be called; either names the request until the old
    # name is dropped, and async_id wins when a caller sends both
    async_id = async_id or request_id
    tmp_logger = LogWrapper(_logger, f"get_result < async_id={async_id} >")
    tmp_logger.debug("Start")

    if not async_id:
        msg = "async_id must be provided"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    req_row = global_task_buffer.get_async_request(async_id)
    if req_row is None:
        msg = f"async_id '{async_id}' not found"
        tmp_logger.warning(msg)
        return generate_response(False, msg)

    # authorize the caller to read the results based on the request's access level
    ok, msg = is_authorized_to_read(req, req_row)
    if not ok:
        tmp_logger.warning(msg)
        return generate_response(False, msg)
    tmp_logger.debug(msg)

    results = global_task_buffer.get_async_results(async_id)

    # requests whose handler stores a structured payload get that payload at the top level
    try:
        request_parameters = json.loads(req_row["parameters"] or "{}")
    except json.JSONDecodeError:
        request_parameters = {}
    if request_parameters.get(STRUCTURED_RESULT_KEY):
        response = _structured_result_response(req_row, results)
        tmp_logger.debug(f"""Done status={response.get("async_meta", {}).get("status")}""")
        return response

    expected = json.loads(req_row["expected_machines"] or "[]")
    responded = {r["machine_name"] for r in results if r["status"] in ("done", "failed")}
    overall_status = "complete" if expected and set(expected) <= responded else "pending"

    # serialize datetime objects to strings for JSON
    for r in results:
        for key in ("started_at", "finished_at"):
            if r[key] is not None:
                r[key] = str(r[key])

    tmp_logger.debug(f"Done overall_status={overall_status}")
    return generate_response(
        True,
        "",
        {
            "overall_status": overall_status,
            "expected_machines": expected,
            "results": results,
        },
    )
