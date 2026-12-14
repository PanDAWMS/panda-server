# See the task state diagram for a better understanding of some of the actions https://panda-wms.readthedocs.io/en/latest/terminology/terminology.html#task

import datetime
import json
import re
from typing import Any, Dict, List, Sequence

from pandacommon.pandalogger.LogWrapper import LogWrapper
from pandacommon.pandalogger.PandaLogger import PandaLogger
from pandacommon.pandautils.PandaUtils import naive_utcnow

from pandaserver.api.v1.common import (
    MESSAGE_TASK_ID,
    extract_production_working_groups,
    generate_response,
    get_client_address,
    get_dn,
    get_email_address,
    get_fqan,
    has_production_role,
    log_task_commands,
    parse_utc_time,
    request_validation,
)
from pandaserver.config import panda_config
from pandaserver.srvcore.CoreUtils import clean_user_id, make_reassign_comment
from pandaserver.srvcore.panda_request import PandaRequest
from pandaserver.taskbuffer import JobUtils, task_split_rules
from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec
from pandaserver.taskbuffer.TaskBuffer import TaskBuffer

_logger = PandaLogger().getLogger("api_task")

# Installed by init_task_buffer() before any handler runs, so these are declared
# non-Optional for the same reason as BaseModule.conn/cur: an Optional type would
# only push a None check onto every handler without making any of them safer.
global_task_buffer: TaskBuffer = None  # type: ignore[assignment]

# most rows one get_job_rows or get_dataset_rows call returns. A task with more is cut there, and the answer says so
MAX_TASK_ROWS = 1000
# dataset types are lowercase identifiers, e.g. input, pseudo_input, tmpl_output
DATASET_TYPE_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


def init_task_buffer(task_buffer: TaskBuffer) -> None:
    """
    Initialize the task buffer. This method needs to be called before any other method in this module.
    """
    global global_task_buffer
    global_task_buffer = task_buffer


# every POST endpoint that takes the task it acts on is recorded in the task command log
log_task_commands(__name__, lambda: global_task_buffer)


@request_validation(_logger, secure=True, request_method="POST", task_owner=True, task_buffer=lambda: global_task_buffer)
def retry(
    req: PandaRequest,
    task_id: int,
    new_parameters: Dict[str, Any] | str | None = None,
    no_child_retry: bool = False,
    discard_events: bool = False,
    disable_staging_mode: bool = False,
    keep_gshare_priority: bool = False,
    ignore_hard_exhausted: bool = False,
) -> Dict[str, Any]:
    """
    Task retry

    Retry a given task e.g. in exhausted state. Requires a secure connection without a production role to retry own tasks and with a production role to retry others' tasks.

    An analysis task that is still running, scouting or pending is not retried as a whole. Instead, its failed jobs
    are retried: only the input files that have used up their attempts (attemptNr reached maxAttempt, or failedAttempt
    reached maxFailure) get 3 more attempts and are reactivated. Input files that still have attempts left are not
    changed, so repeating the retry does not keep raising their limits.

    API details:
        HTTP Method: POST
        Path: /v1/task/retry

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        new_parameters(Dict, optional): a dictionary with the new parameters for rerunning the task. The new parameters are merged with the existing ones.
                                        The parameters are the attributes in the JediTaskSpec object (https://github.com/PanDAWMS/panda-jedi/blob/master/pandajedi/jedicore/JediTaskSpec.py).
        no_child_retry(bool, optional): if True, the child tasks are not retried. Defaults to False
        discard_events(bool, optional): if True, events will be discarded. Defaults to False
        disable_staging_mode(bool, optional): if True, the task skips staging state and directly goes to subsequent state. Defaults to False
        keep_gshare_priority(bool, optional): if True, the task keeps current gshare and priority. Defaults to False
        ignore_hard_exhausted(bool, optional): if True, the task ignores the limits for hard exhausted state and can be retried even if it is very faulty. Defaults to False

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the retry was registered, otherwise the reason it was not, explained in
            the message field. success is always true, so check this code. For an analysis task that is
            still running, scouting or pending, the failed jobs are retried instead and the code is 0, or 3
            when new_parameters were given.
    """
    tmp_logger = LogWrapper(_logger, f"retry < task_id={task_id} >")
    tmp_logger.debug("Start")

    user = get_dn(req)
    production_role = has_production_role(req)

    # retry with new parameters
    if new_parameters:
        if isinstance(new_parameters, str):
            new_parameters = json.loads(new_parameters)

        try:
            # get original parameters
            old_parameters_json = global_task_buffer.getTaskParamsPanda(task_id)
            old_parameters = json.loads(old_parameters_json)

            # update with new values
            old_parameters.update(new_parameters)
            final_task_parameters_json = json.dumps(old_parameters)

            # retry with new parameters. The FQANs check the working group as at submission
            ret = global_task_buffer.insertTaskParamsPanda(
                final_task_parameters_json,
                user,
                production_role,
                get_fqan(req),
                properErrorCode=True,
                allowActiveTask=True,
            )
        except Exception as e:
            ret = 1, f"new parameter conversion failed with {str(e)}"
    else:
        # disable ignore_hard_exhausted if not production_role
        if not production_role and ignore_hard_exhausted:
            ignore_hard_exhausted = False
        # get command qualifier
        qualifiers = JediTaskSpec.get_retry_command_qualifiers(
            no_child_retry, discard_events, disable_staging_mode, keep_gshare_priority, ignore_hard_exhausted
        )
        qualifier = " ".join(qualifiers)
        # normal retry
        ret = global_task_buffer.sendCommandTaskPanda(
            task_id,
            user,
            production_role,
            "retry",
            properErrorCode=True,
            comQualifier=qualifier,
        )

    if ret[0] == 5:
        # retry failed analysis jobs
        job_ids = global_task_buffer.getJobdefIDsForFailedJob(task_id)
        clean_id = clean_user_id(user)
        for job_id in job_ids:
            global_task_buffer.finalizePendingJobs(clean_id, job_id)
        global_task_buffer.increaseAttemptNrPanda(task_id, 3, only_exhausted=True)
        return_str = f"retry has been triggered for failed jobs while the task is still {ret[1]}"
        if not new_parameters:
            ret = 0, return_str
        else:
            ret = 3, return_str

    tmp_logger.debug("Done")

    data, message = ret
    success = True
    return generate_response(success, message, data)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def resume(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Task resume

    Resume a given task. This transitions a paused or throttled task back to its previous active state. Resume can also be used to kick a task in staging state to the next state.
    Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/resume

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """
    tmp_logger = LogWrapper(_logger, f"resume < jediTaskID={task_id} >")
    tmp_logger.debug("Start")

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.sendCommandTaskPanda(task_id, user, is_production_role, "resume", properErrorCode=True)
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def release(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Task release

    Release a given task by skipping iDDS for staging. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/release

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """

    tmp_logger = LogWrapper(_logger, f"release < task_id={task_id} >")
    tmp_logger.debug("Start")

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.sendCommandTaskPanda(task_id, user, is_production_role, "release", properErrorCode=True)
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


# reassign task to site/cloud
@request_validation(_logger, secure=True, request_method="POST")
def reassign(
    req: PandaRequest, task_id: int, site: str | None = None, cloud: str | None = None, nucleus: str | None = None, mode: str | None = None
) -> dict[str, Any]:
    """
    Task reassign

    Reassign a given task to a site, nucleus or cloud - depending on the parameters. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/reassign

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        site(str, optional): site name
        cloud(str, optional): cloud name
        nucleus(str, optional): nucleus name
        mode(str, optional): `kill` (kills all jobs, default), `soft` (kills queued jobs) or `nokill` (doesn't kill jobs)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """

    tmp_logger = LogWrapper(_logger, f"reassign < task_id={task_id} >")
    tmp_logger.debug("Start")

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # reassign to site, nucleus or cloud
    comment = make_reassign_comment(site, cloud, nucleus, mode)

    ret = global_task_buffer.sendCommandTaskPanda(
        task_id,
        user,
        is_production_role,
        "reassign",
        comComment=comment,
        properErrorCode=True,
    )
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def pause(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Task pause

    Pause a given task. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/pause

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """

    tmp_logger = LogWrapper(_logger, f"pause < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    user = get_dn(req)
    is_production_role = has_production_role(req)

    ret = global_task_buffer.sendCommandTaskPanda(task_id, user, is_production_role, "pause", properErrorCode=True)
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, request_method="POST", task_owner=True, task_buffer=lambda: global_task_buffer)
def kill(req: PandaRequest, task_id: int, broadcast: bool = False) -> Dict[str, Any]:
    """
    Task kill

    Kill a given task. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/kill

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        broadcast(bool, optional): broadcast kill command to pilots to kill the jobs

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """
    tmp_logger = LogWrapper(_logger, f"kill < task_id={task_id} >")
    tmp_logger.debug("Start")

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    user = get_dn(req)
    is_production_role = has_production_role(req)

    ret = global_task_buffer.sendCommandTaskPanda(
        task_id,
        user,
        is_production_role,
        "kill",
        properErrorCode=True,
        broadcast=broadcast,
    )
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, request_method="POST")
def kill_unfinished_jobs(req: PandaRequest, task_id: int, code: int | None = None, use_email_as_id: bool = False) -> dict[str, Any]:
    """
    Kill all unfinished jobs in a task

    Kills all unfinished jobs in a task. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/kill_unfinished_jobs

    Args:
        req(PandaRequest): internally generated request object containing the env variables
        task_id(int): JEDI task ID
        code(int, optional): The kill code. Defaults to None.
            ```
            code
            2: expire
            3: aborted
            4: expire in waiting
            7: retry by server
            8: rebrokerage
            9: force kill
            10: fast rebrokerage in overloaded PQ
            50: kill by JEDI
            51: reassigned by JEDI
            52: force kill by JEDI
            55: killed since task is (almost) done
            60: workload was terminated by the pilot without actual work
            91: kill user jobs with prod role
            99: force kill user jobs with prod role
            ```
        use_email_as_id(bool, optional): Use the email as ID. Defaults to False.

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        list[bool]: One entry per job of the task (defined, active and archived), in the same order as
            their PanDA IDs: whether the job was killed.
    """

    tmp_logger = LogWrapper(_logger, "kill_unfinished_jobs")

    # retrieve the user information
    user = get_dn(req)
    fqans = get_fqan(req)
    is_production_manager = has_production_role(req)

    if use_email_as_id:
        email = get_email_address(user, tmp_logger)
        if email:
            user = email

    tmp_logger.debug(f"Start user: {user} code: {code} is_production_manager: {is_production_manager} fqans: {fqans} task_id: {task_id}")

    # Extract working groups with production role from FQANs
    wg_prod_roles = extract_production_working_groups(fqans)

    # get PandaIDs
    job_ids = global_task_buffer.getPandaIDsWithTaskID(task_id)

    # kill jobs
    ret = global_task_buffer.killJobs(job_ids, user, code, is_production_manager, wg_prod_roles, [])
    tmp_logger.debug(f"Done with ret: {ret}")
    return generate_response(True, data=ret)


@request_validation(_logger, secure=True, request_method="POST", task_owner=True, task_buffer=lambda: global_task_buffer)
def finish(req: PandaRequest, task_id: int, soft: bool = False, broadcast: bool = False) -> Dict[str, Any]:
    """
    Task finish

    Finish a given task. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/finish

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        soft(bool, optional): soft finish
        broadcast(bool, optional): broadcast finish command to pilots

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """
    tmp_logger = LogWrapper(_logger, f"finish < task_id={task_id} soft={soft} broadcast={broadcast} >")
    tmp_logger.debug("Start")

    qualifier = None
    if soft:
        qualifier = "soft"

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.sendCommandTaskPanda(
        task_id,
        user,
        is_production_role,
        "finish",
        properErrorCode=True,
        comQualifier=qualifier,
        broadcast=broadcast,
    )
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def reactivate(req: PandaRequest, task_id: int, keep_attempt_nr: bool = False, trigger_job_generation: bool = False) -> Dict[str, Any]:
    """
    Reactivate task

    Reactivate a given task, i.e. recycle a finished/done task. A reactivated task will generate new jobs and then go to done/finished.
    Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/reactivate

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        keep_attempt_nr(bool, optional): keep the original attempt number
        trigger_job_generation(bool, optional): trigger the job generation

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: 0 when the task was reactivated, otherwise an error code, with success false and the reason
            in the message field.
        On failure: null when task_id is not an integer or on a database error.
    """
    tmp_logger = LogWrapper(_logger, f"reactivate < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.reactivateTask(task_id, keep_attempt_nr, trigger_job_generation)
    code, message = ret
    success = code == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, code)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def avalanche(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Task avalanche

    Avalanche a given task. This triggers the avalanche for tasks in scouting state or dynamically reconfigures the task to skip over the scouting state. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/avalanche

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """
    tmp_logger = LogWrapper(_logger, f"avalanche < task_id={task_id} >")
    tmp_logger.debug("Start")

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.sendCommandTaskPanda(task_id, user, is_production_role, "avalanche", properErrorCode=True)
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, request_method="POST")
def reload_input(req: PandaRequest, task_id: int, ignore_hard_exhausted: bool = False) -> Dict[str, Any]:
    """
    Reload input

    Request to reload the input for a given task. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/reload_input

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        ignore_hard_exhausted(bool, optional): ignore the limits for hard exhausted

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The return code, 0 when the command was registered (it is executed within a few minutes),
            otherwise 1 (it could not be registered), 2 (task not found) or 4 (the command is not accepted
            in the task's current status), with success false and the reason in the message field.
        On failure: null instead of a code when task_id is not an integer.
    """
    tmp_logger = LogWrapper(_logger, f"reload_input < task_id={task_id} >")
    tmp_logger.debug("Start")

    user = get_dn(req)
    is_production_role = has_production_role(req)

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # allow ignore_hard_exhausted only for production role
    if not is_production_role and ignore_hard_exhausted:
        ignore_hard_exhausted = False

    # specify ignore_hard_exhausted as a command qualifier in command's comment
    com_qualifier = JediTaskSpec.get_retry_command_qualifiers(ignore_hard_exhausted=ignore_hard_exhausted)
    com_comment = json.dumps([{}, com_qualifier])

    ret = global_task_buffer.sendCommandTaskPanda(task_id, user, is_production_role, "incexec", comComment=com_comment, properErrorCode=True)
    data, message = ret
    success = data == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, data)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def reassign_global_share(req: PandaRequest, task_id_list: List[int], share: str, reassign_running_jobs: bool) -> Dict[str, Any]:
    """
    Reassign the global share of a task

    Reassign the global share of a task. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/reassign_global_share

    Args:
        req(PandaRequest): internally generated request object
        task_id_list(list): List of JEDI task IDs to reassign
        share(str): destination share
        reassign_running_jobs(bool): whether you want to reassign existing running jobs

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: 0 when no error occurred, 1 when the share is not a leaf share, -1 on a database error.
        On failure: null when task_id_list is not a list or share is not a string.
        Tasks are reassigned even when a JEDI agent has them locked.
        A success can still leave tasks unchanged: task IDs that do not exist are skipped,
        and the message then lists them, e.g. "skipped tasks that do not exist: 123,456".
        The message is null when every task was reassigned.
    """

    tmp_logger = LogWrapper(_logger, f"reassign_global_share < task_id_list={task_id_list} share={share} reassign_running_jobs={reassign_running_jobs} >")
    tmp_logger.debug("Start")

    if not isinstance(task_id_list, list) or not isinstance(share, str):
        tmp_logger.error("Failed due to invalid task list")
        return generate_response(False, message="wrong parameters: task_ids must be list and share must be string")

    # a one-off request must not be dropped because a JEDI agent holds the task at that moment
    code, message = global_task_buffer.reassignShare(task_id_list, share, reassign_running_jobs, skip_locked=False)
    success = code == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, code)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def enable_jumbo_jobs(req: PandaRequest, task_id: int, jumbo_jobs_total: int, jumbo_jobs_per_site: int | None = None) -> dict[str, Any]:
    """
    Enable Jumbo jobs

    Enables the Jumbo jobs for a given task ID. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/enable_jumbo_jobs

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        jumbo_jobs_total(int): Total number of jumbo jobs
        jumbo_jobs_per_site(int): Number of jumbo jobs per site. Defaults to `jumbo_jobs_total`.

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: 0 when jumbo jobs were enabled, otherwise an error code (1 for a database error), with
            success false and the reason in the message field.
    """

    tmp_logger = LogWrapper(_logger, f"enable_jumbo_jobs < task_id={task_id} jumbo_jobs_total={jumbo_jobs_total} n_jumbo_jobs_per_site={jumbo_jobs_per_site} >")
    tmp_logger.debug("Start")

    if not jumbo_jobs_per_site:
        jumbo_jobs_per_site = jumbo_jobs_total

    code, message = global_task_buffer.enableJumboJobs(task_id, jumbo_jobs_total, jumbo_jobs_per_site)
    if jumbo_jobs_total > 0 and code == 0:
        tmp_logger.debug("Calling task avalanche")
        avalanche(req, task_id)

    success = code == 0

    tmp_logger.debug("Done")
    return generate_response(success, message, code)


@request_validation(_logger, secure=True, request_method="GET")
def get_jumbo_job_datasets(req: PandaRequest, from_offset: int, to_offset: int = 0) -> Dict[str, Any]:
    """
    Get jumbo job datasets

    Gets a map of the jumbo-job-enabled tasks to their datasets, filtering by the last modification time (now - from_offset to now - to_offset).
    Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_jumbo_job_datasets

    Args:
        req(PandaRequest): internally generated request object
        from_offset(int): `now - from_offset` in days will serve as the floor for modification time (Previously called n_days)
        to_offset(int, optional): `now - to_offset` in days will serve as the ceiling for modification time. Defaults to 0. (Previously called grace_period)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The managed tasks with jumbo jobs that are finished or done and were modified in the
            requested window, keyed by JEDI task ID. Each value has the task's "status" and its output
            "datasets" (a list of dataset names).
    """
    tmp_logger = LogWrapper(_logger, "get_jumbo_job_datasets")

    tmp_logger.debug("Start")
    jumbo_datasets = global_task_buffer.getJumboJobDatasets(from_offset, to_offset)
    tmp_logger.debug("Done")

    return generate_response(True, data=jumbo_datasets)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def enable_job_cloning(
    req: PandaRequest,
    jedi_task_id: int,
    mode: str | None = None,
    multiplicity: int | None = None,
    num_sites: int | None = None,
) -> Dict[str, Any]:
    """
    Enable job cloning

    Enable job cloning for a given task. Requires secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/enable_job_cloning

    Args:
        req(PandaRequest): internally generated request object
        jedi_task_id(int): JEDI Task ID
        mode(str, optional): mode of operation, runonce or storeonce
        multiplicity(int, optional): number of clones to be created for each target
        num_sites(int, optional): number of sites to be used for each target

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. When it failed, the message field contains the reason.
    """
    tmp_logger = LogWrapper(_logger, f"enable_job_cloning < jedi_task_id={jedi_task_id} >")
    tmp_logger.debug("Start")
    success, message = global_task_buffer.enable_job_cloning(jedi_task_id, mode, multiplicity, num_sites)
    tmp_logger.debug("Done")
    return generate_response(success, message)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def disable_job_cloning(req: PandaRequest, jedi_task_id: int) -> Dict[str, Any]:
    """
    Disable job cloning

    Disable job cloning for a given task. Requires secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/disable_job_cloning

    Args:
        req(PandaRequest): internally generated request object
        jedi_task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. When it failed, the message field contains the reason.
    """
    tmp_logger = LogWrapper(_logger, f"disable_job_cloning < jedi_task_id={jedi_task_id} >")
    tmp_logger.debug("Start")
    success, message = global_task_buffer.disable_job_cloning(jedi_task_id)
    tmp_logger.debug("Done")
    return generate_response(success, message)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def increase_attempts(req: PandaRequest, task_id: int, increase: int) -> Dict[str, Any]:
    """
    Increase possible task attempts

    Increase possible task attempts. Requires secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/increase_attempts

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        increase(int): number of attempts to increase

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: 0 when the attempts were increased, otherwise an error code, with success false and the
            reason in the message field.
        On failure: null when task_id or increase is invalid, or on a database error.
    """
    tmp_logger = LogWrapper(_logger, f"increase_attempt_number task_id={task_id}")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except Exception:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # check value for increase
    try:
        increase = int(increase)
        if increase < 0:
            raise ValueError
    except Exception:
        message = f"increase must be a positive integer, got {increase}"
        tmp_logger.error(message)
        return generate_response(False, message=message)

    code, message = global_task_buffer.increaseAttemptNrPanda(task_id, increase)
    success = code == 0

    tmp_logger.debug("Done")

    return generate_response(success, message, code)


@request_validation(_logger, secure=True, request_method="GET")
def get_status(req: PandaRequest, task_id: int) -> dict[str, Any]:
    """
    Get task status

    Get the status of a given task. Requires secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_status

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        str: The status of the task.
    """
    tmp_logger = LogWrapper(_logger, f"get_status < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    ret = global_task_buffer.getTaskStatus(task_id)
    if not ret:
        return generate_response(False, message="Task not found")
    status = ret[0]

    tmp_logger.debug("Done")

    return generate_response(True, data=status)


@request_validation(_logger, secure=True, request_method="GET")
def get_status_history(req: PandaRequest, task_id: int) -> dict[str, Any]:
    """
    Get task status history

    Gets the status changes recorded for a task in TASKS_STATUSLOG, oldest first. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_status_history

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The status changes of the task, and what tells how complete they are.
            {"rows": [...], "as_of": datetime, "retained_from": datetime or None}
            - rows: one dict per status change, with jediTaskID, modificationTime, status, modificationHost, attemptNr and reason.
              A task without rows has none
            - as_of: database time in UTC taken before the rows were read. Every change committed by then is in rows
            - retained_from: time from which the table holds every row, or None when it cannot be told. Old partitions are dropped,
              so a task without rows before this time may still have changed its status then
        On failure, with the reason in the message: {"error": str} when the database failed, with the error code (ORA-xxxxx, or
            the SQLSTATE on Postgres), and None otherwise.
    """
    tmp_logger = LogWrapper(_logger, f"get_status_history < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    success, message, data = global_task_buffer.get_task_status_history(task_id)
    if not success:
        tmp_logger.debug(f"Failed with {message}")
        return generate_response(False, message=message, data=data)

    tmp_logger.debug(f"""Done with {len(data["rows"])} rows""")
    return generate_response(True, data=data)


@request_validation(_logger, secure=True, request_method="GET")
def get_command_history(req: PandaRequest, task_id: int) -> dict[str, Any]:
    """
    Get task command history

    Gets the commands for a task that the POST endpoints of this API received, as recorded in the task command log
    (TASKS_COMMANDLOG), oldest first. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_command_history

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The commands for the task, and what tells how complete they are.
            {"rows": [...], "as_of": datetime, "retained_from": datetime or None}
            - rows: one dict per command, with
              - command_id: ID of the request. A request acting on several tasks has one row per task with the same ID
              - jediTaskID, command (the endpoint, e.g. retry), parameters (dict of the other arguments; one over
                64 KiB of JSON is {"omitted_bytes": size})
              - requester (user name), prod_role (bool), client_addr (host name or IP address of the client, or of a
                proxy in between), server_host (the server that received it)
              - command_time: when it was received, in UTC
              - status: where the command is, one of
                - received: the server has not responded yet, or stopped before it did
                - responded: the server responded and nothing further follows; whether the command was done or
                  refused is in response, which each endpoint shapes in its own way
                - error: the server raised an exception instead of responding
                - queued: registered for JEDI, which has not taken it yet
                - accepted / rejected: JEDI took the command, or rejected it
                - superseded: a later command for the task replaced it before JEDI took it
              - status_time: when status last changed, in UTC
              - status_reason: why status moved on from queued, e.g. "running -> toretry", "task in done" or "superseded by kill"
              - response: {"success", "message", "data"} returned to the client, with message and data shortened,
                or {"exception": str}; None while received
              - response_time: when the server responded, in UTC
              A task without rows got no command through these endpoints
              A submit (command "submit") has a row only when it registered the task or re-executed it: the row is
              written with the task, as responded with parameters None for a new task, and as queued with the task
              parameters passed on to the re-execution (incexec) in parameters otherwise. Its response and
              response_time are None. A submit refused, e.g. for a task of the same name still running, has no row
            - as_of: database time in UTC taken before the rows were read. Every command received by then is in rows
            - retained_from: time from which the table holds every row, or None when it cannot be told. Old partitions are dropped,
              so a task without rows before this time may still have got commands then
        On failure, with the reason in the message: {"error": str} when the database failed, with the error code (ORA-xxxxx, or
            the SQLSTATE on Postgres), and None otherwise.
    """
    tmp_logger = LogWrapper(_logger, f"get_command_history < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    success, message, data = global_task_buffer.get_task_command_history(task_id)
    if not success:
        tmp_logger.debug(f"Failed with {message}")
        return generate_response(False, message=message, data=data)

    tmp_logger.debug(f"""Done with {len(data["rows"])} rows""")
    return generate_response(True, data=data)


@request_validation(_logger, secure=True, request_method="GET")
def get_job_rows(req: PandaRequest, task_id: int, since: str | None = None, after_panda_id: int | None = None) -> dict[str, Any]:
    """
    Get the job rows of a task

    Gets the rows of the jobs of a task from jobsDefined4, jobsActive4, jobsArchived4 and the archive, with their number by
    status. Requires a secure connection.

    jobsArchived4 and the archive are partitioned by day and by a few days on modificationTime, and the task is looked up
    once in each of their partitions a window touches. The window starts at since, or at the creation of the task without
    since, and ends at the database time. Both ends are moved out by 10 minutes for the clocks of the servers and then to
    whole UTC days. A task that is not found and is given no since is read without a start, in every partition. A call
    that would look up more partitions than the db_read_probe_budget of the server allows is refused, not cut short; a
    later since lets it fit.

    The rows of all four tables are read by one statement, so a job moving between tables meanwhile is read once, and a
    row the same in two tables is given once. The counts are read by a second statement, so a job that changes its status
    in between may be counted under its new status.

    A task with more jobs than one call returns is read in pages: ask the next page with after_panda_id set to the last
    PandaID of the page before, with the same since, until a page is not truncated. The pages are ordered over all four
    tables, so a job moving between tables from one page to the next is still read once.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_job_rows

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        since(str, optional): read the jobs modified at or after this time from jobsArchived4 and the archive, in UTC,
            e.g. `2026-10-12 14:30:45` (ISO 8601 is accepted). Defaults to the creation of the task
        after_panda_id(int, optional): return only the jobs with a larger PandaID, for the next page. Defaults to from the first

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The jobs of the task, and what tells how complete they are.
            {"rows": [...], "truncated": bool, "max_rows": int, "after_panda_id": int or None, "counts": {str: int},
             "as_of": datetime, "since": datetime or None, "until": datetime, "retained_from": datetime or None,
             "partitions": int, "probes": int, "budget": int}
            - rows: one dict per job, ordered by PandaID and starting after after_panda_id, with PandaID, jobStatus,
              jobSubStatus, creationTime, modificationTime, stateChangeTime, endTime, prodSourceLabel, currentPriority,
              computingSite and attemptNr
            - truncated, max_rows: whether the rows were cut at max_rows, the most a call returns; when cut, the next
              page starts after the last PandaID of rows
            - after_panda_id: the one given, or None
            - counts: the number of jobs by jobStatus, every job in the window counted, whatever page this is and however
              many rows were cut
            - as_of: database time in UTC taken before the rows were read
            - since, until: the window read on jobsArchived4 and the archive, after the widening. since is None when it
              has no start
            - retained_from: time from which the archive holds every row, or None when it cannot be told. Old partitions
              are dropped, so jobs of a task older than this may be missing
            - partitions, probes, budget: the partitions of the two tables the window touches, each table counted as at
              least 1, the index lookups of the call, two for each table or partition, and the db_read_probe_budget
        On failure, with the reason in the message, the reason as values:
            - None: task_id is not an integer
            - {"rejected": "invalid_window"}: since is not a time
            - {"rejected": "probe_budget", "probes": int, "partitions": int, "budget": int}: the lookups exceed the budget
            - {"error": str}: the database failed, with the error code (ORA-xxxxx, or the SQLSTATE on Postgres)
    """
    tmp_logger = LogWrapper(_logger, f"get_job_rows < task_id={task_id} since={since} after_panda_id={after_panda_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    since_time: datetime.datetime | None = None
    if since:
        try:
            since_time = parse_utc_time(since)
        except ValueError as e:
            message = f"invalid since: {e}"
            tmp_logger.debug(message)
            return generate_response(False, message=message, data={"rejected": "invalid_window"})

    success, message, data = global_task_buffer.get_task_job_rows(task_id, since_time, panda_config.db_read_probe_budget, MAX_TASK_ROWS, after_panda_id)
    if not success:
        tmp_logger.debug(f"Failed with {message}")
        return generate_response(False, message=message, data=data)

    tmp_logger.debug(f"""Done with {len(data["rows"])} rows""")
    return generate_response(True, data=data)


@request_validation(_logger, secure=True, request_method="GET")
def get_dataset_rows(req: PandaRequest, task_id: int, after_dataset_id: int | None = None) -> dict[str, Any]:
    """
    Get the dataset rows of a task

    Gets the rows JEDI_Datasets holds for a task, with every column. Requires a secure connection.

    A task with more datasets than one call returns is read in pages: ask the next page with after_dataset_id set to the
    last datasetID of the page before, until a page is not truncated.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_dataset_rows

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        after_dataset_id(int, optional): return only the datasets with a larger datasetID, for the next page. Defaults to
            from the first

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The datasets of the task.
            {"rows": [...], "truncated": bool, "max_rows": int, "as_of": datetime}
            - rows: one dict per dataset, ordered by datasetID and starting after after_dataset_id, with every column keyed
              as JediDatasetSpec names it (jediTaskID, datasetID, datasetName, type, masterID, status, nFiles, ...), and
              None for NULL. A task that is not found has none
            - truncated, max_rows: whether the rows were cut at max_rows, the most a call returns; when cut, the next
              page starts after the last datasetID of rows
            - as_of: database time in UTC taken before the rows of this page were read
        On failure, with the reason in the message: {"error": str} when the database failed, with the error code (ORA-xxxxx,
            or the SQLSTATE on Postgres), and None otherwise.
    """
    tmp_logger = LogWrapper(_logger, f"get_dataset_rows < task_id={task_id} after_dataset_id={after_dataset_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    success, message, data = global_task_buffer.get_task_dataset_rows(task_id, MAX_TASK_ROWS, after_dataset_id)
    if not success:
        tmp_logger.debug(f"Failed with {message}")
        return generate_response(False, message=message, data=data)

    tmp_logger.debug(f"""Done with {len(data["rows"])} rows""")
    return generate_response(True, data=data)


@request_validation(_logger, request_method="GET", secure=True)
def get_details(req: PandaRequest, task_id: int, include_parameters: bool = False, include_status: bool = False) -> dict[str, Any]:
    """
    Get task details

    Get the details of a given task. Requires secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_details

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI Task ID
        include_parameters(bool, optional): flag to include task parameter information (Previously fullFlag)
        include_status(bool, optional): flag to include status information (Previously withTaskInfo)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The task details: comma-separated input and output dataset names (inDS, outDS), job
            statistics, the PanDA IDs of the task's jobs and merge jobs (PandaID, mergePandaID) and the merge
            status. With include_status also the task status (status), with include_parameters also the
            command line parameters (cliParams) when the task has them.
    """
    tmp_logger = LogWrapper(_logger, f"get_details  < task_id={task_id} include_parameters={include_parameters} include_status={include_status} >")
    tmp_logger.debug("Start")

    details = global_task_buffer.getJediTaskDetails(task_id, include_parameters, include_status)
    if not details:
        tmp_logger.error("Task not found or error retrieving the details")
        return generate_response(False, message="Task not found or error retrieving the details")

    tmp_logger.debug("Done")

    return generate_response(True, data=details)


@request_validation(_logger, secure=True, production=True, request_method="POST")
def change_attribute(req: PandaRequest, task_id: int, attribute_name: str, value: int) -> Dict[str, Any]:
    """
    Change a task attribute

    Change a task attribute within the list of valid attributes ("ramCount", "wallTime", "cpuTime", "coreCount").
    Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/change_attribute

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        attribute_name(str): attribute to change
        value(int): value to set to the attribute

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. On success the message field says how many tasks were changed, e.g.
            "1 tasks changed"; otherwise it says why nothing was changed (e.g. "Task not found").
    """
    tmp_logger = LogWrapper(_logger, f"change_attribute < task_id={task_id} attribute_name={attribute_name} value={value} >")
    tmp_logger.debug("Start")

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # check if attribute_name is valid
    valid_attributes = ["ramCount", "wallTime", "cpuTime", "coreCount"]
    if attribute_name not in valid_attributes:
        tmp_logger.error("Failed due to invalid attribute_name")
        return generate_response(False, message=f"{attribute_name} is not a valid attribute. Valid attributes are {valid_attributes}")

    n_tasks_changed = global_task_buffer.changeTaskAttributePanda(task_id, attribute_name, value)
    if n_tasks_changed is None:  # method excepted
        tmp_logger.error("Failed due to exception while changing the attribute")
        return generate_response(False, message="Exception while changing the attribute")

    if n_tasks_changed == 0:  # no tasks were changed should mean that it doesn't exist
        tmp_logger.error("Failed due to task not found")
        return generate_response(False, message="Task not found")

    tmp_logger.debug("Done")
    return generate_response(True, message=f"{n_tasks_changed} tasks changed")


@request_validation(_logger, secure=True, production=True, request_method="POST")
def change_modification_time(req: PandaRequest, task_id: int, hour_offset: int) -> Dict[str, Any]:
    """
    Change task modification time

    Change the modification time for a task to `now() + hour_offset`. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/change_modification_time

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        hour_offset(int): number of hours to add to the current time. Use a negative value (e.g. -12) to trigger task brokerage.

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. On success the message field says how many tasks were changed, e.g.
            "1 tasks changed"; otherwise it says why nothing was changed (e.g. "Task not found").
    """
    tmp_logger = LogWrapper(_logger, f"change_modification_time < task_id={task_id} hour_offset={hour_offset} >")
    tmp_logger.debug("Start")

    # check offset
    try:
        new_modification_time = datetime.datetime.now() + datetime.timedelta(hours=hour_offset)
    except ValueError:
        tmp_logger.error("Failed due to invalid hour_offset")
        return generate_response(False, message=f"failed to convert {hour_offset} to time")

    n_tasks_changed = global_task_buffer.changeTaskAttributePanda(task_id, "modificationTime", new_modification_time)
    if n_tasks_changed is None:  # method excepted
        tmp_logger.error("Failed due to exception while changing the attribute")
        return generate_response(False, message="Exception while changing the attribute")

    if n_tasks_changed == 0:  # no tasks were changed should mean that it doesn't exist
        tmp_logger.error("Failed due to task not found")
        return generate_response(False, message="Task not found")

    tmp_logger.debug("Done")
    return generate_response(True, message=f"{n_tasks_changed} tasks changed")


@request_validation(_logger, secure=True, request_method="POST", task_owner=True, task_buffer=lambda: global_task_buffer)
def change_priority(req: PandaRequest, task_id: int, priority: int, as_analysis_user: bool = False) -> dict[str, Any]:
    """
    Change priority

    Change the priority of a given task. Requires a secure connection, and either production role or being the owner of the task.

    With production role, any task can be given any priority, and the queued jobs of the task get the same priority.

    Without production role, users can change only their own analysis tasks, to a priority between 900 and 1100, the range
    allowed at submission. Only the task priority changes: the queued jobs keep the priority calculated for their user, so
    the task priority orders the jobs generated from now on among the user's tasks, as at submission.

    With production role and as_analysis_user, the rules for users without production role apply, for services such as
    ProdSys that change the priority on behalf of a user with a production role account. The ownership of the task is
    then not checked: the service does it for its users.

    API details:
        HTTP Method: POST
        Path: /v1/task/change_priority

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        priority(int): new priority for the task
        as_analysis_user(bool, optional): with production role, apply the rules for users without production role. Defaults to False.

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. On success the message field says how many tasks were changed, e.g.
            "1 tasks changed"; otherwise it says why nothing was changed (e.g. "Task not found").
    """
    tmp_logger = LogWrapper(_logger, f"change_priority < task_id={task_id} priority={priority} as_analysis_user={as_analysis_user} >")
    tmp_logger.debug("Start")

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # check priority
    try:
        priority = int(priority)
    except ValueError:
        tmp_logger.error("Failed due to invalid priority")
        return generate_response(False, message="priority must be an integer")

    is_production_role = has_production_role(req)
    use_production_rules = is_production_role and not as_analysis_user
    if use_production_rules:
        n_tasks_changed = global_task_buffer.changeTaskPriorityPanda(task_id, priority)
    else:
        # the task owner, since request_validation let the request through, or production role acting as a user
        if not JobUtils.min_user_task_priority <= priority <= JobUtils.max_user_task_priority:
            message = f"priority must be between {JobUtils.min_user_task_priority} and {JobUtils.max_user_task_priority} for analysis users"
            tmp_logger.error(f"Failed: {message}")
            return generate_response(False, message=message)
        n_tasks_changed = global_task_buffer.change_analysis_task_priority(task_id, priority)

    if n_tasks_changed is None:  # method excepted
        tmp_logger.error("Failed due to exception while changing the priority")
        return generate_response(False, message="Exception while changing the priority")

    if n_tasks_changed == 0:
        if use_production_rules:  # no tasks were changed should mean that it doesn't exist
            tmp_logger.error("Failed due to task not found")
            return generate_response(False, message="Task not found")
        if is_production_role:
            # as_analysis_user skips the ownership check, so the task may not exist either
            message = "Task not found or not an analysis task"
        else:
            # the owner was found in request_validation, so the task exists but is not an analysis task
            message = "only analysis tasks can be changed without production role"
        tmp_logger.error(f"Failed: {message}")
        return generate_response(False, message=message)

    tmp_logger.debug("Done")

    return generate_response(True, message=f"{n_tasks_changed} tasks changed")


@request_validation(_logger, secure=True, production=True, request_method="POST")
def change_split_rule(req: PandaRequest, task_id: int, attribute_name: str, value: str) -> Dict[str, Any]:
    """
    Change the split rule

    Change the split rule for a task by modifying or adding an `attribute_name=value pair`. Requires a secure connection and production role.

    API details:
        HTTP Method: POST
        Path: /v1/task/change_split_rule

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        attribute_name(str): split rule attribute to change. The allowed attributes are defined in `task_split_rules.changeable_split_rule_tags`
        value(str): value to set to the attribute

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        None: Not used. On success the message field says how many tasks were changed, e.g.
            "1 tasks changed"; otherwise it says why nothing was changed (e.g. "Task not found").
        On failure: 2 when attribute_name is not a changeable split rule, otherwise null.
    """
    tmp_logger = LogWrapper(_logger, f"change_split_rule < task_id={task_id} attribute_name={attribute_name} value={value} >")
    tmp_logger.debug("Start")

    # check task_id
    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # check attribute
    if attribute_name not in task_split_rules.changeable_split_rule_tags:
        tmp_logger.error("Failed due to invalid attribute_name")
        return generate_response(
            False, message=f"{attribute_name} is not a valid attribute. Valid attributes are {task_split_rules.changeable_split_rule_tags}", data=2
        )

    n_tasks_changed = global_task_buffer.changeTaskSplitRulePanda(task_id, attribute_name, value)
    if n_tasks_changed is None:  # method excepted
        tmp_logger.error("Failed due to exception while changing the split rule")
        return generate_response(False, message="Exception while changing the split rule")

    if n_tasks_changed == 0:  # no tasks were changed should mean that it doesn't exist
        tmp_logger.error("Failed due to task not found")
        return generate_response(False, message="Task not found")

    tmp_logger.debug("Done")

    return generate_response(True, message=f"{n_tasks_changed} tasks changed")


@request_validation(_logger, secure=True, request_method="GET")
def get_tasks_modified_since(
    req: PandaRequest, since: str, dn: str | None = None, full: bool = False, min_task_id: int | None = None, prod_source_label: str = "user"
) -> Dict[str, Any]:
    """
    Get tasks modified since

    Get the tasks with `modificationtime > since`. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_tasks_modified_since

    Args:
        req(PandaRequest): internally generated request object
        since(str): time in the format `%Y-%m-%d %H:%M:%S`, e.g. `2024-12-18 14:30:45`. The tasks with `modificationtime > since` will be returned
        dn(str, optional): user DN
        full(bool, optional): flag to include full task information. If `full=False` the basic fields are `jediTaskID, modificationTime, status, processingType, transUses, transHome, architecture, reqID, creationDate, site, cloud, taskName`
        min_task_id(int, optional): minimum task ID
        prod_source_label(str, optional): task type (e.g. `user`, `managed`, `test`, etc.)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The matching tasks keyed by request ID (reqID), each a dict of the task's fields: the basic
            fields, or with full=True the full information for at most 500 tasks. since is capped at 30 days
            ago, and the result is empty when nothing matches or since cannot be parsed.
    """
    tmp_logger = LogWrapper(_logger, "get_tasks_modified_since")
    tmp_logger.debug("Start")

    if not dn:
        dn = get_dn(req)

    tmp_logger.debug(f"parameters dn:{dn} since:{since} full:{full} min_task_id:{min_task_id} prod_source_label:{prod_source_label}")

    # since is "%Y-%m-%d %H:%M:%S"; without a usable DN or time the answer is no tasks
    tasks: dict[Any, Any] = {}
    match = re.match(r"^(\d+)-(\d+)-(\d+) (\d+):(\d+):(\d+)$", since)
    if dn is not None and dn not in ("NULL", "", "None") and match is not None:
        since_time = datetime.datetime(
            year=int(match.group(1)),
            month=int(match.group(2)),
            day=int(match.group(3)),
            hour=int(match.group(4)),
            minute=int(match.group(5)),
            second=int(match.group(6)),
        )
        tasks = global_task_buffer.getJediTasksInTimeRange(dn, since_time, full, min_task_id, prod_source_label)

    tmp_logger.debug("Done")

    return generate_response(True, data=tasks)


@request_validation(_logger, secure=True, request_method="GET")
def get_tasks_detailed_info_since(req: PandaRequest, since: str | None = None, filters: str | None = None, n_tasks: int = 500) -> Dict[str, Any]:
    """
    Get detailed task info for tasks, optionally restricted to those modified since a given time.

    Fetches task IDs for tasks modified since ``since`` (max 90-day window), applies optional
    field filters, and returns full detail (all JediTaskSpec fields + jobParamsTemplate +
    taskParams + input-file progress) for each matching task. The request is always scoped to the
    authenticated user (DN from the request certificate) unless userName is explicitly specified in
    the filters.

    When ``since`` is omitted the time-window cap is removed entirely, so matching tasks are
    returned regardless of age. This is useful for by-ID / by-reqID lookups (e.g.
    ``filters={"jediTaskID": <id>}`` or ``{"reqID": <id>}``) of tasks of any age. Because the
    request always adds ``userName`` to the criteria, the criteria is never empty, so omitting
    ``since`` is safe.

    Filters are split server-side: plain-value patterns (no regex metacharacters) become SQL
    equality conditions pushed to the DB; patterns with metacharacters are applied in Python via
    ``re.search`` on the full task dict returned by ``get_task_details_json``.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_tasks_detailed_info_since

    Args:
        req(PandaRequest): internally generated request object
        since(str, optional): UTC date and time, as ``YYYY-MM-DD HH:MM:SS`` (e.g.
            ``2026-12-01 08:30:00``) or a date alone as ``YYYY-MM-DD`` (e.g. ``2026-12-01``,
            read as midnight). Not a number of days. Any other value is rejected. When omitted,
            the time-window cap is removed and matching tasks are returned regardless of age.
        filters(str, optional): JSON-encoded dict of {field: pattern} pairs.
            Plain values (no regex metacharacters) become SQL equality conditions.
            Regex patterns (containing ``|``, ``.``, ``*``, etc.) are matched with
            ``re.search`` after fetching full task details. Unrecognised field names are
            silently ignored. Example: ``{"status": "finished|done", "prodSourceLabel": "user"}``
        n_tasks(int, optional): maximum number of task IDs to retrieve (default 500)

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        list[dict]: The details of each matching task, at most n_tasks: all JediTaskSpec fields plus
            jobParamsTemplate, taskParams and the input-file progress.
    """
    tmp_logger = LogWrapper(_logger, "get_tasks_detailed_info_since")
    tmp_logger.debug("Start")

    REGEX_META = r"^$*+?\|()"

    def looks_like_regex(s: str) -> bool:
        # A simple heuristic to determine if a filter value looks like a regex pattern
        # (contains regex metacharacters except for . and {} that are used json fields).
        return any(c in s for c in REGEX_META)

    compact_dn = clean_user_id(get_dn(req)) or get_dn(req)

    # validate since here, so a bad value gets a clear message instead of a generic failure;
    # DBProxy expects "%Y-%m-%d %H:%M:%S", so a date alone is normalized to midnight
    if since is not None:
        for since_format in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                since = datetime.datetime.strptime(since, since_format).strftime("%Y-%m-%d %H:%M:%S")
                break
            except ValueError:
                continue
        else:
            message = f"invalid since '{since}': expected 'YYYY-MM-DD HH:MM:SS' or 'YYYY-MM-DD' (UTC), not a number of days"
            tmp_logger.error(f"dn:{compact_dn} {message}")
            return generate_response(False, message=message)

    # userName is always the authenticated user; other filters come from the caller
    sql_criteria = {"userName": compact_dn}
    regex_filters = {}
    if filters:
        try:
            parsed_filters = json.loads(filters)
            if not isinstance(parsed_filters, dict):
                return generate_response(False, message="filters must be a JSON object")
            for field, pattern in parsed_filters.items():
                if not looks_like_regex(pattern):
                    sql_criteria[field] = pattern
                else:
                    regex_filters[field] = pattern
        except (json.JSONDecodeError, ValueError):
            return generate_response(False, message="filters is not valid JSON")

    tmp_logger.debug(f"parameters dn:{compact_dn} since:{since} sql_criteria:{sql_criteria} regex_filters:{regex_filters} n_tasks:{n_tasks}")

    # Step 1: get task IDs via SQL (time range + equality criteria)
    task_ids = global_task_buffer.getTaskIDsWithCriteria_JEDI(sql_criteria, since=since, nTasks=n_tasks)
    if task_ids is None:
        return generate_response(False, message="Failed to retrieve task IDs")

    # Step 2: fetch full details and apply Python regex filters
    result = []
    for task_id in task_ids:
        details = global_task_buffer.get_task_details_json(task_id)
        if details is None:
            continue
        if regex_filters:
            skip = False
            for field, pattern in regex_filters.items():
                if field not in details:
                    continue  # silently ignore unrecognised fields
                try:
                    if re.search(pattern, str(details[field])) is None:
                        skip = True
                        break
                except re.error:
                    skip = True
                    break
            if skip:
                continue
        result.append(details)

    tmp_logger.debug(f"Done, returning {len(result)} tasks")
    return generate_response(True, data=result)


@request_validation(_logger, secure=True, request_method="GET")
def get_datasets_and_files(
    req: PandaRequest, task_id: int, dataset_types: Sequence[str] = ("input", "pseudo_input"), dataset_only: bool = False
) -> Dict[str, Any]:
    """
    Get datasets and files

    Get the files in the datasets associated to a given task. You can filter passing a list of dataset types. The return format is:
    ```
    [
        {
            "dataset": {
                "name": dataset_name,
                "id": dataset_id
            },
            "files": [
                {
                    "lfn": lfn,
                    "scope": file_scope,
                    "id": file_id,
                    "status": status
                },
                ...
            ]
        },
        ...
    ]
    ```
    Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_datasets_and_files

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID
        dataset_types(List, optional): list of dataset types, defaults to `["input", "pseudo_input"]`
        dataset_only(bool, optional): if True, only return dataset information without files, defaults to False

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        list[dict]: One entry per dataset of the requested types, with the dataset's name and ID and its
            files (lfn, scope, id, status), in the format above.
            {"dataset": {"name": str, "id": int}, "files": list}
    """
    tmp_logger = LogWrapper(_logger, f"get_datasets_and_files < task_id={task_id} dataset_types={dataset_types} dataset_only={dataset_only} >")
    tmp_logger.debug("Start")

    invalid_types = [dataset_type for dataset_type in dataset_types if not DATASET_TYPE_PATTERN.fullmatch(dataset_type)]
    if invalid_types:
        message = (
            f"Invalid dataset_types {invalid_types}: each type must be a lowercase identifier such as 'input'. "
            "In GET requests pass a list as repeated parameters (dataset_types=input&dataset_types=output), not as a JSON string"
        )
        tmp_logger.error(message)
        return generate_response(False, message=message)

    data = global_task_buffer.get_files_in_datasets(task_id, dataset_types, dataset_only)
    if data is None:
        tmp_logger.error("Failed due to exception while gathering files")
        return generate_response(False, message="Database exception while gathering files")

    if not data:
        tmp_logger.error("Failed due to no data found for the task")
        return generate_response(False, message="No data found for the task")

    tmp_logger.debug("Done")

    return generate_response(True, data=data)


@request_validation(_logger, secure=True, request_method="GET")
def get_job_ids(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Get job IDs

    Get a list with the job IDs `[job_id, ...]` (in any status) associated to a given task. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_job_ids

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        list[int]: The PanDA job IDs of the task, in any status (defined, active and archived).
    """
    tmp_logger = LogWrapper(_logger, f"get_job_ids < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except ValueError:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    job_id_list = global_task_buffer.getPandaIDsWithTaskID(task_id)

    tmp_logger.debug("Done")

    return generate_response(True, data=job_id_list)


@request_validation(_logger, secure=True, request_method="POST")
def submit(req: PandaRequest, task_parameters: Dict[str, Any], parent_tid: int | None = None) -> Dict[str, Any]:
    """
    Register task

    Insert the task parameters to register a task. Requires a secure connection.

    API details:
        HTTP Method: POST
        Path: /v1/task/submit

    Args:
        req(PandaRequest): internally generated request object
        task_parameters(dict): Dictionary with all the required task parameters. The parameters are the attributes in the JediTaskSpec object (https://github.com/PanDAWMS/panda-jedi/blob/master/pandajedi/jedicore/JediTaskSpec.py).
        parent_tid(int, optional): Parent task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        int: The JEDI task ID of the new task, or of the existing task when it is re-executed with old
            and/or new input instead (message "reactivation accepted"). null if the ID could not be read.
        On failure: the error code.
    """
    tmp_log = LogWrapper(_logger, f"submit {naive_utcnow().isoformat('/')}")
    tmp_log.debug("Start")

    user = get_dn(req)
    is_production_role = has_production_role(req)
    fqans = get_fqan(req)

    tmp_log.debug(f"user={user} is_production_role={is_production_role} FQAN:{str(fqans)} parent_tid={parent_tid}")
    # the task is known only once it is registered, so the DB proxy records the submission in the
    # task command log rather than request_validation
    ret = global_task_buffer.insertTaskParamsPanda(
        task_parameters,
        user,
        is_production_role,
        fqans,
        properErrorCode=True,
        parent_tid=parent_tid,
        decode=False,
        command_origin={"command": "submit", "client_addr": get_client_address(req)},
    )

    code, message = ret
    success = code in (0, 3)
    if not success:
        return generate_response(False, message=message, data=code)

    # Extract the task ID from the message
    task_id = None
    match = re.search(r"jediTaskID=(\d+)", message)
    if match:
        try:
            task_id = int(match.group(1))  # Convert to an integer
            tmp_log.debug(f"Created task with task_id: {task_id}")
        except ValueError:
            tmp_log.error("Failed to extract the task ID from the message")
            task_id = None

    tmp_log.debug("Done")

    return generate_response(True, message=message, data=task_id)


@request_validation(_logger, request_method="GET")
def get_task_parameters(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Get task parameters

    Get a dictionary with the task parameters used to create a task.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_task_parameters

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The task parameters the task was created with.
    """
    tmp_logger = LogWrapper(_logger, f"get_task_parameters < task_id={task_id} >")
    tmp_logger.debug("Start")

    # validate the task id
    try:
        task_id = int(task_id)
    except Exception:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # get the parameters
    task_parameters_str = global_task_buffer.getTaskParamsMap(task_id)
    if not task_parameters_str:
        tmp_logger.error("Failed due to task not found")
        return generate_response(False, message="Task not found")

    # decode the parameters
    try:
        task_parameters = json.loads(task_parameters_str)
    except json.JSONDecodeError as e:
        tmp_logger.error("Failed due to error decoding the task parameters")
        return generate_response(False, message=f"Error decoding the task parameters: {str(e)}")

    tmp_logger.debug("Done")

    return generate_response(True, data=task_parameters)


@request_validation(_logger, secure=True, request_method="GET")
def get_detailed_info(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Get detailed task info

    Get all task fields together with jobParamsTemplate and taskParams for a given task.
    The record is read without locking. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_detailed_info

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): JEDI task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: All JediTaskSpec fields of the task, with splitRule decoded to a readable string, plus
            - split_rule_raw: the value of the splitRule column, not decoded
            - job_execution_params: jobParamsTemplate
            - task_creation_arguments and raw_task_params: the cliParams of taskParams, and taskParams whole
            - nFiles, nFilesFinished, nFilesFailed, nFilesMissing, pctFinished and pctFailed: the progress
              of the input files, over the master input datasets
    """
    tmp_logger = LogWrapper(_logger, f"get_detailed_info < task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except Exception:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    task_info = global_task_buffer.get_task_details_json(task_id)
    if task_info is None:
        tmp_logger.error("Task not found or error retrieving task info")
        return generate_response(False, message="Task not found or error retrieving task info")

    tmp_logger.debug("Done")
    return generate_response(True, data=task_info)


@request_validation(_logger, secure=True, request_method="GET")
def get_parent_detailed_info(req: PandaRequest, task_id: int) -> Dict[str, Any]:
    """
    Get detailed parent task info

    Resolve the parent task from a given child task and return only the parent
    detailed information. Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_parent_detailed_info

    Args:
        req(PandaRequest): internally generated request object
        task_id(int): child JEDI task ID

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        dict: The details of the parent task, in the same format as get_detailed_info.
    """
    tmp_logger = LogWrapper(_logger, f"get_parent_detailed_info < child_task_id={task_id} >")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except Exception:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    # Resolve parent and retrieve details in one DB-helper call.
    resolve_status, parent_task_id, task_info = global_task_buffer.get_task_details_json(
        task_id,
        resolve_parent=True,
        include_resolve_status=True,
    )
    tmp_logger.debug(f"resolve_parent status={resolve_status} child={task_id} parent={parent_task_id}")

    if resolve_status == "child_not_found":
        tmp_logger.error(f"Child task not found child={task_id} parent={parent_task_id}")
        return generate_response(False, message="Child task not found")
    if resolve_status == "no_parent":
        tmp_logger.error(f"No valid parent task child={task_id} parent={parent_task_id}")
        return generate_response(False, message="No parent task found")
    if resolve_status == "parent_not_found":
        tmp_logger.error(f"Parent task not found child={task_id} parent={parent_task_id}")
        return generate_response(False, message="Parent task not found")
    if resolve_status in ["target_not_found", "error"] or task_info is None:
        tmp_logger.error(f"Parent task retrieval failed status={resolve_status} child={task_id} parent={parent_task_id}")
        return generate_response(False, message="Parent task details not found or retrieval error")

    tmp_logger.debug(f"Done child={task_id} parent={parent_task_id}")
    return generate_response(True, data=task_info)


@request_validation(_logger, secure=True, request_method="GET")
def get_job_descriptions(req: PandaRequest, task_id: int, unsuccessful_only: bool = False) -> Dict[str, Any]:
    """
    Get job descriptions for a task.

    Resolves all PanDA job IDs associated with a JEDI task, retrieves their job
    descriptions including archive lookup, and returns them. Optionally filters
    to only unsuccessful jobs (status ``failed``, ``cancelled``, or ``closed``).
    Requires a secure connection.

    API details:
        HTTP Method: GET
        Path: /v1/task/get_job_descriptions

    Args:
        req(PandaRequest): internally generated request object containing the env variables.
        task_id (int): JEDI task ID.
        unsuccessful_only (bool): When True, return only failed, cancelled, or closed jobs.
            Defaults to False.

    Returns:
        dict: The system response `{"success": success, "message": message, "data": data}`.

    Response data:
        list[dict]: The job descriptions of the task's jobs, also looking in the archive tables, with extra
            information. Empty when the task has no jobs; only the first 5500 jobs are looked up, and jobs
            that are not found are left out.
    """
    tmp_logger = LogWrapper(_logger, f"get_job_descriptions task_id={task_id} unsuccessful_only={unsuccessful_only}")
    tmp_logger.debug("Start")

    try:
        task_id = int(task_id)
    except Exception:
        tmp_logger.error("Failed due to invalid task_id")
        return generate_response(False, message=MESSAGE_TASK_ID)

    job_ids = global_task_buffer.getPandaIDsWithTaskID(task_id, unsuccessful_only=unsuccessful_only)
    if not job_ids:
        tmp_logger.debug("No jobs found for task")
        return generate_response(True, data=[])

    tmp_logger.debug(f"Found {len(job_ids)} job IDs for task")

    max_ids = 5500
    if len(job_ids) > max_ids:
        tmp_logger.error(f"List of PanDA IDs is longer than {max_ids}. Truncating the list.")
        job_ids = job_ids[:max_ids]

    jobs = [job.to_dict_advanced(add_extra_info=True) for job in global_task_buffer.getFullJobStatus(job_ids) if job is not None]

    tmp_logger.debug(f"Done with {len(jobs)} jobs")
    return generate_response(True, data=jobs)
