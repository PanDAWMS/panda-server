import atexit
import copy
import importlib
import json
import os
import socket
import traceback
from collections import namedtuple
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List

from pandacommon.pandalogger.LogWrapper import LogWrapper
from pandacommon.pandalogger.PandaLogger import PandaLogger
from pandacommon.pandautils.PandaUtils import naive_utcnow

from pandaserver.dataservice.ddm import rucioAPI
from pandaserver.srvcore.CoreUtils import clean_user_id

# The base classes of the plugins PLUGIN_RAW_MAP names: get_plugin() imports the plugin
# classes themselves at run time, so the values it hands out are annotated with these
from pandaserver.workflow.data_handler_plugins.base_data_handler import BaseDataHandler
from pandaserver.workflow.step_handler_plugins.base_step_handler import BaseStepHandler
from pandaserver.workflow.workflow_base import (
    WFDataProcessResult,
    WFDataSpec,
    WFDataStatus,
    WFDataTargetCheckStatus,
    WFDataType,
    WFStepProcessResult,
    WFStepSpec,
    WFStepStatus,
    WFStepTargetCheckResult,
    WFStepTargetSubmitResult,
    WFStepType,
    WorkflowProcessResult,
    WorkflowSpec,
    WorkflowStatus,
    data_sort_key,
    step_source_label,
)
from pandaserver.workflow.workflow_native_utils import extract_child_workflow_definition
from pandaserver.workflow.workflow_parser import (
    json_serialize_default,
    parse_raw_request,
)

if TYPE_CHECKING:
    # imported for annotations only: set_mb_proxy() starts the message broker late
    from pandacommon.pandamsgbkr.msg_bkr_utils import MBSenderProxy

    # for the annotation only: the caller hands the task buffer in, and importing TaskBuffer
    # would load the DB proxy pool with this module
    from pandaserver.taskbuffer.TaskBuffer import TaskBuffer

# import polars as pl  # isort:skip


# main logger
logger = PandaLogger().getLogger(__name__.split(".")[-1])

# named tuple for attribute with type
AttributeWithType = namedtuple("AttributeWithType", ["attribute", "type"])

# ==== Global Parameters =======================================

WORKFLOW_CHECK_INTERVAL_SEC = 60
MAX_PROCESSING_LOOPS = 5
MESSAGE_QUEUE_NAME = "jedi_workflow_manager"

# How long a workflow whose steps have all finished keeps waiting for its output data to reach a
# terminal status. A step goes done as soon as its task does, but the task's output dataset is
# closed in DDM slightly later, so the data pass that moves the output from generating_suffice to
# done_generated necessarily runs a cycle behind the step transition. Finishing the workflow on the
# step transition alone would freeze such an output for good, since a done workflow is no longer
# in active_statuses and is never processed again. The wait is bounded so that an output whose
# dataset is never closed cannot keep the workflow running forever.
OUTPUT_SETTLE_GRACE_SEC = 30 * 60

# Workflow parameter holding when the steps of a workflow were first seen all final, which is what
# the grace period above is measured from
STEPS_FINAL_TIME_PARAM = "steps_final_time"

# Step parameter saying why a step reached the terminal status it did. A status alone cannot
# distinguish a step cancelled because the workflow was cancelled from one cancelled because a
# sibling failed, nor say what the target that failed actually reported, and neither is recoverable
# afterwards from anything else the engine stores.
STEP_REASON_PARAM = "reason"

# Workflow parameter saying which step failed the workflow. cancel_reason is the same idea for a
# workflow stopped before it ran, and the two are kept apart so that neither overwrites the other.
WORKFLOW_FAIL_REASON_PARAM = "fail_reason"

# Workflow parameter listing the steps a failing workflow could not cancel, so that the rows left
# behind are nameable afterwards. A workflow is failed whether or not the cleanup reached every
# step, because it has no later cycle in which to try again.
UNCANCELLED_STEPS_PARAM = "uncancelled_steps"

# ==== Plugin Map ==============================================

PLUGIN_RAW_MAP = {
    "step_handler": {
        "panda_task": ("panda_task_step_handler", "PandaTaskStepHandler"),
        # Add more step handler plugins here
    },
    "data_handler": {
        "ddm_collection": ("ddm_collection_data_handler", "DDMCollectionDataHandler"),
        "panda_task": ("panda_task_data_handler", "PandaTaskDataHandler"),
        # Add more data handler plugins here
    },
    # Add more plugin types here
}

# Step flavors handled natively by the workflow engine, i.e. with no step_handler plugin
# (see PLUGIN_RAW_MAP["step_handler"], which only has "panda_task"). Dispatch in the
# process_step_* methods keys on flavor rather than step type: these flavors must be
# handled natively by definition, and flavor is the value get_plugin() looks up.
NATIVE_SUB_WORKFLOW_STEP_FLAVORS = ("sub_workflow", "scatter_child")

# Step flavors whose target is a JEDI task. Only these become nodes of the task-level relation
# report; every other flavor is either descended into, when it runs a nested workflow, or collapsed
# so that the relation passes through it. Add a flavor here when its target is a JEDI task.
JEDI_TASK_STEP_FLAVORS = ("panda_task",)

# How far get_task_relations descends into nested workflows. A workflow holding a workflow is
# normal; one nested this deep is a loop or a mistake, and recursing without a floor would hang the
# caller rather than report it.
MAX_TASK_RELATION_DEPTH = 10


# Global variable to cache the flavor to plugin class map, initialized lazily in _get_flavor_plugin_class_map
_flavor_plugin_class_map_cache = None


def _get_flavor_plugin_class_map() -> Dict[str, Dict[str, Any]]:
    """Get the map of plugin type and flavor to plugin class, with lazy initialization and caching"""
    global _flavor_plugin_class_map_cache
    if _flavor_plugin_class_map_cache is not None:
        return _flavor_plugin_class_map_cache
    logger.debug("Initializing workflow plugin class map")
    flavor_plugin_class_map: dict[str, Any] = {}
    for plugin_type, plugins in PLUGIN_RAW_MAP.items():
        flavor_plugin_class_map[plugin_type] = {}
        for flavor, (module_name, class_name) in plugins.items():
            try:
                full_module_name = f"pandaserver.workflow.{plugin_type}_plugins.{module_name}"
                module = importlib.import_module(full_module_name)
                cls = getattr(module, class_name)
                flavor_plugin_class_map[plugin_type][flavor] = cls
                logger.debug(f"Imported {plugin_type} plugin {flavor} from {module_name}.{class_name}")
            except Exception as e:
                logger.error(f"Failed to import {plugin_type} plugin {flavor} from {module_name}.{class_name}: {e}")
    _flavor_plugin_class_map_cache = flavor_plugin_class_map
    return _flavor_plugin_class_map_cache


# ==== Functions ===============================================


def get_plugin_class(plugin_type: str, flavor: str) -> Any:
    """
    Get the plugin class for the given type and flavor

    Args:
        plugin_type (str): Type of the plugin (e.g., "step_handler", "data_handler")
        flavor (str): Flavor of the plugin (e.g., "panda_task")

    Returns:
        class: The plugin class if found, otherwise None
    """
    flavor_plugin_class_map = _get_flavor_plugin_class_map()
    return flavor_plugin_class_map.get(plugin_type, {}).get(flavor)


# ==== Workflow Interface ======================================


class WorkflowInterface(object):
    """
    Interface for workflow management methods
    """

    def __init__(self, task_buffer: "TaskBuffer", *args: Any, **kwargs: Any) -> None:
        """
        Constructor

        Args:
            task_buffer (TaskBuffer): Interface to the task buffer
            *args: Additional arguments
            **kwargs: Additional keyword arguments
        """
        # A TaskBuffer when the API server builds this. In JEDI it is the JediTaskBufferInterface,
        # which forwards every method to JediTaskBuffer, a TaskBuffer subclass, and which a type
        # checker accepts as a TaskBuffer through its TYPE_CHECKING base. Only TaskBuffer's own
        # methods may be called on it here.
        self.tbif = task_buffer
        self.ddm_if = rucioAPI
        self.full_pid = f"{socket.getfqdn().split('.')[0]}-{os.getpgrp()}-{os.getpid()}"
        self.plugin_map: dict[str, dict[str, Any]] = {}
        self.mb_proxy: "MBSenderProxy | None" = None
        self.set_mb_proxy()

    def get_plugin(self, plugin_type: str, flavor: str) -> Any:
        """
        Get the plugin instance for the given type and flavor

        Args:
            plugin_type (str): Type of the plugin (e.g., "step_handler", "data_handler")
            flavor (str): Flavor of the plugin (e.g., "panda_task")

        Returns:
            Any: The plugin instance if found, otherwise None
        """
        plugin = self.plugin_map.get(plugin_type, {}).get(flavor)
        if plugin is not None:
            return plugin
        else:
            # not yet loaded, try to load
            cls = get_plugin_class(plugin_type, flavor)
            if cls is not None:
                self.plugin_map.setdefault(plugin_type, {})[flavor] = cls(task_buffer=self.tbif, ddm_if=self.ddm_if)
                plugin = self.plugin_map[plugin_type][flavor]
        return plugin

    def set_mb_proxy(self) -> None:
        """
        Set the message broker proxy for workflow manager messaging
        """
        try:
            try:
                jedi_config = importlib.import_module("pandajedi.jediconfig.jedi_config")
            except Exception:
                jedi_config = importlib.import_module("pandajedi.jediconfig").jedi_config
            if hasattr(jedi_config, "mq") and hasattr(jedi_config.mq, "configFile") and jedi_config.mq.configFile:
                MsgProcAgent = importlib.import_module("pandajedi.jediorder.JediMsgProcessor").MsgProcAgent
            else:
                logger.warning("Message queue config not found in jedi_config; skipped workflow manager messaging")
                return None
            out_q_list = [MESSAGE_QUEUE_NAME]
            mq_agent = MsgProcAgent(config_file=jedi_config.mq.configFile)
            mb_proxy_dict = mq_agent.start_passive_mode(in_q_list=[], out_q_list=out_q_list)
            # stop with atexit
            atexit.register(mq_agent.stop_passive_mode)
            # set mb_proxy
            self.mb_proxy = mb_proxy_dict["out"].get(MESSAGE_QUEUE_NAME)
            if self.mb_proxy is None:
                logger.warning(f"Message queue {MESSAGE_QUEUE_NAME} not found in mb_proxy_dict; skipped workflow manager messaging")
                return None
            # logger.debug(f"Set mb_proxy about queue {MESSAGE_QUEUE_NAME} for workflow manager messaging")
        except Exception:
            logger.warning(f"Failed to set mb_proxy about queue {MESSAGE_QUEUE_NAME}; skipped workflow manager messaging: {traceback.format_exc()}")
            return None

    def _send_message(self, tmp_log: LogWrapper, msg_type: str, data_dict: Dict[str, Any] | None = None) -> None:
        """
        Send a message to the workflow manager message queue

        Args:
            tmp_log (logging.Logger): Logger for logging messages
            msg_type (str): Type of the message (e.g., "workflow", "wfstep", "wfdata")
            data_dict (Dict[str, Any], optional): Additional data to include in the message
        """
        if self.mb_proxy is None:
            return None
        try:
            now_time = naive_utcnow()
            now_ts = int(now_time.timestamp())
            # get mbproxy
            msg_dict: dict[str, Any] = {}
            if data_dict:
                msg_dict.update(data_dict)
            msg_dict.update(
                {
                    "msg_type": msg_type,
                    "timestamp": now_ts,
                }
            )
            msg = json.dumps(msg_dict)
            self.mb_proxy.send(msg)
            tmp_log.debug("Sent message")
        except Exception:
            tmp_log.error(f"Failed to send message to workflow manager queue {MESSAGE_QUEUE_NAME}: {traceback.format_exc()}")

    def send_workflow_message(self, workflow_id: int) -> None:
        """
        Send a message about the workflow to the workflow manager message queue

        Args:
            workflow_id (int): ID of the workflow
        """
        tmp_log = LogWrapper(logger, f"send_workflow_message <workflow_id={workflow_id}>")
        self._send_message(tmp_log, "workflow", {"workflow_id": workflow_id})

    def send_step_message(self, step_id: int) -> None:
        """
        Send a message about the workflow step to the workflow manager message queue

        Args:
            step_id (int): ID of the workflow step
        """
        tmp_log = LogWrapper(logger, f"send_step_message <step_id={step_id}>")
        self._send_message(tmp_log, "wfstep", {"step_id": step_id})

    def send_data_message(self, data_id: int) -> None:
        """
        Send a message about the workflow data to the workflow manager message queue

        Args:
            data_id (int): ID of the workflow data
        """
        tmp_log = LogWrapper(logger, f"send_data_message <data_id={data_id}>")
        self._send_message(tmp_log, "wfdata", {"data_id": data_id})

    # --- Context managers for locking -------------------------

    @contextmanager
    def workflow_lock(self, workflow_id: int, lock_expiration_sec: int = 120) -> Generator[WorkflowSpec | None, None, None]:
        """
        Context manager to lock a workflow

        Args:
            workflow_id (int): ID of the workflow to lock
            lock_expiration_sec (int): Time in seconds after which the lock expires

        Yields:
            WorkflowSpec | None: The locked workflow specification if the lock was acquired, otherwise None
        """
        if self.tbif.lock_workflow(workflow_id, self.full_pid, lock_expiration_sec):
            try:
                # get the workflow spec locked
                locked_spec = self.tbif.get_workflow(workflow_id)
                # yield and run wrapped function
                yield locked_spec
            finally:
                self.tbif.unlock_workflow(workflow_id, self.full_pid)
        else:
            # lock not acquired
            yield None

    @contextmanager
    def workflow_step_lock(self, step_id: int, lock_expiration_sec: int = 120) -> Generator[WFStepSpec | None, None, None]:
        """
        Context manager to lock a workflow step

        Args:
            step_id (int): ID of the workflow step to lock
            lock_expiration_sec (int): Time in seconds after which the lock expires

        Yields:
            WFStepSpec | None: The locked workflow step specification if the lock was acquired, otherwise None
        """
        if self.tbif.lock_workflow_step(step_id, self.full_pid, lock_expiration_sec):
            try:
                # get the workflow step spec locked
                locked_spec = self.tbif.get_workflow_step(step_id)
                # yield and run wrapped function
                yield locked_spec
            finally:
                self.tbif.unlock_workflow_step(step_id, self.full_pid)
        else:
            # lock not acquired
            yield None

    @contextmanager
    def workflow_data_lock(self, data_id: int, lock_expiration_sec: int = 120) -> Generator[WFDataSpec | None, None, None]:
        """
        Context manager to lock workflow data

        Args:
            data_id (int): ID of the workflow data to lock
            lock_expiration_sec (int): Time in seconds after which the lock expires

        Yields:
            WFDataSpec | None: The locked workflow data specification if the lock was acquired, otherwise None
        """
        if self.tbif.lock_workflow_data(data_id, self.full_pid, lock_expiration_sec):
            try:
                # get the workflow data spec locked
                locked_spec = self.tbif.get_workflow_data(data_id)
                # yield and run wrapped function
                yield locked_spec
            finally:
                self.tbif.unlock_workflow_data(data_id, self.full_pid)
        else:
            # lock not acquired
            yield None

    # --- Workflow operation -----------------------------------

    def register_workflow(
        self,
        prodsourcelabel: str,
        user_dn: str,
        workflow_name: str | None = None,
        workflow_definition: dict[str, Any] | None = None,
        raw_request_params: dict[str, Any] | None = None,
        prod_role: bool = False,
        fqans: list[str] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> int | None:
        """
        Register a new workflow

        Args:
            prodsourcelabel (str): Production source label for the workflow
            user_dn (str): Distinguished name of the user submitting the workflow
            workflow_name (str | None): Name of the workflow
            workflow_definition (dict | None): Dictionary of workflow definition
            raw_request_params (dict | None): Dictionary of parameters of the raw request
            prod_role (bool): Whether the submitter holds a production role, captured from VOMS at
                request time. Steps are submitted long after the request, so this is recorded here
                rather than being derived later, and is never taken from the submitted payload
            fqans (list | None): FQANs of the submitter, recorded for the same reason
            *args: Additional arguments
            **kwargs: Additional keyword arguments

        Returns:
            int | None: The ID of the registered workflow if successful, otherwise None
        """
        username = clean_user_id(user_dn)
        tmp_log = LogWrapper(logger, f"register_workflow prodsourcelabel={prodsourcelabel} username={username} name={workflow_name}")
        tmp_log.debug(f'Start, user_dn is "{user_dn}"')
        # Implementation of workflow registration logic
        ...
        workflow_spec = WorkflowSpec()
        workflow_spec.prodsourcelabel = prodsourcelabel
        workflow_spec.username = username
        if workflow_name is not None:
            workflow_spec.name = workflow_name
        # Credentials are captured from VOMS at request time and carried with the workflow, because
        # a step's task is submitted long afterwards and cannot re-derive them from the request.
        submitter_credentials = {"user_dn": user_dn, "prod_role": bool(prod_role), "fqans": fqans or []}
        if workflow_definition is not None:
            workflow_definition.update(submitter_credentials)
            workflow_spec.definition_json = json.dumps(workflow_definition, default=json_serialize_default)
        elif raw_request_params is not None:
            raw_request_params.update(submitter_credentials)
            workflow_spec.raw_request_json = json.dumps(raw_request_params, default=json_serialize_default)
        else:
            tmp_log.error("Either workflow_definition or raw_request_params must be provided")
            return None
        workflow_spec.creation_time = naive_utcnow()
        workflow_spec.status = WorkflowStatus.registered
        # Insert to DB
        ret_workflow_id: int | None = self.tbif.insert_workflow(workflow_spec)
        if ret_workflow_id is None:
            tmp_log.error("Failed to register workflow")
            return None
        tmp_log.info(f"Registered workflow <workflow_id={ret_workflow_id}>")
        return ret_workflow_id

    def cancel_workflow(self, workflow_id: int, force: bool = False, reason: str | None = None) -> bool:
        """
        Cancel the workflow

        Args:
            workflow_id (int): ID of the workflow to cancel
            force (bool): Whether to force into cancelled status
            reason (str | None): Why the workflow is being cancelled, recorded on it and passed down
                to its steps and child workflows so that the whole tree says the same thing

        Returns:
            bool: True if the workflow was successfully cancelled, otherwise False
        """
        tmp_log = LogWrapper(logger, f"cancel_workflow <workflow_id={workflow_id}>")
        # tmp_log.debug("Start")
        try:
            with self.workflow_lock(workflow_id) as workflow_spec:
                if workflow_spec is None:
                    tmp_log.warning("Failed to acquire lock; skipped")
                    return False
                if workflow_spec.status in WorkflowStatus.final_statuses:
                    tmp_log.debug(f"Workflow already in final status {workflow_spec.status}; skipped")
                    return True
                # Cancel all steps and data of the workflow
                all_cancelled = True
                step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id)
                if step_specs is None:
                    tmp_log.warning("Failed to get steps of the workflow; skipped cancelling steps")
                    all_cancelled = False
                else:
                    for step_spec in step_specs:
                        if not self.cancel_step(step_spec.step_id, force, reason=reason):
                            all_cancelled = False
                data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_spec.workflow_id)
                if data_specs is None:
                    tmp_log.warning("Failed to get data of the workflow; skipped cancelling data")
                    all_cancelled = False
                else:
                    for data_spec in data_specs:
                        if not self.cancel_data(data_spec.data_id, force):
                            all_cancelled = False
                # Cancel child workflows (sub-workflow steps handle their own children via cancel_step, but any child workflow registered before the step was cancelled also needs cleanup)
                child_workflows = self.tbif.get_child_workflows(workflow_spec.workflow_id)
                if child_workflows:
                    for child in child_workflows:
                        if child.status not in WorkflowStatus.final_statuses:
                            if not self.cancel_workflow(child.workflow_id, force=force, reason=reason):
                                tmp_log.warning(f"Failed to cancel child workflow {child.workflow_id}")
                                all_cancelled = False
                # Update workflow status to cancelled if all steps and data are cancelled
                if not all_cancelled and not force:
                    tmp_log.warning("Not all steps and data could be cancelled; skipped updating workflow status")
                    return False
                else:
                    workflow_spec.status = WorkflowStatus.cancelled
                    workflow_spec.end_time = naive_utcnow()
                    if reason:
                        workflow_spec.set_parameter("cancel_reason", reason)
                    self.tbif.update_workflow(workflow_spec)
                    if force and not all_cancelled:
                        tmp_log.warning("Force cancelled workflow without cancelling all steps and data")
                    else:
                        tmp_log.info(f"Cancelled workflow, updated status to {workflow_spec.status}")
                    return True
        except Exception as e:
            tmp_log.error(f"Got error {str(e)}")
            return False

    # --- Step operation ---------------------------------------

    def cancel_step(self, step_id: int, force: bool = False, reason: str | None = None) -> bool:
        """
        Cancel the workflow step

        Args:
            step_id (int): ID of the workflow step to cancel
            force (bool): Whether to force into cancelled status; if False, the step will only be cancelled if the target cancellation is successful, while if True, the step will be marked as cancelled regardless of the target cancellation result
            reason (str | None): Why the step is being cancelled, recorded on the step so that a
                cancellation following another step's failure is afterwards distinguishable from
                one asked for deliberately

        Returns:
            bool: True if the step was successfully cancelled, otherwise False
        """
        log_prefix = f"cancel_step <step_id={step_id}>"
        tmp_log = LogWrapper(logger, log_prefix)
        # tmp_log.debug("Start")
        try:
            with self.workflow_step_lock(step_id) as step_spec:
                if step_spec is None:
                    tmp_log.warning("Failed to acquire lock; skipped")
                    return False
                log_prefix += f" workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}"
                tmp_log = LogWrapper(logger, log_prefix)
                if step_spec.status in WFStepStatus.final_statuses:
                    tmp_log.debug(f"Step already in final status {step_spec.status}; skipped")
                    return True
                # Cancel the target — native handling for sub-workflow, plugin for ordinary steps
                target_is_cancelled = False
                if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS:
                    if step_spec.target_id:
                        child_cancelled = self.cancel_workflow(int(step_spec.target_id), force=force, reason=reason)
                        if child_cancelled:
                            target_is_cancelled = True
                        else:
                            tmp_log.warning(f"Failed to cancel child workflow {step_spec.target_id}")
                    else:
                        # child workflow not yet created; nothing to cancel
                        target_is_cancelled = True
                else:
                    step_handler: BaseStepHandler | None = self.get_plugin("step_handler", step_spec.flavor)
                    if step_handler is None:
                        tmp_log.warning(f"Step handler plugin not found for flavor {step_spec.flavor}; skipped target cancellation")
                    else:
                        cancel_result = step_handler.cancel_target(step_spec)
                        if not cancel_result.success:
                            tmp_log.warning(f"Failed to cancel target with plugin {step_spec.flavor}; got message: {cancel_result.message}")
                        else:
                            tmp_log.debug(f"Cancelled target with flavor {step_spec.flavor}")
                            target_is_cancelled = True
                # Update step status to cancelled
                if not target_is_cancelled and not force:
                    tmp_log.warning("Target not cancelled; skipped updating step status")
                    return False
                else:
                    step_spec.status = WFStepStatus.cancelled
                    step_spec.end_time = naive_utcnow()
                    step_spec.set_parameter(STEP_REASON_PARAM, reason or "cancelled")
                    if force and not target_is_cancelled:
                        # the row will say cancelled while the target may not be, so the reason has
                        # to carry that or the discrepancy is only ever in the log
                        step_spec.set_parameter(STEP_REASON_PARAM, f"{reason or 'cancelled'}; target was not cancelled")
                    self.tbif.update_workflow_step(step_spec)
                    if force and not target_is_cancelled:
                        tmp_log.warning("Force cancelled step without cancelling target")
                    else:
                        tmp_log.info(f"Cancelled step, updated status to {step_spec.status}")
                    return True
        except Exception as e:
            tmp_log.error(f"Got error {str(e)}")
            return False

    def record_step_reason(self, step_spec: WFStepSpec, check_result: WFStepTargetCheckResult) -> None:
        """
        Record why a step reached a terminal status, from what its target reported

        The target's own status and message are known only here: check_target computes both and
        the engine otherwise keeps neither, so a step that failed would afterwards say nothing
        beyond "failed" and the cause would live only in the server log.

        Args:
            step_spec (WFStepSpec): The step that has just reached a terminal status
            check_result (WFStepTargetCheckResult): The check the status was taken from
        """
        if step_spec.status != WFStepStatus.failed:
            return
        target = f"child workflow {step_spec.target_id}" if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS else f"task {step_spec.target_id}"
        reason = f"{target} reported {check_result.native_status}" if check_result.native_status else f"{target} failed"
        if check_result.message:
            reason = f"{reason}; {check_result.message}"
        step_spec.set_parameter(STEP_REASON_PARAM, reason)

    def describe_workflow_failure(self, step_specs: List[WFStepSpec]) -> str:
        """
        Say which step failed the workflow, in one line fit to be read by whoever submitted it

        The workflow's own status says only that it failed. Naming the step and repeating what that
        step recorded is what turns a failed workflow into something actionable without reading the
        server log, and it has to be built here because afterwards the workflow is never processed
        again.

        Args:
            step_specs (List[WFStepSpec]): The workflow's steps, read after the cycle processed them

        Returns:
            str: One line naming the step that failed and why, and how many others went with it
        """
        failed_steps = [step_spec for step_spec in step_specs if step_spec.status == WFStepStatus.failed]
        # The workflow also fails on a step that was cancelled, which is how a cancellation inside
        # a nested workflow reaches the top.
        culprits = failed_steps or [step_spec for step_spec in step_specs if step_spec.status == WFStepStatus.cancelled]
        if not culprits:
            return "a step failed or was cancelled"
        first = culprits[0]
        verb = "failed" if failed_steps else "was cancelled"
        description = f"step {first.name} (step_id={first.step_id}) {verb}"
        step_reason = first.get_parameter(STEP_REASON_PARAM)
        if step_reason:
            description = f"{description}: {step_reason}"
        if len(culprits) > 1:
            description = f"{description} (and {len(culprits) - 1} other step(s))"
        return description

    def cancel_unfinished_steps(self, workflow_spec: WorkflowSpec, step_specs: List[WFStepSpec], reason: str, tmp_log: LogWrapper) -> List[int]:
        """
        Cancel every step of a failing workflow that has not finished, and kill its target

        Called when a workflow is about to be marked failed because one of its steps failed or was
        cancelled. Without this the siblings of the failed step keep running: the workflow leaves
        active_statuses and is never processed again, so nothing would ever stop their tasks.

        The steps must be the ones the caller re-read after processing, not the list it started
        the cycle with: process_steps rebinds its loop variable to the freshly locked copy and
        never writes back, so a step that failed during this cycle, or that was given its target_id
        during it, still reads in that list as it did before.

        Args:
            workflow_spec (WorkflowSpec): The workflow being failed
            step_specs (List[WFStepSpec]): The workflow's steps, read after the cycle processed them
            reason (str): Why these steps are being cancelled, recorded on each of them
            tmp_log (LogWrapper): Logger of the calling workflow transition

        Returns:
            List[int]: IDs of the steps that could not be reached at all, which means a lock that
                could not be taken or an exception, not a target that refused to be killed
        """
        unreachable_step_ids = []
        n_cancelled = 0
        for step_spec in step_specs:
            if step_spec.status not in WFStepStatus.final_statuses:
                # force=True because the alternative leaves the step reading running under a failed
                # workflow that is never processed again, which is a row that lies about being
                # managed. cancel_step logs a kill that failed and still returns True, so False
                # here means the step itself could not be reached.
                if self.cancel_step(step_spec.step_id, force=True, reason=reason):
                    n_cancelled += 1
                else:
                    unreachable_step_ids.append(step_spec.step_id)
            # A child workflow can outlive its step whatever status that step reached: one that had
            # already failed is skipped by cancel_step above, and one that finished may still have
            # left its child running. For a step cancelled just now the recursion in cancel_step has
            # already taken the child final, so the status check below is what avoids cancelling it
            # twice rather than a second kill being sent.
            if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS and step_spec.target_id:
                child_workflow_id = int(step_spec.target_id)
                if child_workflow_id == workflow_spec.workflow_id:
                    # cancel_workflow would re-enter the lock this workflow is already being
                    # processed under and release it on the way out, leaving the caller to carry on
                    # believing it still holds it
                    tmp_log.error(f"step_id={step_spec.step_id} targets its own workflow; skipped")
                    continue
                child_workflow = self.tbif.get_workflow(child_workflow_id)
                if child_workflow and child_workflow.status not in WorkflowStatus.final_statuses:
                    self.cancel_workflow(child_workflow_id, force=True, reason=reason)
        if n_cancelled:
            # one kill per unfinished step, sent synchronously while the workflow lock is held, so
            # the cost of a wide workflow is worth being able to read off the log
            tmp_log.info(f"Cancelled {n_cancelled} unfinished steps")
        return unreachable_step_ids

    # --- Data operation ---------------------------------------

    def cancel_data(self, data_id: int, force: bool = False) -> bool:
        """
        Cancel the workflow data

        Args:
            data_id (int): ID of the workflow data to cancel
            force (bool): Whether to force into cancelled status; currently has no effect since data cancellation is not implemented in plugins, but reserved for future use

        Returns:
            bool: True if the data was successfully cancelled, otherwise False
        """
        log_prefix = f"cancel_data <data_id={data_id}>"
        tmp_log = LogWrapper(logger, log_prefix)
        # tmp_log.debug("Start")
        try:
            with self.workflow_data_lock(data_id) as data_spec:
                if data_spec is None:
                    tmp_log.warning("Failed to acquire lock; skipped")
                    return False
                log_prefix += f" workflow_id={data_spec.workflow_id}"
                tmp_log = LogWrapper(logger, log_prefix)
                if data_spec.status in WFDataStatus.terminated_statuses:
                    tmp_log.debug(f"Data already terminated with status {data_spec.status}; skipped")
                    return True
                data_spec.status = WFDataStatus.cancelled
                data_spec.end_time = naive_utcnow()
                self.tbif.update_workflow_data(data_spec)
                tmp_log.info(f"Cancelled data, updated status to {data_spec.status}")
                return True
        except Exception as e:
            tmp_log.error(f"Got error {str(e)}")
            return False

    # --- Status queries ---------------------------------------

    def get_workflow_status(self, workflow_id: int) -> dict[str, Any] | None:
        """
        Report the status of a workflow and the spread of its steps across statuses

        A consumer that submitted a description and now wants to know how it is getting on has no
        other way to ask: the step and task relation queries answer about the parts, not about the
        workflow itself. The step tally is what makes the answer worth having over the bare status,
        since it is progress while the workflow runs and, once it has failed, the difference
        between the step that broke and the steps the engine cancelled behind it.

        Args:
            workflow_id (int): ID of the workflow to report on

        Returns:
            dict | None: workflow_id, name, status, reason, submitted_as, user, parent_id,
                creation_time, start_time, end_time, n_steps and step_status_counts; None if there
                is no such workflow or the lookup failed
        """
        tmp_log = LogWrapper(logger, f"get_workflow_status <workflow_id={workflow_id}>")
        try:
            workflow_spec = self.tbif.get_workflow(workflow_id)
            if workflow_spec is None:
                tmp_log.warning("No workflow found")
                return None
            step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_id) or []
            step_status_counts: dict[str, int] = {}
            for step_spec in step_specs:
                step_status_counts[step_spec.status] = step_status_counts.get(step_spec.status, 0) + 1
            # The times go out as ISO strings rather than as datetimes, which the server encoder
            # would wrap as {"__datetime__": ...} for a decoder that lives in pandaclient. A caller
            # reading this with plain json gets something it can parse either way.
            return {
                "workflow_id": workflow_spec.workflow_id,
                "name": workflow_spec.name,
                "status": workflow_spec.status,
                # one field whichever way the workflow ended, since a workflow is failed or
                # cancelled but never both
                "reason": workflow_spec.get_parameter(WORKFLOW_FAIL_REASON_PARAM) or workflow_spec.get_parameter("cancel_reason"),
                # The workflow-level label records only whether the submitter held a production
                # role. A step carries its own prodSourceLabel, which is the one JEDI filters on.
                "submitted_as": workflow_spec.prodsourcelabel,
                "user": workflow_spec.username,
                "parent_id": workflow_spec.parent_id,
                "creation_time": workflow_spec.creation_time.isoformat() if workflow_spec.creation_time else None,
                "start_time": workflow_spec.start_time.isoformat() if workflow_spec.start_time else None,
                "end_time": workflow_spec.end_time.isoformat() if workflow_spec.end_time else None,
                "n_steps": len(step_specs),
                "step_status_counts": step_status_counts,
            }
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
            return None

    def get_workflow_details(self, workflow_id: int) -> dict[str, Any] | None:
        """
        Report everything a client needs to show a workflow, in one answer

        The pieces exist separately — the workflow's own status, how its steps relate, what data
        passes between them, how far each task has got — and a client assembling them itself would
        make four round trips, one of them per task. This composes the existing queries rather than
        repeating them, and asks for the file progress of every task of the workflow at once.

        Args:
            workflow_id (int): ID of the workflow to report on

        Returns:
            dict | None: everything get_workflow_status reports, plus steps as get_step_relations
                reports them each carrying its progress, plus the workflow's data; None if there is
                no such workflow or the lookup failed
        """
        tmp_log = LogWrapper(logger, f"get_workflow_details <workflow_id={workflow_id}>")
        try:
            details = self.get_workflow_status(workflow_id)
            if details is None:
                tmp_log.warning("No workflow found")
                return None
            relations = self.get_step_relations(workflow_id)
            steps = relations["steps"] if relations else []
            # One query for the whole chain. A step whose target is not a JEDI task, or which has
            # not been submitted yet, contributes no ID and is reported with no progress.
            task_ids = [int(step["target_id"]) for step in steps if step["flavor"] in JEDI_TASK_STEP_FLAVORS and str(step["target_id"] or "").isdigit()]
            progress_map = self.tbif.get_tasks_file_progress(task_ids) if task_ids else {}
            for step in steps:
                step["progress"] = progress_map.get(int(step["target_id"])) if step["target_id"] and str(step["target_id"]).isdigit() else None
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_id) or []
            details["steps"] = steps
            details["data"] = [
                {
                    "name": data_spec.name,
                    "status": data_spec.status,
                    "type": data_spec.type,
                    "source_step_id": data_spec.source_step_id,
                    # a target_id still holding the literal ${TASKID} means the producing task was
                    # never queued, which is left as it is for the caller to show as such
                    "target_id": data_spec.target_id,
                }
                for data_spec in sorted(data_specs, key=data_sort_key)
            ]
            tmp_log.debug(f"Reported {len(steps)} steps and {len(details['data'])} data")
            return details
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
            return None

    # --- Relation queries -------------------------------------

    def get_step_relations(self, workflow_id: int) -> dict[str, Any] | None:
        """
        Report which steps of a workflow feed which, derived from the data passed between them

        The engine never needs this: a step starts because its inputs are good, not because a
        parent step finished. It exists for consumers that model a chain as steps or tasks related
        to each other, DEFT above all, whose bookkeeping is built on a parent task per task.

        The relation is therefore derived on every call and never stored. A stored copy would be a
        second version of the truth that nothing in the engine reads, so nothing in the engine
        would keep it correct. What it is derived from is already recorded: each datum knows the
        step that produces it, and each step's definition names the data it consumes.

        A step's parents are the steps producing the data it takes in. An input produced outside
        the workflow contributes no parent, which is why an entry step reports none rather than
        reporting itself. Answering for a running workflow is the same derivation: a step that has
        not started yet has no target_id, while its place in the graph is already known.

        The answer covers one workflow. A step that runs a nested workflow is reported as itself,
        with its child workflow id in target_id and a flavor saying so, so a caller that wants the
        steps inside can ask for that workflow in turn.

        Args:
            workflow_id (int): ID of the workflow to report on

        Returns:
            dict | None: {"workflow_id": int, "steps": [...]}, one entry per step in member_id
                order, each with step_id, member_id, name, type, flavor, prod_source_label, status,
                reason, target_id and parent_step_ids; None if the workflow has no steps or the
                lookup failed
        """
        tmp_log = LogWrapper(logger, f"get_step_relations <workflow_id={workflow_id}>")
        try:
            step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_id)
            if not step_specs:
                tmp_log.warning("No step found for the workflow")
                return None
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_id) or []
            # source_step_id is set when a step binds its output, so this maps each datum produced
            # inside the workflow to its producer. Data names are unique within a workflow, which
            # is what lets a step's input_data_dict name them.
            producer_of_data = {data_spec.name: data_spec.source_step_id for data_spec in data_specs}
            # Binding happens only once the producing step's own inputs are good, so a datum beyond
            # the point a workflow has reached has no source_step_id yet, and the step consuming it
            # would report no parent at all. That is not only the case for a workflow stopped early:
            # in any running chain every step past the frontier would lose its edges. The step
            # definitions name what each step produces from the moment the steps are created, which
            # is the same relation known sooner, so they fill in what binding has not yet recorded.
            # A bound datum keeps the producer it was actually bound to.
            for step_spec in step_specs:
                for output_data_name in step_spec.definition_json_map.get("output_data_list", []):
                    if producer_of_data.get(output_data_name) is None:
                        producer_of_data[output_data_name] = step_spec.step_id
            known_step_ids = {step_spec.step_id for step_spec in step_specs}
            steps = []
            for step_spec in step_specs:
                parent_step_ids = set()
                for input_data_name in step_spec.definition_json_map.get("input_data_dict", {}):
                    if input_data_name not in producer_of_data:
                        # an input the workflow does not carry as data at all
                        tmp_log.debug(f"step_id={step_spec.step_id} takes unknown data {input_data_name}; no parent from it")
                        continue
                    source_step_id = producer_of_data[input_data_name]
                    if source_step_id is None:
                        # produced outside this workflow, so no parent inside it
                        continue
                    if source_step_id == step_spec.step_id:
                        # a step consuming what it produces would be a cycle; report the relation
                        # rather than the loop, since a consumer walking parents would not return
                        tmp_log.warning(f"step_id={step_spec.step_id} is recorded as producing its own input {input_data_name}; not reported as its own parent")
                        continue
                    if source_step_id not in known_step_ids:
                        tmp_log.warning(f"data {input_data_name} names producing step_id={source_step_id}, which is not in this workflow; skipped")
                        continue
                    parent_step_ids.add(source_step_id)
                steps.append(
                    {
                        "step_id": step_spec.step_id,
                        # the ordinal within this workflow, which step_id is not: step_id comes from
                        # a global sequence, so neither can be derived from the other
                        "member_id": step_spec.member_id,
                        "name": step_spec.name,
                        "type": step_spec.type,
                        "flavor": step_spec.flavor,
                        "prod_source_label": step_source_label(step_spec),
                        "status": step_spec.status,
                        # set only for a step that failed or was cancelled; null otherwise
                        "reason": step_spec.get_parameter(STEP_REASON_PARAM),
                        "target_id": step_spec.target_id,
                        "parent_step_ids": sorted(parent_step_ids),
                    }
                )
            steps.sort(key=lambda step: step["member_id"] or 0)
            tmp_log.debug(f"Reported {len(steps)} steps")
            return {"workflow_id": workflow_id, "steps": steps}
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
            return None

    def get_task_relations_of_task(self, task_id: int) -> dict[str, Any] | None:
        """
        Report the task relations of the workflow a given JEDI task belongs to

        The entry point for a consumer that knows a task ID and not a workflow ID, which is how
        DEFT comes in. The answer is the whole workflow rather than that task's parents alone,
        since a consumer asking about one task almost always wants the chain around it, and the
        derivation costs the same either way.

        Args:
            task_id (int): JEDI task ID to find the workflow of

        Returns:
            dict | None: As get_task_relations, with the task's own key added under "asked_for";
                None when no workflow step runs that task, or the lookup failed
        """
        tmp_log = LogWrapper(logger, f"get_task_relations_of_task <task_id={task_id}>")
        try:
            step_specs = self.tbif.get_steps_by_target_id(str(task_id), list(JEDI_TASK_STEP_FLAVORS))
            if not step_specs:
                tmp_log.debug("No workflow step runs this task")
                return None
            if len(step_specs) > 1:
                # target_id is not unique: the same task can be named by a step in more than one
                # workflow, e.g. after a retry. Report the most recent and say which were passed over.
                tmp_log.warning(f"task is run by steps {[s.step_id for s in step_specs]}; reporting the workflow of the last")
            step_spec = step_specs[-1]
            relations = self.get_task_relations(step_spec.workflow_id)
            if relations is None:
                return None
            relations["asked_for"] = f"{step_spec.workflow_id}:{step_spec.step_id}"
            return relations
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
            return None

    def get_task_relations(self, workflow_id: int, _depth: int = 0) -> dict[str, Any] | None:
        """
        Report which JEDI task of a workflow feeds which, for consumers that model chains as tasks

        This is get_step_relations projected onto the steps that run a JEDI task. The projection is
        a closure, not a filter: a step that runs something other than a task is collapsed, so a
        chain of task -> other -> task is reported as one relation between the two tasks rather
        than as a gap. A step that runs a nested workflow is replaced by the tasks inside it, which
        is why this recurses. Both rules exist so that the answer stays complete as the engine
        gains step targets that are not JEDI tasks.

        A step that has not been submitted yet has no task, and is reported as a placeholder with
        task_id None. Dropping it instead would make a task whose producer has not started look
        like a task with no producer at all, which is the one thing a consumer cannot recover.

        Every node carries a key, unique across the workflows walked here, and names its parents by
        key rather than by task ID, since a placeholder has no ID to be named by. Resolving a key
        to a task is a lookup in the returned list.

        Args:
            workflow_id (int): ID of the workflow to report on
            _depth (int): Recursion depth into nested workflows; callers leave this alone

        Returns:
            dict | None: {"workflow_id": int, "tasks": [...]}, each entry with key, task_id,
                workflow_id, step_id, name, flavor, status and parents; None if there is nothing
                to report or the lookup failed
        """
        tmp_log = LogWrapper(logger, f"get_task_relations <workflow_id={workflow_id}>")
        if _depth > MAX_TASK_RELATION_DEPTH:
            tmp_log.error(f"Nested workflows deeper than {MAX_TASK_RELATION_DEPTH}; not descending further")
            return None
        relations = self.get_step_relations(workflow_id)
        if relations is None:
            return None
        try:
            step_specs = {step["step_id"]: step for step in relations["steps"]}
            ordered_step_ids = self._order_steps_by_dependency(step_specs, tmp_log)
            tasks: list[dict[str, Any]] = []
            # What a consumer of each step should treat as its parents: the step's own task when it
            # runs one, the tasks a nested workflow ends on, or -- for a step that is neither --
            # whatever its own parents contribute, which is what collapses it.
            exits_of_step: dict[int, list[str]] = {}
            for step_id in ordered_step_ids:
                step = step_specs[step_id]
                parent_keys = sorted({key for parent_id in step["parent_step_ids"] for key in exits_of_step.get(parent_id, [])})
                if step["flavor"] in JEDI_TASK_STEP_FLAVORS:
                    key = f"{workflow_id}:{step_id}"
                    tasks.append(
                        {
                            "key": key,
                            "task_id": int(step["target_id"]) if step["target_id"] else None,
                            "workflow_id": workflow_id,
                            "step_id": step_id,
                            "name": step["name"],
                            "flavor": step["flavor"],
                            "status": step["status"],
                            "parents": parent_keys,
                        }
                    )
                    exits_of_step[step_id] = [key]
                elif step["flavor"] in NATIVE_SUB_WORKFLOW_STEP_FLAVORS and step["target_id"]:
                    exits_of_step[step_id] = self._splice_child_workflow(step, parent_keys, tasks, _depth, tmp_log)
                else:
                    # Not a task and not a nested workflow we can descend into: the relation passes
                    # through it, so its consumers inherit its own parents.
                    exits_of_step[step_id] = parent_keys
            tmp_log.debug(f"Reported {len(tasks)} tasks")
            return {"workflow_id": workflow_id, "tasks": tasks}
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
            return None

    def _splice_child_workflow(self, step: dict[str, Any], parent_keys: list[str], tasks: list[dict[str, Any]], depth: int, tmp_log: LogWrapper) -> list[str]:
        """
        Replace a nested-workflow step with the tasks inside it, and report what it ends on

        The child's own entry tasks take this step's parents, so the chain crosses the boundary,
        and the child's tail tasks become what this step's consumers see as their parents.

        Args:
            step (dict): The step entry whose target_id names the child workflow
            parent_keys (list): Keys this step's own parents contribute
            tasks (list): The task list being built, appended to in place
            depth (int): Current recursion depth
            tmp_log (LogWrapper): Logger

        Returns:
            list: Keys of the tasks the child workflow ends on; this step's own parents when the
                child has nothing to report, so the relation still passes through
        """
        child_relations = self.get_task_relations(int(step["target_id"]), _depth=depth + 1)
        if child_relations is None or not child_relations["tasks"]:
            tmp_log.warning(f"step_id={step['step_id']} runs workflow {step['target_id']}, which reports no task; relation passed through it")
            return parent_keys
        child_tasks = child_relations["tasks"]
        has_parent_inside = {key for child_task in child_tasks for key in child_task["parents"]}
        for child_task in child_tasks:
            if not child_task["parents"]:
                # an entry task of the child: its producers are outside, in this workflow
                child_task["parents"] = list(parent_keys)
            tasks.append(child_task)
        # what the child ends on: the tasks nothing inside it consumes
        return sorted(child_task["key"] for child_task in child_tasks if child_task["key"] not in has_parent_inside)

    @staticmethod
    def _order_steps_by_dependency(step_specs: dict[int, dict[str, Any]], tmp_log: LogWrapper) -> list[int]:
        """
        Order steps so that every step comes after the steps it takes input from

        The projection resolves each step against what its parents already contributed, so it has
        to see them first. Step IDs are close to this order but are not guaranteed to be in it,
        and a description that somehow produced a cycle would otherwise be reported as a graph
        with silently missing edges.

        Args:
            step_specs (dict): Map of step_id to the step entry from get_step_relations
            tmp_log (LogWrapper): Logger

        Returns:
            list: Step IDs, parents before children; any step left over by a cycle is appended in
                step_id order so it is still reported
        """
        remaining = {step_id: set(step["parent_step_ids"]) for step_id, step in step_specs.items()}
        ordered = []
        while remaining:
            ready = sorted(step_id for step_id, parents in remaining.items() if not parents & remaining.keys())
            if not ready:
                # a cycle: report what is left rather than dropping it, and say so
                tmp_log.error(f"steps {sorted(remaining)} form a dependency cycle; reported in step_id order with edges into the cycle missing")
                ordered.extend(sorted(remaining))
                break
            ordered.extend(ready)
            for step_id in ready:
                del remaining[step_id]
        return ordered

    # ---- Sub-workflow ----------------------------------------

    def submit_sub_workflow(self, step_spec: WFStepSpec) -> WFStepTargetSubmitResult:
        """
        Create and register a child WorkflowSpec for a sub-workflow step.

        Resolves the actual dataset names from the parent workflow's data specs and injects
        them as root_inputs into the child workflow definition before registering it.

        Args:
            step_spec (WFStepSpec): The sub-workflow step specification

        Returns:
            WFStepTargetSubmitResult: Result with target_id = child workflow_id on success
        """
        result = WFStepTargetSubmitResult()
        tmp_log = LogWrapper(logger, f"submit_sub_workflow <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id}")
        step_definition = step_spec.definition_json_map
        child_definition = step_definition.get("child_workflow_definition")
        if not child_definition:
            result.message = "Step definition missing child_workflow_definition"
            tmp_log.error(result.message)
            return result
        # Fetch parent workflow data to resolve actual dataset names (target_ids)
        parent_workflow = self.tbif.get_workflow(step_spec.workflow_id)
        if parent_workflow is None:
            result.message = f"Failed to get parent workflow {step_spec.workflow_id}"
            tmp_log.error(result.message)
            return result
        data_specs = self.tbif.get_data_of_workflow(workflow_id=step_spec.workflow_id)
        data_spec_map = {ds.name: ds for ds in data_specs} if data_specs else {}
        # Build root_inputs for the child workflow
        if step_spec.flavor == "scatter_child":
            # Scatter children carry pre-resolved inputs; skip parent data spec resolution
            child_root_inputs = step_definition.get("child_root_inputs", {})
        else:
            # Ordinary (non-scatter) sub-workflow: start from the child's own declared
            # root_inputs (its default datasets, e.g. signal/background), then override
            # any entry that the parent step explicitly wires to parent workflow data via
            # a source reference. Seeding from the child's own inputs is essential -- per
            # the design principle, an ordinary sub-workflow uses its own inputs -- otherwise
            # its root_inputs would be wiped to {} and its steps would fail input checks with
            # "Input data <name> not found in workflow data".
            child_root_inputs = dict(child_definition.get("root_inputs", {}) or {})
            for input_name, input_data in step_definition.get("inputs", {}).items():
                source = input_data.get("source") if isinstance(input_data, dict) else None
                if source is None:
                    continue
                sources = source if isinstance(source, list) else [source]
                for src in sources:
                    if src in data_spec_map and data_spec_map[src].target_id:
                        child_root_inputs[input_name] = data_spec_map[src].target_id
                        break
        child_definition = copy.deepcopy(child_definition)
        child_definition["root_inputs"] = child_root_inputs
        if step_spec.flavor == "scatter_child":
            # All output dataset names in the template share the out_ds_name prefix
            # (e.g. "user.flin.wf_003"). A single string replacement updates taskName,
            # cliParams, jobParameters, log datasets, and inter-node input references in
            # one pass — no per-field traversal needed.
            out_ds_name = child_definition.get("out_ds_name")
            if out_ds_name:
                # Embed the scatter step's member_id and the 1-based scatter index, e.g.
                # "..._001s1_...". member_id is the scatter_child step's member_id (the index).
                parent_member_id = child_definition.get("scatter_parent_member_id")
                if parent_member_id is not None:
                    new_prefix = f"{out_ds_name}_{parent_member_id:03d}s{step_spec.member_id}"
                else:
                    # Fallback for legacy templates without scatter_parent_member_id.
                    new_prefix = f"{out_ds_name}_s{step_spec.member_id}"
                definition_str = json.dumps(child_definition, default=json_serialize_default)
                definition_str = definition_str.replace(out_ds_name, new_prefix)
                child_definition = json.loads(definition_str)
            # Override the template's generic workflow_name after the JSON round-trip.
            child_definition["workflow_name"] = step_spec.name
        # Fall back to the parent workflow's username for scatter_child steps, whose step
        # definition did not carry user_name before it was explicitly added.
        child_definition["user_name"] = step_definition.get("user_name") or parent_workflow.username
        # Propagate user_dn into child definition so grandchild panda-task steps inherit it.
        child_definition["user_dn"] = step_definition.get("user_dn")
        # Build and register the child WorkflowSpec
        child_spec = WorkflowSpec()
        child_spec.parent_id = step_spec.workflow_id
        child_spec.name = child_definition.get("workflow_name") or step_spec.name
        child_spec.prodsourcelabel = parent_workflow.prodsourcelabel
        child_spec.username = parent_workflow.username
        child_spec.status = WorkflowStatus.checked  # definition is already resolved; skip parsing
        child_spec.definition_json = json.dumps(child_definition, default=json_serialize_default)
        child_spec.creation_time = naive_utcnow()
        child_workflow_id = self.tbif.insert_workflow(child_spec)
        if child_workflow_id is None:
            result.message = "Failed to insert child workflow into DB"
            tmp_log.error(result.message)
            return result
        result.success = True
        result.target_id = str(child_workflow_id)
        tmp_log.info(f"Submitted child workflow {child_workflow_id}")
        return result

    def instantiate_scatter_workflow(self, workflow_spec: WorkflowSpec, scatter_definition: dict[str, Any]) -> WorkflowProcessResult:
        """
        Expand a scatter definition into N parallel sub-workflow steps, one per scatter item.

        Each step carries a pre-resolved child_root_inputs slice and will be submitted as an
        independent child workflow by submit_sub_workflow when it reaches the ready state.

        Args:
            workflow_spec (WorkflowSpec): The parent workflow specification to update with scatter steps
            scatter_definition (dict): The scatter definition containing template, scatter_inputs, and scatter_mode

        Returns:
            WorkflowProcessResult: The result of processing the scatter workflow instantiation
        """
        process_result = WorkflowProcessResult()
        tmp_log = LogWrapper(logger, f"instantiate_scatter_workflow <workflow_id={workflow_spec.workflow_id}>")
        # Validate scatter definition
        template = scatter_definition.get("template")
        scatter_inputs = scatter_definition.get("scatter_inputs", {})
        scatter_mode = scatter_definition.get("scatter_mode", "zip")
        if not template:
            process_result.message = "scatter_definition missing 'template'"
            tmp_log.error(process_result.message)
            workflow_spec.status = WorkflowStatus.cancelled
            workflow_spec.set_parameter("cancel_reason", process_result.message)
            self.tbif.update_workflow(workflow_spec)
            return process_result
        if not scatter_inputs:
            workflow_spec.status = WorkflowStatus.done
            workflow_spec.end_time = naive_utcnow()
            self.tbif.update_workflow(workflow_spec)
            process_result.success = True
            process_result.new_status = WorkflowStatus.done
            process_result.message = "No scatter inputs; workflow immediately done"
            tmp_log.info(process_result.message)
            return process_result
        if scatter_mode != "zip":
            process_result.message = f"Unsupported scatter_mode '{scatter_mode}'; only 'zip' is supported"
            tmp_log.error(process_result.message)
            workflow_spec.status = WorkflowStatus.cancelled
            workflow_spec.set_parameter("cancel_reason", process_result.message)
            self.tbif.update_workflow(workflow_spec)
            return process_result
        # Determine number of iterations based on scatter_inputs; in 'zip' mode, all input lists must have the same length
        input_lengths = {name: len(values) for name, values in scatter_inputs.items()}
        if len(set(input_lengths.values())) > 1:
            tmp_log.warning(f"scatter_inputs have mismatched lengths {input_lengths} in 'zip' mode; truncating to the shortest list")
        n_iterations = min(input_lengths.values())
        if n_iterations == 0:
            workflow_spec.status = WorkflowStatus.done
            workflow_spec.end_time = naive_utcnow()
            self.tbif.update_workflow(workflow_spec)
            process_result.success = True
            process_result.new_status = WorkflowStatus.done
            process_result.message = "All scatter input lists are empty; workflow immediately done"
            tmp_log.info(process_result.message)
            return process_result
        # Create a child step for each iteration with the corresponding slice of inputs, and register them in the DB
        workflow_definition = json.loads(workflow_spec.definition_json) if workflow_spec.definition_json else {}
        now_time = naive_utcnow()
        step_specs = []
        for i in range(n_iterations):
            # i is the 0-based slice index into the input lists; scatter_index is 1-based for naming.
            scatter_index = i + 1
            child_root_inputs = {name: values[i] for name, values in scatter_inputs.items()}
            step_spec = WFStepSpec()
            # Name "{parent}_{i}" rather than "{parent}_scatter_{i}" so that submit_sub_workflow
            # can use this name directly as the grandchild workflow_name without doubling "_scatter".
            step_spec.name = f"{workflow_spec.name}_{scatter_index}"
            step_spec.workflow_id = workflow_spec.workflow_id
            step_spec.member_id = scatter_index
            step_spec.type = WFStepType.sub_workflow
            step_spec.flavor = "scatter_child"
            step_spec.status = WFStepStatus.registered
            step_spec.creation_time = now_time
            step_spec.definition_json = json.dumps(
                {
                    "child_workflow_definition": template,
                    "child_root_inputs": child_root_inputs,
                    "input_data_dict": {},
                    # Propagate user identity so submit_sub_workflow can inject it into grandchild definitions.
                    "user_name": workflow_spec.username,
                    "user_dn": workflow_definition.get("user_dn"),
                },
                default=json_serialize_default,
            )
            step_specs.append(step_spec)
        # Update workflow status to starting and upsert the step specs
        workflow_spec.status = WorkflowStatus.starting
        upsert_ret = self.tbif.upsert_workflow_entities(
            workflow_spec.workflow_id,
            actions_dict={"workflow": "update", "steps": "insert", "data": "insert"},
            workflow_spec=workflow_spec,
            step_specs=step_specs,
            data_specs=[],
        )
        if not upsert_ret:
            process_result.message = "Failed to upsert scatter workflow entities"
            tmp_log.error(process_result.message)
            return process_result
        process_result.success = True
        process_result.new_status = WorkflowStatus.starting
        tmp_log.info(f"Scatter instantiated {n_iterations} child workflows")
        return process_result

    @staticmethod
    def _expand_output_data_to_ddm_names(data_spec: WFDataSpec) -> list[str]:
        """
        Expand an output data spec's base target_id into the actual DDM dataset names.

        The real DDM collection for an output is "{target_id}_{output_type}" (see
        PandaTaskDataHandler.check_target). Expand per declared output_type, falling back to
        the bare target_id when none are declared. Returns [] when target_id is unset.

        Args:
            data_spec (WFDataSpec): The output data spec to expand.

        Returns:
            list[str]: The actual DDM dataset names for this output.
        """
        if not data_spec.target_id:
            return []
        output_types = data_spec.get_parameter("output_types") or []
        if output_types:
            return [f"{data_spec.target_id}_{ot}" for ot in output_types]
        return [data_spec.target_id]

    def resolve_sub_workflow_outputs(self, step_spec: WFStepSpec, child_workflow_id: int) -> dict[str, list[str]]:
        """
        Collect output target_ids from a completed sub-workflow (scatter or regular) for aggregation.

        For scatter workflows, iterates over all scatter_child steps and collects each grandchild
        workflow's root output target_ids into a flat list (in scatter-index order).
        For regular sub-workflows, maps the child's root output target_ids to parent outputs by position.

        Args:
            step_spec (WFStepSpec): The parent step whose output_data_list drives the mapping.
            child_workflow_id (int): Workflow ID of the completed child workflow.

        Returns:
            dict: Maps parent output data name -> list[str] of raw target_id strings.
                  Returns {} on failure (non-fatal; logged as warning/error).
        """
        tmp_log = LogWrapper(logger, f"resolve_sub_workflow_outputs <step_id={step_spec.step_id}> child_workflow_id={child_workflow_id}")
        parent_output_data_list = step_spec.definition_json_map.get("output_data_list", [])
        if not parent_output_data_list:
            tmp_log.debug("No output_data_list in step definition; skipped")
            return {}
        try:
            child_steps = self.tbif.get_steps_of_workflow(workflow_id=child_workflow_id)
            scatter_child_steps = [s for s in child_steps if s.flavor == "scatter_child" and s.target_id]
            if scatter_child_steps:
                # Scatter branch: collect root outputs from all N grandchild workflows in index order
                scatter_child_steps.sort(key=lambda s: s.member_id if s.member_id is not None else 0)
                all_target_ids = []
                for scatter_step in scatter_child_steps:
                    grandchild_data = (
                        self.tbif.get_data_of_workflow(
                            workflow_id=int(scatter_step.target_id),
                            type_filter_list=[WFDataType.output],
                        )
                        or []
                    )
                    for ds in grandchild_data:
                        all_target_ids.extend(self._expand_output_data_to_ddm_names(ds))
                if not all_target_ids:
                    tmp_log.warning("Scatter branch: no output target_ids collected from grandchild workflows")
                    return {}
                result = {name: all_target_ids for name in parent_output_data_list}
                tmp_log.debug(f"Scatter branch: {len(all_target_ids)} target_ids for {len(parent_output_data_list)} parent outputs")
                return result
            else:
                # Regular branch: map child workflow's root outputs to parent outputs by position
                child_data = (
                    self.tbif.get_data_of_workflow(
                        workflow_id=child_workflow_id,
                        type_filter_list=[WFDataType.output],
                    )
                    or []
                )
                child_data = [ds for ds in child_data if ds.target_id]
                if not child_data:
                    tmp_log.warning("Regular branch: no output target_ids found in child workflow")
                    return {}
                result = {}
                for i, name in enumerate(parent_output_data_list):
                    if i < len(child_data):
                        # Each child output may expand to several DDM datasets (one per output type)
                        result[name] = self._expand_output_data_to_ddm_names(child_data[i])
                    else:
                        tmp_log.warning(f"No child output for parent output {name} (index {i}); skipped")
                tmp_log.debug(f"Regular branch: resolved {len(result)} output mappings")
                return result
        except Exception:
            tmp_log.error(f"Got error; {traceback.format_exc()}")
            return {}

    def apply_sub_workflow_outputs(
        self,
        tmp_log: LogWrapper,
        step_spec: WFStepSpec,
        output_ids: dict[str, list[str]],
        data_spec_map: Dict[str, WFDataSpec],
        now_time: datetime,
    ) -> None:
        """
        Write aggregated sub-workflow output target_ids into the parent workflow's data specs.

        For each entry in output_ids, calls the appropriate data handler plugin's combine_targets
        to produce a single DDM entity from the list of raw target_ids, then persists the result
        on the parent data spec and advances its status to done_generated.

        Args:
            tmp_log (LogWrapper): Logger from the calling method.
            step_spec (WFStepSpec): The parent step (provides workflow_id, step_id for naming).
            output_ids (dict): Maps parent output data name -> list[str] of raw target_ids.
            data_spec_map (dict): Name-keyed map of data specs for the parent workflow.
            now_time: Timestamp to set on data_spec.end_time.
        """
        for output_data_name, target_id_list in output_ids.items():
            if not target_id_list:
                tmp_log.warning(f"Empty target_id list for output {output_data_name}; skipped")
                continue
            data_spec = data_spec_map.get(output_data_name)
            if data_spec is None:
                tmp_log.warning(f"Output data spec {output_data_name} not found in workflow data; skipped")
                continue
            if data_spec.status in WFDataStatus.done_statuses:
                tmp_log.debug(f"Output data spec {output_data_name} already done (status={data_spec.status}); skipped")
                continue
            data_handler: BaseDataHandler | None = self.get_plugin("data_handler", data_spec.flavor)
            if data_handler is None:
                tmp_log.warning(f"No data handler plugin for flavor {data_spec.flavor}; skipped")
                continue
            # Use the pre-baked target_id as the container name: it was set at workflow init
            # from resolve_nodes output value and is the same name already in task_params.inDS
            # for downstream steps.  Generating a different name here would leave the merge
            # step's inDS pointing at a container that never gets created in Rucio.
            combined_name = data_spec.target_id
            if not combined_name:
                tmp_log.error(f"Output data spec {output_data_name} has no pre-baked target_id; cannot create combined container")
                continue
            combined = data_handler.combine_targets(target_id_list, combined_name=combined_name)
            if not combined:
                tmp_log.error(f"combine_targets failed for output {output_data_name}; skipped")
                continue
            data_spec.target_id = combined
            data_spec.status = WFDataStatus.done_generated
            data_spec.end_time = now_time
            self.tbif.update_workflow_data(data_spec)
            tmp_log.info(f"Aggregated output {output_data_name} -> target_id={combined}")

    def check_sub_workflow(self, step_spec: WFStepSpec) -> WFStepTargetCheckResult:
        """
        Check the status of a child workflow and map it to a WFStepStatus.

        Args:
            step_spec (WFStepSpec): The sub-workflow step specification (target_id = child workflow_id)

        Returns:
            WFStepTargetCheckResult: Result with step_status mapped from child workflow status
        """
        result = WFStepTargetCheckResult()
        tmp_log = LogWrapper(logger, f"check_sub_workflow <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} target_id={step_spec.target_id}")
        if not step_spec.target_id:
            result.message = "sub_workflow step has no target_id (child workflow not yet submitted)"
            tmp_log.warning(result.message)
            return result
        child_workflow_id = int(step_spec.target_id)
        child_workflow = self.tbif.get_workflow(child_workflow_id)
        if child_workflow is None:
            # a real failure, not a wait: False so the caller reports it instead of retrying forever
            result.success = False
            result.message = f"Child workflow {child_workflow_id} not found"
            tmp_log.error(result.message)
            return result
        native_status = child_workflow.status
        # Map child workflow status to WFStepStatus
        if native_status == WorkflowStatus.done:
            step_status = WFStepStatus.done
        elif native_status == WorkflowStatus.running:
            step_status = WFStepStatus.running
        elif native_status in WorkflowStatus.final_statuses:
            # failed or cancelled
            step_status = WFStepStatus.failed
        else:
            # registered, parsed, checking, checked, starting → still starting from parent's perspective
            step_status = WFStepStatus.starting
        result.success = True
        result.step_status = step_status
        result.native_status = native_status
        if native_status == WorkflowStatus.done:
            result.output_ids = self.resolve_sub_workflow_outputs(step_spec, child_workflow_id)
        tmp_log.debug(f"Child workflow {child_workflow_id} has status {native_status}; mapped to step status {step_status}")
        return result

    # ---- Data status transitions -----------------------------

    def process_data_registered(self, data_spec: WFDataSpec) -> WFDataProcessResult:
        """
        Process data in registered status
        To prepare for checking the data

        Args:
            data_spec (WFDataSpec): The workflow data specification to process

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_registered <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status != WFDataStatus.registered:
            process_result.message = f"Data status changed unexpectedly from {WFDataStatus.registered} to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # For now, just update status to checking
            data_spec.status = WFDataStatus.checking
            self.tbif.update_workflow_data(data_spec)
            process_result.success = True
            process_result.new_status = data_spec.status
            tmp_log.info(f"Done, status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data_checking(self, data_spec: WFDataSpec) -> WFDataProcessResult:
        """
        Process data in checking status
        To check the conditions about whether the data is available

        Args:
            data_spec (WFDataSpec): The workflow data specification to process

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_checking <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status != WFDataStatus.checking:
            process_result.message = f"Data status changed unexpectedly from {WFDataStatus.checking} to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Check data availability
            # Get the data handler plugin
            data_handler: BaseDataHandler | None = self.get_plugin("data_handler", data_spec.flavor)
            if data_handler is None:
                process_result.message = f"Data handler plugin not found for flavor {data_spec.flavor}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Check the data status
            check_result = data_handler.check_target(data_spec)
            if check_result.success and check_result.check_status is None:
                # No status change
                process_result.message = f"Skipped; {check_result.message}"
                tmp_log.debug(f"{process_result.message}")
                process_result.success = True
                return process_result
            elif not check_result.success or check_result.check_status is None:
                process_result.message = f"Failed to check data; {check_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update data status
            now_time = naive_utcnow()
            match check_result.check_status:
                case WFDataTargetCheckStatus.nonexist:
                    data_spec.status = WFDataStatus.checked_nonexist
                case WFDataTargetCheckStatus.insuffi:
                    data_spec.status = WFDataStatus.checked_insuffi
                case WFDataTargetCheckStatus.suffice:
                    if data_spec.type == WFDataType.input:
                        # A root input is not produced by this workflow, so the only thing the
                        # engine can ask about it is its DDM state, and that state cannot be
                        # trusted to close: a production dataset is routinely left open after the
                        # task that wrote it has finished. Sufficient is therefore taken as
                        # complete here, which makes the datum terminal (done_skipped) on this
                        # first check rather than parking it in waiting_suffice to await a close
                        # that may never come. See process_data_waiting for what that used to cost,
                        # and for the same rule applied to data already parked there.
                        data_spec.status = WFDataStatus.checked_complete
                        tmp_log.info(f"Root input {data_spec.name} is sufficient but its collection is still open; treated as complete")
                    else:
                        data_spec.status = WFDataStatus.checked_suffice
                case WFDataTargetCheckStatus.complete:
                    data_spec.status = WFDataStatus.checked_complete
                case _:
                    process_result.message = f"Unexpected check_status {check_result.check_status}; skipped"
                    tmp_log.warning(f"{process_result.message}")
                    return process_result
            data_spec.check_time = now_time
            self.tbif.update_workflow_data(data_spec)
            process_result.new_status = data_spec.status
            process_result.success = True
            tmp_log.info(f"Done, status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data_checked(self, data_spec: WFDataSpec) -> WFDataProcessResult:
        """
        Process data in checked status
        To advance to next status based on check result

        Args:
            data_spec (WFDataSpec): The workflow data specification to process

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_checked <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status not in WFDataStatus.checked_statuses:
            process_result.message = f"Data status changed unexpectedly from checked_* to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            original_status = data_spec.status
            # Update data status based on check result
            now_time = naive_utcnow()
            match data_spec.status:
                case WFDataStatus.checked_nonexist:
                    # Data does not exist, advance to binding
                    data_spec.status = WFDataStatus.binding
                    data_spec.start_time = now_time
                    self.tbif.update_workflow_data(data_spec)
                case WFDataStatus.checked_insuffi:
                    # Data insufficient, advance to waiting_insuffi
                    data_spec.status = WFDataStatus.waiting_insuffi
                    self.tbif.update_workflow_data(data_spec)
                case WFDataStatus.checked_suffice:
                    # Data partially exist, advance to waiting_suffice
                    data_spec.status = WFDataStatus.waiting_suffice
                    self.tbif.update_workflow_data(data_spec)
                case WFDataStatus.checked_complete:
                    # Data already fully exist, advance to done_skipped
                    data_spec.status = WFDataStatus.done_skipped
                    data_spec.end_time = now_time
                    self.tbif.update_workflow_data(data_spec)
            process_result.success = True
            process_result.new_status = data_spec.status
            tmp_log.info(f"Done, from {original_status} to status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data_binding(self, data_spec: WFDataSpec, step_spec: WFStepSpec) -> WFDataProcessResult:
        """
        Process data in binding status
        To bind the data to the step that will generate it

        Args:
            data_spec (WFDataSpec): The workflow data specification to process
            step_spec (WFStepSpec): The workflow step specification to bind the data to

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_binding <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status != WFDataStatus.binding:
            process_result.message = f"Data status changed unexpectedly from {WFDataStatus.binding} to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            original_status = data_spec.status
            data_spec.source_step_id = step_spec.step_id
            data_spec.status = WFDataStatus.generating_bound
            self.tbif.update_workflow_data(data_spec)
            process_result.success = True
            process_result.new_status = data_spec.status
            tmp_log.info(f"Done, bound to step_id={step_spec.step_id}, from {original_status} to status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data_generating(self, data_spec: WFDataSpec) -> WFDataProcessResult:
        """
        Process data in generating status
        To check the status of the data being generated

        Args:
            data_spec (WFDataSpec): The workflow data specification to process

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_generating <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status not in WFDataStatus.generating_statuses:
            process_result.message = f"Data status changed unexpectedly from generating_* to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            original_status = data_spec.status
            # Get the data handler plugin
            data_handler: BaseDataHandler | None = self.get_plugin("data_handler", data_spec.flavor)
            if data_handler is None:
                process_result.message = f"Data handler plugin not found for flavor {data_spec.flavor}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Check the data status
            check_result = data_handler.check_target(data_spec)
            if check_result.success and check_result.check_status is None:
                # No status change
                process_result.message = f"Skipped; {check_result.message}"
                tmp_log.debug(f"{process_result.message}")
                process_result.success = True
                return process_result
            elif not check_result.success or check_result.check_status is None:
                process_result.message = f"Failed to check data; {check_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update data status
            now_time = naive_utcnow()
            if original_status == WFDataStatus.generating_bound:
                match check_result.check_status:
                    case WFDataTargetCheckStatus.suffice | WFDataTargetCheckStatus.complete:
                        # Data exist, advance to generating_suffice
                        data_spec.status = WFDataStatus.generating_suffice
                        process_result.new_status = data_spec.status
                    case WFDataTargetCheckStatus.insuffi:
                        # Data insufficient, move to generating_insuffi
                        data_spec.status = WFDataStatus.generating_insuffi
                        process_result.new_status = data_spec.status
                    case WFDataTargetCheckStatus.nonexist:
                        # Data not yet exist, stay in generating_bound
                        pass
                    case _:
                        process_result.message = f"Unexpected check_status {check_result.check_status} from target check result; skipped"
                        tmp_log.warning(f"{process_result.message}")
                        return process_result
            elif original_status == WFDataStatus.generating_insuffi:
                match check_result.check_status:
                    case WFDataTargetCheckStatus.suffice | WFDataTargetCheckStatus.complete:
                        # Data now exist, advance to generating_suffice
                        data_spec.status = WFDataStatus.generating_suffice
                        process_result.new_status = data_spec.status
                    case WFDataTargetCheckStatus.insuffi:
                        # Data still insufficient, stay in generating_insuffi
                        pass
                    case WFDataTargetCheckStatus.nonexist:
                        # Data not exist anymore, unexpected, log and skip
                        tmp_log.warning("Data do not exist anymore, unexpected; skipped")
                    case _:
                        process_result.message = f"Unexpected check_status {check_result.check_status} from target check result; skipped"
                        tmp_log.warning(f"{process_result.message}")
                        return process_result
            elif original_status == WFDataStatus.generating_suffice:
                match check_result.check_status:
                    case WFDataTargetCheckStatus.complete:
                        # Data fully exist, advance to final status done_generated
                        data_spec.status = WFDataStatus.done_generated
                        process_result.new_status = data_spec.status
                        data_spec.end_time = now_time
                    case WFDataTargetCheckStatus.suffice:
                        # Data still partially exist, stay in generating_suffice
                        pass
                    case WFDataTargetCheckStatus.insuffi:
                        # Data not sufficient anymore, unexpected, log and skip
                        tmp_log.warning("Data are not sufficient anymore, unexpected; skipped")
                    case WFDataTargetCheckStatus.nonexist:
                        # Data not exist anymore, unexpected, log and skip
                        tmp_log.warning("Data do not exist anymore, unexpected; skipped")
                    case _:
                        process_result.message = f"Unexpected check_status {check_result.check_status} from target check result; skipped"
                        tmp_log.warning(f"{process_result.message}")
                        return process_result
            data_spec.check_time = now_time
            self.tbif.update_workflow_data(data_spec)
            process_result.success = True
            if data_spec.status == original_status:
                tmp_log.info(f"Done, status stays in {data_spec.status}")
            else:
                tmp_log.info(f"Done, from {original_status} to status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data_waiting(self, data_spec: WFDataSpec) -> WFDataProcessResult:
        """
        Process data in waiting status
        To check the status of the data being waited for, probably generating by other workflow steps or external sources

        Args:
            data_spec (WFDataSpec): The workflow data specification to process

        Returns:
            WFDataProcessResult: The result of processing the data
        """
        tmp_log = LogWrapper(logger, f"process_data_waiting <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFDataProcessResult()
        # Check status
        if data_spec.status not in WFDataStatus.waiting_statuses:
            process_result.message = f"Data status changed unexpectedly from waiting_* to {data_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            original_status = data_spec.status
            # Get the data handler plugin
            data_handler: BaseDataHandler | None = self.get_plugin("data_handler", data_spec.flavor)
            if data_handler is None:
                process_result.message = f"Data handler plugin not found for flavor {data_spec.flavor}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Check the data status
            check_result = data_handler.check_target(data_spec)
            if check_result.success and check_result.check_status is None:
                # No status change
                process_result.message = f"Skipped; {check_result.message}"
                tmp_log.debug(f"{process_result.message}")
                process_result.success = True
                return process_result
            elif not check_result.success or check_result.check_status is None:
                process_result.message = f"Failed to check data; {check_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update data status
            now_time = naive_utcnow()
            if original_status == WFDataStatus.waiting_suffice:
                match check_result.check_status:
                    case WFDataTargetCheckStatus.complete:
                        # Data fully exist, advance to final status done_waited
                        data_spec.status = WFDataStatus.done_waited
                        process_result.new_status = data_spec.status
                        data_spec.end_time = now_time
                    case WFDataTargetCheckStatus.suffice:
                        if data_spec.type == WFDataType.input:
                            # The same rule process_data_checking applies on the first check: for a
                            # root input, sufficient is as done as it will get, because the DDM
                            # state cannot be trusted to close. A root input reaching here was
                            # parked in waiting_suffice before that rule existed, so this is what
                            # lets it out; a new one is made terminal on its first check and never
                            # arrives here at all.
                            #
                            # Waiting for a close that never comes strands the whole workflow. The
                            # datum never reaches a done status, so every step consuming it keeps
                            # all_inputs_complete False, so workflowHoldup is never released and
                            # its task cannot finish even with every job done. Workflow 133 hung
                            # exactly this way on an open rdo_bkg and needed the datum set by hand.
                            #
                            # Data generated inside the workflow needs none of this, because there
                            # the producing step's status says whether more files are coming. For a
                            # root input nothing does. The cost is a root input still genuinely
                            # being written elsewhere: it is declared final early, and a consumer
                            # may be allowed to finish on partial input. Narrowing that --
                            # honouring requires_complete, or watching the file count settle before
                            # calling it -- is the refinement if the trade turns out to bite.
                            data_spec.status = WFDataStatus.done_waited
                            process_result.new_status = data_spec.status
                            data_spec.end_time = now_time
                            tmp_log.info(
                                f"Root input {data_spec.name} is sufficient but its collection is still open; treated as done rather than waiting for a close"
                            )
                        else:
                            # Data still partially exist, stay in waiting_suffice
                            pass
                    case WFDataTargetCheckStatus.insuffi:
                        # Data not sufficient anymore, unexpected, log and skip
                        tmp_log.warning("Data are not sufficient anymore, unexpected; skipped")
                    case WFDataTargetCheckStatus.nonexist:
                        # Data not exist anymore, unexpected, log and skip
                        tmp_log.warning("Data do not exist anymore, unexpected; skipped")
                    case _:
                        tmp_log.warning(f"Invalid check_status {check_result.check_status} from target check result; skipped")
            elif original_status == WFDataStatus.waiting_insuffi:
                match check_result.check_status:
                    case WFDataTargetCheckStatus.suffice:
                        # Data partially exist, advance to waiting_suffice
                        data_spec.status = WFDataStatus.waiting_suffice
                        process_result.new_status = data_spec.status
                    case WFDataTargetCheckStatus.complete:
                        # Data fully exist, advance to final status done_waited
                        data_spec.status = WFDataStatus.done_waited
                        process_result.new_status = data_spec.status
                        data_spec.end_time = now_time
                    case WFDataTargetCheckStatus.insuffi:
                        # Data still insufficient, stay in waiting_insuffi
                        pass
                    case WFDataTargetCheckStatus.nonexist:
                        # Data not exist anymore, unexpected, log and skip
                        tmp_log.warning("Data do not exist anymore, unexpected; skipped")
                    case _:
                        tmp_log.warning(f"Invalid check_status {check_result.check_status} from target check result; skipped")
            data_spec.check_time = now_time
            self.tbif.update_workflow_data(data_spec)
            process_result.success = True
            if data_spec.status == original_status:
                tmp_log.info(f"Done, status stays in {data_spec.status}")
            else:
                tmp_log.info(f"Done, from {original_status} to status={data_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{traceback.format_exc()}")
        return process_result

    def process_data(self, data_spec: WFDataSpec, by: str = "dog") -> tuple[WFDataProcessResult | None, WFDataSpec]:
        """
        Process a single workflow data specification

        Args:
            data_spec (WFDataSpec): The workflow data specification to process
            by (str): Identifier of the entity processing the data specification

        Returns:
            WFDataProcessResult | None: The result of processing the data specification, or None if skipped
            WFDataSpec: The updated workflow data specification
        """
        tmp_log = LogWrapper(logger, f"process_data <data_id={data_spec.data_id}> workflow_id={data_spec.workflow_id} by={by}")
        # tmp_log.debug("Start")
        tmp_res = None
        with self.workflow_data_lock(data_spec.data_id) as locked_data_spec:
            if locked_data_spec is None:
                tmp_log.warning(f"Failed to acquire lock for data_id={data_spec.data_id}; skipped")
                return None, data_spec
            data_spec = locked_data_spec
            # Process the data
            if data_spec.status == WFDataStatus.registered:
                tmp_res = self.process_data_registered(data_spec)
            elif data_spec.status == WFDataStatus.checking:
                tmp_res = self.process_data_checking(data_spec)
            elif data_spec.status in WFDataStatus.checked_statuses:
                tmp_res = self.process_data_checked(data_spec)
            elif data_spec.status == WFDataStatus.binding:
                # dummy result since binding data are handled in step processing
                dummy_process_result = WFDataProcessResult()
                dummy_process_result.success = True
                tmp_res = dummy_process_result
                tmp_log.debug(f"Data status {data_spec.status} ; wait for step processing")
            elif data_spec.status in WFDataStatus.generating_statuses:
                tmp_res = self.process_data_generating(data_spec)
            elif data_spec.status in WFDataStatus.waiting_statuses:
                tmp_res = self.process_data_waiting(data_spec)
            else:
                tmp_log.debug(f"Data status {data_spec.status} is not handled in this context; skipped")
        return tmp_res, data_spec

    def process_datas(self, data_specs: List[WFDataSpec], by: str = "dog") -> Dict[str, Any]:
        """
        Process a list of workflow data specifications

        Args:
            data_specs (List[WFDataSpec]): List of workflow data specifications to process
            by (str): Identifier of the entity processing the data specifications

        Returns:
            Dict: Statistics of the processing results
        """
        if not data_specs:
            return {"n_data": 0, "changed": {}, "unchanged": {}, "processed": {}, "n_processed": 0}
        tmp_log = LogWrapper(logger, f"process_datas <workflow_id={data_specs[0].workflow_id}> by={by}")
        n_data = len(data_specs)
        tmp_log.debug(f"Start, processing {n_data} data specs")
        # counters keyed by status name alongside plain totals, so the values are not uniform
        data_status_stats: dict[str, Any] = {"n_data": n_data, "changed": {}, "unchanged": {}, "processed": {}, "n_processed": 0}
        for data_spec in data_specs:
            orig_status = data_spec.status
            tmp_res, data_spec = self.process_data(data_spec, by=by)
            for _ in range(MAX_PROCESSING_LOOPS):
                prev_status = data_spec.status
                if prev_status not in WFDataStatus.transient_statuses:
                    break
                # For changes into transient status, process immediately in the loop again
                tmp_res, data_spec = self.process_data(data_spec, by=by)
                if data_spec.status == prev_status:
                    break  # no progress made, stop retrying
            if tmp_res and tmp_res.success:
                # update stats
                if tmp_res.new_status and data_spec.status != orig_status:
                    data_status_stats["changed"].setdefault(data_spec.status, 0)
                    data_status_stats["changed"][data_spec.status] += 1
                else:
                    data_status_stats["unchanged"].setdefault(data_spec.status, 0)
                    data_status_stats["unchanged"][data_spec.status] += 1
                data_status_stats["processed"].setdefault(data_spec.status, 0)
                data_status_stats["processed"][data_spec.status] += 1
                data_status_stats["n_processed"] += 1
        tmp_log.info(
            f"Done, processed {data_status_stats['n_processed']}/{n_data} data specs, unchanged: {data_status_stats['unchanged']}, changed: {data_status_stats['changed']}"
        )
        return data_status_stats

    # ---- Step status transitions -----------------------------

    def _check_all_inputs_of_step(self, tmp_log: LogWrapper, input_data_list: List[str], data_spec_map: Dict[str, WFDataSpec]) -> Dict[str, bool]:
        """
        Check whether all input data of a step are sufficient or complete

        Args:
            tmp_log (LogWrapper): Logger for logging messages
            input_data_list (List[str]): List of input data names for the step
            data_spec_map (Dict[str, WFDataSpec]): Mapping of data names to their specifications

        Returns:
            Dict[str, bool]: Dictionary indicating whether all inputs sufficient and complete
        """
        # Check if all input data sufficient or complete
        ret_dict = {"all_inputs_sufficient": True, "all_inputs_complete": True}
        for input_data_name in input_data_list:
            data_spec = data_spec_map.get(input_data_name)
            if data_spec is None:
                tmp_log.warning(f"Input data {input_data_name} not found in workflow data")
                ret_dict["all_inputs_sufficient"] = False
                ret_dict["all_inputs_complete"] = False
                break
            elif data_spec.status not in WFDataStatus.good_input_statuses:
                tmp_log.debug(f"Input data {input_data_name} status {data_spec.status} is not sufficient as input")
                ret_dict["all_inputs_sufficient"] = False
                ret_dict["all_inputs_complete"] = False
                break
            elif data_spec.status not in WFDataStatus.done_statuses:
                ret_dict["all_inputs_complete"] = False
        if ret_dict["all_inputs_complete"]:
            tmp_log.debug("All input data are complete")
        elif ret_dict["all_inputs_sufficient"]:
            tmp_log.debug("All input data are sufficient as input")
        return ret_dict

    def process_step_registered(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in registered status
        To prepare for checking the step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(
            logger, f"process_step_registered <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}"
        )
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.registered:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.registered} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            step_spec.status = WFStepStatus.checking
            self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            process_result.new_status = step_spec.status
            tmp_log.info(f"Done, status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{process_result.message}")
        return process_result

    def process_step_checking(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in checking status
        To check the conditions about whether to process the step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_checking <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.checking:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.checking} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Decide whether to run the step: True = must run, False = can skip, None = undecided yet and must check later
            # None means "cannot decide yet", distinct from a decided True/False
            to_run_step: bool | None = False
            # scatter_child steps are pure orchestration: they submit one grandchild workflow per
            # scatter iteration and own no output datasets themselves (instantiate_scatter_workflow
            # never sets output_data_list in their definition). The output-checking logic below
            # defaults to to_run_step=False when output_data_list is absent, which would wrongly
            # close these steps before they ever launch a grandchild workflow. Always force them to run.
            if step_spec.flavor == "scatter_child":
                to_run_step = True
            # FIXME: For now, always check outputs, not customizable
            check_outputs = True
            if check_outputs and to_run_step is False:
                to_generate_output = False
                output_data_names = step_spec.definition_json_map.get("output_data_list", [])
                for output_data_name in output_data_names:
                    data_spec = self.tbif.get_workflow_data_by_name(output_data_name, step_spec.workflow_id)
                    if data_spec is None:
                        tmp_log.warning(f"Output {output_data_name} not found in workflow data; skipped")
                        to_run_step = None
                        break
                    if data_spec.status == WFDataStatus.binding:
                        tmp_log.debug(f"Output data {output_data_name} status {data_spec.status} requires step to generate")
                        to_generate_output = True
                        break
                    elif data_spec.status in (WFDataStatus.registered, WFDataStatus.checking) or data_spec.status in WFDataStatus.checked_statuses:
                        tmp_log.debug(f"Output data {output_data_name} status {data_spec.status} is not after checked; skipped")
                        to_run_step = None
                        break
                    else:
                        tmp_log.debug(f"Output data {output_data_name} status {data_spec.status} does not require step to generate")
                        continue
                if to_run_step is not None and to_generate_output:
                    # Outputs are not all good; need to run the step
                    to_run_step = True
            # Update step status
            now_time = naive_utcnow()
            if to_run_step is None:
                step_spec.check_time = now_time
                self.tbif.update_workflow_step(step_spec)
                process_result.success = True
                tmp_log.info(f"Done, status stays in {step_spec.status}")
            else:
                if to_run_step is True:
                    step_spec.status = WFStepStatus.checked_true
                elif to_run_step is False:
                    step_spec.status = WFStepStatus.checked_false
                step_spec.check_time = now_time
                self.tbif.update_workflow_step(step_spec)
                process_result.success = True
                process_result.new_status = step_spec.status
                tmp_log.info(f"Done, status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{process_result.message}")
        return process_result

    def process_step_checked(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in checked status
        To advance to pending or closed based on check result

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_checked <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status not in WFStepStatus.checked_statuses:
            process_result.message = f"Step status changed unexpectedly from checked_* to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        original_status = step_spec.status
        try:
            now_time = naive_utcnow()
            match step_spec.status:
                case WFStepStatus.checked_true:
                    # Conditions met, advance to pending
                    step_spec.status = WFStepStatus.pending
                    step_spec.check_time = now_time
                    self.tbif.update_workflow_step(step_spec)
                case WFStepStatus.checked_false:
                    # Conditions not met, advanced to closed
                    step_spec.status = WFStepStatus.closed
                    step_spec.check_time = now_time
                    self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            process_result.new_status = step_spec.status
            tmp_log.info(f"Done, from {original_status} to status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"{process_result.message}")
        return process_result

    def process_step_pending(self, step_spec: WFStepSpec, data_spec_map: Dict[str, WFDataSpec] | None = None) -> WFStepProcessResult:
        """
        Process a step in pending status
        To check the inputs of the step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process
            data_spec_map (Dict[str, WFDataSpec] | None): Optional map of data name to WFDataSpec for the workflow

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_pending <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.pending:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.pending} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Input data list of the step
            step_spec_definition = step_spec.definition_json_map
            input_data_dict = step_spec_definition.get("input_data_dict")
            if input_data_dict is None:
                process_result.message = "Step definition does not have input_data_dict; skipped"
                tmp_log.warning(f"{process_result.message}")
                return process_result
            input_data_list = list(input_data_dict.keys())
            complete_input_data_list = [k for k, v in input_data_dict.items() if v.get("requires_complete", False)]
            # Get data spec map of the workflow
            if data_spec_map is None:
                data_specs = self.tbif.get_data_of_workflow(workflow_id=step_spec.workflow_id)
                data_spec_map = {data_spec.name: data_spec for data_spec in data_specs}
            # Check if all input data are good
            all_inputs_stats = self._check_all_inputs_of_step(tmp_log, input_data_list, data_spec_map)
            # If not all inputs are sufficient as input, just return and wait for next round
            if not all_inputs_stats["all_inputs_sufficient"]:
                tmp_log.debug("Some input data are not sufficient as input; skipped")
                process_result.success = True
                return process_result
            # Check if input data requiring complete are all complete, if not, just return and wait for next round
            complete_inputs_stats = self._check_all_inputs_of_step(tmp_log, complete_input_data_list, data_spec_map)
            if not complete_inputs_stats["all_inputs_complete"]:
                tmp_log.debug("Some input data requiring complete are not done yet; skipped")
                process_result.success = True
                return process_result
            # All inputs are good, register outputs of the step and update step status to ready
            output_data_list = step_spec_definition.get("output_data_list", [])
            # outputs_raw_dict = step_spec_definition.get("outputs", {})
            # output_types = step_spec_definition.get("output_types", [])
            # now_time = naive_utcnow()
            # New code: for all output data, set source_step_id to this step
            for output_data_name in output_data_list:
                data_spec = self.tbif.get_workflow_data_by_name(output_data_name, step_spec.workflow_id)
                if data_spec is not None:
                    if data_spec.status == WFDataStatus.binding:
                        self.process_data_binding(data_spec, step_spec)
                        tmp_log.debug(f"Bound output data_id={data_spec.data_id} name={output_data_name} to the step")
                    else:
                        tmp_log.debug(f"Output data_id={data_spec.data_id} name={output_data_name} status={data_spec.status} not in binding; skipped")
                else:
                    tmp_log.warning(f"Output data {output_data_name} not found in workflow data; skipped")
            if all_inputs_stats["all_inputs_complete"]:
                # All inputs are complete, mark in step_spec
                step_spec.set_parameter("all_inputs_complete", True)
            # Old code for reference
            # if step_spec_definition.get("is_tail"):
            #     # Tail step, set root output source_step_id
            #     for output_data_name in output_data_list:
            #         data_spec = self.tbif.get_workflow_data_by_name(output_data_name, step_spec.workflow_id)
            #         if data_spec is not None:
            #             data_spec.source_step_id = step_spec.step_id
            #             self.tbif.update_workflow_data(data_spec)
            #             tmp_log.debug(f"Updated output data_id={data_spec.data_id} name={output_data_name} about source_step_id")
            #         else:
            #             tmp_log.warning(f"Output data {output_data_name} not found in workflow data; skipped")
            # else:
            #     # Intermediate step, update mid output data specs source_step_id
            #     for output_data_name in output_data_list:
            #         data_spec = self.tbif.get_workflow_data_by_name(output_data_name, step_spec.workflow_id)
            #         if data_spec is None:
            #             tmp_log.warning(f"Output data {output_data_name} not found in workflow data; skipped")
            #             continue
            #         elif data_spec.status == WFDataStatus.binding:
            #             # mid data in binding, bind it to the step
            #             data_spec.source_step_id = step_spec.step_id
            #             data_spec.name = output_data_name
            #             data_spec.target_id = outputs_raw_dict.get(output_data_name, {}).get("value")  # caution: may be None
            #             data_spec.set_parameter("output_types", output_types)
            #             data_spec.status = WFDataStatus.registered
            #             data_spec.type = WFDataType.mid
            #             data_spec.flavor = "panda_task"  # FIXME: hardcoded flavor, should be configurable
            #             data_spec.creation_time = now_time
            #             self.tbif.update_workflow_data(data_spec)
            #             tmp_log.debug(f"Updated mid data {output_data_name} about source step")
            #             # update data_spec_map
            #             data_spec_map[output_data_name] = data_spec
            step_spec.status = WFStepStatus.ready
            self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            process_result.new_status = step_spec.status
            tmp_log.info(f"Done, status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_step_ready(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in ready status
        To start the step by submitting its target

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_ready <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.ready:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.ready} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Submit the step target — native handling for sub-workflow, plugin for ordinary steps
            if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS:
                submit_result = self.submit_sub_workflow(step_spec)
            else:
                step_handler: BaseStepHandler | None = self.get_plugin("step_handler", step_spec.flavor)
                if step_handler is None:
                    process_result.message = f"Step handler plugin not found for flavor {step_spec.flavor}"
                    tmp_log.error(f"{process_result.message}")
                    return process_result
                submit_result = step_handler.submit_target(step_spec)
            if not submit_result.success or submit_result.target_id is None:
                process_result.message = f"Failed to submit step target; {submit_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update step status to starting
            step_spec.target_id = submit_result.target_id
            step_spec.status = WFStepStatus.starting
            self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            process_result.new_status = step_spec.status
            tmp_log.info(f"Done, submitted target type={step_spec.type} flavor={step_spec.flavor} target_id={step_spec.target_id}, status={step_spec.status}")
            # Newly submitted sub-workflow children are created in 'checked' status; the next
            # WatchDog cycle would pick them up (check_time is NULL so they are immediately
            # eligible). Advance the child inline now to save that one-cycle wait, which compounds
            # with nesting depth. Scatter parents submit many children in one pass, so skip the
            # inline kick for scatter_child steps to avoid holding the parent lock while serially
            # starting N children; those start on the next cycle instead.
            if step_spec.flavor == "sub_workflow":
                try:
                    child_workflow_id = int(step_spec.target_id)
                    with self.workflow_lock(child_workflow_id) as child_spec:
                        if child_spec is not None:
                            child_res, child_spec = self.process_workflow(child_spec)
                            child_res, child_spec = self._recheck_until_stable(child_spec, child_res)
                            tmp_log.debug(f"Inline-advanced child workflow {child_workflow_id} to status={child_spec.status}")
                except Exception:
                    tmp_log.warning(f"Failed to inline-advance child workflow {step_spec.target_id}; will be picked up next cycle: {traceback.format_exc()}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_step_starting(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in starting status
        To check the status of the starting step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_starting <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.starting:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.starting} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Input data list of the step
            step_spec_definition = step_spec.definition_json_map
            input_data_dict = step_spec_definition.get("input_data_dict")
            if input_data_dict is None:
                process_result.message = "Step definition does not have input_data_dict; skipped"
                tmp_log.warning(f"{process_result.message}")
                return process_result
            input_data_list = list(input_data_dict.keys())
            # Get data spec map of the workflow
            data_specs = self.tbif.get_data_of_workflow(workflow_id=step_spec.workflow_id)
            if data_specs is None:
                process_result.message = "Failed to get data of the workflow"
                tmp_log.error(f"{process_result.message}")
                return process_result
            data_spec_map = {data_spec.name: data_spec for data_spec in data_specs}
            # Check if all input data are good
            all_inputs_stats = self._check_all_inputs_of_step(tmp_log, input_data_list, data_spec_map)
            # Check the step status — native handling for sub-workflow, plugin for ordinary steps
            if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS:
                check_result = self.check_sub_workflow(step_spec)
            else:
                step_handler: BaseStepHandler | None = self.get_plugin("step_handler", step_spec.flavor)
                if step_handler is None:
                    process_result.message = f"Step handler plugin not found for flavor {step_spec.flavor}"
                    tmp_log.error(f"{process_result.message}")
                    return process_result
                check_result = step_handler.check_target(step_spec)
                # If all inputs are complete, mark in step_spec and call the hook of step_handler
                if all_inputs_stats["all_inputs_complete"]:
                    step_spec.set_parameter("all_inputs_complete", True)
                    step_handler.on_all_inputs_done(step_spec)
            if check_result.success is None:
                # The target could not be checked yet rather than the check having failed; the step
                # keeps its status and is retried on the next cycle. Handlers signal this by leaving
                # success unset and reserve False for a real failure.
                step_spec.check_time = naive_utcnow()
                self.tbif.update_workflow_step(step_spec)
                process_result.success = True
                tmp_log.info(f"Target not checkable yet; {check_result.message}")
                return process_result
            if not check_result.success or check_result.step_status is None:
                process_result.message = f"Failed to check step; {check_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update step status
            if check_result.step_status in WFStepStatus.after_starting_statuses:
                # Step status advanced
                step_spec.status = check_result.step_status
                process_result.new_status = step_spec.status
                self.record_step_reason(step_spec, check_result)
            elif check_result.step_status == WFStepStatus.starting:
                # Still in starting, do nothing
                pass
            else:
                tmp_log.warning(f"Invalid step_status {check_result.step_status} from target check result; skipped")
            now_time = naive_utcnow()
            step_spec.check_time = now_time
            if step_spec.status in WFStepStatus.after_starting_uninterrupted_statuses and step_spec.start_time is None:
                # step has run, set start_time if not yet set
                step_spec.start_time = now_time
            if step_spec.status in WFStepStatus.final_statuses and step_spec.start_time is not None and step_spec.end_time is None:
                # step has ended, set end_time if not yet set
                step_spec.end_time = now_time
            # Propagate sub-workflow outputs before persisting done status: if aggregation
            # fails the exception reaches the outer handler and update_workflow_step is skipped,
            # leaving the step in running so the next cycle retries aggregation.
            if check_result.output_ids:
                self.apply_sub_workflow_outputs(tmp_log, step_spec, check_result.output_ids, data_spec_map, now_time)
            self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            tmp_log.info(f"Checked step, type={step_spec.type}, target_id={step_spec.target_id}, status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_step_running(self, step_spec: WFStepSpec) -> WFStepProcessResult:
        """
        Process a step in running status
        To check the status of the running step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process

        Returns:
            WFStepProcessResult: The result of processing the step
        """
        tmp_log = LogWrapper(logger, f"process_step_running <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id}")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WFStepProcessResult()
        # Check status
        if step_spec.status != WFStepStatus.running:
            process_result.message = f"Step status changed unexpectedly from {WFStepStatus.running} to {step_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Input data list of the step
            step_spec_definition = step_spec.definition_json_map
            input_data_dict = step_spec_definition.get("input_data_dict")
            if input_data_dict is None:
                process_result.message = "Step definition does not have input_data_dict; skipped"
                tmp_log.warning(f"{process_result.message}")
                return process_result
            input_data_list = list(input_data_dict.keys())
            # Get data spec map of the workflow
            data_specs = self.tbif.get_data_of_workflow(workflow_id=step_spec.workflow_id)
            if data_specs is None:
                process_result.message = "Failed to get data of the workflow"
                tmp_log.error(f"{process_result.message}")
                return process_result
            data_spec_map = {data_spec.name: data_spec for data_spec in data_specs}
            # Check if all input data are good
            all_inputs_stats = self._check_all_inputs_of_step(tmp_log, input_data_list, data_spec_map)
            # Check the step status — native handling for sub-workflow, plugin for ordinary steps
            if step_spec.flavor in NATIVE_SUB_WORKFLOW_STEP_FLAVORS:
                check_result = self.check_sub_workflow(step_spec)
            else:
                step_handler: BaseStepHandler | None = self.get_plugin("step_handler", step_spec.flavor)
                if step_handler is None:
                    process_result.message = f"Step handler plugin not found for flavor {step_spec.flavor}"
                    tmp_log.error(f"{process_result.message}")
                    return process_result
                check_result = step_handler.check_target(step_spec)
                # If all inputs are complete, mark in step_spec and call the hook of step_handler
                if all_inputs_stats["all_inputs_complete"]:
                    step_spec.set_parameter("all_inputs_complete", True)
                    step_handler.on_all_inputs_done(step_spec)
            if check_result.success is None:
                # The target could not be checked yet rather than the check having failed; the step
                # keeps its status and is retried on the next cycle. Handlers signal this by leaving
                # success unset and reserve False for a real failure.
                step_spec.check_time = naive_utcnow()
                self.tbif.update_workflow_step(step_spec)
                process_result.success = True
                tmp_log.info(f"Target not checkable yet; {check_result.message}")
                return process_result
            if not check_result.success or check_result.step_status is None:
                process_result.message = f"Failed to check step; {check_result.message}"
                tmp_log.error(f"{process_result.message}")
                return process_result
            # Update step status
            if check_result.step_status in WFStepStatus.after_running_statuses:
                # Step status advanced
                step_spec.status = check_result.step_status
                process_result.new_status = step_spec.status
                self.record_step_reason(step_spec, check_result)
            elif check_result.step_status == WFStepStatus.running:
                # Still in running, do nothing
                pass
            else:
                tmp_log.warning(f"Invalid step_status {check_result.step_status} from target check result; skipped")
            now_time = naive_utcnow()
            step_spec.check_time = now_time
            if step_spec.status in WFStepStatus.after_starting_uninterrupted_statuses and step_spec.start_time is None:
                # step has run, set start_time if not yet set
                step_spec.start_time = now_time
            if step_spec.status in WFStepStatus.final_statuses and step_spec.start_time is not None and step_spec.end_time is None:
                # step has ended, set end_time if not yet set
                step_spec.end_time = now_time
            # Propagate sub-workflow outputs before persisting done status: if aggregation
            # fails the exception reaches the outer handler and update_workflow_step is skipped,
            # leaving the step in running so the next cycle retries aggregation.
            if check_result.output_ids:
                self.apply_sub_workflow_outputs(tmp_log, step_spec, check_result.output_ids, data_spec_map, now_time)
            self.tbif.update_workflow_step(step_spec)
            process_result.success = True
            tmp_log.info(f"Checked step, flavor={step_spec.flavor}, target_id={step_spec.target_id}, status={step_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_step(
        self, step_spec: WFStepSpec, data_spec_map: Dict[str, WFDataSpec] | None = None, by: str = "dog"
    ) -> tuple[WFStepProcessResult | None, WFStepSpec]:
        """
        Process a single workflow step

        Args:
            step_spec (WFStepSpec): The workflow step specification to process
            data_spec_map (Dict[str, WFDataSpec] | None): Optional map of data name to WFDataSpec for the workflow
            by (str): The entity processing the step, e.g., "dog" or "user"

        Returns:
            WFStepProcessResult | None: The result of processing the step, or None if the step was skipped
            WFStepSpec: The updated workflow step specification
        """
        tmp_log = LogWrapper(logger, f"process_step <step_id={step_spec.step_id}> workflow_id={step_spec.workflow_id} member_id={step_spec.member_id} by={by}")
        # tmp_log.debug("Start")
        tmp_res = None
        with self.workflow_step_lock(step_spec.step_id) as locked_step_spec:
            if locked_step_spec is None:
                tmp_log.warning(f"Failed to acquire lock for step_id={step_spec.step_id}; skipped")
                return None, step_spec
            step_spec = locked_step_spec
            # Process the step
            if step_spec.status == WFStepStatus.registered:
                tmp_res = self.process_step_registered(step_spec)
            elif step_spec.status == WFStepStatus.checking:
                tmp_res = self.process_step_checking(step_spec)
            elif step_spec.status in WFStepStatus.checked_statuses:
                tmp_res = self.process_step_checked(step_spec)
            elif step_spec.status == WFStepStatus.pending:
                tmp_res = self.process_step_pending(step_spec, data_spec_map=data_spec_map)
            elif step_spec.status == WFStepStatus.ready:
                tmp_res = self.process_step_ready(step_spec)
            elif step_spec.status == WFStepStatus.starting:
                tmp_res = self.process_step_starting(step_spec)
            elif step_spec.status == WFStepStatus.running:
                tmp_res = self.process_step_running(step_spec)
            elif step_spec.status in WFStepStatus.final_statuses:
                # dummy result since final steps need no processing
                dummy_process_result = WFStepProcessResult()
                dummy_process_result.success = True
                tmp_res = dummy_process_result
                tmp_log.debug(f"Step in final status {step_spec.status} ; skipped")
            else:
                tmp_log.debug(f"Step status {step_spec.status} is not handled in this context; skipped")
        return tmp_res, step_spec

    def process_steps(self, step_specs: List[WFStepSpec], data_spec_map: Dict[str, WFDataSpec] | None = None, by: str = "dog") -> Dict[str, Any]:
        """
        Process a list of workflow steps

        Args:
            step_specs (List[WFStepSpec]): List of workflow step specifications to process
            data_spec_map (Dict[str, WFDataSpec] | None): Optional map of data name to WFDataSpec for the workflow
            by (str): The entity processing the steps, e.g., "dog" or "user"

        Returns:
            Dict: Statistics of the processing results
        """
        if not step_specs:
            return {"n_steps": 0, "changed": {}, "unchanged": {}, "processed": {}, "n_processed": 0}
        tmp_log = LogWrapper(logger, f"process_steps <workflow_id={step_specs[0].workflow_id}> by={by}")
        n_steps = len(step_specs)
        tmp_log.debug(f"Start, processing {n_steps} steps")
        # counters keyed by status name alongside plain totals, so the values are not uniform
        steps_status_stats: dict[str, Any] = {"n_steps": n_steps, "changed": {}, "unchanged": {}, "processed": {}, "n_processed": 0}
        for step_spec in step_specs:
            orig_status = step_spec.status
            tmp_res, step_spec = self.process_step(step_spec, data_spec_map=data_spec_map, by=by)
            for _ in range(MAX_PROCESSING_LOOPS):
                prev_status = step_spec.status
                if prev_status not in WFStepStatus.transient_statuses:
                    break
                # For changes into transient status, process immediately in the loop again
                tmp_res, step_spec = self.process_step(step_spec, data_spec_map=data_spec_map, by=by)
                if step_spec.status == prev_status:
                    break  # no progress made, stop retrying
            if tmp_res and tmp_res.success:
                # update stats
                if tmp_res.new_status and step_spec.status != orig_status:
                    steps_status_stats["changed"].setdefault(step_spec.status, 0)
                    steps_status_stats["changed"][step_spec.status] += 1
                else:
                    steps_status_stats["unchanged"].setdefault(step_spec.status, 0)
                    steps_status_stats["unchanged"][step_spec.status] += 1
                steps_status_stats["processed"].setdefault(step_spec.status, 0)
                steps_status_stats["processed"][step_spec.status] += 1
                steps_status_stats["n_processed"] += 1
        tmp_log.info(
            f"Done, processed {steps_status_stats['n_processed']}/{n_steps} steps, unchanged: {steps_status_stats['unchanged']}, changed: {steps_status_stats['changed']}"
        )
        return steps_status_stats

    # ---- Workflow status transitions -------------------------

    def process_workflow_registered(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in registered status
        To parse to get workflow definition from raw request

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_registered <workflow_id={workflow_spec.workflow_id}>")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.registered:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.registered} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            if workflow_spec.definition_json is not None:
                # Already has definition, skip parsing
                tmp_log.debug("Workflow already has definition; skipped parsing")
            else:
                # Parse the workflow definition from raw request
                raw_request_dict = workflow_spec.raw_request_json_map
                # A request carrying its description inline has no sandbox and needs no outDS
                if raw_request_dict.get("sourceURL") and raw_request_dict.get("sandbox"):
                    sandbox_url = os.path.join(raw_request_dict["sourceURL"], "cache", raw_request_dict["sandbox"])
                else:
                    sandbox_url = None
                log_token = f'< user="{workflow_spec.username}" workflow_id={workflow_spec.workflow_id} outDS={raw_request_dict.get("outDS")}>'
                is_ok, is_fatal, workflow_definition = parse_raw_request(
                    sandbox_url=sandbox_url,
                    log_token=log_token,
                    user_name=workflow_spec.username,
                    raw_request_dict=raw_request_dict,
                    workflow_id=workflow_spec.workflow_id,
                )
                # Failure handling
                if is_fatal:
                    process_result.message = "Fatal error in parsing raw request; cancelled the workflow"
                    tmp_log.error(f"{process_result.message}")
                    workflow_spec.status = WorkflowStatus.cancelled
                    workflow_spec.set_parameter("cancel_reason", "Fatal error in parsing raw request")
                    self.tbif.update_workflow(workflow_spec)
                    return process_result
                if not is_ok:
                    process_result.message = "Failed to parse raw request; skipped"
                    tmp_log.warning(f"{process_result.message}")
                    return process_result
                # extra info from raw request
                workflow_definition["user_dn"] = raw_request_dict.get("user_dn")
                workflow_definition["prod_role"] = raw_request_dict.get("prod_role", False)
                workflow_definition["fqans"] = raw_request_dict.get("fqans", [])
                # Parsed successfully, update definition
                workflow_spec.definition_json = json.dumps(workflow_definition, default=json_serialize_default)
                tmp_log.debug("Parsed raw request into definition")
            # Update status to parsed
            workflow_spec.status = WorkflowStatus.parsed
            # Update DB
            self.tbif.update_workflow(workflow_spec)
            process_result.success = True
            process_result.new_status = workflow_spec.status
            tmp_log.info(f"Done, status={workflow_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_workflow_parsed(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in parsed status
        To validate the workflow definition and advance to checking

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_parsed <workflow_id={workflow_spec.workflow_id}>")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.parsed:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.parsed} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            workflow_definition = workflow_spec.definition_json_map
            if not workflow_definition:
                process_result.message = "Workflow definition is missing or empty; cancelled the workflow"
                tmp_log.error(f"{process_result.message}")
                workflow_spec.status = WorkflowStatus.cancelled
                workflow_spec.set_parameter("cancel_reason", "Workflow definition is missing or empty")
                self.tbif.update_workflow(workflow_spec)
                return process_result
            # Advance to checking
            workflow_spec.status = WorkflowStatus.checking
            self.tbif.update_workflow(workflow_spec)
            process_result.success = True
            process_result.new_status = workflow_spec.status
            tmp_log.info(f"Done, status={workflow_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_workflow_checking(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in checking status
        To check root input dataset availability and advance to checked

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_checking <workflow_id={workflow_spec.workflow_id}>")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.checking:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.checking} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            workflow_definition = workflow_spec.definition_json_map
            if not workflow_definition:
                process_result.message = "Workflow definition is missing or empty; cancelled the workflow"
                tmp_log.error(f"{process_result.message}")
                workflow_spec.status = WorkflowStatus.cancelled
                workflow_spec.set_parameter("cancel_reason", "Workflow definition is missing or empty")
                self.tbif.update_workflow(workflow_spec)
                return process_result
            # Check root input datasets for availability; list-valued inputs are scatter collections
            root_inputs = workflow_definition.get("root_inputs", {})
            all_inputs_ready = True
            for input_name, input_target in root_inputs.items():
                datasets_to_check = input_target if isinstance(input_target, list) else [input_target]
                for dataset in datasets_to_check:
                    if not isinstance(dataset, str) or not dataset.strip():
                        continue
                    # Strip trailing slash: PanDA convention uses trailing slash for Rucio containers
                    dataset_name = dataset.rstrip("/")
                    collection_meta = self.ddm_if.get_dataset_metadata(dataset_name, ignore_missing=True)
                    if collection_meta is None:
                        tmp_log.warning(f"Failed to get metadata for input dataset {dataset} ({input_name}); will retry")
                        all_inputs_ready = False
                        break
                    if collection_meta.get("state") == "missing":
                        tmp_log.warning(f"Input dataset {dataset} ({input_name}) does not exist yet; waiting")
                        all_inputs_ready = False
                        break
                if not all_inputs_ready:
                    break
            now_time = naive_utcnow()
            if not all_inputs_ready:
                # Stay in checking, retry on next processing cycle
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                tmp_log.info(f"Done, some input datasets not ready yet; status stays in {workflow_spec.status}")
            else:
                # All inputs verified, advance to checked
                workflow_spec.status = WorkflowStatus.checked
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"Done, all input datasets available; status={workflow_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_workflow_checked(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in checked status
        Register steps, and update its status
        Parse raw request into workflow definition, register steps, and update its status

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_checked <workflow_id={workflow_spec.workflow_id}>")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.checked:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.checked} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Parse the workflow definition
            workflow_definition = workflow_spec.definition_json_map
            if workflow_definition is None:
                process_result.message = "Workflow definition is None; cancelled the workflow"
                tmp_log.error(f"{process_result.message}")
                workflow_spec.status = WorkflowStatus.cancelled
                workflow_spec.set_parameter("cancel_reason", "Workflow definition is None")
                self.tbif.update_workflow(workflow_spec)
                return process_result
            # Scatter workflow: expand template into N parallel child workflows
            if "scatter_definition" in workflow_definition:
                return self.instantiate_scatter_workflow(workflow_spec, workflow_definition["scatter_definition"])
            # initialize
            data_specs = []
            step_specs = []
            now_time = naive_utcnow()
            # Register root outputs
            for output_name, output_dict in workflow_definition["root_outputs"].items():
                data_spec = WFDataSpec()
                data_spec.workflow_id = workflow_spec.workflow_id
                data_spec.source_step_id = None  # to be set when the step producing it starts
                data_spec.name = output_name
                data_spec.target_id = output_dict.get("value")
                data_spec.set_parameter("output_types", output_dict.get("output_types"))
                data_spec.status = WFDataStatus.registered
                data_spec.type = WFDataType.output
                data_spec.flavor = "panda_task"  # FIXME: hardcoded flavor, should be configurable
                data_spec.creation_time = now_time
                data_specs.append(data_spec)
            # Register root inputs (skip list-valued entries — those are scatter input collections
            # already resolved into step scatter_definitions, not individual DDM datasets)
            for input_name, input_target in workflow_definition["root_inputs"].items():
                if isinstance(input_target, list):
                    continue
                data_spec = WFDataSpec()
                data_spec.workflow_id = workflow_spec.workflow_id
                data_spec.name = input_name
                data_spec.target_id = input_target
                data_spec.status = WFDataStatus.registered
                data_spec.type = WFDataType.input
                data_spec.flavor = "ddm_collection"  # FIXME: hardcoded flavor, should be configurable
                data_spec.creation_time = now_time
                data_specs.append(data_spec)
            # collect IDs of all nodes that are sub-nodes of workflow-type nodes; they are
            # registered as part of the child workflow, not as direct steps of this workflow
            sub_node_ids: set[Any] = set()
            for node in workflow_definition["nodes"]:
                if node.get("type") == "workflow":
                    sub_node_ids.update(node.get("sub_nodes") or [])
            # Register steps and their intermediate outputs based on nodes in the definition
            for node in workflow_definition["nodes"]:
                # skip nodes that belong to a nested sub-workflow
                if node["id"] in sub_node_ids:
                    continue
                # FIXME: not yet consider scatter, condition, loop, etc.
                if not (node.get("condition") or node.get("scatter") or node.get("loop")):
                    step_spec = WFStepSpec()
                    step_spec.workflow_id = workflow_spec.workflow_id
                    # Per-scope sequence (starts at 1); falls back to global id for legacy
                    # definitions parsed before member_id existed.
                    member_id = node.get("member_id")
                    step_spec.member_id = member_id if member_id is not None else node["id"]
                    step_spec.name = node["name"]
                    step_spec.status = WFStepStatus.registered
                    is_sub_workflow = node.get("type") == "workflow"
                    if is_sub_workflow:
                        step_spec.type = WFStepType.sub_workflow
                        step_spec.flavor = "sub_workflow"
                    else:
                        step_spec.type = WFStepType.ordinary
                        step_spec.flavor = "panda_task"  # FIXME: hardcoded flavor, should be configurable
                    # step definition
                    step_definition = copy.deepcopy(node)
                    # propagate user name, DN and submitter credentials from workflow to step
                    step_definition["user_name"] = workflow_spec.username
                    step_definition["user_dn"] = workflow_definition.get("user_dn")
                    step_definition["prod_role"] = workflow_definition.get("prod_role", False)
                    step_definition["fqans"] = workflow_definition.get("fqans", [])
                    # resolve inputs and outputs
                    input_data_dict: dict[str, Any] = dict()
                    output_data_dict = dict()
                    for input_target in step_definition.get("inputs", {}).values():
                        if not input_target.get("source"):
                            continue
                        sources = []
                        if isinstance(input_target["source"], list):
                            sources = copy.deepcopy(input_target["source"])
                        else:
                            sources = [input_target["source"]]
                        for source in sources:
                            input_data_dict[source] = {}
                            if input_target.get("requirements", {}).get("requires_complete"):
                                input_data_dict[source]["requires_complete"] = True
                    for output_name, output_value in step_definition.get("outputs", {}).items():
                        output_data_dict[output_name] = output_value.get("value")
                    step_definition["input_data_dict"] = input_data_dict
                    step_definition["output_data_list"] = list(output_data_dict.keys())
                    if is_sub_workflow:
                        child_wf_def = extract_child_workflow_definition(node, workflow_definition["nodes"])
                        if node.get("scatter_inputs"):
                            # Scatter sub-workflow: child_wf_def nodes are the per-iteration template;
                            # wrap in a scatter_definition so the child workflow expands into N children
                            scatter_template = copy.deepcopy(child_wf_def)
                            # Carry the outDS prefix into the template so submit_sub_workflow can
                            # do a single-string replacement to uniquify dataset names per iteration.
                            scatter_template["out_ds_name"] = workflow_definition.get("out_ds_name")
                            # Carry the scatter step's own member_id so each grandchild's dataset
                            # names embed it (e.g. "_001s1_...") alongside the 1-based scatter index.
                            scatter_template["scatter_parent_member_id"] = step_spec.member_id
                            # Replace the scatter template's root_outputs with the child YAML's
                            # resolved outputs (value = actual tail-step output base name,
                            # output_types = types from the YAML outputs spec).  Without this, the
                            # template carries the parent scatter step's pre-baked container name
                            # (e.g. "_000_many_sig_bg_comb") which is never created in Rucio for
                            # panda_task-only grandchild workflows.  submit_sub_workflow will apply
                            # the _s{N} prefix to all dataset-name occurrences via string replace.
                            if node.get("child_root_outputs"):
                                scatter_template["root_outputs"] = node.get("child_root_outputs")
                            child_wf_def = {
                                # Append "_scatter" to distinguish the scatter-intermediate workflow
                                # (which fans out iterations) from both its parent step and the
                                # per-iteration grandchild workflows (named "{this}_0", "{this}_1", …).
                                "workflow_name": f"{child_wf_def.get('workflow_name') or step_spec.name}_scatter",
                                "root_inputs": {},
                                "root_outputs": child_wf_def.get("root_outputs", {}),
                                "scatter_definition": {
                                    "template": scatter_template,
                                    "scatter_inputs": node["scatter_inputs"],
                                    "scatter_mode": node.get("scatter_mode", "zip"),
                                },
                            }
                        else:
                            # Regular (non-scatter) sub-workflow: extract_child_workflow_definition
                            # seeds root_outputs from the parent node's outputs, whose value is this
                            # step's pre-baked name (e.g. "..._002_sig_bg_comb"). The child must
                            # instead expose its actual tail-step output (e.g. "combine/outDS" ->
                            # "..._002_006_combine" with output_types), so the child workflow produces
                            # a real dataset that apply_sub_workflow_outputs can wrap in the pre-baked
                            # container. Without this the child's root output == the parent's name,
                            # combine_targets finds nothing to combine, and the container is never
                            # created -> downstream step fails with "unknown input dataset". Mirrors
                            # the scatter branch above.
                            if node.get("child_root_outputs"):
                                child_wf_def["root_outputs"] = node.get("child_root_outputs")
                        step_definition["child_workflow_definition"] = child_wf_def
                    step_spec.definition_json_map = step_definition
                    step_spec.creation_time = now_time
                    step_specs.append(step_spec)
                    # intermediate outputs of the step
                    for output_data_name in output_data_dict.keys():
                        if output_data_name not in workflow_definition["root_outputs"]:
                            data_spec = WFDataSpec()
                            data_spec.workflow_id = workflow_spec.workflow_id
                            data_spec.source_step_id = None  # to be set when step starts
                            data_spec.name = output_data_name
                            data_spec.target_id = output_data_dict[output_data_name]
                            data_spec.set_parameter("output_types", step_definition.get("output_types", []))
                            data_spec.status = WFDataStatus.registered
                            data_spec.type = WFDataType.mid
                            data_spec.flavor = "panda_task"  # FIXME: hardcoded flavor, should be configurable
                            data_spec.creation_time = now_time
                            data_specs.append(data_spec)
            # Update status to starting
            workflow_spec.status = WorkflowStatus.starting
            # Upsert DB
            upsert_ret = self.tbif.upsert_workflow_entities(
                workflow_spec.workflow_id,
                actions_dict={"workflow": "update", "steps": "insert", "data": "insert"},
                workflow_spec=workflow_spec,
                step_specs=step_specs,
                data_specs=data_specs,
            )
            if upsert_ret is None:
                process_result.message = "Failed to upsert workflow entities into DB"
                tmp_log.error(f"{process_result.message}")
                return process_result
            process_result.success = True
            process_result.new_status = workflow_spec.status
            tmp_log.info(f"Done, inserted {len(step_specs)} steps and {len(data_specs)} data, status={workflow_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_workflow_starting(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in starting status
        To start the steps in the workflow

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_starting <workflow_id={workflow_spec.workflow_id}>")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.starting:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.starting} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Process data specs first
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_spec.workflow_id, status_exclusion_list=list(WFDataStatus.terminated_statuses))
            if data_specs:
                self.process_datas(data_specs)
            # Get steps in registered status
            required_step_statuses = list(WFStepStatus.to_advance_step_statuses)
            over_advanced_step_statuses = list(WFStepStatus.after_starting_uninterrupted_statuses)
            step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id, status_filter_list=required_step_statuses)
            over_advanced_step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id, status_filter_list=over_advanced_step_statuses)
            if not step_specs:
                # Check if all steps are already in final statuses (e.g., all closed or cancelled)
                all_step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id)
                if all_step_specs and all(s.status in WFStepStatus.final_statuses for s in all_step_specs):
                    workflow_spec.status = WorkflowStatus.running
                    workflow_spec.start_time = naive_utcnow()
                    self.tbif.update_workflow(workflow_spec)
                    process_result.success = True
                    process_result.new_status = workflow_spec.status
                    tmp_log.info(f"All steps already in final status; advanced to status={workflow_spec.status}")
                    return process_result
                process_result.message = "No step in required status; skipped"
                tmp_log.warning(f"{process_result.message}")
                return process_result
            if over_advanced_step_specs:
                process_result.message = "Some steps are not in required status; force to advance the workflow"
                tmp_log.warning(f"{process_result.message}")
                # Advance the workflow to running directly
                workflow_spec.status = WorkflowStatus.running
                workflow_spec.start_time = naive_utcnow()
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"Done, forced advanced to status={workflow_spec.status}")
                return process_result
            # Get data spec map of the workflow
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_spec.workflow_id)
            data_spec_map = {data_spec.name: data_spec for data_spec in data_specs}
            # Process steps
            steps_status_stats = self.process_steps(step_specs, data_spec_map=data_spec_map)
            # Update workflow status to running if any of step is starting
            now_time = naive_utcnow()
            if steps_status_stats["processed"].get(WFStepStatus.starting):
                workflow_spec.status = WorkflowStatus.running
                workflow_spec.start_time = now_time
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"Done, advanced to status={workflow_spec.status}")
            else:
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                tmp_log.info(f"Done, status remains {workflow_spec.status}")
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def are_all_outputs_good(self, output_data_spec_map: dict[str, WFDataSpec]) -> bool | None:
        """
        Check whether every output datum of a workflow has reached a good final status

        Args:
            output_data_spec_map (dict): Map of data name to the workflow's output data specs

        Returns:
            bool | None: True when every output is good, False when at least one is not, and None
                when the workflow declares no output at all, so that a caller can tell "nothing to
                wait for" apart from "all good"
        """
        all_outputs_good = None
        for output_data_spec in output_data_spec_map.values():
            if output_data_spec.status in WFDataStatus.good_output_statuses:
                if all_outputs_good is None:
                    all_outputs_good = True
            else:
                return False
        return all_outputs_good

    def record_steps_final_time(self, workflow_spec: WorkflowSpec, now_time: datetime) -> int:
        """
        Record when the steps of a workflow were first seen all final and report how long ago

        The timestamp is kept on the workflow rather than derived from the steps, because a step
        that is retried leaves and re-enters a final status and the grace period should restart
        with it. The caller persists the workflow, so nothing is written here.

        Args:
            workflow_spec (WorkflowSpec): The workflow whose steps have all finished
            now_time (datetime): Time of this processing cycle

        Returns:
            int: Seconds since the steps were first seen all final; 0 on the first cycle
        """
        steps_final_time = workflow_spec.get_parameter(STEPS_FINAL_TIME_PARAM)
        if not steps_final_time:
            workflow_spec.set_parameter(STEPS_FINAL_TIME_PARAM, now_time.isoformat())
            return 0
        try:
            return max(int((now_time - datetime.fromisoformat(steps_final_time)).total_seconds()), 0)
        except Exception:
            # an unparsable value would otherwise hold the workflow in running for good
            workflow_spec.set_parameter(STEPS_FINAL_TIME_PARAM, now_time.isoformat())
            return 0

    def settle_pending_outputs(self, tmp_log: LogWrapper, output_data_spec_map: dict[str, WFDataSpec], now_time: datetime) -> None:
        """
        Move a finished workflow's outstanding output data to their final status

        Called only once the grace period for the outputs has run out, so every status changed here
        is one that was expected to advance on its own and did not. Each is logged as a warning,
        since it means the output was declared final without having been observed complete.

        Args:
            tmp_log (LogWrapper): Logger of the calling workflow transition
            output_data_spec_map (dict): Map of data name to the workflow's output data specs
            now_time (datetime): Time of this processing cycle
        """
        for output_data_name, output_data_spec in output_data_spec_map.items():
            original_status = output_data_spec.status
            if original_status in WFDataStatus.terminated_statuses:
                continue
            if original_status in WFDataStatus.generating_statuses:
                output_data_spec.status = WFDataStatus.done_generated
            elif original_status in WFDataStatus.waiting_statuses:
                output_data_spec.status = WFDataStatus.done_waited
            else:
                # Not a status an output of a finished workflow can be settled from: it never got
                # as far as being generated or waited for, so there is no final status that would
                # be true of it. Left as it is and reported instead of being given one.
                tmp_log.warning(f"output data {output_data_name} is still in {original_status} after the grace period; left as it is")
                continue
            output_data_spec.end_time = now_time
            output_data_spec.check_time = now_time
            self.tbif.update_workflow_data(output_data_spec)
            tmp_log.warning(
                f"output data {output_data_name} did not reach a final status on its own; settled from {original_status} to {output_data_spec.status}"
            )

    def process_workflow_running(self, workflow_spec: WorkflowSpec) -> WorkflowProcessResult:
        """
        Process a workflow in running status
        To monitor the steps in the workflow

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process

        Returns:
            WorkflowProcessResult: The result of processing the workflow
        """
        tmp_log = LogWrapper(logger, f"process_workflow_running <workflow_id={workflow_spec.workflow_id}>")
        # tmp_log.debug("Start")
        # Initialize
        process_result = WorkflowProcessResult()
        # Check status
        if workflow_spec.status != WorkflowStatus.running:
            process_result.message = f"Workflow status changed unexpectedly from {WorkflowStatus.running} to {workflow_spec.status}; skipped"
            tmp_log.warning(f"{process_result.message}")
            return process_result
        # Process
        try:
            # Process data specs first
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_spec.workflow_id, status_exclusion_list=list(WFDataStatus.terminated_statuses))
            if data_specs:
                self.process_datas(data_specs)
            # Get steps
            step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id)
            if not step_specs:
                process_result.message = "No step in required status; skipped"
                tmp_log.warning(f"{process_result.message}")
                return process_result
            # Get data spec map of the workflow
            data_specs = self.tbif.get_data_of_workflow(workflow_id=workflow_spec.workflow_id)
            data_spec_map = {data_spec.name: data_spec for data_spec in data_specs}
            output_data_spec_map = {data_spec.name: data_spec for data_spec in data_specs if data_spec.type == WFDataType.output}
            # Check if all output data are good
            all_outputs_good = self.are_all_outputs_good(output_data_spec_map)
            if all_outputs_good is True:
                # All outputs are good, mark the workflow as done
                workflow_spec.status = WorkflowStatus.done
                workflow_spec.end_time = naive_utcnow()
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"Done, all output data are good; advanced to status={workflow_spec.status}")
                return process_result
            # Process each step
            steps_status_stats = self.process_steps(step_specs, data_spec_map=data_spec_map)
            # Update workflow status by steps
            now_time = naive_utcnow()
            processed_steps_stats = steps_status_stats["processed"]
            all_steps_final = (
                steps_status_stats["n_processed"] > 0
                and steps_status_stats["n_processed"] == len(step_specs)
                and all(status in WFStepStatus.final_statuses for status in processed_steps_stats)
            )
            if processed_steps_stats and (processed_steps_stats.get(WFStepStatus.failed) or processed_steps_stats.get(WFStepStatus.cancelled)):
                # The list read at the top of this method is pre-cycle, since process_steps works
                # on freshly locked copies and never writes back into it. Both the reason and the
                # cleanup have to describe the workflow as it is now, so the steps are read again.
                fresh_step_specs = self.tbif.get_steps_of_workflow(workflow_id=workflow_spec.workflow_id) or []
                fail_reason = self.describe_workflow_failure(fresh_step_specs)
                # Stop whatever is still running before the workflow is marked failed. The order
                # matters: an exception in the cleanup returns through the handler below with the
                # workflow still running and its check_time untouched, so the next cycle selects it
                # again and retries, skipping what was already cancelled. Marking it failed first
                # would leave it final with some targets killed and the rest orphaned for good.
                uncancelled_step_ids = self.cancel_unfinished_steps(workflow_spec, fresh_step_specs, f"{fail_reason}; cancelled with the workflow", tmp_log)
                workflow_spec.set_parameter(WORKFLOW_FAIL_REASON_PARAM, fail_reason)
                if uncancelled_step_ids:
                    # The workflow is failed regardless. Holding it back would re-enter this branch
                    # every cycle and re-send kills with nothing to end the repetition, since the
                    # step that failed stays failed.
                    tmp_log.error(f"Could not cancel steps {uncancelled_step_ids}; failing the workflow anyway")
                    workflow_spec.set_parameter(UNCANCELLED_STEPS_PARAM, uncancelled_step_ids)
                # mark workflow as failed
                tmp_log.warning("workflow failed due to some steps failed or cancelled")
                workflow_spec.status = WorkflowStatus.failed
                workflow_spec.end_time = now_time
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"Done, advanced to status={workflow_spec.status}")
            elif all_steps_final:
                # Every step has finished with no failures. The outputs can still be catching up,
                # so wait for them rather than finishing with a non-terminal output datum: once
                # this workflow is done it leaves active_statuses and is never processed again,
                # which would freeze that datum for good. process_steps may itself have advanced
                # outputs (a sub-workflow step applies its child's), so the check is redone here.
                all_outputs_good = self.are_all_outputs_good(output_data_spec_map)
                waited_sec = self.record_steps_final_time(workflow_spec, now_time)
                if all_outputs_good is False and waited_sec < OUTPUT_SETTLE_GRACE_SEC:
                    workflow_spec.check_time = now_time
                    self.tbif.update_workflow(workflow_spec)
                    process_result.success = True
                    tmp_log.info(
                        f"All steps in final status but some output data are not; waited {waited_sec}s of {OUTPUT_SETTLE_GRACE_SEC}s, status remains {workflow_spec.status}"
                    )
                    return process_result
                if all_outputs_good is False:
                    # The grace period is over. The outputs are settled so the workflow can finish
                    # without leaving a datum that nothing will ever process again.
                    self.settle_pending_outputs(tmp_log, output_data_spec_map, now_time)
                # All steps are in final statuses with no failures; mark workflow as done
                workflow_spec.status = WorkflowStatus.done
                workflow_spec.end_time = now_time
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                process_result.new_status = workflow_spec.status
                tmp_log.info(f"All steps in final status; advanced to status={workflow_spec.status}")
            else:
                workflow_spec.check_time = now_time
                self.tbif.update_workflow(workflow_spec)
                process_result.success = True
                tmp_log.info(f"Done, status remains {workflow_spec.status}")
                if (changed_steps_stats := steps_status_stats["changed"]) and changed_steps_stats.get(WFStepStatus.done):
                    # Some steps changed to done; signal for immediate re-check
                    process_result.immediate_recheck = True
        except Exception as e:
            process_result.message = f"Got error {str(e)}"
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return process_result

    def process_workflow(self, workflow_spec: WorkflowSpec, by: str = "dog") -> tuple[WorkflowProcessResult, WorkflowSpec]:
        """
        Process a workflow based on its current status

        Args:
            workflow_spec (WorkflowSpec): The workflow specification to process
            by (str): The entity processing the workflow

        Returns:
            WorkflowProcessResult: The result of processing the workflow
            WorkflowSpec: The updated workflow specification
        """
        tmp_log = LogWrapper(logger, f"process_workflow <workflow_id={workflow_spec.workflow_id}> by={by}")
        tmp_log.debug(f"Start, current status={workflow_spec.status}")
        # Initialize
        process_result = WorkflowProcessResult()
        # Process based on status
        match workflow_spec.status:
            case WorkflowStatus.registered:
                process_result = self.process_workflow_registered(workflow_spec)
            case WorkflowStatus.parsed:
                process_result = self.process_workflow_parsed(workflow_spec)
            case WorkflowStatus.checking:
                process_result = self.process_workflow_checking(workflow_spec)
            case WorkflowStatus.checked:
                process_result = self.process_workflow_checked(workflow_spec)
            case WorkflowStatus.starting:
                process_result = self.process_workflow_starting(workflow_spec)
            case WorkflowStatus.running:
                process_result = self.process_workflow_running(workflow_spec)
            case _:
                process_result.message = f"Workflow status {workflow_spec.status} is not handled in this context; skipped"
                tmp_log.warning(f"{process_result.message}")
        return process_result, workflow_spec

    def _recheck_until_stable(self, workflow_spec: WorkflowSpec, tmp_res: WorkflowProcessResult) -> tuple[WorkflowProcessResult, WorkflowSpec]:
        """
        Repeatedly re-process a workflow while it keeps advancing through transient statuses or
        explicitly requests an immediate re-check, so a chain of transitions resolves within a
        single processing cycle instead of waiting for the next one.

        Args:
            workflow_spec (WorkflowSpec): The workflow specification, already processed once.
            tmp_res (WorkflowProcessResult): The result of the initial process_workflow call.

        Returns:
            WorkflowProcessResult: The result of the last process_workflow call.
            WorkflowSpec: The updated workflow specification.
        """
        for _ in range(MAX_PROCESSING_LOOPS):
            prev_status = workflow_spec.status
            if prev_status not in WorkflowStatus.transient_statuses and not (tmp_res and tmp_res.immediate_recheck):
                break
            # For changes into transient status or explicit re-check request, process immediately in the loop again
            tmp_res, workflow_spec = self.process_workflow(workflow_spec)
            if workflow_spec.status == prev_status and not (tmp_res and tmp_res.immediate_recheck):
                break  # no progress made, stop retrying
        return tmp_res, workflow_spec

    # ---- Process all workflows -------------------------------------

    def process_active_workflows(self) -> Dict[str, Any]:
        """
        Process all active workflows in the system

        Returns:
            Dict: Statistics of the processing results
        """
        tmp_log = LogWrapper(logger, "process_active_workflows")
        # tmp_log.debug("Start")
        # Initialize
        # counters keyed by status name alongside plain totals, so the values are not uniform
        workflows_status_stats: dict[str, Any] = {"n_workflows": 0, "changed": {}, "unchanged": {}, "processed": {}, "n_processed": 0}
        try:
            # Query active workflows to process
            workflow_specs = self.tbif.query_workflows(status_filter_list=WorkflowStatus.active_statuses, check_interval_sec=WORKFLOW_CHECK_INTERVAL_SEC)
            n_workflows = len(workflow_specs)
            tmp_log.debug(f"Got {n_workflows} workflows to process")
            if n_workflows == 0:
                tmp_log.info("Done, no workflow to process")
                return workflows_status_stats
            # Process each workflow
            for workflow_spec in workflow_specs:
                with self.workflow_lock(workflow_spec.workflow_id) as locked_workflow_spec:
                    if locked_workflow_spec is None:
                        tmp_log.warning(f"Failed to acquire lock for workflow_id={workflow_spec.workflow_id}; skipped")
                        continue
                    workflow_spec = locked_workflow_spec
                    orig_status = workflow_spec.status
                    # Process the workflow
                    tmp_res, workflow_spec = self.process_workflow(workflow_spec)
                    tmp_res, workflow_spec = self._recheck_until_stable(workflow_spec, tmp_res)
                    if tmp_res and tmp_res.success:
                        # update stats
                        if tmp_res.new_status and workflow_spec.status != orig_status:
                            workflows_status_stats["changed"].setdefault(workflow_spec.status, 0)
                            workflows_status_stats["changed"][workflow_spec.status] += 1
                        else:
                            workflows_status_stats["unchanged"].setdefault(workflow_spec.status, 0)
                            workflows_status_stats["unchanged"][workflow_spec.status] += 1
                        workflows_status_stats["processed"].setdefault(workflow_spec.status, 0)
                        workflows_status_stats["processed"][workflow_spec.status] += 1
                        workflows_status_stats["n_processed"] += 1
            workflows_status_stats["n_workflows"] = n_workflows
            tmp_log.info(
                f"Done, processed {workflows_status_stats['n_processed']}/{n_workflows} workflows, unchanged: {workflows_status_stats['unchanged']}, changed: {workflows_status_stats['changed']}"
            )
        except Exception:
            tmp_log.error(f"Got error ; {traceback.format_exc()}")
        return workflows_status_stats
