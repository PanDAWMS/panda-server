import copy
import datetime
import gc
import os
import random
import re
import socket
import time
import traceback
from multiprocessing.connection import Connection
from typing import TYPE_CHECKING, Any, Sequence
from urllib.parse import unquote

from pandacommon.pandalogger.PandaLogger import PandaLogger
from pandacommon.pandautils.PandaUtils import naive_utcnow

from pandajedi.jediconfig import jedi_config
from pandajedi.jedicore import Interaction
from pandajedi.jedicore.MsgWrapper import MsgWrapper
from pandajedi.jedicore.ThreadUtils import (
    ListWithLock,
    MapWithLock,
    ThreadPool,
    WorkerThread,
)
from pandajedi.jedirefine import RefinerUtils
from pandaserver.brokerage.SiteMapper import SiteMapper
from pandaserver.dataservice import DataServiceUtils
from pandaserver.dataservice.DataServiceUtils import select_scope
from pandaserver.srvcore import CoreUtils
from pandaserver.taskbuffer import EventServiceUtils, JobUtils
from pandaserver.taskbuffer.FileSpec import FileSpec
from pandaserver.taskbuffer.InputChunk import InputChunk, SubChunk
from pandaserver.taskbuffer.JediDatasetSpec import JediDatasetSpec
from pandaserver.taskbuffer.JediFileSpec import JediFileSpec
from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec
from pandaserver.taskbuffer.JobSpec import JobSpec
from pandaserver.taskbuffer.ResourceSpec import ResourceSpec
from pandaserver.taskbuffer.SiteSpec import SiteSpec
from pandaserver.taskbuffer.WorkQueue import WorkQueue
from pandaserver.userinterface import Client as PandaClient

from .JediKnight import JediKnight
from .JobBroker import JobBroker
from .JobSplitter import JobSplitter, SiteChunks
from .JobThrottler import JobThrottler
from .TaskSetupper import TaskSetupper

if TYPE_CHECKING:
    from pandajedi.jedicore.JediTaskBuffer import JediTaskBuffer
    from pandajedi.jedicore.JediTaskBufferInterface import JediTaskBufferInterface
    from pandajedi.jediddm.DDMInterface import DDMInterface

logger = PandaLogger().getLogger(__name__.split(".")[-1])


# exceptions
class UnresolvedParam(Exception):
    pass


# time profile level
TIME_PROFILE_OFF = 0
TIME_PROFILE_ON = 1
TIME_PROFILE_DEEP = 2


# get parameters to get tasks
def get_params_to_get_tasks(
    taskBufferIF: "JediTaskBufferInterface | JediTaskBuffer",
    paramsToGetTasks: dict[str, dict[str, dict[str, dict[str, dict[str, int]]]]],
    vo: str,
    prodSourceLabel: str,
    queueName: str,
    cloudName: str | None,
) -> dict[str, Any]:
    """Resolve `nFiles` and `nTasks` for a VO/label/queue/cloud combination.

    The function lazily builds and reuses `paramsToGetTasks`, a caller-owned cache
    parsed from `jedi_config.jobgen.{nFiles,nTasks}PerGroup`, and applies the
    same wildcard precedence as the legacy implementation (`any` fallback at each
    level). Finally, queue-specific overrides from the config table are applied.

    Args:
        taskBufferIF: TaskBuffer interface used to fetch config-table overrides.
        paramsToGetTasks: Mutable cache map shared by the caller.
        vo: VO name.
        prodSourceLabel: Production source label.
        queueName: Work queue name.
        cloudName: Cloud name.

    Returns:
        A map with resolved values for `nFiles` and `nTasks`.
    """

    paramsList = ["nFiles", "nTasks"]
    # get group specified params
    if not paramsToGetTasks:
        # loop over all params
        for paramName in paramsList:
            paramsToGetTasks[paramName] = {}
            configParamName = paramName + "PerGroup"
            # check if param is defined in config
            if hasattr(jedi_config.jobgen, configParamName):
                tmpConfParams = getattr(jedi_config.jobgen, configParamName)
                for item in tmpConfParams.split(","):
                    # decompose config params
                    try:
                        tmpVOs, tmpProdSourceLabels, tmpQueueNames, tmpCloudNames, nXYZ = item.split(":")
                        # loop over all VOs
                        for tmpVO in tmpVOs.split("|"):
                            if tmpVO == "":
                                tmpVO = "any"
                            paramsToGetTasks[paramName][tmpVO] = {}
                            # loop over all labels
                            for tmpProdSourceLabel in tmpProdSourceLabels.split("|"):
                                if tmpProdSourceLabel == "":
                                    tmpProdSourceLabel = "any"
                                paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel] = {}
                                # loop over all queues
                                for tmpQueueName in tmpQueueNames.split("|"):
                                    if tmpQueueName == "":
                                        tmpQueueName = "any"
                                    paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel][tmpQueueName] = {}
                                    for tmpCloudName in tmpCloudNames.split("|"):
                                        if tmpCloudName == "":
                                            tmpCloudName = "any"
                                        # add
                                        paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel][tmpQueueName][tmpCloudName] = int(nXYZ)
                    except Exception:
                        pass
    # make return
    retMap = {}
    for paramName in paramsList:
        # set default
        retMap[paramName] = getattr(jedi_config.jobgen, paramName)
        if paramName in paramsToGetTasks:
            # check VO
            if vo in paramsToGetTasks[paramName]:
                tmpVO = vo
            elif "any" in paramsToGetTasks[paramName]:
                tmpVO = "any"
            else:
                continue
            # check label
            if prodSourceLabel in paramsToGetTasks[paramName][tmpVO]:
                tmpProdSourceLabel = prodSourceLabel
            elif "any" in paramsToGetTasks[paramName][tmpVO]:
                tmpProdSourceLabel = "any"
            else:
                continue
            # check queue
            if queueName in paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel]:
                tmpQueueName = queueName
            elif "any" in paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel]:
                tmpQueueName = "any"
            else:
                continue
            # check cloud
            if cloudName in paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel][tmpQueueName]:
                tmpCloudName = cloudName
            else:
                tmpCloudName = "any"
            # set
            retMap[paramName] = paramsToGetTasks[paramName][tmpVO][tmpProdSourceLabel][tmpQueueName][tmpCloudName]
    # get from config table
    nFiles = taskBufferIF.getConfigValue("jobgen", f"NFILES_{queueName}", "jedi", vo)
    if nFiles is not None:
        retMap["nFiles"] = nFiles
    nTasks = taskBufferIF.getConfigValue("jobgen", f"NTASKS_{queueName}", "jedi", vo)
    if nTasks is not None:
        retMap["nTasks"] = nTasks
    # return
    return retMap


# worker class to generate jobs
class JobGenerator(JediKnight):
    # constructor
    def __init__(
        self,
        commuChannel: Connection,
        taskBufferIF: "JediTaskBufferInterface",
        ddmIF: "DDMInterface",
        vos: str | list[str] | None,
        prodSourceLabels: str | list[str] | None,
        cloudList: list[str | None],
        withThrottle: bool = True,
        execJobs: bool = True,
        loopCycle_cust: int | None = None,
        test_mode: bool = False,
    ) -> None:
        JediKnight.__init__(self, commuChannel, taskBufferIF, ddmIF, logger)
        self.vos = self.parseInit(vos)
        self.prodSourceLabels = self.parseInit(prodSourceLabels)
        self.pid = f"{socket.getfqdn().split('.')[0]}-{os.getpid()}_{os.getpgrp()}-gen"
        self.cloudList = cloudList
        self.withThrottle = withThrottle
        self.execJobs = execJobs
        self.loopCycle_cust = loopCycle_cust
        self.paramsToGetTasks: dict[str, dict[str, dict[str, dict[str, dict[str, int]]]]] = {}
        self.test_mode = test_mode

    # main
    def start(self) -> None:
        # start base class
        # JediKnight.start(self)
        # global thread pool
        globalThreadPool = ThreadPool()

        # probability of running inactive gshare rtype combinations
        try:
            inactive_poll_probability = jedi_config.jobgen.inactive_poll_probability
        except AttributeError:
            inactive_poll_probability = 0.25

        # go into main loop
        while True:
            startTime = naive_utcnow()
            tmpLog = MsgWrapper(logger)
            try:
                tmpLog.debug("start")
                # get SiteMapper
                siteMapper = self.taskBufferIF.get_site_mapper()
                tmpLog.debug("got siteMapper")
                # get work queue mapper
                workQueueMapper = self.taskBufferIF.getWorkQueueMap()
                tmpLog.debug("got workQueueMapper")
                # get resource types
                resource_types = self.taskBufferIF.load_resource_types()
                if not resource_types:
                    raise RuntimeError("failed to get resource types")
                tmpLog.debug("got resource types")
                # get Throttle
                throttle = JobThrottler(self.vos, self.prodSourceLabels)
                throttle.initializeMods(self.taskBufferIF)
                tmpLog.debug("got Throttle")
                # get TaskSetupper
                taskSetupper = TaskSetupper(self.vos, self.prodSourceLabels)
                taskSetupper.initializeMods(self.taskBufferIF, self.ddmIF)
                # loop over all vos
                tmpLog.debug("go into loop")
                for vo in self.vos:
                    # get the active gshare rtypes combinations in order to reduce polling frequency on unused combinations
                    active_gshare_rtypes = self.taskBufferIF.get_active_gshare_rtypes(vo)

                    # check if job submission is enabled
                    isUP = self.taskBufferIF.getConfigValue("jobgen", "JOB_SUBMISSION", "jedi", vo)
                    if isUP is False:
                        tmpLog.debug(f"job submission is disabled for VO={vo}")
                        continue
                    # loop over all sourceLabels
                    for prodSourceLabel in self.prodSourceLabels:
                        # loop over all clouds
                        random.shuffle(self.cloudList)
                        workQueueList = workQueueMapper.getAlignedQueueList(vo, prodSourceLabel)
                        for cloudName in self.cloudList:
                            tmpLog.debug(f"{len(workQueueList)} workqueues for vo:{vo} label:{prodSourceLabel}")
                            for workQueue in workQueueList:
                                for resource_type in resource_types:
                                    workqueue_name_nice = "_".join(workQueue.queue_name.split(" "))
                                    cycleStr = "pid={0} vo={1} cloud={2} queue={3} ( id={4} ) label={5} resource_type={6}".format(
                                        self.pid, vo, cloudName, workqueue_name_nice, workQueue.queue_id, prodSourceLabel, resource_type.resource_name
                                    )
                                    tmpLog_inner = MsgWrapper(logger, cycleStr)

                                    # reduce the polling frequency on unused combinations
                                    active = (
                                        workQueue.queue_name in active_gshare_rtypes
                                        and resource_type.resource_name in active_gshare_rtypes[workQueue.queue_name]
                                    )
                                    if active_gshare_rtypes and not active:
                                        if random.uniform(0, 1) > inactive_poll_probability:
                                            tmpLog_inner.debug(f"skipping {cycleStr} due to inactivity")
                                            continue

                                    tmpLog_inner.debug(f"start {cycleStr}")
                                    # check if to lock
                                    lockFlag = self.toLockProcess(vo, prodSourceLabel, workQueue.queue_name, cloudName)
                                    flagLocked = False
                                    if lockFlag:
                                        tmpLog_inner.debug("check if to lock")
                                        # lock
                                        flagLocked = self.taskBufferIF.lockProcess_JEDI(
                                            vo=vo,
                                            prodSourceLabel=prodSourceLabel,
                                            cloud=cloudName,
                                            workqueue_id=workQueue.queue_id,
                                            resource_name=resource_type.resource_name,
                                            component=None,
                                            pid=self.pid,
                                        )
                                        if not flagLocked:
                                            tmpLog_inner.debug("skip since locked by another process")
                                            continue

                                    # throttle
                                    tmpLog_inner.debug(f"check throttle with {throttle.getClassName(vo, prodSourceLabel)}")
                                    try:
                                        tmpSt, thrFlag = throttle.toBeThrottled(vo, prodSourceLabel, cloudName, workQueue, resource_type.resource_name)
                                    except Exception as e:
                                        tmpLog_inner.error(f"throttler failed with {type(e)} {e}")
                                        tmpLog_inner.error(f"throttler failed with traceback {traceback.format_exc()}")
                                        raise RuntimeError("crashed when checking throttle")
                                    if tmpSt != self.SC_SUCCEEDED:
                                        raise RuntimeError("failed to check throttle")
                                    mergeUnThrottled = None
                                    if thrFlag is True:
                                        if flagLocked:
                                            tmpLog_inner.debug("throttled")
                                            self.taskBufferIF.unlockProcess_JEDI(
                                                vo=vo,
                                                prodSourceLabel=prodSourceLabel,
                                                cloud=cloudName,
                                                workqueue_id=workQueue.queue_id,
                                                resource_name=resource_type.resource_name,
                                                component=None,
                                                pid=self.pid,
                                            )
                                            continue
                                    elif thrFlag is False:
                                        pass
                                    else:
                                        # leveled flag
                                        mergeUnThrottled = not throttle.mergeThrottled(vo, workQueue.queue_type, thrFlag)
                                        if not mergeUnThrottled:
                                            tmpLog_inner.debug("throttled including merge")
                                            if flagLocked:
                                                self.taskBufferIF.unlockProcess_JEDI(
                                                    vo=vo,
                                                    prodSourceLabel=prodSourceLabel,
                                                    cloud=cloudName,
                                                    workqueue_id=workQueue.queue_id,
                                                    resource_name=resource_type.resource_name,
                                                    component=None,
                                                    pid=self.pid,
                                                )
                                                continue
                                        else:
                                            tmpLog_inner.debug("only merge is unthrottled")

                                    tmpLog_inner.debug(f"minPriority={throttle.minPriority} maxNumJobs={throttle.maxNumJobs}")
                                    # get typical number of files
                                    typicalNumFilesMap = self.taskBufferIF.getTypicalNumInput_JEDI(vo, prodSourceLabel, workQueue, useResultCache=600)
                                    if typicalNumFilesMap is None:
                                        raise RuntimeError("failed to get typical number of files")
                                    # get params
                                    tmpParamsToGetTasks = get_params_to_get_tasks(
                                        self.taskBufferIF, self.paramsToGetTasks, vo, prodSourceLabel, workQueue.queue_name, cloudName
                                    )
                                    nTasksToGetTasks = tmpParamsToGetTasks["nTasks"]
                                    nFilesToGetTasks = tmpParamsToGetTasks["nFiles"]
                                    tmpLog_inner.debug(f"nTasks={nTasksToGetTasks} nFiles={nFilesToGetTasks} to get tasks")
                                    # get number of tasks to generate new jumbo jobs
                                    numTasksWithRunningJumbo = self.taskBufferIF.getNumTasksWithRunningJumbo_JEDI(vo, prodSourceLabel, cloudName, workQueue)
                                    if not self.withThrottle:
                                        numTasksWithRunningJumbo = 0
                                    maxNumTasksWithRunningJumbo = 50
                                    if numTasksWithRunningJumbo < maxNumTasksWithRunningJumbo:
                                        numNewTaskWithJumbo = maxNumTasksWithRunningJumbo - numTasksWithRunningJumbo
                                        if numNewTaskWithJumbo < 0:
                                            numNewTaskWithJumbo = 0
                                    else:
                                        numNewTaskWithJumbo = 0
                                    # release lock when lack of jobs
                                    lackOfJobs = False
                                    if thrFlag is False and flagLocked and throttle.lackOfJobs:
                                        tmpLog_inner.debug(f"unlock {cycleStr} for multiple processes to quickly fill the queue until nQueueLimit is reached")
                                        self.taskBufferIF.unlockProcess_JEDI(
                                            vo=vo,
                                            prodSourceLabel=prodSourceLabel,
                                            cloud=cloudName,
                                            workqueue_id=workQueue.queue_id,
                                            resource_name=resource_type.resource_name,
                                            component=None,
                                            pid=self.pid,
                                        )
                                        lackOfJobs = True
                                    # get the list of input
                                    tmpList = self.taskBufferIF.getTasksToBeProcessed_JEDI(
                                        self.pid,
                                        vo,
                                        workQueue,
                                        prodSourceLabel,
                                        cloudName,
                                        nTasks=nTasksToGetTasks,
                                        nFiles=nFilesToGetTasks,
                                        minPriority=throttle.minPriority,
                                        maxNumJobs=throttle.maxNumJobs,
                                        typicalNumFilesMap=typicalNumFilesMap,
                                        mergeUnThrottled=mergeUnThrottled,
                                        numNewTaskWithJumbo=numNewTaskWithJumbo,
                                        resource_name=resource_type.resource_name,
                                        excluded_sites=getattr(throttle, "excluded_sites", None) or None,
                                    )
                                    if tmpList is None:
                                        # failed
                                        tmpLog_inner.error("failed to get the list of input chunks to generate jobs")
                                    else:
                                        tmpLog_inner.debug(f"got {len(tmpList)} input tasks")
                                        if len(tmpList) != 0:
                                            # put to a locked list
                                            inputList = ListWithLock(tmpList)
                                            # make thread pool
                                            threadPool = ThreadPool()
                                            # make lock if necessary
                                            if lockFlag:
                                                liveCounter = MapWithLock()
                                            else:
                                                liveCounter = None
                                            # make list for brokerage lock
                                            brokerageLockIDs = ListWithLock([])
                                            # make workers
                                            nWorker = jedi_config.jobgen.nWorkers
                                            for iWorker in range(nWorker):
                                                thr = JobGeneratorThread(
                                                    inputList,
                                                    threadPool,
                                                    self.taskBufferIF,
                                                    self.ddmIF,
                                                    siteMapper,
                                                    self.execJobs,
                                                    taskSetupper,
                                                    self.pid,
                                                    workQueue,
                                                    resource_type.resource_name,
                                                    cloudName,
                                                    liveCounter,
                                                    brokerageLockIDs,
                                                    lackOfJobs,
                                                    resource_types,
                                                    test_mode=self.test_mode,
                                                )
                                                globalThreadPool.add(thr)
                                                thr.start()
                                            # join
                                            tmpLog_inner.debug("try to join")
                                            threadPool.join(60 * 10)
                                            # unlock locks made by brokerage
                                            for brokeragelockID in brokerageLockIDs:
                                                self.taskBufferIF.unlockProcessWithPID_JEDI(
                                                    vo, prodSourceLabel, workQueue.queue_name, resource_type.resource_name, brokeragelockID, True
                                                )
                                            tmpLog_inner.debug(f"dump one-time pool : {threadPool.dump()} remTasks={inputList.dump()}")
                                    # unlock
                                    self.taskBufferIF.unlockProcess_JEDI(
                                        vo=vo,
                                        prodSourceLabel=prodSourceLabel,
                                        cloud=cloudName,
                                        workqueue_id=workQueue.queue_id,
                                        resource_name=resource_type.resource_name,
                                        component=None,
                                        pid=self.pid,
                                    )
            except Exception as e:
                tmpLog.error(f"failed in {self.__class__.__name__}.start() with {type(e).__name__}:{e} {traceback.format_exc()}")
            # unlock just in case
            try:
                for vo in self.vos:
                    for prodSourceLabel in self.prodSourceLabels:
                        for cloudName in self.cloudList:
                            for workQueue in workQueueList:
                                self.taskBufferIF.unlockProcess_JEDI(
                                    vo=vo,
                                    prodSourceLabel=prodSourceLabel,
                                    cloud=cloudName,
                                    workqueue_id=workQueue.queue_id,
                                    resource_name=resource_type.resource_name,
                                    component=None,
                                    pid=self.pid,
                                )
            except Exception:
                pass
            try:
                # clean up global thread pool
                globalThreadPool.clean()
                # dump
                tmpLog.debug(f"dump global pool : {globalThreadPool.dump()}")
            except Exception as e:
                tmpLog.error(f"failed to dump global pool with {type(e).__name__} {e}")
            tmpLog.debug("end")
            # memory check
            try:
                memLimit = 1.5 * 1024
                memNow = CoreUtils.getMemoryUsage()
                tmpLog.debug(f"memUsage now {memNow} MB pid={os.getpid()}")
                if memNow is not None and memNow > memLimit:
                    tmpLog.warning(f"memory limit exceeds {memNow} > {memLimit} MB pid={os.getpid()}")
                tmpLog.debug("trigger garbage collection")
                gc.collect()
            except Exception as e:
                tmpLog.error(f"failed in garbage collection with {str(e)}")
            # sleep if needed. It can be specified for the particular JobGenerator instance or use the default value
            if self.loopCycle_cust:
                loopCycle = self.loopCycle_cust
            else:
                loopCycle = jedi_config.jobgen.loopCycle
            timeDelta = naive_utcnow() - startTime
            sleepPeriod = loopCycle - timeDelta.seconds
            tmpLog.debug(f"loopCycle {loopCycle}s; sleeping {sleepPeriod}s")
            if sleepPeriod > 0:
                time.sleep(sleepPeriod)
            # randomize cycle
            self.randomSleep(max_val=loopCycle)

    # check if lock process
    def toLockProcess(self, vo: str | None, prodSourceLabel: str | None, queueName: str, cloudName: str | None) -> bool:
        try:
            # check if param is defined in config
            if hasattr(jedi_config.jobgen, "lockProcess"):
                for item in jedi_config.jobgen.lockProcess.split(","):
                    tmpVo, tmpProdSourceLabel, tmpQueueName, tmpCloudName = item.split(":")
                    if tmpVo not in ["", "any", None] and vo not in tmpVo.split("|"):
                        continue
                    if tmpProdSourceLabel not in ["", "any", None] and prodSourceLabel not in tmpProdSourceLabel.split("|"):
                        continue
                    if tmpQueueName not in ["", "any", None] and queueName not in tmpQueueName.split("|"):
                        continue
                    if tmpCloudName not in ["", "any", None] and cloudName not in tmpCloudName.split("|"):
                        continue
                    return True
        except Exception:
            pass
        return False


# thread for real worker
class JobGeneratorThread(WorkerThread):
    # constructor
    # the message-driven generators build one of these with no thread pool, no live
    # counter and no brokerage lock list, and run it in the calling thread
    def __init__(
        self,
        inputList: ListWithLock | None,
        threadPool: ThreadPool | None,
        taskbufferIF: "JediTaskBufferInterface | JediTaskBuffer",
        ddmIF: "DDMInterface",
        siteMapper: SiteMapper,
        execJobs: bool,
        taskSetupper: TaskSetupper,
        pid: str | None,
        workQueue: WorkQueue | None,
        resource_name: str,
        cloud: str | None,
        liveCounter: MapWithLock | None,
        brokerageLockIDs: ListWithLock | None,
        lackOfJobs: bool,
        resource_types: list[ResourceSpec],
        test_mode: bool = False,
    ) -> None:
        # initialize worker with no semaphore
        WorkerThread.__init__(self, None, threadPool, logger)
        # attributes
        self.inputList = inputList
        self.taskBufferIF = taskbufferIF
        self.ddmIF = ddmIF
        self.siteMapper = siteMapper
        self.execJobs = execJobs
        self.numGenJobs = 0
        self.taskSetupper = taskSetupper
        self.msgType = "jobgenerator"
        self.pid = pid
        # keyed by (jediTaskID, the sorted site names sharing one lib.tgz), holding the
        # (datasetID, fileID) of that lib.tgz; the specs come back from the task buffer,
        # which is not annotated yet, so the (fileSpec, datasetSpec) pairs stay Any
        self.buildSpecMap: dict[tuple[Any, tuple[str, ...]], tuple[Any, Any]] = {}
        self.finished_lib_specs_map: dict[tuple[Any, tuple[str, ...]], tuple[JediFileSpec, JediDatasetSpec | None]] = {}
        self.active_lib_specs_map: dict[tuple[Any, Any], tuple[JediFileSpec, JediDatasetSpec | None]] = {}
        self.workQueue = workQueue
        self.resource_name = resource_name
        self.cloud = cloud
        self.liveCounter = liveCounter
        self.brokerageLockIDs = brokerageLockIDs
        self.lackOfJobs = lackOfJobs
        self.resource_types = resource_types
        self.time_profile_level = TIME_PROFILE_OFF
        self.test_mode = test_mode

    # main
    def runImpl(self) -> None:
        if self.inputList is None or self.workQueue is None:
            # the jeditest drivers build one of these to call doGenerate() directly, with
            # neither the input list nor the work queue the loop below needs
            self.logger.error(f"{self.__class__.__name__} has no input list or work queue to work on")
            return
        # queue_name is NULL only on a work queue that was never named, and this label is
        # its only reader here
        workqueue_name_nice = "_".join((self.workQueue.queue_name or "").split(" "))
        while True:
            try:
                lastJediTaskID = None
                # get a part of list
                nInput = 1
                taskInputList = self.inputList.get(nInput)
                # no more datasets
                if len(taskInputList) == 0:
                    self.logger.debug(f"{self.__class__.__name__} terminating after generating {self.numGenJobs} jobs since no more inputs ")
                    if self.numGenJobs > 0:
                        prefix = "<VO={0} queue_type={1} cloud={2} queue={3} resource_type={4}>".format(
                            self.workQueue.VO, self.workQueue.queue_type, self.cloud, workqueue_name_nice, self.resource_name
                        )
                        tmpMsg = f": submitted {self.numGenJobs} jobs"
                        tmpLog = MsgWrapper(self.logger, monToken=prefix)
                        tmpLog.info(prefix + tmpMsg)
                        tmpLog.sendMsg(tmpMsg, self.msgType)
                    return
                # loop over all tasks
                for tmpJediTaskID, inputList in taskInputList:
                    lastJediTaskID = tmpJediTaskID
                    # loop over all inputs
                    nBrokergeFailed = 0
                    nSubmitSucceeded = 0
                    task_common_dict: dict[str, Any] = {}
                    # each input comes with its own copy of the task spec, and the next input takes over what
                    # the previous one changed
                    previous_task_spec: JediTaskSpec | None = None
                    # datasets which fail in the job brokerage wait one by one, and whether the task waits as a whole
                    # is decided after all inputs are done
                    dataset_failed_in_brokerage = False
                    # the datasets read in this cycle, which are not counted as left to evaluate
                    dataset_ids_in_cycle = [tmp_item[2].masterDataset.datasetID for tmp_item in inputList if tmp_item[2].masterDataset is not None]
                    for idxInputList, tmpInputItem in enumerate(inputList):
                        taskSpec: JediTaskSpec
                        taskSpec, cloudName, inputChunk = tmpInputItem
                        # the status the task had when this cycle started, which every copy holds until it takes over the changes
                        oldStatus = taskSpec.status
                        if previous_task_spec is not None:
                            taskSpec.take_over_changes(previous_task_spec)
                        previous_task_spec = taskSpec
                        # reset error dialog
                        taskSpec.errorDialog = None
                        # reset map of buildSpec
                        self.buildSpecMap = {}
                        main_stop_watch = CoreUtils.StopWatch("main")
                        loopStart = naive_utcnow()
                        # make logger
                        tmpLog = MsgWrapper(
                            self.logger,
                            f"<jediTaskID={taskSpec.jediTaskID} datasetID={inputChunk.masterIndexName}>",
                            monToken=f"<jediTaskID={taskSpec.jediTaskID}>",
                        )
                        tmpLog.info(f"start to generate with VO={taskSpec.vo} cloud={cloudName} queue={workqueue_name_nice} resource_type={self.resource_name}")
                        tmpLog.debug(main_stop_watch.get_elapsed_time("init"))
                        tmpLog.sendMsg("start to generate jobs", self.msgType)
                        readyToSubmitJob = False
                        jobsSubmitted = False
                        goForward = True
                        taskParamMap = None
                        # set when brokerage says the task is only waiting for something it cannot control
                        noFrozenTime = False
                        # extend sandbox lifetime
                        if goForward:
                            if not inputChunk.isMerging and not (hasattr(jedi_config.jobgen, "touchSandbox") and not jedi_config.jobgen.touchSandbox):
                                tmpStat, tmpOut, taskParamMap = self.touchSandoboxFiles(taskSpec, taskParamMap, tmpLog)
                                if tmpStat != Interaction.SC_SUCCEEDED:
                                    tmpLog.error("failed to extend lifetime of sandbox file")
                                    taskSpec.setOnHold()
                                    taskSpec.setErrDiag(tmpOut)
                                    goForward = False
                        # initialize brokerage
                        if goForward:
                            jobBroker = JobBroker(taskSpec.vo, taskSpec.prodSourceLabel)
                            # its own name: initializeMods answers a bool, while tmpStat
                            # carries a StatusCode everywhere else in this loop
                            initStat = jobBroker.initializeMods(self.ddmIF.getInterface(taskSpec.vo, taskSpec.cloud), self.taskBufferIF)
                            if not initStat:
                                tmpErrStr = "failed to initialize JobBroker"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                                goForward = False
                            # set live counter
                            jobBrokerCore = jobBroker.requireImpl(taskSpec.vo, taskSpec.prodSourceLabel)
                            jobBrokerCore.setLiveCounter(self.liveCounter)
                            # test mode
                            if self.test_mode:
                                jobBrokerCore.setTestMode()
                            # set lock ID
                            jobBrokerCore.setLockID(self.pid, self.ident)
                            # set common dict
                            jobBrokerCore.set_task_common_dict(task_common_dict)
                        # read task params if necessary
                        if taskSpec.useLimitedSites():
                            # readTaskParams answers a bool, while tmpStat carries a
                            # StatusCode everywhere else in this method
                            readStat, taskParamMap = self.readTaskParams(taskSpec, taskParamMap, tmpLog)
                            if not readStat:
                                tmpErrStr = "failed to read task params"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                                goForward = False
                        # run brokerage
                        lockCounter = False
                        pendingJumbo = False
                        if goForward:
                            if self.liveCounter is not None and not inputChunk.isMerging and not self.lackOfJobs:
                                tmpLog.debug(main_stop_watch.get_elapsed_time("lock counter"))
                                self.liveCounter.acquire()
                                lockCounter = True
                            tmpLog.debug(main_stop_watch.get_elapsed_time("brokerage"))
                            tmpLog.debug(f"run brokerage with {jobBroker.getClassName(taskSpec.vo, taskSpec.prodSourceLabel)}")
                            try:
                                tmpStat, inputChunk = jobBroker.doBrokerage(taskSpec, cloudName, inputChunk, taskParamMap)
                            except Exception as e:
                                tmpLog.error(f"brokerage crashed with {type(e).__name__}:{e} {traceback.format_exc()}")
                                tmpStat = Interaction.SC_FAILED
                            if tmpStat != Interaction.SC_SUCCEEDED:
                                nBrokergeFailed += 1
                                if inputChunk is not None and inputChunk.hasCandidatesForJumbo():
                                    pendingJumbo = True
                                else:
                                    tmpErrStr = f"brokerage failed for {nBrokergeFailed} input datasets when trying {len(inputList)} datasets."
                                    tmpLog.error(f"{tmpErrStr} {taskSpec.get_original_error_dialog()}")
                                    if (
                                        tmpStat != Interaction.SC_WAITING
                                        and not inputChunk.isMerging
                                        and inputChunk.masterDataset is not None
                                        and self.taskBufferIF.set_dataset_frozen_time_JEDI(taskSpec.jediTaskID, inputChunk.masterDataset.datasetID, True)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                    ):
                                        # the dataset waits by itself while the other datasets are evaluated
                                        dataset_failed_in_brokerage = True
                                    elif nSubmitSucceeded == 0:
                                        # the task waits as a whole, e.g. when it is only waiting for something it cannot
                                        # control, which the other datasets would wait for too. Also when the dataset could
                                        # not be marked, since the next cycle would read it again at once
                                        taskSpec.setOnHold()
                                        noFrozenTime = tmpStat == Interaction.SC_WAITING
                                    taskSpec.setErrDiag(tmpErrStr, True)
                                goForward = False
                            else:
                                # collect brokerage lock ID
                                brokerageLockID = jobBroker.getBaseLockID(taskSpec.vo, taskSpec.prodSourceLabel)
                                if brokerageLockID is not None and self.brokerageLockIDs is not None:
                                    self.brokerageLockIDs.append(brokerageLockID)
                        # run splitter
                        if goForward:
                            splitter = JobSplitter()
                            try:
                                # lock counter
                                if self.liveCounter is not None and not inputChunk.isMerging and not lockCounter:
                                    tmpLog.debug(main_stop_watch.get_elapsed_time("lock counter"))
                                    self.liveCounter.acquire()
                                    lockCounter = True
                                    # update nQueuedJobs since live counter may not have been
                                    # considered in brokerage
                                    tmpMsg = inputChunk.update_n_queue(self.liveCounter)
                                    tmpLog.debug(f"updated nQueue at {tmpMsg}")
                                tmpLog.debug(main_stop_watch.get_elapsed_time("run splitter"))
                                tmpStat, subChunks, isSkipped = splitter.doSplit(taskSpec, inputChunk, self.siteMapper, allow_chunk_size_limit=True)
                                if tmpStat == Interaction.SC_SUCCEEDED and isSkipped:
                                    # run again without chunk size limit to generate jobs for skipped snippet
                                    tmpStat, tmpChunks, isSkipped = splitter.doSplit(taskSpec, inputChunk, self.siteMapper, allow_chunk_size_limit=False)
                                    if tmpStat == Interaction.SC_SUCCEEDED:
                                        subChunks += tmpChunks
                                # * remove the last sub-chunk when inputChunk is read in a block
                                #   since alignment could be broken in the last sub-chunk
                                #    e.g., inputChunk=10 -> subChunks=4,4,2 and remove 2
                                # * don't remove it for the last inputChunk
                                # e.g., inputChunks = 10(remove),10(remove),3(not remove)
                                if (
                                    len(subChunks) > 0
                                    and len(subChunks[-1]["subChunks"]) > 1
                                    and inputChunk.masterDataset is not None
                                    and inputChunk.readBlock is True
                                ):
                                    subChunks[-1]["subChunks"] = subChunks[-1]["subChunks"][:-1]
                                # update counter
                                if lockCounter and self.liveCounter is not None:
                                    for tmpSubChunk in subChunks:
                                        self.liveCounter.add(tmpSubChunk["siteName"], len(tmpSubChunk["subChunks"]))
                            except Exception as e:
                                tmpLog.error(f"splitter crashed with {type(e).__name__}:{e} {traceback.format_exc()}")
                                tmpStat = Interaction.SC_FAILED
                            if tmpStat != Interaction.SC_SUCCEEDED:
                                tmpErrStr = "splitting failed"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                                goForward = False
                        # release counter
                        if lockCounter and self.liveCounter is not None:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("release counter"))
                            self.liveCounter.release()
                        # lock task
                        if goForward:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("lock task"))
                            lock_ok = self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            if lock_ok is False:
                                tmpLog.debug("skip due to lock failure")
                                continue
                        # generate jobs
                        if goForward:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("job generator"))
                            try:
                                tmpStat, pandaJobs, datasetToRegister, oldPandaIDs, parallelOutMap, outDsMap = self.doGenerate(
                                    taskSpec, cloudName, subChunks, inputChunk, tmpLog, taskParamMap=taskParamMap, splitter=splitter
                                )
                            except Exception as e:
                                tmpErrStr = f"job generator crashed with {str(e)}"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setErrDiag(tmpErrStr)
                                tmpStat = Interaction.SC_FAILED
                            if tmpStat != Interaction.SC_SUCCEEDED:
                                tmpErrStr = "job generation failed."
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr, append=True, prepend=True)
                                goForward = False
                            elif not pandaJobs:
                                tmpErrStr = "candidates became full after the brokerage decision and skipped during the submission cycle"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                                goForward = False
                        # lock task
                        if goForward:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("lock task"))
                            lock_ok = self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            if lock_ok is False:
                                tmpLog.debug("skip due to lock failure")
                                continue
                        # setup task
                        if goForward:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("task setup"))
                            tmpLog.debug(f"run setupper with {self.taskSetupper.getClassName(taskSpec.vo, taskSpec.prodSourceLabel)}")
                            tmpStat = self.taskSetupper.doSetup(taskSpec, datasetToRegister, pandaJobs)
                            if (
                                tmpStat == Interaction.SC_FATAL
                                and taskSpec.frozenTime is not None
                                and naive_utcnow() - taskSpec.frozenTime > datetime.timedelta(days=7)
                            ):
                                tmpErrStr = "fatal error when setting up task"
                                tmpLog.error(tmpErrStr)
                                taskSpec.status = "exhausted"
                                taskSpec.setErrDiag(tmpErrStr, True)
                            if tmpStat != Interaction.SC_SUCCEEDED:
                                tmpErrStr = "failed to setup task"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr, True)
                            else:
                                readyToSubmitJob = True
                                if taskSpec.toRegisterDatasets() and (not taskSpec.mergeOutput() or inputChunk.isMerging):
                                    taskSpec.registeredDatasets()
                        # lock task
                        if goForward:
                            tmpLog.debug(main_stop_watch.get_elapsed_time("lock task"))
                            lock_ok = self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            if lock_ok is False:
                                tmpLog.debug("skip due to lock failure")
                                continue
                        # submit
                        if readyToSubmitJob:
                            # type of relation
                            if inputChunk.isMerging:
                                relationType = "merge"
                            else:
                                relationType = "retry"
                            # submit
                            fqans = taskSpec.makeFQANs()
                            tmpLog.info(f"submit njobs={len(pandaJobs)} jobs with FQAN={','.join(str(fqan) for fqan in fqans)}")
                            tmpLog.debug(main_stop_watch.get_elapsed_time(f"{len(pandaJobs)} job submission"))
                            iJobs = 0
                            nJobsInBunch = 500
                            resSubmit = []
                            esJobsetMap: dict[str, Any] = {}
                            unprocessedMap: dict[str, Any] = {}
                            while iJobs < len(pandaJobs):
                                tmpResSubmit, esJobsetMap, unprocessedMap = self.taskBufferIF.storeJobs(
                                    pandaJobs[iJobs : iJobs + nJobsInBunch],
                                    taskSpec.userName,
                                    fqans=fqans,
                                    toPending=True,
                                    oldPandaIDs=oldPandaIDs[iJobs : iJobs + nJobsInBunch],
                                    relationType=relationType,
                                    esJobsetMap=esJobsetMap,
                                    getEsJobsetMap=True,
                                    unprocessedMap=unprocessedMap,
                                    bulk_job_insert=True,
                                    trust_user=True,
                                )
                                if isinstance(tmpResSubmit, str):
                                    tmpLog.error(f"failed to store jobs with {tmpResSubmit}")
                                    break
                                resSubmit += tmpResSubmit
                                self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                iJobs += nJobsInBunch
                            pandaIDs = []
                            nSkipJumbo = 0
                            for pandaJob, items in zip(pandaJobs, resSubmit):
                                if items[0] != "NULL":
                                    pandaIDs.append(items[0])
                                elif EventServiceUtils.isJumboJob(pandaJob):
                                    nSkipJumbo += 1
                                    pandaIDs.append(items[0])
                            if nSkipJumbo > 0:
                                tmpLog.debug(f"{nSkipJumbo} jumbo jobs were skipped")
                            # check if submission was successful
                            if len(pandaIDs) == len(pandaJobs) and pandaJobs:
                                tmpMsg = (
                                    f"successfully submitted jobs_submitted={len(pandaIDs)} / jobs_possible={len(pandaJobs)} "
                                    f"for VO={taskSpec.vo} cloud={cloudName} queue={workqueue_name_nice} "
                                    f"resource_type={self.resource_name} status={oldStatus} nucleus={taskSpec.nucleus} "
                                    f"pmerge={'Y' if inputChunk.isMerging else 'N'}"
                                )

                                tmpLog.info(tmpMsg)
                                tmpLog.sendMsg(tmpMsg, self.msgType)
                                if self.execJobs:
                                    # skip fake co-jumbo and unsubmitted jumbo
                                    pandaIDsForExec = []
                                    for pandaID, pandaJob in zip(pandaIDs, pandaJobs):
                                        if pandaJob.computingSite == EventServiceUtils.siteIdForWaitingCoJumboJobs:
                                            continue
                                        if pandaID == "NULL":
                                            continue
                                        pandaIDsForExec.append(pandaID)
                                    tmpLog.debug(main_stop_watch.get_elapsed_time(f"{len(pandaIDsForExec)} job execution"))
                                    statExe, retExe = PandaClient.reassign_jobs(pandaIDsForExec)
                                    tmpLog.info(f"exec {len(pandaIDsForExec)} jobs with status={retExe}")
                                jobsSubmitted = True
                                nSubmitSucceeded += 1
                                # the dataset is evaluated as usual again
                                if inputChunk.masterDataset is not None and inputChunk.masterDataset.frozenTime is not None:
                                    self.taskBufferIF.set_dataset_frozen_time_JEDI(taskSpec.jediTaskID, inputChunk.masterDataset.datasetID, False)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                # jobs for a non-merging input end a hold put by an earlier input in this cycle, and the
                                # status before the hold is not kept, as when the watchdog reactivates a task
                                if not inputChunk.isMerging and taskSpec.status == "pending":
                                    taskSpec.oldStatus = None
                                if inputChunk.isMerging:
                                    # don't change task status by merging
                                    pass
                                elif taskSpec.usePrePro():
                                    taskSpec.status = "preprocessing"
                                elif inputChunk.useScout():
                                    taskSpec.status = "scouting"
                                else:
                                    taskSpec.status = "running"
                                    # scout was skipped
                                    if taskSpec.useScout():
                                        taskSpec.setUseScout(False)
                            else:
                                tmpErrStr = f"submitted only {len(pandaIDs)}/{len(pandaJobs)}"
                                tmpLog.error(tmpErrStr)
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                            # the number of generated jobs
                            self.numGenJobs += len(pandaIDs)
                        # lock task
                        tmpLog.debug(main_stop_watch.get_elapsed_time("lock task"))
                        lock_ok = self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                        if lock_ok is False:
                            tmpLog.debug("skip due to lock failure")
                            continue
                        # reset unused files
                        self.taskBufferIF.resetUnusedFiles_JEDI(taskSpec.jediTaskID, inputChunk)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                        # set jumbo flag
                        if pendingJumbo:
                            tmpFlagStat = self.taskBufferIF.setUseJumboFlag_JEDI(taskSpec.jediTaskID, "pending")  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            tmpErrStr = "going to generate jumbo or real co-jumbo jobs when needed"
                            tmpLog.debug(tmpErrStr)
                            if tmpFlagStat:
                                taskSpec.setErrDiag(None)
                            else:
                                taskSpec.setOnHold()
                                taskSpec.setErrDiag(tmpErrStr)
                        elif jobsSubmitted and taskSpec.getNumJumboJobs() is not None and inputChunk.useJumbo is not None:
                            self.taskBufferIF.setUseJumboFlag_JEDI(taskSpec.jediTaskID, "running")  # type: ignore[arg-type]  # the id is a column, which is declared optional
                        # after all inputs are done, put the task on hold if datasets failed in the job brokerage and none
                        # is left to evaluate. Otherwise, the next cycle evaluates the others without waiting, as it does
                        # after jobs are submitted. Datasets are counted only now, since those read in this cycle hold
                        # their files until resetUnusedFiles_JEDI releases them
                        waiting_per_dataset = False
                        if (
                            idxInputList + 1 == len(inputList)
                            and dataset_failed_in_brokerage
                            and nSubmitSucceeded == 0
                            and taskSpec.status in JediTaskSpec.statusForJobGenerator()
                        ):
                            n_datasets_to_evaluate = self.taskBufferIF.count_datasets_to_evaluate_JEDI(taskSpec.jediTaskID, dataset_ids_in_cycle)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            if n_datasets_to_evaluate:
                                waiting_per_dataset = True
                                tmpLog.info(f"not put on hold since {n_datasets_to_evaluate} datasets are left to evaluate")
                            else:
                                taskSpec.setOnHold()
                        # unset lockedBy when all inputs are done for a task
                        setOldModTime = False
                        if idxInputList + 1 == len(inputList):
                            taskSpec.lockedBy = None
                            taskSpec.lockedTime = None
                            if taskSpec.status in ["running", "scouting"] or waiting_per_dataset:
                                setOldModTime = True
                        else:
                            taskSpec.lockedBy = self.pid
                            taskSpec.lockedTime = naive_utcnow()
                        # update task. While datasets are failing and no jobs are submitted, frozenTime is kept, also by the
                        # updates for the inputs before the last one, so that the time since the task has been failing
                        # does not restart every cycle
                        retDB = self.taskBufferIF.updateTask_JEDI(
                            taskSpec,
                            {"jediTaskID": taskSpec.jediTaskID},
                            oldStatus=JediTaskSpec.statusForJobGenerator() + ["pending"],
                            setOldModTime=setOldModTime,
                            setFrozenTime=not noFrozenTime,
                            updateDEFT=False,
                            set_frozen_time_without_pending=dataset_failed_in_brokerage and nSubmitSucceeded == 0,
                        )
                        tmpMsg = f"set task_status={taskSpec.status} oldTask={setOldModTime} with {str(retDB)}"
                        if taskSpec.errorDialog:
                            tmpMsg += " " + taskSpec.errorDialog
                        tmpLog.sendMsg(tmpMsg, self.msgType)
                        tmpLog.info(tmpMsg)
                        regTime = naive_utcnow() - loopStart
                        tmpLog.debug(main_stop_watch.get_elapsed_time(""))
                        tmpLog.info(f"done. took cycle_t={regTime.seconds} sec")
            except Exception as e:
                logger.error(f"{self.__class__.__name__}.runImpl() failed with {str(e)} lastJediTaskID={lastJediTaskID} {traceback.format_exc()}")

    # read task parameters
    def readTaskParams(self, taskSpec: JediTaskSpec, taskParamMap: dict[str, Any] | None, tmpLog: MsgWrapper) -> tuple[bool, dict[str, Any] | None]:
        # already read
        if taskParamMap is not None:
            return True, taskParamMap
        try:
            # read task parameters
            taskParam = self.taskBufferIF.getTaskParamsWithID_JEDI(taskSpec.jediTaskID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
            taskParamMap = RefinerUtils.decodeJSON(taskParam)  # type: ignore[arg-type]
            return True, taskParamMap
        except Exception as e:
            tmpLog.error(f"task param conversion from json failed with {type(e).__name__}:{e}")
            return False, None

    # generate jobs
    def doGenerate(
        self,
        taskSpec: JediTaskSpec,
        cloudName: str | None,
        inSubChunkList: list[SiteChunks],
        inputChunk: InputChunk,
        tmpLog: MsgWrapper,
        simul: bool = False,
        taskParamMap: dict[str, Any] | None = None,
        splitter: JobSplitter | None = None,
    ) -> tuple[Interaction.StatusCode, list[JobSpec], list[Any], list[Any], dict[int, Any], dict[int, JediDatasetSpec]]:
        # Return for failure. Every caller checks the status before it touches the rest,
        # and then only measures, iterates or indexes them, so empty stands in for None
        # and spares each of those uses a check it never made
        failedRet: tuple[Interaction.StatusCode, list[JobSpec], list[Any], list[Any], dict[int, Any], dict[int, JediDatasetSpec]] = (
            Interaction.SC_FAILED,
            [],
            [],
            [],
            {},
            {},
        )
        # read task parameters
        readStat, taskParamMap = self.readTaskParams(taskSpec, taskParamMap, tmpLog)
        # readTaskParams() only answers None together with False; naming it keeps the
        # rest of this method from having to ask again. tmpStat carries a StatusCode
        # further down, so the bool gets its own name
        if not readStat or taskParamMap is None:
            return failedRet
        # a task read from the DB carries both of these, and neither the job name nor the
        # priority arithmetic further down can be built from a NULL
        if taskSpec.taskName is None or taskSpec.currentPriority is None:
            tmpLog.error(f"cannot generate jobs with taskName={taskSpec.taskName} currentPriority={taskSpec.currentPriority}")
            return failedRet
        # special priorities
        scoutPriority = 901
        mergePriority = 5000
        # register datasets
        registerDatasets = taskSpec.toRegisterDatasets()
        try:
            # using grouping with boundaryID
            useBoundary = taskSpec.useGroupWithBoundaryID()
            # loop over all sub chunks
            jobSpecList = []
            outDsMap: dict[int, JediDatasetSpec] = {}
            datasetToRegister = []
            oldPandaIDs: list[Any] = []
            siteDsMap: dict[str, Any] = {}
            esIndex = 0
            # both maps are keyed by the spec's own fileID / datasetID
            parallelOutMap: dict[int, Any] = {}
            dddMap = {}
            # a list of ids fetched in bulk, or the range standing in for them in a simulation
            fileIDPool: Sequence[Any] = []
            if inputChunk.isMerging:
                confKey = f"MERGE_JOB_MAX_WALLTIME_{taskSpec.prodSourceLabel}"
                merge_max_walltime = self.taskBufferIF.getConfigValue("jobgen", confKey, "jedi", taskSpec.vo)
            else:
                merge_max_walltime = None
            # count expected number of jobs
            totalNormalJobs = 0
            n_jobs_per_site: dict[str, Any] = {}
            for tmpInChunk in inSubChunkList:
                totalNormalJobs += len(tmpInChunk["subChunks"])
                site_name = tmpInChunk["siteName"]
                n_jobs_per_site.setdefault(site_name, 0)
                n_jobs_per_site[site_name] += len(tmpInChunk["subChunks"])
            # get number of outputs per job and bulk-fetch file IDs
            if totalNormalJobs > 0:
                if taskSpec.instantiateTmpl():
                    output_dataset_types = ["tmpl_output", "tmpl_log"]
                else:
                    output_dataset_types = ["output", "log"]
                tmp_stat, tmp_dataset_specs = self.taskBufferIF.getDatasetsWithJediTaskID_JEDI(taskSpec.jediTaskID, output_dataset_types)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                if not tmp_stat:
                    tmpLog.error("cannot get output/log datasets")
                    return failedRet
                num_outputs_per_job = len(tmp_dataset_specs)  # type: ignore[arg-type]
                if not simul and num_outputs_per_job > 0:
                    fileIDPool = self.taskBufferIF.bulkFetchFileIDs_JEDI(taskSpec.jediTaskID, num_outputs_per_job * totalNormalJobs)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                else:
                    fileIDPool = range(num_outputs_per_job * totalNormalJobs)
            else:
                num_outputs_per_job = None

            # get random seeds
            random_seed_list = None
            random_seed_dataset = None
            if taskSpec.useRandomSeed() and not inputChunk.isMerging:
                tmp_stat, (random_seed_list, random_seed_dataset) = self.taskBufferIF.getRandomSeed_JEDI(taskSpec.jediTaskID, simul, totalNormalJobs)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                if not tmp_stat:
                    tmpLog.error("failed to get random seeds")
                    return failedRet

            # check if the chunks produce outputs that need to be merged later
            if taskSpec.mergeOutput() and not inputChunk.isMerging:
                to_produce_outputs_merged_later = True
            else:
                to_produce_outputs_merged_later = False

            # check if the chunks instantiate template datasets
            if to_produce_outputs_merged_later or taskSpec.instantiateTmpl():
                instantiate_template_dataset = True
            else:
                instantiate_template_dataset = False

            # bulk fetch output files unless XML config is used to describe relationship between input and output files, or the task is configured
            # to produce multiple output files for each output stream per job, or output filenames inherit from input filenames, since in these cases
            # the output files cannot be fetched in one-go
            fetched_out_sub_chunks = {}
            fetched_serial_numbers = {}
            fetched_parallel_out_map = {}
            if (useBoundary is None or not useBoundary["outMap"]) and not taskSpec.on_site_merging() and taskSpec.getFieldNumToLFN() is None:
                for site_name in n_jobs_per_site:
                    # set site name if the chunks instantiate template datasets
                    if to_produce_outputs_merged_later or (taskSpec.instantiateTmpl() and taskSpec.instantiateTmplSite()):
                        site_to_instantiate = site_name
                    else:
                        site_to_instantiate = None
                    # bulk fetch output files
                    (
                        fetched_out_sub_chunks[site_name],
                        fetched_serial_numbers[site_name],
                        tmp_datasets_to_register,
                        siteDsMap,
                        fetched_parallel_out_map[site_name],
                    ) = self.taskBufferIF.getOutputFiles_JEDI(
                        taskSpec.jediTaskID,  # type: ignore[arg-type]  # the id is a column, which is declared optional
                        None,
                        simul,
                        instantiate_template_dataset,
                        site_to_instantiate,
                        to_produce_outputs_merged_later,
                        False,
                        siteDsMap,
                        "",
                        registerDatasets,
                        None,
                        fileIDPool,
                        n_jobs_per_site[site_name],
                        bulk_fetch_for_multiple_jobs=True,
                        master_dataset_id=inputChunk.masterIndexName,
                    )
                    # a failed bulk fetch, already logged by the database layer, returns no files, so
                    # the jobs of this site fetch their own one by one below
                    if tmp_datasets_to_register is not None:
                        for tmp_dataset_spec in tmp_datasets_to_register:
                            if tmp_dataset_spec not in datasetToRegister:
                                datasetToRegister.append(tmp_dataset_spec)
                    if not simul:
                        try:
                            # num_outputs_per_job is None when the task has no output datasets,
                            # and then the pool was never filled, so an offset of 0 leaves it empty
                            fileIDPool = fileIDPool[(num_outputs_per_job or 0) * n_jobs_per_site[site_name] :]
                        except Exception:
                            fileIDPool = []

            # task queued time
            task_queued_time = taskSpec.get_queued_time()

            # loop over all sub chunks
            for tmpInChunk in inSubChunkList:
                site_name_list = tmpInChunk["siteName"].split(",")
                siteName = tmpInChunk["siteName"]
                inSubChunks = tmpInChunk["subChunks"]
                siteCandidate = tmpInChunk["siteCandidate"]
                siteSpec = self.siteMapper.getSite(site_name_list[0])
                scope_input, scope_output = select_scope(siteSpec, taskSpec.prodSourceLabel, JobUtils.translate_tasktype_to_jobtype(taskSpec.taskType))
                buildFileSpec = None
                build_file_spec_map = {}
                # make preprocessing job
                if taskSpec.usePrePro():
                    tmpStat, preproJobSpec, tmpToRegister = self.doGeneratePrePro(
                        taskSpec, cloudName, siteName, siteSpec, taskParamMap, inSubChunks, tmpLog, simul
                    )
                    if tmpStat != Interaction.SC_SUCCEEDED or preproJobSpec is None:
                        tmpLog.error("failed to generate prepro job")
                        return failedRet
                    # append
                    jobSpecList.append(preproJobSpec)
                    oldPandaIDs.append([])
                    # append datasets
                    for tmpToRegisterItem in tmpToRegister:
                        if tmpToRegisterItem not in datasetToRegister:
                            datasetToRegister.append(tmpToRegisterItem)
                    break
                # make build job
                elif taskSpec.useBuild():
                    for idx, tmp_site_name in enumerate(site_name_list):
                        tmp_site_spec = self.siteMapper.getSite(tmp_site_name)
                        tmpStat, tmp_buildJobSpec, tmp_buildFileSpec, tmpToRegister = self.doGenerateBuild(
                            taskSpec, cloudName, tmp_site_name, tmp_site_spec, taskParamMap, tmpLog, siteCandidate, simul
                        )
                        if tmpStat != Interaction.SC_SUCCEEDED:
                            tmpLog.error("failed to generate build job")
                            return failedRet
                        if idx == 0:
                            buildFileSpec = tmp_buildFileSpec
                        # append
                        if tmp_buildJobSpec is not None:
                            jobSpecList.append(tmp_buildJobSpec)
                            oldPandaIDs.append([])
                        build_file_spec_map[tmp_site_spec.get_unified_name()] = tmp_buildFileSpec
                        # append datasets
                        for tmpToRegisterItem in tmpToRegister:
                            if tmpToRegisterItem not in datasetToRegister:
                                datasetToRegister.append(tmpToRegisterItem)
                # make normal jobs
                tmpJobSpecList = []
                tmpMasterEventsList = []
                stop_watch = CoreUtils.StopWatch("gen_cycle")
                i_cycle = 0
                for inSubChunk in inSubChunks:
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        stop_watch.reset()
                        tmpLog.debug(stop_watch.get_elapsed_time(f"init {i_cycle}"))
                    i_cycle += 1
                    subOldPandaIDs = []
                    jobSpec = JobSpec()
                    jobSpec.jobDefinitionID = 0
                    jobSpec.jobExecutionID = 0
                    jobSpec.attemptNr = self.getLargestAttemptNr(inSubChunk)
                    if taskSpec.disableAutoRetry():
                        # disable server/pilot retry
                        jobSpec.maxAttempt = -1
                    elif taskSpec.useEventService(siteSpec) and not inputChunk.isMerging:
                        # set max attempt for event service
                        max_attempt_es_job = taskSpec.getMaxAttemptEsJob()
                        if max_attempt_es_job is None:
                            jobSpec.maxAttempt = jobSpec.attemptNr + EventServiceUtils.defMaxAttemptEsJob  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                        else:
                            jobSpec.maxAttempt = jobSpec.attemptNr + max_attempt_es_job  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                    else:
                        jobSpec.maxAttempt = jobSpec.attemptNr
                    jobSpec.jobName = taskSpec.taskName + ".$ORIGINPANDAID"
                    if inputChunk.isMerging:
                        # use merge trf
                        jobSpec.transformation = taskParamMap["mergeSpec"]["transPath"]
                    else:
                        jobSpec.transformation = taskSpec.transPath
                    platforms = siteCandidate.get_overridden_attribute("platforms")
                    if platforms:
                        jobSpec.cmtConfig = platforms
                    else:
                        jobSpec.cmtConfig = taskSpec.get_platforms()
                    if taskSpec.transHome is not None:
                        jobSpec.homepackage = re.sub(r"-(?P<dig>\d+\.)", r"/\g<dig>", taskSpec.transHome)
                        jobSpec.homepackage = re.sub("\r", "", jobSpec.homepackage)
                    jobSpec.prodSourceLabel = taskSpec.prodSourceLabel
                    if inputChunk.isMerging:
                        # set merging type
                        jobSpec.processingType = "pmerge"
                    else:
                        jobSpec.processingType = taskSpec.processingType
                    jobSpec.jediTaskID = taskSpec.jediTaskID
                    jobSpec.taskID = taskSpec.jediTaskID
                    jobSpec.jobsetID = taskSpec.reqID
                    jobSpec.reqID = taskSpec.reqID
                    jobSpec.workingGroup = taskSpec.workingGroup
                    jobSpec.countryGroup = taskSpec.countryGroup
                    if inputChunk.useJumbo in ["fake", "only"]:
                        jobSpec.computingSite = EventServiceUtils.siteIdForWaitingCoJumboJobs
                    else:
                        if taskSpec.useEventService(siteSpec) and not inputChunk.isMerging and taskSpec.getNumEventServiceConsumer() is not None:
                            # keep concatenated site names which are converted when increasing consumers
                            jobSpec.computingSite = siteName
                        else:
                            jobSpec.computingSite = siteSpec.get_unified_name()
                    if taskSpec.cloud_as_vo():
                        jobSpec.cloud = taskSpec.cloud
                    else:
                        jobSpec.cloud = cloudName
                    jobSpec.nucleus = taskSpec.nucleus
                    jobSpec.VO = taskSpec.vo
                    jobSpec.prodSeriesLabel = "pandatest"
                    jobSpec.AtlasRelease = taskSpec.transUses
                    jobSpec.AtlasRelease = re.sub("\r", "", jobSpec.AtlasRelease)
                    jobSpec.maxCpuCount = taskSpec.walltime
                    jobSpec.maxCpuUnit = taskSpec.walltimeUnit
                    if inputChunk.isMerging and splitter is not None:
                        # a gradient (1.2), not a size, even though maxDiskUnit below says MB
                        # and the column is an integer. Left alone: what a merge job asks
                        # the pilot for is not a typing decision
                        jobSpec.maxDiskCount = splitter.sizeGradientsPerInSizeForMerge  # type: ignore[assignment]
                    else:
                        jobSpec.maxDiskCount = taskSpec.getOutDiskSize()
                    jobSpec.maxDiskUnit = "MB"
                    if inputChunk.isMerging and taskSpec.mergeCoreCount is not None:
                        jobSpec.coreCount = taskSpec.mergeCoreCount
                    elif inputChunk.isMerging and siteSpec.sitename != siteSpec.get_unified_name():
                        jobSpec.coreCount = 1
                    else:
                        if taskSpec.coreCount == 1 or siteSpec.coreCount in [None, 0]:
                            jobSpec.coreCount = 1
                        elif siteSpec.coreCount == -1:
                            jobSpec.coreCount = taskSpec.coreCount
                        else:
                            jobSpec.coreCount = siteSpec.coreCount
                    jobSpec.minRamCount, jobSpec.minRamUnit = JobUtils.getJobMinRamCount(taskSpec, inputChunk, siteSpec, jobSpec.coreCount)  # type: ignore[arg-type]  # "NULL" sentinel, see spec_column.py
                    # calculate the hs06 occupied by the job
                    if siteSpec.corepower:
                        # coreCount was set just above, so the "NULL" the operator ignore
                        # covers cannot reach the multiplication. hs06 is an integer column
                        # taking a float, which is a pre-existing mismatch left as it is
                        jobSpec.hs06 = (jobSpec.coreCount or 1) * siteSpec.corepower  # type: ignore[assignment,operator]  # default 0 and None corecount to 1
                    jobSpec.diskIO = taskSpec.diskIO
                    jobSpec.ipConnectivity = "yes"
                    jobSpec.metadata = ""
                    if inputChunk.isMerging:
                        # give higher priority to merge jobs
                        jobSpec.assignedPriority = mergePriority
                    elif inputChunk.useScout():
                        # give higher priority to scouts max(scoutPriority,taskPrio+1)
                        if taskSpec.currentPriority < scoutPriority:
                            jobSpec.assignedPriority = scoutPriority
                        else:
                            jobSpec.assignedPriority = taskSpec.currentPriority + 1
                    else:
                        jobSpec.assignedPriority = taskSpec.currentPriority
                    jobSpec.currentPriority = jobSpec.assignedPriority
                    jobSpec.lockedby = "jedi"
                    jobSpec.workQueue_ID = taskSpec.workQueue_ID
                    jobSpec.gshare = taskSpec.gshare
                    jobSpec.container_name = taskSpec.container_name
                    jobSpec.job_label = JobUtils.translate_tasktype_to_jobtype(taskSpec.taskType)
                    # disable reassign
                    if taskSpec.disableReassign():
                        jobSpec.relocationFlag = 2
                    # using grouping with boundaryID
                    boundaryID = None
                    # flag for merging
                    isUnMerging = False
                    # special handling
                    specialHandling = ""
                    # DDM backend
                    tmpDdmBackEnd = taskSpec.getDdmBackEnd()
                    if tmpDdmBackEnd is not None:
                        if specialHandling == "":
                            specialHandling = f"ddm:{tmpDdmBackEnd},"
                        else:
                            specialHandling += f",ddm:{tmpDdmBackEnd},"
                    # set specialHandling for Event Service
                    if (taskSpec.useEventService(siteSpec) or taskSpec.is_fine_grained_process()) and not inputChunk.isMerging:
                        specialHandling += EventServiceUtils.getHeaderForES(esIndex)
                        if taskSpec.useJumbo is None:
                            # normal ES job
                            jobSpec.eventService = EventServiceUtils.esJobFlagNumber
                        else:
                            # co-jumbo job
                            jobSpec.eventService = EventServiceUtils.coJumboJobFlagNumber
                    # inputs
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("inputs"))
                    prodDBlock = None
                    setProdDBlock = False
                    totalMasterSize: float = 0
                    totalMasterEvents = 0
                    totalFileSize = 0
                    lumiBlockNr = None
                    setSpecialHandlingForJC = False
                    setInputPrestaging = False
                    segmentName = None
                    segmentID = None
                    for tmpDatasetSpec, tmpFileSpecList in inSubChunk:
                        # get boundaryID if grouping is done with boundaryID
                        if useBoundary is not None and boundaryID is None and tmpDatasetSpec.isMaster():
                            boundaryID = tmpFileSpecList[0].boundaryID
                        # get prodDBlock
                        if not tmpDatasetSpec.isPseudo():
                            if tmpDatasetSpec.isMaster():
                                jobSpec.prodDBlock = tmpDatasetSpec.datasetName
                                setProdDBlock = True
                            else:
                                prodDBlock = tmpDatasetSpec.datasetName
                        # get segment information
                        if taskSpec.is_work_segmented() and tmpDatasetSpec.isMaster() and tmpDatasetSpec.isPseudo():
                            segmentID = tmpDatasetSpec.datasetID
                            if tmpDatasetSpec.containerName is None:
                                tmpLog.error(f"no containerName to take the segment name from in datasetID={segmentID}")
                                return failedRet
                            segmentName = tmpDatasetSpec.containerName.split("/")[0]
                        # making files
                        for tmpFileSpec in tmpFileSpecList:
                            if inputChunk.isMerging:
                                tmpInFileSpec = tmpFileSpec.convertToJobFileSpec(tmpDatasetSpec, setType="input")
                            else:
                                tmpInFileSpec = tmpFileSpec.convertToJobFileSpec(tmpDatasetSpec)
                            # set status
                            if tmpFileSpec.locality in ["localdisk", "remote"]:
                                tmpInFileSpec.status = "ready"
                            elif tmpFileSpec.locality == "cache":
                                tmpInFileSpec.status = "cached"
                            elif tmpFileSpec.locality == "localtape":
                                setInputPrestaging = True
                            # local IO
                            if taskSpec.useLocalIO() or (inputChunk.isMerging and "useLocalIO" in taskParamMap["mergeSpec"]):
                                tmpInFileSpec.prodDBlockToken = "local"
                            jobSpec.addFile(tmpInFileSpec)
                            # use remote access
                            if tmpFileSpec.locality == "remote":
                                jobSpec.transferType = siteCandidate.remoteProtocol
                                jobSpec.sourceSite = siteCandidate.remoteSource
                            elif not inputChunk.isMerging and not taskSpec.useLocalIO() and (taskSpec.allowInputLAN() is not None and siteSpec.isDirectIO()):
                                jobSpec.transferType = taskParamMap.get("transferType", "direct")
                            # collect old PandaIDs
                            if tmpFileSpec.PandaID is not None and tmpFileSpec.PandaID not in subOldPandaIDs:
                                subOldPandaIDs.append(tmpFileSpec.PandaID)
                                """
                                subOldMergePandaIDs = self.taskBufferIF.getOldMergeJobPandaIDs_JEDI(taskSpec.jediTaskID,
                                                                                                    tmpFileSpec.PandaID)
                                subOldPandaIDs += subOldMergePandaIDs
                                """
                            # set specialHandling for normal Event Service
                            if (
                                (taskSpec.useEventService(siteSpec) or taskSpec.is_fine_grained_process())
                                and not inputChunk.isMerging
                                and tmpDatasetSpec.isMaster()
                            ):
                                if not taskSpec.useJobCloning() or not setSpecialHandlingForJC:
                                    nEventsPerWorker: int | None
                                    if taskSpec.useJobCloning():
                                        # single event range for job cloning
                                        if tmpFileSpec.startEvent is not None:
                                            if tmpFileSpec.endEvent is None:
                                                tmpLog.error(f"cannot clone jobs for {tmpFileSpec.lfn} with startEvent but no endEvent")
                                                return failedRet
                                            nEventsPerWorker = tmpFileSpec.endEvent - tmpFileSpec.startEvent + 1
                                        else:
                                            nEventsPerWorker = tmpFileSpec.nEvents
                                        setSpecialHandlingForJC = True
                                    elif taskSpec.is_fine_grained_process():
                                        nEventsPerWorker = 1
                                    else:
                                        nEventsPerWorker = taskSpec.getNumEventsPerWorker()
                                    # the count goes into specialHandling, which decodeFileInfo() reads back
                                    # with int(). A None written there stops the decoding of the whole field
                                    if nEventsPerWorker is None:
                                        tmpLog.error(f"no number of events per worker for {tmpFileSpec.lfn}")
                                        return failedRet
                                    # set start and end events
                                    tmpStartEvent = tmpFileSpec.startEvent
                                    if tmpStartEvent is None:
                                        tmpStartEvent = 0
                                    tmpEndEvent = tmpFileSpec.endEvent
                                    if tmpEndEvent is None:
                                        # without an end event the range runs to the last event of the file. The
                                        # None test that used to follow the subtraction could never fire, since a
                                        # NULL nEvents raised in the subtraction first
                                        if tmpFileSpec.nEvents is None:
                                            tmpLog.error(f"no endEvent or nEvents for {tmpFileSpec.lfn}")
                                            return failedRet
                                        tmpEndEvent = tmpFileSpec.nEvents - 1
                                    if tmpEndEvent < tmpStartEvent:
                                        tmpEndEvent = tmpStartEvent
                                    # first event number and offset without/with in-file positional event numbers
                                    if not taskSpec.inFilePosEvtNum():
                                        tmpFirstEventOffset = taskSpec.getFirstEventOffset()
                                        tmpFirstEvent = tmpFileSpec.firstEvent
                                        if tmpFirstEvent is None:
                                            tmpFirstEvent = tmpFirstEventOffset
                                    else:
                                        tmpFirstEventOffset = None
                                        tmpFirstEvent = None
                                    specialHandling += EventServiceUtils.encodeFileInfo(
                                        tmpFileSpec.lfn,  # type: ignore[arg-type]  # a column, declared optional because a fresh spec has it unset
                                        tmpStartEvent,
                                        tmpEndEvent,
                                        nEventsPerWorker,
                                        taskSpec.getMaxAttemptES(),
                                        tmpFirstEventOffset,
                                        tmpFirstEvent,
                                    )
                            # calculate total master size
                            if tmpDatasetSpec.isMaster():
                                totalMasterSize += CoreUtils.getEffectiveFileSize(
                                    tmpFileSpec.fsize, tmpFileSpec.startEvent, tmpFileSpec.endEvent, tmpFileSpec.nEvents
                                )
                                totalMasterEvents += tmpFileSpec.getEffectiveNumEvents()
                                # set failure count
                                if tmpFileSpec.failedAttempt is not None:
                                    if jobSpec.failedAttempt in [None, "NULL"] or jobSpec.failedAttempt < tmpFileSpec.failedAttempt:  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                                        jobSpec.failedAttempt = tmpFileSpec.failedAttempt
                            # total file size
                            if tmpInFileSpec.status != "cached":
                                if tmpFileSpec.fsize is None:
                                    tmpLog.error(f"no fsize for {tmpFileSpec.lfn}")
                                    return failedRet
                                totalFileSize += tmpFileSpec.fsize
                            # lumi block number
                            if tmpDatasetSpec.isMaster() and lumiBlockNr is None:
                                lumiBlockNr = tmpFileSpec.lumiBlockNr
                        # check if merging
                        if taskSpec.mergeOutput() and tmpDatasetSpec.isMaster() and not tmpDatasetSpec.toMerge():
                            isUnMerging = True
                        # tarball is transferred by DDM
                        tarball_via_pilot = taskParamMap.get("tarBallViaDDM")
                        if tarball_via_pilot:
                            # scope is None unless given as scope:dataset:lfn
                            tarball_scope, tarball_dataset, tarball_lfn = RefinerUtils.parse_tarball_via_ddm(tarball_via_pilot)
                            tmp_file_spec = FileSpec()
                            tmp_file_spec.lfn = tarball_lfn
                            tmp_file_spec.scope = tarball_scope
                            tmp_file_spec.type = "input"
                            tmp_file_spec.attemptNr = 0
                            tmp_file_spec.jediTaskID = taskSpec.jediTaskID
                            tmp_file_spec.dataset = tarball_dataset
                            tmp_file_spec.prodDBlockToken = "local"
                            tmp_file_spec.status = None
                            jobSpec.addFile(tmp_file_spec)
                            if jobSpec.prodDBlock in [None, "NULL", ""]:
                                # set prodDBlock to transfer tarball via dispatch dataset
                                jobSpec.prodDBlock = tmp_file_spec.dataset

                    specialHandling = specialHandling[:-1]
                    # using job cloning
                    if setSpecialHandlingForJC:
                        specialHandling = EventServiceUtils.setHeaderForJobCloning(specialHandling, taskSpec.getJobCloningType())
                    # dynamic number of events
                    if not inputChunk.isMerging and taskSpec.dynamicNumEvents():
                        specialHandling = EventServiceUtils.setHeaderForDynNumEvents(specialHandling)
                    # merge ES on ObjectStore
                    if taskSpec.mergeEsOnOS():
                        specialHandling = EventServiceUtils.setHeaderForMergeAtOS(specialHandling)
                    # resurrect consumers
                    if taskSpec.resurrectConsumers():
                        specialHandling = EventServiceUtils.setHeaderToResurrectConsumers(specialHandling)
                    # set specialHandling
                    if specialHandling != "":
                        jobSpec.specialHandling = specialHandling
                    # set home cloud
                    if taskSpec.useWorldCloud():
                        jobSpec.setHomeCloud(siteSpec.cloud)
                    # allow partial finish
                    if taskSpec.allowPartialFinish():
                        jobSpec.setToAcceptPartialFinish()
                    # alternative stage-out
                    if taskSpec.mergeOutput() and not inputChunk.isMerging:
                        # disable alternative stage-out for pre-merge jobs
                        jobSpec.setAltStgOut("off")
                    else:
                        alt_stage_out = taskSpec.getAltStageOut()
                        if alt_stage_out is not None:
                            jobSpec.setAltStgOut(alt_stage_out)
                    # log to OS
                    if taskSpec.putLogToOS():
                        jobSpec.setToPutLogToOS()
                    # suppress execute string conversion
                    if taskSpec.noExecStrCnv():
                        jobSpec.setNoExecStrCnv()
                    # in-file positional event number
                    if taskSpec.inFilePosEvtNum():
                        jobSpec.setInFilePosEvtNum()
                    # register event service files
                    if taskSpec.registerEsFiles():
                        jobSpec.setRegisterEsFiles()
                    # use prefetcher
                    if taskSpec.usePrefetcher():
                        jobSpec.setUsePrefetcher()
                    # not discard events
                    if taskSpec.notDiscardEvents():
                        jobSpec.setNotDiscardEvents()
                    # decrement attemptNr of events only when failed
                    if taskSpec.decAttOnFailedES():
                        jobSpec.setDecAttOnFailedES()
                    # use zip to pin input files
                    if taskSpec.useZipToPin():
                        jobSpec.setUseZipToPin()
                    # write input to file
                    if taskSpec.writeInputToFile():
                        jobSpec.setToWriteInputToFile()
                    # set lumi block number
                    if lumiBlockNr is not None:
                        jobSpec.setLumiBlockNr(lumiBlockNr)
                    # looping check
                    if taskSpec.no_looping_check():
                        jobSpec.disable_looping_check()
                    # fake job
                    if jobSpec.computingSite == EventServiceUtils.siteIdForWaitingCoJumboJobs:
                        jobSpec.setFakeJobToIgnore()
                    # use secondary dataset name as prodDBlock
                    if setProdDBlock is False and prodDBlock is not None:
                        jobSpec.prodDBlock = prodDBlock
                    # scout
                    if inputChunk.useScout():
                        jobSpec.setScoutJobFlag()
                    # prestaging
                    if setInputPrestaging:
                        jobSpec.setInputPrestaging()
                    # HPO
                    if taskSpec.is_hpo_workflow():
                        jobSpec.set_hpo_workflow()
                    # encode job parameters
                    if taskSpec.encode_job_params():
                        jobSpec.set_encode_job_params()
                    # use secrets
                    if taskSpec.use_secrets():
                        jobSpec.set_use_secrets()
                    # debug mode
                    if taskSpec.is_debug_mode():
                        jobSpec.set_debug_mode()
                    # publish status changes
                    if taskSpec.push_status_changes():
                        jobSpec.set_push_status_changes()
                    # push job
                    if taskSpec.push_job():
                        jobSpec.set_push_job()
                    # fine-grained process
                    if taskSpec.is_fine_grained_process():
                        EventServiceUtils.set_fine_grained(jobSpec)
                    # on-site merging
                    if taskSpec.on_site_merging():
                        jobSpec.set_on_site_merging()
                    if inputChunk.isMerging:
                        jobSpec.set_pmerge_job_flag()
                    # flags propagated from task parameters to the pilot as they are
                    jobSpec.set_pilot_pass_through_flags(taskParamMap)
                    # set task queued time
                    jobSpec.set_task_queued_time(task_queued_time)
                    # extract middle name
                    middleName = ""
                    # read once: the guard is on this value and the three uses below need it
                    field_num_to_lfn = taskSpec.getFieldNumToLFN()
                    if field_num_to_lfn is not None and jobSpec.prodDBlock not in [None, "NULL", ""]:
                        if inputChunk.isMerging:
                            # extract from LFN of unmerged files
                            for tmpDatasetSpec, tmpFileSpecList in inSubChunk:
                                if not tmpDatasetSpec.isMaster():
                                    try:
                                        middleName = "." + ".".join(tmpFileSpecList[0].lfn.split(".")[4 : 4 + len(field_num_to_lfn)])  # type: ignore[union-attr]  # a column, declared optional because a fresh spec has it unset
                                    except Exception:
                                        pass
                                    break
                        else:
                            # extract from file or dataset name
                            if taskSpec.useFileAsSourceLFN():
                                for tmpDatasetSpec, tmpFileSpecList in inSubChunk:
                                    if tmpDatasetSpec.isMaster():
                                        middleName = tmpFileSpecList[0].extractFieldsStr(field_num_to_lfn)
                                        break
                            else:
                                tmpMidStr = jobSpec.prodDBlock.split(":")[-1]
                                tmpMidStrList = re.split(r"\.|_tid\d+", tmpMidStr)
                                if len(tmpMidStrList) >= max(field_num_to_lfn):
                                    middleName = ""
                                    for tmpFieldNum in field_num_to_lfn:
                                        middleName += "." + tmpMidStrList[tmpFieldNum - 1]
                    # append segment name to middle name
                    if segmentName is not None:
                        if middleName:
                            middleName += "_"
                        middleName += segmentName
                    # set provenanceID
                    provenanceID = None
                    if useBoundary is not None and useBoundary["outMap"] is True:
                        provenanceID = boundaryID
                    # instantiate template datasets
                    instantiateTmpl = False
                    instantiatedSite = None
                    if isUnMerging:
                        instantiateTmpl = True
                        instantiatedSite = siteName
                    elif taskSpec.instantiateTmpl():
                        instantiateTmpl = True
                        if taskSpec.instantiateTmplSite():
                            instantiatedSite = siteName
                    else:
                        instantiateTmpl = False
                    # multiply maxCpuCount by total master size
                    try:
                        if jobSpec.maxCpuCount > 0:  # type: ignore[operator]  # unset spec column reads back as the "NULL" sentinel; see spec_column.py
                            jobSpec.maxCpuCount *= totalMasterSize  # type: ignore[assignment,operator]  # "NULL" sentinel, see spec_column.py
                            jobSpec.maxCpuCount = int(jobSpec.maxCpuCount)
                        else:
                            # negative cpu count to suppress looping job detection
                            jobSpec.maxCpuCount *= -1  # type: ignore[assignment]  # unset spec column reads back as the "NULL" sentinel; see spec_column.py
                    except Exception:
                        pass
                    # maxWalltime
                    tmpMasterEventsList.append(totalMasterEvents)
                    CoreUtils.getJobMaxWalltime(taskSpec, inputChunk, totalMasterEvents, jobSpec, siteSpec)
                    # multiply maxDiskCount by total master size or # of events
                    try:
                        if inputChunk.isMerging:
                            jobSpec.maxDiskCount *= totalFileSize  # type: ignore[assignment]  # "NULL" sentinel, see spec_column.py
                        elif not taskSpec.outputScaleWithEvents():
                            jobSpec.maxDiskCount *= totalMasterSize  # type: ignore[assignment,operator]  # "NULL" sentinel, see spec_column.py
                        else:
                            jobSpec.maxDiskCount *= totalMasterEvents  # type: ignore[assignment]  # "NULL" sentinel, see spec_column.py
                    except Exception:
                        pass
                    # add offset to maxDiskCount
                    try:
                        if inputChunk.isMerging and splitter is not None:
                            jobSpec.maxDiskCount += max(taskSpec.getWorkDiskSize(), splitter.interceptsMerginForMerge)  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                        else:
                            jobSpec.maxDiskCount += taskSpec.getWorkDiskSize()  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                    except Exception:
                        pass
                    # add input size
                    if not CoreUtils.use_direct_io_for_job(taskSpec, siteSpec, inputChunk):
                        jobSpec.maxDiskCount += totalFileSize  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
                    # maxDiskCount in MB
                    jobSpec.maxDiskCount /= 1024 * 1024  # type: ignore[assignment, operator]  # "NULL" sentinel, see spec_column.py
                    jobSpec.maxDiskCount = int(jobSpec.maxDiskCount)
                    # cap not to go over site limit
                    if siteSpec.maxwdir and jobSpec.maxDiskCount and siteSpec.maxwdir < jobSpec.maxDiskCount:
                        jobSpec.maxDiskCount = siteSpec.maxwdir
                    # unset maxCpuCount and minRamCount for merge jobs
                    if inputChunk.isMerging:
                        if merge_max_walltime is None:
                            jobSpec.maxCpuCount = 0
                            jobSpec.maxWalltime = siteSpec.maxtime
                        else:
                            jobSpec.maxCpuCount = merge_max_walltime * 60 * 60
                            jobSpec.maxWalltime = jobSpec.maxCpuCount
                            if taskSpec.baseWalltime is not None:
                                jobSpec.maxWalltime += taskSpec.baseWalltime  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py

                        if jobSpec.minRamCount in [0, None, "NULL"]:
                            # set 2GB RAM for merge jobs by default
                            jobSpec.minRamCount = 2000

                    # set retry RAM count
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("resource_type"))
                    retry_ram = taskSpec.get_ram_for_retry(jobSpec.minRamCount)  # type: ignore[arg-type]  # "NULL" sentinel, see spec_column.py
                    if retry_ram:
                        jobSpec.set_ram_for_retry(retry_ram)
                    try:
                        jobSpec.resource_type = JobUtils.get_resource_type_job(self.resource_types, jobSpec)
                    except Exception:
                        jobSpec.resource_type = "Undefined"
                        tmpLog.error(f"set resource_type excepted with {traceback.format_exc()}")

                    # num of output files per job
                    if taskSpec.on_site_merging():
                        readStat, taskParamMap = self.readTaskParams(taskSpec, taskParamMap, tmpLog)
                        # a no-op by now, since the map was read at the top of the method,
                        # but it re-widens the name so the None goes back on the record
                        if not readStat or taskParamMap is None:
                            return failedRet
                        if "nEventsPerOutputFile" in taskParamMap and totalMasterEvents:
                            n_files_per_chunk = int(totalMasterEvents / taskParamMap["nEventsPerOutputFile"])
                        else:
                            n_files_per_chunk = 1
                    else:
                        n_files_per_chunk = 1
                    # outputs
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("outputs"))
                    # the output files of this job, keyed by stream name. Both fetches below come through
                    # the JEDI task buffer interface, which is untyped, and the bulk one through an
                    # untyped map as well, so the files are declared here
                    outSubChunk: dict[str, JediFileSpec] | None
                    if siteName in fetched_out_sub_chunks and fetched_out_sub_chunks[siteName]:
                        outSubChunk = fetched_out_sub_chunks[siteName].pop(0)
                        serialNr = fetched_serial_numbers[siteName].pop(0)
                        tmpToRegister = []
                        tmpParOutMap = fetched_parallel_out_map[siteName].pop(0)
                    else:
                        (
                            out_sub_chunk_list,
                            serial_nr_list,
                            fetched_to_register,
                            siteDsMap,
                            par_out_map_list,
                        ) = self.taskBufferIF.getOutputFiles_JEDI(
                            taskSpec.jediTaskID,  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            provenanceID,
                            simul,
                            instantiateTmpl,
                            instantiatedSite,
                            isUnMerging,
                            False,
                            siteDsMap,
                            middleName,
                            registerDatasets,
                            None,
                            fileIDPool,
                            n_files_per_chunk,
                            master_dataset_id=inputChunk.masterIndexName,
                        )
                        # a failed fetch returns None for the datasets as well as for the files, and the
                        # files are checked just below. A single fetch is for one job, the only element
                        # of each list
                        tmpToRegister = fetched_to_register if fetched_to_register is not None else []
                        outSubChunk = out_sub_chunk_list[0] if out_sub_chunk_list is not None else None
                        serialNr = serial_nr_list[0] if serial_nr_list is not None else None
                        tmpParOutMap = par_out_map_list[0]
                    if outSubChunk is None:
                        # failed
                        tmpLog.error("failed to get OutputFiles")
                        return failedRet
                    # number of outputs per job
                    if not simul:
                        try:
                            fileIDPool = fileIDPool[(num_outputs_per_job or 0) * n_files_per_chunk :]
                        except Exception:
                            fileIDPool = []
                    # update parallel output mapping
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("parallel output"))
                    for tmpParFileID, tmpParFileList in tmpParOutMap.items():
                        if tmpParFileID not in parallelOutMap:
                            parallelOutMap[tmpParFileID] = []
                        parallelOutMap[tmpParFileID] += tmpParFileList
                    for tmpToRegisterItem in tmpToRegister:
                        if tmpToRegisterItem not in datasetToRegister:
                            datasetToRegister.append(tmpToRegisterItem)
                    destinationDBlock = None
                    destination_data_block_type = None
                    for tmpFileSpec in outSubChunk.values():
                        # get dataset
                        if tmpFileSpec.datasetID not in outDsMap:
                            ds_ok, tmpDataset = self.taskBufferIF.getDatasetWithID_JEDI(taskSpec.jediTaskID, tmpFileSpec.datasetID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                            # failed, or not found: a missing row comes back as None with ds_ok set
                            if not ds_ok or tmpDataset is None:
                                tmpLog.error(f"failed to get DS with datasetID={tmpFileSpec.datasetID}")
                                return failedRet
                            outDsMap[tmpFileSpec.datasetID] = tmpDataset  # type: ignore[index]  # the id is a column, which is declared optional
                        # convert to job's FileSpec
                        tmpDatasetSpec = outDsMap[tmpFileSpec.datasetID]  # type: ignore[index]  # the id is a column, which is declared optional
                        tmpOutFileSpec = tmpFileSpec.convertToJobFileSpec(tmpDatasetSpec, useEventService=taskSpec.useEventService(siteSpec))
                        # stay output on site
                        if taskSpec.stayOutputOnSite():
                            tmpOutFileSpec.destinationSE = siteName
                            tmpOutFileSpec.destinationDBlockToken = f"dst:{siteSpec.ddm_output[scope_output]}"
                        # distributed dataset
                        tmpDistributedDestination = DataServiceUtils.getDistributedDestination(tmpOutFileSpec.destinationDBlockToken)
                        if tmpDistributedDestination is not None:
                            tmpDddKey = (siteName, tmpDistributedDestination)
                            if tmpDddKey not in dddMap:
                                dddMap[tmpDddKey] = siteSpec.ddm_endpoints_output[scope_output].getAssociatedEndpoint(tmpDistributedDestination)
                            ddd_endpoint = dddMap[tmpDddKey]
                            if ddd_endpoint is not None:
                                tmpOutFileSpec.destinationSE = siteName
                                tmpOutFileSpec.destinationDBlockToken = f"ddd:{ddd_endpoint['ddm_endpoint_name']}"
                            else:
                                tmpOutFileSpec.destinationDBlockToken = "ddd:"
                        jobSpec.addFile(tmpOutFileSpec)
                        # use the first (preferably non-log) dataset as destinationDBlock
                        if destinationDBlock is None or destination_data_block_type == "log":
                            destinationDBlock = tmpDatasetSpec.datasetName
                            destination_data_block_type = tmpDatasetSpec.type
                    if destinationDBlock is not None:
                        jobSpec.destinationDBlock = destinationDBlock
                    # get datasetSpec for parallel jobs
                    for tmpFileSpecList in parallelOutMap.values():
                        for tmpFileSpec in tmpFileSpecList:
                            if tmpFileSpec.datasetID not in outDsMap:
                                ds_ok, tmpDataset = self.taskBufferIF.getDatasetWithID_JEDI(taskSpec.jediTaskID, tmpFileSpec.datasetID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                # failed, or not found: a missing row comes back as None with ds_ok set
                                if not ds_ok or tmpDataset is None:
                                    tmpLog.error(f"failed to get DS with datasetID={tmpFileSpec.datasetID}")
                                    return failedRet
                                outDsMap[tmpFileSpec.datasetID] = tmpDataset
                    # lib.tgz. cloning jobs will set it later in increaseEventServiceConsumers
                    paramList: list[tuple[str, Any]] = []
                    if buildFileSpec is not None and not taskSpec.useEventService(siteSpec):
                        tmpBuildFileSpec = copy.copy(buildFileSpec)
                        jobSpec.addFile(tmpBuildFileSpec)
                        paramList.append(("LIB", buildFileSpec.lfn))

                    # middle name
                    paramList.append(("MIDDLENAME", middleName))
                    # segment ID
                    if segmentID is not None and segmentName is not None:
                        paramList.append(("SEGMENT_ID", segmentID))
                        paramList.append(("SEGMENT_NAME", segmentName))
                    # job parameter
                    if taskSpec.useEventService(siteSpec) and not taskSpec.useJobCloning():
                        useEStoMakeJP = True
                    else:
                        useEStoMakeJP = False
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("making job params"))
                    jobSpec.jobParameters, multiExecStep = self.makeJobParameters(
                        taskSpec,
                        inSubChunk,
                        outSubChunk,
                        serialNr,
                        paramList,
                        jobSpec,
                        simul,
                        taskParamMap,
                        inputChunk.isMerging,
                        jobSpec.Files,
                        useEStoMakeJP,
                        random_seed_list,
                        random_seed_dataset,
                        tmpLog,
                    )
                    if multiExecStep is not None:
                        jobSpec.addMultiStepExec(multiExecStep)
                    elif taskSpec.on_site_merging():
                        # add merge spec for on-site-merging
                        tmp_data = {"esmergeSpec": copy.deepcopy(taskParamMap["esmergeSpec"])}
                        tmp_data["esmergeSpec"]["nEventsPerOutputFile"] = taskParamMap["nEventsPerOutputFile"]
                        if "nEventsPerInputFile" in taskParamMap:
                            tmp_data["nEventsPerInputFile"] = taskParamMap["nEventsPerInputFile"]
                        jobSpec.addMultiStepExec(tmp_data)
                    # set destinationSE for fake co-jumbo
                    if inputChunk.useJumbo in ["fake", "only"]:
                        jobSpec.destinationSE = DataServiceUtils.checkJobDestinationSE(jobSpec)
                    # add
                    tmpJobSpecList.append(jobSpec)
                    oldPandaIDs.append(subOldPandaIDs)
                    # increment index of event service job
                    if (taskSpec.useEventService(siteSpec) or taskSpec.is_fine_grained_process()) and not inputChunk.isMerging:
                        esIndex += 1
                    # lock task
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time("lock task"))
                    if not simul and len(jobSpecList + tmpJobSpecList) % 50 == 0:
                        self.taskBufferIF.lockTask_JEDI(taskSpec.jediTaskID, self.pid)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                    if self.time_profile_level >= TIME_PROFILE_ON:
                        tmpLog.debug(stop_watch.get_elapsed_time(""))
                # increase event service consumers
                if taskSpec.useEventService(siteSpec) and not inputChunk.isMerging and inputChunk.useJumbo not in ["fake", "only"]:
                    nConsumers = taskSpec.getNumEventServiceConsumer()
                    if nConsumers is not None:
                        tmpJobSpecList, incOldPandaIDs = self.increaseEventServiceConsumers(
                            tmpJobSpecList,
                            nConsumers,
                            taskSpec.getNumSitesPerJob(),
                            parallelOutMap,
                            outDsMap,
                            oldPandaIDs[len(jobSpecList) :],
                            taskSpec,
                            inputChunk,
                            tmpMasterEventsList,
                            build_file_spec_map,
                        )
                        oldPandaIDs = oldPandaIDs[: len(jobSpecList)] + incOldPandaIDs
                # add to all list
                jobSpecList += tmpJobSpecList
            # sort
            if taskSpec.useEventService() and taskSpec.getNumSitesPerJob():
                jobSpecList, oldPandaIDs = self.sortParallelJobsBySite(jobSpecList, oldPandaIDs)
            # make jumbo jobs
            if taskSpec.getNumJumboJobs() is not None and inputChunk.useJumbo is not None and taskSpec.status == "running":
                if inputChunk.useJumbo == "only":
                    jobSpecList = self.makeJumboJobs(jobSpecList, taskSpec, inputChunk, simul, outDsMap, tmpLog)
                else:
                    jobSpecList += self.makeJumboJobs(jobSpecList, taskSpec, inputChunk, simul, outDsMap, tmpLog)
            # return
            return Interaction.SC_SUCCEEDED, jobSpecList, datasetToRegister, oldPandaIDs, parallelOutMap, outDsMap
        except UnresolvedParam:
            raise
        except Exception:
            tmpLog.error(f"{self.__class__.__name__}.doGenerate() failed with {traceback.format_exc()}")
            return failedRet

    # generate build jobs
    def doGenerateBuild(
        self,
        taskSpec: JediTaskSpec,
        cloudName: str | None,
        siteName: str,
        siteSpec: SiteSpec,
        taskParamMap: dict[str, Any],
        tmpLog: MsgWrapper,
        siteCandidate: Any,
        simul: bool = False,
    ) -> tuple[Interaction.StatusCode, JobSpec | None, FileSpec | None, list[Any]]:
        # return for failure; the caller iterates the last element after checking the status
        failedRet: tuple[Interaction.StatusCode, JobSpec | None, FileSpec | None, list[Any]] = (Interaction.SC_FAILED, None, None, [])
        periodToUselibTgz = 7
        try:
            datasetToRegister: list[Any] = []
            # get sites which share DDM endpoint
            associated_sites = DataServiceUtils.getSitesShareDDM(
                self.siteMapper, siteName, taskSpec.prodSourceLabel, JobUtils.translate_tasktype_to_jobtype(taskSpec.taskType), True
            )
            # convert to sorted unified names and remove duplicates
            associated_sites = [self.siteMapper.getSite(s).get_unified_name() for s in associated_sites]
            associated_sites = sorted(list(set(associated_sites)))
            if siteSpec.get_unified_name() in associated_sites:
                associated_sites.remove(siteSpec.get_unified_name())
            # key for map of buildSpec
            secondKey = [siteSpec.get_unified_name()] + associated_sites
            secondKey.sort()
            buildSpecMapKey = (taskSpec.jediTaskID, tuple(secondKey))
            tmpStat = True
            fileSpec: JediFileSpec | None
            datasetSpec: JediDatasetSpec | None
            if buildSpecMapKey in self.buildSpecMap:
                # reuse active lib.tgz
                if self.buildSpecMap[buildSpecMapKey] in self.active_lib_specs_map:
                    fileSpec, datasetSpec = self.active_lib_specs_map[self.buildSpecMap[buildSpecMapKey]]
                else:
                    reuseDatasetID, reuseFileID = self.buildSpecMap[buildSpecMapKey]
                    tmpStat, fileSpec, datasetSpec = self.taskBufferIF.getOldBuildFileSpec_JEDI(taskSpec.jediTaskID, reuseDatasetID, reuseFileID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                    if fileSpec is not None:
                        self.active_lib_specs_map[self.buildSpecMap[buildSpecMapKey]] = (fileSpec, datasetSpec)
            else:
                # get finished lib.tgz file
                if buildSpecMapKey in self.finished_lib_specs_map:
                    fileSpec, datasetSpec = self.finished_lib_specs_map[buildSpecMapKey]
                else:
                    tmpStat, fileSpec, datasetSpec = self.taskBufferIF.get_previous_build_file_spec(
                        taskSpec.jediTaskID,  # type: ignore[arg-type]  # the id is a column, which is declared optional
                        siteSpec.get_unified_name(),
                        associated_sites,
                    )
                    if fileSpec is not None:
                        self.finished_lib_specs_map[buildSpecMapKey] = (fileSpec, datasetSpec)
            # failed
            if not tmpStat:
                tmpLog.error(f"failed to get lib.tgz for jediTaskID={taskSpec.jediTaskID} siteName={siteName}")
                return failedRet
            # lib.tgz is already available
            if fileSpec is not None:
                if fileSpec.creationDate > naive_utcnow() - datetime.timedelta(days=periodToUselibTgz):
                    # both readers of lib.tgz return its dataset together with the file
                    pandaFileSpec = fileSpec.convertToJobFileSpec(datasetSpec, setType="input")  # type: ignore[arg-type]
                    pandaFileSpec.dispatchDBlock = pandaFileSpec.dataset
                    pandaFileSpec.prodDBlockToken = "local"
                    if fileSpec.status == "finished":
                        pandaFileSpec.status = "ready"
                    else:
                        pandaFileSpec.status = None
                    # make dummy jobSpec
                    jobSpec = JobSpec()
                    jobSpec.addFile(pandaFileSpec)
                    return Interaction.SC_SUCCEEDED, None, pandaFileSpec, datasetToRegister
                else:
                    # not to use very old lib.tgz
                    fileSpec = None
            # make job spec for build
            jobSpec = JobSpec()
            jobSpec.jobDefinitionID = 0
            jobSpec.jobExecutionID = 0
            jobSpec.attemptNr = 1
            jobSpec.maxAttempt = jobSpec.attemptNr
            jobSpec.jobName = taskSpec.taskName
            jobSpec.transformation = taskParamMap["buildSpec"]["transPath"]
            platforms = siteCandidate.get_overridden_attribute("platforms")
            if platforms:
                jobSpec.cmtConfig = platforms
            else:
                jobSpec.cmtConfig = taskSpec.get_platforms()
            if taskSpec.transHome is not None:
                jobSpec.homepackage = re.sub(r"-(?P<dig>\d+\.)", r"/\g<dig>", taskSpec.transHome)
                jobSpec.homepackage = re.sub("\r", "", jobSpec.homepackage)
            jobSpec.prodSourceLabel = taskParamMap["buildSpec"]["prodSourceLabel"]
            jobSpec.processingType = taskSpec.processingType
            jobSpec.jediTaskID = taskSpec.jediTaskID
            jobSpec.jobsetID = taskSpec.reqID
            jobSpec.reqID = taskSpec.reqID
            jobSpec.workingGroup = taskSpec.workingGroup
            jobSpec.countryGroup = taskSpec.countryGroup
            jobSpec.computingSite = siteSpec.get_unified_name()
            jobSpec.nucleus = taskSpec.nucleus
            jobSpec.cloud = cloudName
            jobSpec.VO = taskSpec.vo
            jobSpec.prodSeriesLabel = "pandatest"
            jobSpec.AtlasRelease = taskSpec.transUses
            jobSpec.AtlasRelease = re.sub("\r", "", jobSpec.AtlasRelease)
            jobSpec.lockedby = "jedi"
            jobSpec.workQueue_ID = taskSpec.workQueue_ID
            jobSpec.gshare = taskSpec.gshare
            jobSpec.container_name = taskSpec.container_name
            jobSpec.metadata = ""

            if taskSpec.coreCount == 1 or siteSpec.coreCount in [None, 0] or siteSpec.sitename != siteSpec.get_unified_name():
                jobSpec.coreCount = 1
            else:
                jobSpec.coreCount = siteSpec.coreCount

            # for the memory, we are going to use 2GB as a default value, as this was the usual ATLAS slot memory and it has always fit the build jobs.
            # There is no other major reason and it could be over-dimensioned.
            if siteSpec.maxrss:
                # maxrss is a float, and coreCount reads back as the "NULL" sentinel unset
                jobSpec.minRamCount = min(2000 * jobSpec.coreCount, siteSpec.maxrss)  # type: ignore[assignment,operator]
            else:
                jobSpec.minRamCount = 2000 * jobSpec.coreCount  # type: ignore[assignment]  # "NULL" sentinel, see spec_column.py

            try:
                jobSpec.resource_type = JobUtils.get_resource_type_job(self.resource_types, jobSpec)
            except Exception:
                jobSpec.resource_type = "Undefined"
                tmpLog.error(f"set resource_type excepted with {traceback.format_exc()}")
            # calculate the hs06 occupied by the job
            if siteSpec.corepower:
                # corepower is HS06 per core, a float, while the hs06 column is an integer
                jobSpec.hs06 = (jobSpec.coreCount or 1) * siteSpec.corepower  # type: ignore[assignment]  # default 0 and None corecount to 1
            # set CPU count
            buildJobMaxWalltime = self.taskBufferIF.getConfigValue("jobgen", "BUILD_JOB_MAX_WALLTIME", "jedi", taskSpec.vo)
            if buildJobMaxWalltime is None:
                jobSpec.maxCpuCount = 0
                jobSpec.maxWalltime = siteSpec.maxtime
            else:
                jobSpec.maxCpuCount = buildJobMaxWalltime * 60 * 60
                jobSpec.maxWalltime = jobSpec.maxCpuCount
                if taskSpec.baseWalltime is not None:
                    jobSpec.maxWalltime += taskSpec.baseWalltime  # type: ignore[operator]  # "NULL" sentinel, see spec_column.py
            jobSpec.maxCpuUnit = taskSpec.walltimeUnit
            # make libDS name
            if (
                datasetSpec is None
                or fileSpec is None
                or datasetSpec.state == "closed"
                or datasetSpec.creationTime < naive_utcnow() - datetime.timedelta(days=periodToUselibTgz)
            ):
                # make new libDS
                reusedDatasetID = None
                libDsName = f"panda.{time.strftime('%m%d%H%M%S', time.gmtime())}.{naive_utcnow().microsecond}.lib._{jobSpec.jediTaskID:06d}"
            else:
                # reuse existing DS
                reusedDatasetID = datasetSpec.datasetID
                libDsName = datasetSpec.datasetName
            jobSpec.destinationDBlock = libDsName
            jobSpec.destinationSE = siteName
            # special handling
            specialHandling = ""
            # DDM backend
            tmpDdmBackEnd = taskSpec.getDdmBackEnd()
            if tmpDdmBackEnd is not None:
                if specialHandling == "":
                    specialHandling = f"ddm:{tmpDdmBackEnd},"
                else:
                    specialHandling += f"ddm:{tmpDdmBackEnd},"
            specialHandling = specialHandling[:-1]
            if specialHandling != "":
                jobSpec.specialHandling = specialHandling
            jobSpec.set_build_job_flag()
            jobSpec.set_task_queued_time(taskSpec.get_queued_time())
            libDsFileNameBase = libDsName + ".$JEDIFILEID"
            # make lib.tgz
            libTgzName = libDsFileNameBase + ".lib.tgz"
            lib_file_spec = FileSpec()
            lib_file_spec.lfn = libTgzName
            lib_file_spec.type = "output"
            lib_file_spec.attemptNr = 0
            lib_file_spec.jediTaskID = taskSpec.jediTaskID
            lib_file_spec.dataset = jobSpec.destinationDBlock
            lib_file_spec.destinationDBlock = jobSpec.destinationDBlock
            lib_file_spec.destinationSE = jobSpec.destinationSE
            jobSpec.addFile(lib_file_spec)
            # make log
            logFileSpec = FileSpec()
            logFileSpec.lfn = libDsFileNameBase + ".log.tgz"
            logFileSpec.type = "log"
            logFileSpec.attemptNr = 0
            logFileSpec.jediTaskID = taskSpec.jediTaskID
            logFileSpec.dataset = jobSpec.destinationDBlock
            logFileSpec.destinationDBlock = jobSpec.destinationDBlock
            logFileSpec.destinationSE = jobSpec.destinationSE
            jobSpec.addFile(logFileSpec)
            # insert lib.tgz file
            tmpStat, fileIdMap = self.taskBufferIF.insertBuildFileSpec_JEDI(jobSpec, reusedDatasetID, simul)
            # failed. The map comes back as None on exactly the same path, so testing it here
            # says so once instead of at each of the five reads below
            if not tmpStat or fileIdMap is None:
                tmpLog.error(f"failed to insert libDS for jediTaskID={taskSpec.jediTaskID} siteName={siteName}")
                return failedRet
            # set attributes
            for tmpFile in jobSpec.Files:
                tmpFile.fileID = fileIdMap[tmpFile.lfn]["fileID"]
                tmpFile.datasetID = fileIdMap[tmpFile.lfn]["datasetID"]
                tmpFile.scope = fileIdMap[tmpFile.lfn]["scope"]
                # set new LFN where place holder is replaced
                tmpFile.lfn = fileIdMap[tmpFile.lfn]["newLFN"]
                if tmpFile.datasetID not in datasetToRegister:
                    datasetToRegister.append(tmpFile.datasetID)
            # append to map of buildSpec
            self.buildSpecMap[buildSpecMapKey] = (fileIdMap[libTgzName]["datasetID"], fileIdMap[libTgzName]["fileID"])
            # parameter map
            paramMap = {}
            paramMap["OUT"] = lib_file_spec.lfn
            paramMap["IN"] = taskParamMap["buildSpec"]["archiveName"]
            paramMap["SURL"] = taskParamMap["sourceURL"]
            # job parameter
            jobSpec.jobParameters = self.makeBuildJobParameters(taskParamMap["buildSpec"]["jobParameters"], paramMap)
            # tarball is transferred by DDM
            tarball_via_pilot = taskParamMap["buildSpec"].get("tarBallViaDDM")
            if tarball_via_pilot:
                # scope is None unless given as scope:dataset:lfn
                tarball_scope, tarball_dataset, tarball_lfn = RefinerUtils.parse_tarball_via_ddm(tarball_via_pilot)
                tmp_file_spec = FileSpec()
                tmp_file_spec.lfn = tarball_lfn
                tmp_file_spec.scope = tarball_scope
                tmp_file_spec.type = "input"
                tmp_file_spec.attemptNr = 0
                tmp_file_spec.jediTaskID = taskSpec.jediTaskID
                tmp_file_spec.dataset = tarball_dataset
                tmp_file_spec.prodDBlockToken = "local"
                tmp_file_spec.status = None
                jobSpec.addFile(tmp_file_spec)
                # set prodDBlock to transfer tarball via dispatch dataset
                jobSpec.prodDBlock = tmp_file_spec.dataset
            # make file spec which will be used by runJobs
            runFileSpec = copy.copy(lib_file_spec)
            runFileSpec.dispatchDBlock = lib_file_spec.dataset
            runFileSpec.destinationDBlock = None
            runFileSpec.type = "input"
            runFileSpec.prodDBlockToken = "local"
            # return
            return Interaction.SC_SUCCEEDED, jobSpec, runFileSpec, datasetToRegister
        except Exception:
            tmpLog.error(f"{self.__class__.__name__}.doGenerateBuild() failed with {traceback.format_exc()}")
            return failedRet

    # generate preprocessing jobs
    def doGeneratePrePro(
        self,
        taskSpec: JediTaskSpec,
        cloudName: str | None,
        siteName: str,
        siteSpec: SiteSpec,
        taskParamMap: dict[str, Any],
        inSubChunks: list[SubChunk],
        tmpLog: MsgWrapper,
        simul: bool = False,
    ) -> tuple[Interaction.StatusCode, JobSpec | None, list[Any]]:
        # return for failure; the caller iterates the last element after checking the status
        failedRet: tuple[Interaction.StatusCode, JobSpec | None, list[Any]] = (Interaction.SC_FAILED, None, [])
        try:
            # make job spec for preprocessing
            jobSpec = JobSpec()
            jobSpec.jobDefinitionID = 0
            jobSpec.jobExecutionID = 0
            jobSpec.attemptNr = 1
            jobSpec.maxAttempt = jobSpec.attemptNr
            jobSpec.jobName = taskSpec.taskName
            jobSpec.transformation = taskParamMap["preproSpec"]["transPath"]
            jobSpec.prodSourceLabel = taskParamMap["preproSpec"]["prodSourceLabel"]
            jobSpec.processingType = taskSpec.processingType
            jobSpec.jediTaskID = taskSpec.jediTaskID
            jobSpec.jobsetID = taskSpec.reqID
            jobSpec.reqID = taskSpec.reqID
            jobSpec.workingGroup = taskSpec.workingGroup
            jobSpec.countryGroup = taskSpec.countryGroup
            jobSpec.computingSite = siteSpec.get_unified_name()
            jobSpec.nucleus = taskSpec.nucleus
            jobSpec.cloud = cloudName
            jobSpec.VO = taskSpec.vo
            jobSpec.prodSeriesLabel = "pandatest"
            """
            jobSpec.AtlasRelease     = taskSpec.transUses
            jobSpec.AtlasRelease     = re.sub('\r','',jobSpec.AtlasRelease)
            """
            jobSpec.lockedby = "jedi"
            jobSpec.workQueue_ID = taskSpec.workQueue_ID
            jobSpec.gshare = taskSpec.gshare
            jobSpec.destinationSE = siteName
            jobSpec.metadata = ""
            jobSpec.coreCount = 1
            if siteSpec.corepower:
                # corepower is HS06 per core, a float, while the hs06 column is an integer
                jobSpec.hs06 = (jobSpec.coreCount or 1) * siteSpec.corepower  # type: ignore[assignment]
            # get log file
            out_sub_chunk_list, _, datasetToRegister, _, _ = self.taskBufferIF.getOutputFiles_JEDI(
                taskSpec.jediTaskID,  # type: ignore[arg-type]  # the id is a column, which is declared optional
                None,
                simul,
                True,
                siteName,
                False,
                True,
            )
            # a failed fetch returns None for the files and the datasets alike. A single fetch is for
            # one job, the only element of the list
            if out_sub_chunk_list is None or datasetToRegister is None:
                # failed
                tmpLog.error("doGeneratePrePro failed to get OutputFiles")
                return failedRet
            # declared, since through the JEDI task buffer interface the result is partly untyped
            outSubChunk: dict[str, JediFileSpec] = out_sub_chunk_list[0]
            outDsMap: dict[Any, JediDatasetSpec] = {}
            for tmpFileSpec in outSubChunk.values():
                # get dataset
                if tmpFileSpec.datasetID not in outDsMap:
                    ds_ok, tmpDataset = self.taskBufferIF.getDatasetWithID_JEDI(taskSpec.jediTaskID, tmpFileSpec.datasetID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                    # failed, or not found: a missing row comes back as None with ds_ok set
                    if not ds_ok or tmpDataset is None:
                        tmpLog.error(f"doGeneratePrePro failed to get logDS with datasetID={tmpFileSpec.datasetID}")
                        return failedRet
                    outDsMap[tmpFileSpec.datasetID] = tmpDataset
                # convert to job's FileSpec
                tmpDatasetSpec = outDsMap[tmpFileSpec.datasetID]
                tmpOutFileSpec = tmpFileSpec.convertToJobFileSpec(tmpDatasetSpec, setType="log")
                jobSpec.addFile(tmpOutFileSpec)
                jobSpec.destinationDBlock = tmpDatasetSpec.datasetName
            # make pseudo input
            tmpDatasetSpec, tmpFileSpecList = inSubChunks[0][0]
            tmpFileSpec = tmpFileSpecList[0]
            tmpInFileSpec = tmpFileSpec.convertToJobFileSpec(tmpDatasetSpec, setType="pseudo_input")
            jobSpec.addFile(tmpInFileSpec)
            # parameter map
            paramMap = {}
            paramMap["SURL"] = taskParamMap["sourceURL"]
            # job parameter
            jobSpec.jobParameters = self.makeBuildJobParameters(taskParamMap["preproSpec"]["jobParameters"], paramMap)
            # return
            return Interaction.SC_SUCCEEDED, jobSpec, datasetToRegister
        except Exception:
            tmpLog.error(f"{self.__class__.__name__}.doGeneratePrePro() failed with {traceback.format_exc()}")
            return failedRet

    # make job parameters
    def makeJobParameters(
        self,
        taskSpec: JediTaskSpec,
        inSubChunk: SubChunk,
        outSubChunk: dict[str, JediFileSpec],
        serialNr: int,
        paramList: list[tuple[str, Any]],
        jobSpec: JobSpec,
        simul: bool,
        taskParamMap: dict[str, Any],
        isMerging: bool,
        jobFileList: list[FileSpec],
        useEventService: bool,
        random_seed_list: list[JediFileSpec] | None,
        random_seed_dataset: JediDatasetSpec | None,
        tmp_log: MsgWrapper,
    ) -> tuple[str, dict[str, Any] | None]:
        stop_watch = CoreUtils.StopWatch("make_params")
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("init"))
        if not isMerging:
            parTemplate = taskSpec.jobParamsTemplate
        else:
            # use params template for merging
            parTemplate = taskParamMap["mergeSpec"]["jobParameters"]
        # make the list of stream/LFNs
        streamLFNsMap = {}
        # mapping between stream and dataset
        streamDsMap = {}
        # parameters for placeholders
        skipEvents = None
        maxEvents = 0
        firstEvent = None
        rndmSeed = None
        sourceURL = None
        # source URL
        if taskParamMap is not None and "sourceURL" in taskParamMap:
            sourceURL = taskParamMap["sourceURL"]
        # get random seed
        if taskSpec.useRandomSeed() and not isMerging:
            tmpRandomFileSpec: JediFileSpec | None = None
            if random_seed_list:
                tmpRandomFileSpec = random_seed_list.pop(0)
                tmpRandomDatasetSpec = random_seed_dataset
            else:
                tmpStat, randomSpecList = self.taskBufferIF.getRandomSeed_JEDI(taskSpec.jediTaskID, simul, 1)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                if tmpStat is True:
                    tmp_file_spec_list, tmpRandomDatasetSpec = randomSpecList
                    if tmp_file_spec_list:
                        tmpRandomFileSpec = tmp_file_spec_list[0]
            if tmpRandomFileSpec is not None:
                # getRandomSeed_JEDI() returns the seed dataset together with its files, and writes
                # each seed into firstEvent of the row it inserts
                tmpJobFileSpec = tmpRandomFileSpec.convertToJobFileSpec(tmpRandomDatasetSpec, setType="pseudo_input")  # type: ignore[arg-type]
                rndmSeed = tmpRandomFileSpec.firstEvent + taskSpec.getRndmSeedOffset()  # type: ignore[operator]
                jobSpec.addFile(tmpJobFileSpec)
        # input
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("input"))
        for tmpDatasetSpec, tmpFileSpecList in inSubChunk:
            # stream name
            streamName = tmpDatasetSpec.streamName
            # LFNs
            tmpLFNs: list[str] = []
            size_map = {}
            for tmpFileSpec in tmpFileSpecList:
                tmpLFNs.append(tmpFileSpec.lfn)  # type: ignore[arg-type]  # a column, declared optional because a fresh spec has it unset
                # the size only orders the files below, so one that has none goes last, like an empty one
                size_map[tmpFileSpec.lfn] = tmpFileSpec.fsize or 0
            # tweak file list if necessary
            if isMerging:
                # sort by descending size not to process empty files first
                tmpLFNs.sort(key=lambda kkk: size_map[kkk], reverse=True)
            elif taskSpec.dynamicNumEvents():
                # remove duplication for dynamic number of events while preserving the file order
                tmpLFNs = list(dict.fromkeys(tmpLFNs))
            elif not taskSpec.order_input_by():
                # remove duplication and sort by LFN unless the order is specified
                tmpLFNs = list(dict.fromkeys(tmpLFNs))
                tmpLFNs.sort()
            # change stream name and LFNs for PFN list
            if taskSpec.useListPFN() and tmpDatasetSpec.isMaster() and tmpDatasetSpec.isPseudo():
                streamName = "IN"
                tmpPFNs = []
                for tmpLFN in tmpLFNs:
                    # remove serial number and num events
                    tmpPFN = taskParamMap["pfnList"][int(tmpLFN.split(":")[0])].split("^")[0]
                    tmpPFNs.append(tmpPFN)
                tmpLFNs = tmpPFNs
            # add to map
            streamLFNsMap[streamName] = tmpLFNs
            # collect dataset or container name to be used as tmp file name
            if tmpDatasetSpec.containerName not in [None, ""]:
                streamDsMap[streamName] = tmpDatasetSpec.containerName
            else:
                # datasetName is NOT NULL for a dataset read from the DB, and the strip
                # and split below need a string either way
                streamDsMap[streamName] = tmpDatasetSpec.datasetName or ""
            streamDsMap[streamName] = re.sub("/$", "", streamDsMap[streamName])
            streamDsMap[streamName] = streamDsMap[streamName].split(":")[-1]
            # collect parameters for event-level split
            if tmpDatasetSpec.isMaster():
                # skipEvents and firstEvent
                for tmpFileSpec in tmpFileSpecList:
                    if firstEvent is None and tmpFileSpec.firstEvent is not None:
                        firstEvent = tmpFileSpec.firstEvent
                    if skipEvents is None and tmpFileSpec.startEvent is not None:
                        skipEvents = tmpFileSpec.startEvent
                    if tmpFileSpec.startEvent is not None and tmpFileSpec.endEvent is not None:
                        maxEvents += tmpFileSpec.endEvent - tmpFileSpec.startEvent + 1
        # set zero if undefined
        if skipEvents is None:
            skipEvents = 0
        # set -1 if maxEvents is zero since it breaks some apps
        if maxEvents == 0:
            maxEvents = -1
        # output
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("output"))
        for streamName, tmpFileSpec in outSubChunk.items():
            streamName = streamName.split("|")[0]
            streamLFNsMap.setdefault(streamName, [])
            streamLFNsMap[streamName].append(tmpFileSpec.lfn)  # type: ignore[arg-type]  # a column, declared optional because a fresh spec has it unset
        # extract placeholders with range expression, e.g., IN[0:2]
        for tmpMatch in re.finditer(r"\$\{([^\}]+)\}", parTemplate):
            tmpPatt = tmpMatch.group(1)
            # split to stream name and range expression
            tmpStRaMatch = re.search(r"([^\[]+)(.*)", tmpPatt)
            if tmpStRaMatch is not None:
                tmpStream = tmpStRaMatch.group(1)
                tmpRange = tmpStRaMatch.group(2)
                if tmpPatt != tmpStream and tmpStream in streamLFNsMap:
                    try:
                        exec(f"streamLFNsMap['{tmpPatt}']=streamLFNsMap['{tmpStream}']{tmpRange}", globals())
                    except Exception:
                        pass
        # loop over all streams to collect transient and final streams
        transientStreamCombo = {}
        streamToDelete = {}
        if isMerging:
            for streamName in streamLFNsMap.keys():
                # collect transient and final streams
                if streamName is not None and not streamName.startswith("TRN_"):
                    counterStreamName = "TRN_" + streamName
                    if streamName == "LOG_MERGE" and "TRN_LOG0" in streamLFNsMap:
                        transientStreamCombo[streamName] = {
                            "out": streamName,
                            "in": "TRN_LOG0",
                        }
                    elif counterStreamName not in streamLFNsMap:
                        # streams to be deleted
                        streamToDelete[streamName] = streamLFNsMap[streamName]
                        streamToDelete[counterStreamName] = []
                    else:
                        transientStreamCombo[streamName] = {
                            "out": streamName,
                            "in": counterStreamName,
                        }
        # delete empty streams
        for streamName in streamToDelete.keys():
            try:
                del streamLFNsMap[streamName]
            except Exception:
                pass
        # loop over all placeholders
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("placeholders"))
        for tmpMatch in re.finditer(r"\$\{([^\}]+)\}", parTemplate):
            placeHolder = tmpMatch.group(1)
            # remove decorators
            streamNames = placeHolder.split("/")[0]
            streamNameList = streamNames.split(",")
            listLFN = []
            for streamName in streamNameList:
                if streamName in streamLFNsMap:
                    listLFN += streamLFNsMap[streamName]
            if listLFN != []:
                decorators = re.sub("^" + streamNames, "", placeHolder)
                # long format
                if "/L" in decorators:
                    longLFNs = ""
                    for tmpLFN in listLFN:
                        if "/A" in decorators:
                            longLFNs += "'"
                        longLFNs += tmpLFN
                        if "/A" in decorators:
                            longLFNs += "'"
                        if "/S" in decorators:
                            # use white-space as separator
                            longLFNs += " "
                        else:
                            longLFNs += ","
                    if taskSpec.usingJumboJobs():
                        parTemplate = parTemplate.replace("${" + placeHolder + "}", "tmpin__cnt_" + streamDsMap[streamName])
                    else:
                        longLFNs = longLFNs[:-1]
                        parTemplate = parTemplate.replace("${" + placeHolder + "}", longLFNs)
                    continue
                # list to string
                if "/T" in decorators:
                    parTemplate = parTemplate.replace("${" + placeHolder + "}", str(listLFN))
                    continue
                # write to file
                if "/F" in decorators:
                    parTemplate = parTemplate.replace("${" + placeHolder + "}", "tmpin_" + streamDsMap[streamName])
                # single file
                if len(listLFN) == 1:
                    # just replace with the original file name
                    replaceStr = listLFN[0]
                    parTemplate = parTemplate.replace("${" + streamNames + "}", replaceStr)
                    # encoded
                    encStreamName = streamNames + "/E"
                    replaceStr = unquote(replaceStr)
                    parTemplate = parTemplate.replace("${" + encStreamName + "}", replaceStr)
                    # mathematics
                    if "/M" in decorators:
                        tmp_m = re.search(r"/M\[([^\]]+)\]", decorators)
                        if tmp_m:
                            tmp_formula = tmp_m.group(1).replace("#", listLFN[0])
                            replaceStr = str(eval(tmp_formula))
                            parTemplate = parTemplate.replace("${" + placeHolder + "}", replaceStr)
                else:
                    # compact format
                    compactLFNs = []
                    # remove attempt numbers
                    fullLFNList = ""
                    for tmpLFN in listLFN:
                        # keep full LFNs
                        fullLFNList += f"{tmpLFN},"
                        compactLFNs.append(re.sub(r"\.\d+$", "", tmpLFN))
                    fullLFNList = fullLFNList[:-1]
                    # find head and tail to convert file.1.pool,file.2.pool,file.4.pool to file.[1,2,4].pool
                    tmpHead = ""
                    tmpTail = ""
                    tmpLFN0 = compactLFNs[0]
                    tmpLFN1 = compactLFNs[1]
                    i = 0
                    for s1, s2 in zip(tmpLFN0, tmpLFN1):
                        if s1 != s2:
                            break
                        i += 1
                        tmpHead = tmpLFN0[:i]
                    i = 0
                    for s1, s2 in zip(tmpLFN0[::-1], tmpLFN1[::-1]):
                        if s1 != s2:
                            break
                        i += 1
                        tmpTail = tmpLFN0[-i:]
                    # remove numbers : ABC_00,00_XYZ -> ABC_,_XYZ
                    tmpHead = re.sub(r"\d*$", "", tmpHead)
                    tmpTail = re.sub(r"^\d*", "", tmpTail)
                    # create compact parameter
                    compactPar = f"{tmpHead}["
                    for tmpLFN in compactLFNs:
                        # extract number
                        tmpLFN = re.sub(f"^{tmpHead}", "", tmpLFN)
                        tmpLFN = re.sub(f"{tmpTail}$", "", tmpLFN)
                        compactPar += f"{tmpLFN},"
                    compactPar = compactPar[:-1]
                    compactPar += f"]{tmpTail}"
                    # check contents in []
                    conMatch = re.search(r"\[([^\]]+)\]", compactPar)
                    if conMatch is not None and re.search(r"^[\d,]+$", conMatch.group(1)) is not None:
                        # replace with compact format
                        replaceStr = compactPar
                    else:
                        # replace with full format since [] contains non digits
                        replaceStr = fullLFNList
                    parTemplate = parTemplate.replace("${" + streamNames + "}", replaceStr)
                    # encoded
                    encStreamName = streamNames + "/E"
                    replaceStr = unquote(fullLFNList)
                    parTemplate = parTemplate.replace("${" + encStreamName + "}", replaceStr)
        # replace params related to transient files
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("transient files"))
        replaceStrMap = {}
        emptyStreamMap: dict[str, Any] = {}
        for streamName, transientStreamMap in transientStreamCombo.items():
            # remove serial number
            streamNameBase = re.sub(r"\d+$", "", streamName)
            # empty streams
            if streamNameBase not in emptyStreamMap:
                emptyStreamMap[streamNameBase] = []
            # make param
            replaceStr = ""
            if streamLFNsMap[transientStreamMap["in"]] == []:
                emptyStreamMap[streamNameBase].append(streamName)
            else:
                for tmpLFN in streamLFNsMap[transientStreamMap["in"]]:
                    replaceStr += f"{tmpLFN},"
                replaceStr = replaceStr[:-1]
                replaceStr += ":"
                for tmpLFN in streamLFNsMap[transientStreamMap["out"]]:
                    replaceStr += f"{tmpLFN},"
                replaceStr = replaceStr[:-1]
            # concatenate per base stream name
            if streamNameBase not in replaceStrMap:
                replaceStrMap[streamNameBase] = ""
            replaceStrMap[streamNameBase] += f"{replaceStr} "
        for streamNameBase, replaceStr in replaceStrMap.items():
            targetName = "${TRN_" + streamNameBase + ":" + streamNameBase + "}"
            if targetName in parTemplate:
                parTemplate = parTemplate.replace(targetName, replaceStr)
                # remove outputs with empty input files
                for emptyStream in emptyStreamMap[streamNameBase]:
                    tmpFileIdx = 0
                    for tmpJobFileSpec in jobFileList:
                        if tmpJobFileSpec.lfn in streamLFNsMap[emptyStream]:
                            jobFileList.pop(tmpFileIdx)
                            break
                        tmpFileIdx += 1
        # remove outputs and params for deleted streams
        for streamName, deletedLFNs in streamToDelete.items():
            # remove params
            parTemplate = re.sub(r"--[^=]+=\$\{" + streamName + r"\}", "", parTemplate)
            # remove output files
            if deletedLFNs == []:
                continue
            tmpFileIdx = 0
            for tmpJobFileSpec in jobFileList:
                if tmpJobFileSpec.lfn in deletedLFNs:
                    jobFileList.pop(tmpFileIdx)
                    break
                tmpFileIdx += 1
        # replace placeholders for numbers
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("numbers"))
        if serialNr is None:
            serialNr = 0
        for streamName, parVal in [
            ("SN", serialNr),
            ("SN/P", f"{serialNr:06d}"),
            ("RNDMSEED", rndmSeed),
            ("MAXEVENTS", maxEvents),
            ("SKIPEVENTS", skipEvents),
            ("FIRSTEVENT", firstEvent),
            ("SURL", sourceURL),
            ("ATTEMPTNR", jobSpec.attemptNr),
        ] + paramList:
            # ignore undefined
            if parVal is None:
                continue
            # replace
            parTemplate = parTemplate.replace("${" + streamName + "}", str(parVal))
        # replace unmerge files
        for jobFileSpec in jobFileList:
            if jobFileSpec.isUnMergedOutput():
                mergedFileName = re.sub(r"^panda\.um\.", "", jobFileSpec.lfn)
                parTemplate = parTemplate.replace(mergedFileName, jobFileSpec.lfn)
        # remove duplicated panda.um
        parTemplate = parTemplate.replace("panda.um.panda.um.", "panda.um.")
        # remove ES parameters if necessary
        if useEventService:
            parTemplate = parTemplate.replace("<PANDA_ES_ONLY>", "")
            parTemplate = parTemplate.replace("</PANDA_ES_ONLY>", "")
        else:
            parTemplate = re.sub("<PANDA_ES_ONLY>[^<]*</PANDA_ES_ONLY>", "", parTemplate)
            parTemplate = re.sub("<PANDA_ESMERGE.*>[^<]*</PANDA_ESMERGE.*>", "", parTemplate)
        # multi-step execution
        if not taskSpec.is_multi_step_exec():
            multiExecSpec = None
        else:
            multiExecSpec = copy.deepcopy(taskParamMap["multiStepExec"])
            for k, v in multiExecSpec.items():
                for kk, vv in v.items():
                    # resolve placeholders
                    new_vv = vv.replace("${TRF_ARGS}", parTemplate)
                    new_vv = new_vv.replace("${TRF}", jobSpec.transformation)
                    v[kk] = new_vv
        # check unresolved placeholders
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time("unresolved placeholders"))
        matchI = re.search(r"\${IN.*}", parTemplate)
        if matchI is None:
            matchI = re.search(r"\${SEQNUMBER}", parTemplate)
        if matchI is not None:
            raise UnresolvedParam(f"unresolved {matchI.group(0)} when making job parameters")
        # return
        if self.time_profile_level >= TIME_PROFILE_DEEP:
            tmp_log.debug(stop_watch.get_elapsed_time(""))
        return parTemplate, multiExecSpec

    # make build/prepro job parameters
    def makeBuildJobParameters(self, jobParameters: str, paramMap: dict[str, Any]) -> str:
        parTemplate = jobParameters
        # replace placeholders
        for streamName, parVal in paramMap.items():
            # ignore undefined
            if parVal is None:
                continue
            # replace
            parTemplate = parTemplate.replace("${" + streamName + "}", str(parVal))
        # return
        return parTemplate

    # increase event service consumers
    def increaseEventServiceConsumers(
        self,
        pandaJobs: list[JobSpec],
        nConsumers: int,
        nSitesPerJob: int,
        parallelOutMap: dict[int, Any],
        outDsMap: dict[int, JediDatasetSpec],
        oldPandaIDs: list[Any],
        taskSpec: JediTaskSpec,
        inputChunk: InputChunk,
        masterEventsList: list[int],
        build_spec_map: dict[str, Any],
    ) -> tuple[list[JobSpec], list[Any]]:
        newPandaJobs = []
        newOldPandaIDs = []
        for pandaJob, oldPandaID, masterEvents in zip(pandaJobs, oldPandaIDs, masterEventsList):
            for iConsumers in range(nConsumers):
                newPandaJob = self.clonePandaJob(
                    pandaJob,
                    iConsumers,
                    parallelOutMap,
                    outDsMap,
                    taskSpec=taskSpec,
                    inputChunk=inputChunk,
                    totalMasterEvents=masterEvents,
                    build_spec_map=build_spec_map,
                )
                newPandaJobs.append(newPandaJob)
                newOldPandaIDs.append(oldPandaID)
        # return
        return newPandaJobs, newOldPandaIDs

    # close panda job with new specialHandling
    # taskSpec and inputChunk are dereferenced before the guard further down tests them,
    # so the None defaults they used to carry were never viable; both call sites pass them
    def clonePandaJob(
        self,
        pandaJob: JobSpec,
        index: int,
        parallelOutMap: dict[int, list[JediFileSpec]],
        outDsMap: dict[int, JediDatasetSpec],
        sites: list[str] | None = None,
        forJumbo: bool = False,
        taskSpec: JediTaskSpec = None,  # type: ignore[assignment]
        inputChunk: InputChunk = None,  # type: ignore[assignment]
        totalMasterEvents: int | None = None,
        build_spec_map: dict[str, Any] | None = None,
    ) -> JobSpec:
        newPandaJob = copy.copy(pandaJob)
        if sites is None:
            sites = newPandaJob.computingSite.split(",")
        nSites = len(sites)
        # set site for parallel jobs
        newPandaJob.computingSite = sites[index % nSites]
        siteSpec = self.siteMapper.getSite(newPandaJob.computingSite)
        scope_input, scope_output = select_scope(siteSpec, pandaJob.prodSourceLabel, pandaJob.job_label)
        siteCandidate = inputChunk.getSiteCandidate(newPandaJob.computingSite)
        newPandaJob.computingSite = siteSpec.get_unified_name()
        if taskSpec.coreCount == 1 or siteSpec.coreCount in [None, 0]:
            newPandaJob.coreCount = 1
        else:
            newPandaJob.coreCount = siteSpec.coreCount
        if taskSpec is not None and inputChunk is not None:
            newPandaJob.minRamCount, newPandaJob.minRamUnit = JobUtils.getJobMinRamCount(taskSpec, inputChunk, siteSpec, newPandaJob.coreCount)
            # hs06 is an integer column taking a float, as above
            newPandaJob.hs06 = (newPandaJob.coreCount or 1) * siteSpec.corepower  # type: ignore[assignment]
            if totalMasterEvents is not None:
                CoreUtils.getJobMaxWalltime(taskSpec, inputChunk, totalMasterEvents, newPandaJob, siteSpec)
        try:
            newPandaJob.resource_type = JobUtils.get_resource_type_job(self.resource_types, newPandaJob)
        except Exception:
            newPandaJob.resource_type = "Undefined"
        platforms = siteCandidate.get_overridden_attribute("platforms")
        if platforms:
            newPandaJob.cmtConfig = platforms
        datasetList = set()
        # reset SH for jumbo
        if forJumbo:
            EventServiceUtils.removeHeaderForES(newPandaJob)
        # clone files
        newPandaJob.Files = []
        for fileSpec in pandaJob.Files:
            # copy files
            if (
                forJumbo
                or nSites == 1
                or fileSpec.type not in ["log", "output"]
                or (fileSpec.fileID in parallelOutMap and len(parallelOutMap[fileSpec.fileID]) == 1)
            ):
                newFileSpec = copy.copy(fileSpec)
            else:
                parallelFileSpec = parallelOutMap[fileSpec.fileID][index % nSites]  # type: ignore[index]  # "NULL" sentinel, see spec_column.py
                datasetSpec = outDsMap[parallelFileSpec.datasetID]  # type: ignore[index]  # the id is a column, which is declared optional
                newFileSpec = parallelFileSpec.convertToJobFileSpec(datasetSpec, useEventService=True)
            # set locality
            if inputChunk is not None and newFileSpec.type == "input":
                if siteCandidate is not None:
                    locality = siteCandidate.getFileLocality(newFileSpec)
                    if locality in ["localdisk", "remote"]:
                        newFileSpec.status = "ready"
                    elif locality == "cache":
                        newFileSpec.status = "cached"
                    else:
                        newFileSpec.status = None
            # use log/output files and only one input file per dataset for jumbo jobs
            if forJumbo:
                # reset fileID to avoid updating JEDI tables
                newFileSpec.fileID = None
                if newFileSpec.type in ["log", "output"]:
                    pass
                elif newFileSpec.type == "input" and newFileSpec.datasetID not in datasetList:
                    datasetList.add(newFileSpec.datasetID)
                    # reset LFN etc since jumbo job runs on any file
                    newFileSpec.lfn = "any"
                    newFileSpec.GUID = None
                    # reset status to trigger input data transfer
                    newFileSpec.status = None
                else:
                    continue
            # append PandaID as suffix for log files to avoid LFN duplication
            if newFileSpec.type == "log":
                newFileSpec.lfn += ".$PANDAID"
            if (nSites > 1 or forJumbo) and fileSpec.type in ["log", "output"]:
                # distributed dataset
                datasetSpec = outDsMap[newFileSpec.datasetID]  # type: ignore[index]  # "NULL" sentinel, see spec_column.py
                tmpDistributedDestination = DataServiceUtils.getDistributedDestination(datasetSpec.storageToken)
                if tmpDistributedDestination is not None:
                    tmpDestination = siteSpec.ddm_endpoints_output[scope_output].getAssociatedEndpoint(tmpDistributedDestination)
                    # change destination
                    newFileSpec.destinationSE = newPandaJob.computingSite
                    if tmpDestination is not None:
                        newFileSpec.destinationDBlockToken = f"ddd:{tmpDestination['ddm_endpoint_name']}"
            newPandaJob.addFile(newFileSpec)
        if build_spec_map and newPandaJob.computingSite in build_spec_map:
            tmp_build_file = copy.copy(build_spec_map[newPandaJob.computingSite])
            newPandaJob.addFile(tmp_build_file)
            newPandaJob.jobParameters = newPandaJob.jobParameters.replace("${LIB}", tmp_build_file.lfn)
        return newPandaJob

    # make jumbo jobs
    def makeJumboJobs(
        self, pandaJobs: list[JobSpec], taskSpec: JediTaskSpec, inputChunk: InputChunk, simul: bool, outDsMap: dict[int, JediDatasetSpec], tmpLog: MsgWrapper
    ) -> list[JobSpec]:
        jumboJobs: list[Any] = []
        # no original
        if len(pandaJobs) == 0:
            return jumboJobs
        # get active jumbo jobs
        if not simul:
            activeJumboJobs = self.taskBufferIF.getActiveJumboJobs_JEDI(taskSpec.jediTaskID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
        else:
            activeJumboJobs = {}
        # enough jobs. A task with jumbo enabled but no nJumboJobs rule has no number to work
        # from, which asks for none; the subtraction below used to reach that case with a None
        num_jumbo_jobs = taskSpec.getNumJumboJobs()
        if num_jumbo_jobs is None:
            return jumboJobs
        numNewJumboJobs = num_jumbo_jobs - len(activeJumboJobs)
        if numNewJumboJobs <= 0:
            return jumboJobs
        # sites which already have jumbo jobs
        sitesWithJumbo: dict[str, Any] = dict()
        for tmpPandaID, activeJumboJob in activeJumboJobs.items():
            sitesWithJumbo.setdefault(activeJumboJob["site"], [])
            if activeJumboJob["status"] not in ["transferring", "holding"]:
                sitesWithJumbo[activeJumboJob["site"]].append(tmpPandaID)
        # sites with enough jumbo
        maxJumboPerSite = taskSpec.getMaxJumboPerSite()
        ngSites = []
        for tmpSite, tmpPandaIDs in sitesWithJumbo.items():
            if len(tmpPandaIDs) >= maxJumboPerSite:
                ngSites.append(tmpSite)
        # get sites
        newSites = []
        for i in range(numNewJumboJobs):
            siteCandidate = inputChunk.getOneSiteCandidateForJumbo(ngSites)
            if siteCandidate is None:
                break
            newSites.append(siteCandidate.siteName)
            # check if enough
            sitesWithJumbo.setdefault(siteCandidate.siteName, [])
            sitesWithJumbo[siteCandidate.siteName].append(None)
            if len(sitesWithJumbo[siteCandidate.siteName]) >= maxJumboPerSite:
                ngSites.append(siteCandidate.siteName)
        nJumbo = len(newSites)
        newSites.sort()
        # get job parameter of the first job
        if nJumbo > 0:
            jobParams, outFileMap = self.taskBufferIF.getJobParamsOfFirstJob_JEDI(taskSpec.jediTaskID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
            if jobParams is None:
                tmpLog.error("cannot get first job for jumbo")
                return jumboJobs
        # make jumbo jobs
        for iJumbo in range(nJumbo):
            newJumboJob = self.clonePandaJob(pandaJobs[0], iJumbo, {}, outDsMap, newSites, True, taskSpec=taskSpec, inputChunk=inputChunk)
            newJumboJob.eventService = EventServiceUtils.jumboJobFlagNumber
            # job params inherit from the first job since first_event etc must be the first value
            if jobParams != "":
                newJumboJob.jobParameters = jobParams
                # change output file name
                for outDatasetID, outLFN in outFileMap.items():  # type: ignore[union-attr]
                    for fileSpec in newJumboJob.Files:
                        if fileSpec.type == "output" and fileSpec.datasetID == outDatasetID:
                            newJumboJob.jobParameters = newJumboJob.jobParameters.replace(outLFN, fileSpec.lfn)
                            break
            jumboJobs.append(newJumboJob)
        # return
        return jumboJobs

    # sort parallel jobs by site
    def sortParallelJobsBySite(self, pandaJobs: list[JobSpec], oldPandaIDs: list[Any]) -> tuple[list[JobSpec], list[Any]]:
        tmpMap: dict[str, Any] = {}
        oldMap: dict[str, Any] = {}
        for pandaJob, oldPandaID in zip(pandaJobs, oldPandaIDs):
            if pandaJob.computingSite not in tmpMap:
                tmpMap[pandaJob.computingSite] = []
            if pandaJob.computingSite not in oldMap:
                oldMap[pandaJob.computingSite] = []
            tmpMap[pandaJob.computingSite].append(pandaJob)
            oldMap[pandaJob.computingSite].append(oldPandaID)
        newPandaJobs = []
        newOldPandaIds = []
        for computingSite in tmpMap.keys():
            newPandaJobs += tmpMap[computingSite]
            newOldPandaIds += oldMap[computingSite]
        # return
        return newPandaJobs, newOldPandaIds

    # get the largest attempt number
    def getLargestAttemptNr(self, inSubChunk: SubChunk) -> int:
        largestAttemptNr = 0
        for tmpDatasetSpec, tmpFileSpecList in inSubChunk:
            if tmpDatasetSpec.isMaster():
                for tmpFileSpec in tmpFileSpecList:
                    if tmpFileSpec.attemptNr is not None and tmpFileSpec.attemptNr > largestAttemptNr:
                        largestAttemptNr = tmpFileSpec.attemptNr
        return largestAttemptNr + 1

    # touch sandbox files
    def touchSandoboxFiles(
        self, task_spec: JediTaskSpec, task_param_map: dict[str, Any] | None, tmp_log: MsgWrapper
    ) -> tuple[Interaction.StatusCode, str | None, dict[str, Any] | None]:
        # get task parameter map
        tmpStat, taskParamMap = self.readTaskParams(task_spec, task_param_map, tmp_log)
        if not tmpStat or taskParamMap is None:
            return Interaction.SC_FAILED, "failed to get task parameter dict", taskParamMap
        # look for sandbox
        sandboxName = RefinerUtils.get_sandbox_name(taskParamMap)
        # tarball is downloaded by pilot
        tarball_via_pilot = "tarBallViaDDM" in taskParamMap or ("buildSpec" in taskParamMap and "tarBallViaDDM" in taskParamMap["buildSpec"])
        if sandboxName is not None and not tarball_via_pilot:
            tmpRes = self.taskBufferIF.extendSandboxLifetime_JEDI(task_spec.jediTaskID, sandboxName)  # type: ignore[arg-type]  # the id is a column, which is declared optional
            tmp_log.debug(f"extend lifetime for {sandboxName} with {tmpRes}")
            if not tmpRes:
                errMsg = "user sandbox file unavailable. resubmit the task with --useNewCode"
                return Interaction.SC_FAILED, errMsg, taskParamMap
        return Interaction.SC_SUCCEEDED, None, taskParamMap


# launch


def launcher(
    commuChannel: Connection,
    taskBufferIF: "JediTaskBufferInterface",
    ddmIF: "DDMInterface",
    vos: str | list[str] | None,
    prodSourceLabels: str | list[str] | None,
    cloudList: list[str | None],
    withThrottle: bool = True,
    execJobs: bool = True,
    loopCycle_cust: int | None = None,
    test_mode: bool = False,
) -> None:
    p = JobGenerator(commuChannel, taskBufferIF, ddmIF, vos, prodSourceLabels, cloudList, withThrottle, execJobs, loopCycle_cust, test_mode)
    p.start()
