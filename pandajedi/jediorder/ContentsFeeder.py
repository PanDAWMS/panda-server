import math
import os
import re
import socket
import time
import traceback
import uuid
from multiprocessing.connection import Connection
from typing import TYPE_CHECKING, Any

from pandajedi.jedibrokerage import workflow_affinity
from pandajedi.jediconfig import jedi_config
from pandajedi.jedicore import Interaction
from pandajedi.jedicore.MsgWrapper import MsgWrapper
from pandajedi.jedicore.ScoutUtils import get_num_scout_chunks_for_dataset
from pandajedi.jedicore.ThreadUtils import ListWithLock, ThreadPool, WorkerThread
from pandajedi.jedirefine import RefinerUtils
from pandaserver.taskbuffer.JediDatasetSpec import JediDatasetSpec
from pandaserver.taskbuffer.JediTaskSpec import WORKFLOW_HOLDUP_BROKERAGE, JediTaskSpec

from .JediKnight import JediKnight

if TYPE_CHECKING:
    from pandajedi.jedicore.JediTaskBuffer import JediTaskBuffer
    from pandajedi.jedicore.JediTaskBufferInterface import JediTaskBufferInterface
    from pandajedi.jediddm.DDMInterface import DDMInterface

try:
    import idds.common.constants
    import idds.common.utils
    from idds.client.client import Client as iDDS_Client
except ImportError:
    pass

from pandacommon.pandalogger.PandaLogger import PandaLogger
from pandacommon.pandautils.PandaUtils import naive_utcnow

logger = PandaLogger().getLogger(__name__.split(".")[-1])


# worker class to take care of DatasetContents table
class ContentsFeeder(JediKnight):
    # constructor
    def __init__(
        self,
        commuChannel: Connection,
        taskBufferIF: "JediTaskBufferInterface",
        ddmIF: "DDMInterface",
        vos: str | list[str] | None,
        prodSourceLabels: str | list[str] | None,
    ) -> None:
        self.vos = self.parseInit(vos)
        self.prodSourceLabels = self.parseInit(prodSourceLabels)
        self.pid = f"{socket.getfqdn().split('.')[0]}-{os.getpid()}_{os.getpgrp()}-con"
        JediKnight.__init__(self, commuChannel, taskBufferIF, ddmIF, logger)

    # main
    def start(self) -> None:
        # start base class
        JediKnight.start(self)
        # go into main loop
        while True:
            startTime = naive_utcnow()
            try:
                # loop over all vos
                for vo in self.vos:
                    # loop over all sourceLabels
                    for prodSourceLabel in self.prodSourceLabels:
                        # get the list of datasets to feed contents to DB
                        tmpList = self.taskBufferIF.getDatasetsToFeedContents_JEDI(vo, prodSourceLabel)
                        if tmpList is None:
                            # failed
                            logger.error("failed to get the list of datasets to feed contents")
                        else:
                            logger.debug(f"got {len(tmpList)} datasets")
                            # put to a locked list
                            dsList = ListWithLock(tmpList)
                            # make thread pool
                            threadPool = ThreadPool()
                            # make workers
                            nWorker = jedi_config.confeeder.nWorkers
                            for iWorker in range(nWorker):
                                thr = ContentsFeederThread(dsList, threadPool, self.taskBufferIF, self.ddmIF, self.pid)
                                thr.start()
                            # join
                            threadPool.join()
            except Exception as e:
                logger.error(f"failed in {self.__class__.__name__}.start() with {type(e).__name__} {e}")
            # sleep if needed
            loopCycle = jedi_config.confeeder.loopCycle
            timeDelta = naive_utcnow() - startTime
            sleepPeriod = loopCycle - timeDelta.seconds
            if sleepPeriod > 0:
                time.sleep(sleepPeriod)
            # randomize cycle
            self.randomSleep(max_val=loopCycle)


# thread for real worker
class ContentsFeederThread(WorkerThread):
    # constructor
    # the message-driven feeder builds one of these with no list and no pool, and calls
    # feed_contents_to_tasks() directly, so both are Optional here
    def __init__(
        self,
        taskDsList: ListWithLock | None,
        threadPool: ThreadPool | None,
        taskbufferIF: "JediTaskBufferInterface | JediTaskBuffer",
        ddmIF: "DDMInterface",
        pid: str,
    ) -> None:
        # initialize worker with no semaphore
        WorkerThread.__init__(self, None, threadPool, logger)
        # attributres
        self.taskDsList = taskDsList
        self.taskBufferIF = taskbufferIF
        self.ddmIF = ddmIF
        self.msgType = "contentsfeeder"
        self.pid = pid

    # main
    def runImpl(self) -> None:
        if self.taskDsList is None:
            # only the message-driven feeder builds one of these without a list, and it
            # calls feed_contents_to_tasks() directly rather than starting the thread
            self.logger.error(f"{self.__class__.__name__} has no dataset list to work on")
            return
        while True:
            try:
                # get a part of list
                nTasks = 10
                taskDsList = self.taskDsList.get(nTasks)
                # no more datasets
                if len(taskDsList) == 0:
                    self.logger.debug(f"{self.__class__.__name__} terminating since no more items")
                    return
                # feed to tasks
                self.feed_contents_to_tasks(taskDsList)
            except Exception as e:
                logger.error(f"{self.__class__.__name__} failed in runImpl() with {str(e)}: {traceback.format_exc()}")

    # feed contents to tasks
    def feed_contents_to_tasks(self, task_ds_list: list[tuple[int, list[JediDatasetSpec]]], real_run: bool = True) -> None:
        # max number of file records per dataset
        maxFileRecords = 200000
        # loop over all tasks
        for jediTaskID, dsList in task_ds_list:
            allUpdated = True
            taskBroken = False
            taskOnHold = False
            runningTask = False
            taskToFinish = False
            missingMap = {}
            datasetsIdxConsistency = []

            # get task
            tmpStat, taskSpec = self.taskBufferIF.getTaskWithID_JEDI(jediTaskID, False, real_run, self.pid, 10)
            if not tmpStat or taskSpec is None:
                self.logger.debug(f"failed to get taskSpec for jediTaskID={jediTaskID}")
                continue
            # get constituent datasets grouped by their master input datasetID
            # keyed by the master input dataset's datasetID, holding (datasetID, name)
            constituent_by_master: dict[int, list[tuple[int, str]]] = {}
            _, c_datasets = self.taskBufferIF.getDatasetsWithJediTaskID_JEDI(jediTaskID, [JediDatasetSpec.get_constituent_input_type()])
            if c_datasets:
                for c_ds in c_datasets:
                    constituent_by_master.setdefault(c_ds.masterID, []).append((c_ds.datasetID, c_ds.datasetName))  # type: ignore[arg-type]

            # make logger
            try:
                gshare = "_".join(taskSpec.gshare.split(" "))  # type: ignore[union-attr]
            except Exception:
                gshare = "Undefined"
            tmpLog = MsgWrapper(self.logger, f"<jediTaskID={jediTaskID} gshare={gshare}>")
            tmpLog.debug(f"taskStatus={taskSpec.status} oldStatus={taskSpec.oldStatus}")

            # check if task is applicable for contents update
            if taskSpec.status not in JediTaskSpec.statusToUpdateContents() and not JediTaskSpec.can_update_contents_dynamic(
                taskSpec.status, taskSpec.oldStatus
            ):
                tmpLog.debug("task is not applicable for contents update")
                tmpStat = self.taskBufferIF.unlockSingleTask_JEDI(jediTaskID, self.pid)
                tmpLog.debug(f"unlocked with {tmpStat}")
                continue

            try:
                # get task parameters
                taskParam = self.taskBufferIF.getTaskParamsWithID_JEDI(jediTaskID)
                taskParamMap = RefinerUtils.decodeJSON(taskParam)  # type: ignore[arg-type]
            except Exception as e:
                tmpLog.error(f"task param conversion from json failed with {str(e)}")
                # unlock
                tmpStat = self.taskBufferIF.unlockSingleTask_JEDI(jediTaskID, self.pid)
                tmpLog.debug(f"unlocked with {tmpStat}")
                continue
            # renaming of parameters
            if "nEventsPerInputFile" in taskParamMap:
                taskParamMap["nEventsPerFile"] = taskParamMap["nEventsPerInputFile"]
            # the number of files per job
            nFilesPerJob = taskSpec.getNumFilesPerJob()
            # the number of chunks used by scout, shared by all master input datasets
            nChunksForScoutTotal = 10
            nChunksForScout = nChunksForScoutTotal

            # skip files used by another task
            if "skipFilesUsedBy" in taskParamMap:
                skipFilesUsedBy = taskParamMap["skipFilesUsedBy"]
            else:
                skipFilesUsedBy = None
            # check no wait
            noWaitParent = False
            parentOutDatasets = set()
            if taskSpec.noWaitParent() and taskSpec.parent_tid not in [None, taskSpec.jediTaskID]:
                tmpStat = self.taskBufferIF.checkParentTask_JEDI(taskSpec.parent_tid, taskSpec.jediTaskID)
                if tmpStat is None or tmpStat == "running":
                    noWaitParent = True
                    # get output datasets from parent task
                    tmpParentStat, tmpParentOutDatasets = self.taskBufferIF.getDatasetsWithJediTaskID_JEDI(taskSpec.parent_tid, ["output", "log"])
                    # collect dataset names
                    for tmpParentOutDataset in tmpParentOutDatasets:  # type: ignore[union-attr]
                        parentOutDatasets.add(tmpParentOutDataset.datasetName)
                        if tmpParentOutDataset.containerName:
                            if tmpParentOutDataset.containerName.endswith("/"):
                                parentOutDatasets.add(tmpParentOutDataset.containerName)
                                parentOutDatasets.add(tmpParentOutDataset.containerName[:-1])
                            else:
                                parentOutDatasets.add(tmpParentOutDataset.containerName)
                                parentOutDatasets.add(tmpParentOutDataset.containerName + "/")
            # loop over all datasets
            nFilesMaster = 0
            nFilesMasterReady = 0
            checkedMaster = False
            setFrozenTime = True
            master_offset = None
            master_is_open = False
            # brokerage holdup by the workflow: a step with no input waits for its data-bound
            # siblings to be placed, so that it can follow them; it is released by the workflow
            # manager watchdog, or let go here once it has been through the regular pending cycle.
            # Decided before any dataset is fed: a held task must keep its datasets in defined,
            # since a defined task whose datasets are all ready is never picked up by the feeder
            # again once the hold is lifted
            if not taskOnHold and not taskBroken and taskSpec.is_workflow_brokerage_holdup():
                wait_minutes = getattr(getattr(jedi_config, "watchdog", None), "waitForPending", 60)
                if workflow_affinity.brokerage_holdup_expired(taskSpec.creationDate, naive_utcnow(), wait_minutes):
                    self.expire_brokerage_holdup(taskSpec, tmpLog)
                else:
                    taskOnHold = True
                    taskSpec.setErrDiag(f"held until the data-bound steps of workflow {taskSpec.get_workflow_id()} are brokered")
                    tmpLog.info("task to hold up brokerage by workflow")
            # the DDM plugin for the task's VO, None when the configuration has none for it,
            # and not looked up for a held task, which feeds no dataset in this pass
            ddmIF = None if taskBroken or taskOnHold else self.ddmIF.getInterface(taskSpec.vo, taskSpec.cloud)
            if ddmIF is None and not taskBroken and not taskOnHold:
                # not a fault of the task, so the same answer the metadata and file lookups
                # below give for a DDM problem that may yet clear: hold it, and say what was
                # missing instead of raising AttributeError from somewhere inside the loop
                tmp_err_str = f"no DDM interface for vo={taskSpec.vo} cloud={taskSpec.cloud}"
                tmpLog.error(tmp_err_str)
                taskSpec.setErrDiag(tmp_err_str)
                taskOnHold = True
            if ddmIF is not None:
                origNumFiles = None
                if "nFiles" in taskParamMap:
                    origNumFiles = taskParamMap["nFiles"]
                # containerName is NULL for a dataset that is not in a container, and the
                # only reader below splits it, so those entries have nothing to offer
                id_to_container = {ds.datasetID: ds.containerName for ds in dsList if ds.containerName is not None}
                skip_secondaries = False
                # the number of master input datasets to which scout chunks are distributed
                num_remaining_scout_datasets = len(
                    [
                        tmpDatasetSpec
                        for tmpDatasetSpec in dsList
                        if tmpDatasetSpec.isMaster() and taskSpec.useScout() and (tmpDatasetSpec.status != "toupdate" or not taskSpec.isPostScout())
                    ]
                )
                for datasetSpec in dsList:
                    tmpLog.debug(f"start loop for {datasetSpec.datasetName}(id={datasetSpec.datasetID})")
                    if datasetSpec.datasetName is None or datasetSpec.datasetID is None:
                        # both are NOT NULL in the schema, so a spec read from the DB
                        # carries them; one that does not cannot be looked up at all
                        tmpLog.error("skip a dataset that has no name or no datasetID")
                        allUpdated = False
                        continue
                    if skip_secondaries and not datasetSpec.isMaster():
                        tmpLog.debug(f"skip {datasetSpec.datasetName} since it is secondary")
                        continue
                    # index consistency
                    if datasetSpec.indexConsistent():
                        datasetsIdxConsistency.append(datasetSpec.datasetID)
                    # prestaging
                    if taskSpec.inputPreStaging() and (datasetSpec.isMaster() or datasetSpec.isSeqNumber()):
                        if datasetSpec.is_no_staging():
                            inputPreStaging = False
                        elif (
                            (nStaging := self.taskBufferIF.getNumStagingFiles_JEDI(taskSpec.jediTaskID)) is not None  # type: ignore[arg-type]
                            and nStaging == 0
                            and (datasetSpec.nFiles or 0) > 0
                        ):
                            inputPreStaging = False
                        else:
                            inputPreStaging = True
                    else:
                        inputPreStaging = False
                    # get dataset metadata
                    tmpLog.debug("get metadata")
                    stateUpdateTime = naive_utcnow()
                    try:
                        if not datasetSpec.isPseudo():
                            tmpMetadata = ddmIF.getDatasetMetaData(datasetSpec.datasetName, ignore_missing=True)
                        else:
                            # dummy metadata for pseudo dataset
                            tmpMetadata = {"state": "closed"}
                        # check if master is open
                        if datasetSpec.isMaster() and tmpMetadata["state"] == "open":
                            master_is_open = True
                        # set mutable when the dataset is open and parent is running or task is configured to run until the dataset is closed
                        if (noWaitParent or taskSpec.runUntilClosed() or inputPreStaging) and (
                            tmpMetadata["state"] == "open"
                            or datasetSpec.datasetName in parentOutDatasets
                            or datasetSpec.datasetName.split(":")[-1] in parentOutDatasets
                            or inputPreStaging
                        ):
                            # dummy metadata when parent is running
                            tmpMetadata = {"state": "mutable"}
                        # set mutable when workflow holdup is set
                        if taskSpec.is_workflow_holdup():
                            tmpMetadata = {"state": "mutable"}
                    except Exception as e:
                        tmpLog.error(f"{self.__class__.__name__} failed to get metadata to {type(e).__name__}:{e}")
                        if type(e) == Interaction.JEDIFatalError:
                            # fatal error
                            datasetStatus = "broken"
                            taskBroken = True
                            # update dataset status
                            self.updateDatasetStatus(datasetSpec, datasetStatus, tmpLog)
                        else:
                            if not taskSpec.ignoreMissingInDS():
                                # temporary error
                                taskOnHold = True
                            else:
                                # ignore missing
                                datasetStatus = "failed"
                                # update dataset status
                                self.updateDatasetStatus(datasetSpec, datasetStatus, tmpLog)
                        taskSpec.setErrDiag(f"failed to get metadata for {datasetSpec.datasetName}")
                        if not taskSpec.ignoreMissingInDS():
                            allUpdated = False
                    else:
                        # to skip missing dataset
                        if tmpMetadata["state"] == "missing":
                            # ignore missing
                            datasetStatus = "finished"
                            # update dataset status
                            self.updateDatasetStatus(datasetSpec, datasetStatus, tmpLog, "closed")
                            tmpLog.debug(f"disabled missing {datasetSpec.datasetName}")
                            continue
                        # get file list specified in task parameters
                        if taskSpec.is_work_segmented() and not datasetSpec.isPseudo() and not datasetSpec.isMaster():
                            fileList: list[str] = []
                            includePatt: list[str] = []
                            excludePatt: list[str] = []
                            try:
                                segment_id = int(id_to_container[datasetSpec.masterID].split("/")[-1])
                                for item in taskParamMap["segmentSpecs"]:
                                    if item["id"] == segment_id:
                                        if "files" in item:
                                            fileList = item["files"]
                                        elif "datasets" in item:
                                            for tmpDatasetName in item["datasets"]:
                                                tmpRet = ddmIF.getFilesInDataset(tmpDatasetName)
                                                fileList += [tmpAttr["lfn"] for tmpAttr in tmpRet.values()]
                            except Exception:
                                pass
                        else:
                            fileList, includePatt, excludePatt = RefinerUtils.extractFileList(taskParamMap, datasetSpec.datasetName)
                        # get the number of events in metadata
                        if "getNumEventsInMetadata" in taskParamMap:
                            getNumEvents = True
                        else:
                            getNumEvents = False
                        # get file list from DDM
                        tmpLog.debug("get files")
                        try:
                            skipDuplicate = not datasetSpec.useDuplicatedFiles()
                            if not datasetSpec.isPseudo():
                                if fileList != [] and "useInFilesInContainer" in taskParamMap and datasetSpec.containerName not in ["", None]:
                                    # read files from container if file list is specified in task parameters
                                    tmpDatasetName = datasetSpec.containerName
                                else:
                                    tmpDatasetName = datasetSpec.datasetName
                                # use long format for LB
                                longFormat = False
                                if taskSpec.respectLumiblock() or taskSpec.orderByLB():
                                    longFormat = True
                                tmpRet = ddmIF.getFilesInDataset(tmpDatasetName, getNumEvents=getNumEvents, skipDuplicate=skipDuplicate, longFormat=longFormat)
                                tmpLog.debug(f"got {len(tmpRet)} files in {tmpDatasetName}")
                            else:
                                if datasetSpec.isSeqNumber():
                                    # make dummy files for seq_number
                                    num_records = datasetSpec.getNumRecords()
                                    if num_records is not None:
                                        nPFN = num_records
                                    elif origNumFiles is not None:
                                        nPFN = origNumFiles
                                        if "nEventsPerFile" in taskParamMap and taskSpec.get_min_granularity():
                                            nPFN = nPFN * taskParamMap["nEventsPerFile"] // taskSpec.get_min_granularity()
                                        elif (
                                            "nEventsPerJob" in taskParamMap
                                            and "nEventsPerFile" in taskParamMap
                                            and taskParamMap["nEventsPerFile"] > taskParamMap["nEventsPerJob"]
                                        ):
                                            nPFN = nPFN * math.ceil(taskParamMap["nEventsPerFile"] / taskParamMap["nEventsPerJob"])
                                        elif "nEventsPerJob" in taskParamMap and "nEventsPerFile" not in taskParamMap:
                                            max_events_in_file = self.taskBufferIF.get_max_events_in_dataset(jediTaskID, datasetSpec.masterID)  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                            if max_events_in_file and max_events_in_file > taskParamMap["nEventsPerJob"]:
                                                nPFN = nPFN * math.ceil(max_events_in_file / taskParamMap["nEventsPerJob"])
                                    elif "nEvents" in taskParamMap and "nEventsPerJob" in taskParamMap:
                                        nPFN = math.ceil(taskParamMap["nEvents"] / taskParamMap["nEventsPerJob"])
                                    elif "nEvents" in taskParamMap and "nEventsPerFile" in taskParamMap and taskSpec.getNumFilesPerJob() is not None:
                                        nPFN = math.ceil(taskParamMap["nEvents"] / taskParamMap["nEventsPerFile"] / taskSpec.getNumFilesPerJob())
                                    else:
                                        # the default number of records for seq_number
                                        seqDefNumRecords = 10000
                                        # get nFiles of the master
                                        tmpMasterAtt = self.taskBufferIF.getDatasetAttributes_JEDI(datasetSpec.jediTaskID, datasetSpec.masterID, ["nFiles"])  # type: ignore[arg-type]  # the id is a column, which is declared optional
                                        # use nFiles of the master as the number of records if it is larger than the default
                                        if "nFiles" in tmpMasterAtt and tmpMasterAtt["nFiles"] > seqDefNumRecords:
                                            nPFN = tmpMasterAtt["nFiles"]
                                        else:
                                            nPFN = seqDefNumRecords
                                        # check usedBy
                                        if skipFilesUsedBy is not None:
                                            for tmpJediTaskID in str(skipFilesUsedBy).split(","):
                                                tmpParentAtt = self.taskBufferIF.getDatasetAttributesWithMap_JEDI(
                                                    tmpJediTaskID, {"datasetName": datasetSpec.datasetName}, ["nFiles"]
                                                )
                                                if "nFiles" in tmpParentAtt and tmpParentAtt["nFiles"]:
                                                    nPFN += tmpParentAtt["nFiles"]
                                    if nPFN > maxFileRecords:
                                        raise Interaction.JEDIFatalError(f"Too many file records for seq_number >{maxFileRecords}")
                                    tmpRet = {}
                                    # get offset
                                    tmpOffset = datasetSpec.getOffset()
                                    tmpOffset += 1
                                    for iPFN in range(nPFN):
                                        tmpRet[str(uuid.uuid4())] = {
                                            "lfn": iPFN + tmpOffset,
                                            "scope": None,
                                            "filesize": 0,
                                            "checksum": None,
                                        }
                                elif not taskSpec.useListPFN():
                                    # dummy file list for pseudo dataset
                                    tmpRet = {
                                        str(uuid.uuid4()): {
                                            "lfn": "pseudo_lfn",
                                            "scope": None,
                                            "filesize": 0,
                                            "checksum": None,
                                        }
                                    }
                                else:
                                    # make dummy file list for PFN list
                                    if "nFiles" in taskParamMap:
                                        nPFN = taskParamMap["nFiles"]
                                    else:
                                        nPFN = 1
                                    tmpRet = {}
                                    for iPFN in range(nPFN):
                                        base_name = taskParamMap["pfnList"][iPFN].split("/")[-1]
                                        n_events = None
                                        if "^" in base_name:
                                            base_name, n_events = base_name.split("^")

                                        tmpRet[str(uuid.uuid4())] = {
                                            "lfn": f"{iPFN:06d}:{base_name}",
                                            "scope": None,
                                            "filesize": 0,
                                            "checksum": None,
                                            "events": n_events,
                                        }
                        except Exception as e:
                            reason = str(e)
                            tmpLog.error(f"failed to get files in {self.__class__.__name__}:{type(e).__name__} due to {reason}")
                            if type(e) == Interaction.JEDIFatalError:
                                # fatal error
                                datasetStatus = "broken"
                                taskBroken = True
                                # update dataset status
                                self.updateDatasetStatus(datasetSpec, datasetStatus, tmpLog)
                            else:
                                # temporary error
                                taskOnHold = True
                            taskSpec.setErrDiag(f"failed to get files for {datasetSpec.datasetName} due to {reason}")
                            allUpdated = False
                        else:
                            # parameters for master input
                            respectLB = False
                            useRealNumEvents = False
                            if datasetSpec.isMaster():
                                # respect LB boundaries
                                respectLB = taskSpec.respectLumiblock()
                                # use real number of events
                                useRealNumEvents = taskSpec.useRealNumEvents()
                            # the number of events per file
                            nEventsPerFile = None
                            nEventsPerJob = None
                            nEventsPerRange = None
                            tgtNumEventsPerJob = None
                            if (datasetSpec.isMaster() and ("nEventsPerFile" in taskParamMap or useRealNumEvents)) or (
                                datasetSpec.isPseudo() and "nEvents" in taskParamMap and not datasetSpec.isSeqNumber()
                            ):
                                if "nEventsPerFile" in taskParamMap:
                                    nEventsPerFile = taskParamMap["nEventsPerFile"]
                                elif datasetSpec.isMaster() and datasetSpec.isPseudo() and "nEvents" in taskParamMap:
                                    # use nEvents as nEventsPerFile for pseudo input
                                    nEventsPerFile = taskParamMap["nEvents"]
                                if taskSpec.get_min_granularity():
                                    nEventsPerRange = taskSpec.get_min_granularity()
                                elif "nEventsPerJob" in taskParamMap:
                                    nEventsPerJob = taskParamMap["nEventsPerJob"]
                                if "tgtNumEventsPerJob" in taskParamMap:
                                    tgtNumEventsPerJob = taskParamMap["tgtNumEventsPerJob"]
                                    # reset nEventsPerJob
                                    nEventsPerJob = None
                            # max attempts
                            maxAttempt = None
                            maxFailure = None
                            if datasetSpec.isMaster() or datasetSpec.toKeepTrack():
                                # max attempts
                                if taskSpec.disableAutoRetry():
                                    # disable auto retry
                                    maxAttempt = 1
                                elif "maxAttempt" in taskParamMap:
                                    maxAttempt = taskParamMap["maxAttempt"]
                                else:
                                    # use default value
                                    maxAttempt = 3
                                # max failure
                                if "maxFailure" in taskParamMap:
                                    maxFailure = taskParamMap["maxFailure"]
                            # first event number
                            firstEventNumber = None
                            if datasetSpec.isMaster():
                                # first event number
                                firstEventNumber = 1 + taskSpec.getFirstEventOffset()
                            # nMaxEvents
                            nMaxEvents = None
                            if datasetSpec.isMaster() and "nEvents" in taskParamMap:
                                nMaxEvents = taskParamMap["nEvents"]
                            # nMaxFiles
                            nMaxFiles = None
                            if "nFiles" in taskParamMap:
                                if datasetSpec.isMaster():
                                    nMaxFiles = taskParamMap["nFiles"]
                                else:
                                    # calculate for secondary
                                    if not datasetSpec.isPseudo() and origNumFiles is not None:
                                        # check nFilesPerJob
                                        nFilesPerJobSec = datasetSpec.getNumFilesPerJob()
                                        if nFilesPerJobSec is not None:
                                            nMaxFiles = origNumFiles * nFilesPerJobSec
                                    # check ratio unless the event ratio is used, since secondary files are then read by the number of events
                                    if nMaxFiles is None and origNumFiles is not None and datasetSpec.getEventRatio() is None:
                                        nMaxFiles = datasetSpec.getNumMultByRatio(origNumFiles)
                                    # multiplied by the number of jobs per file for event-level splitting
                                    if nMaxFiles is not None:
                                        if "nEventsPerFile" in taskParamMap:
                                            min_granularity = taskSpec.get_min_granularity()
                                            if min_granularity:
                                                if taskParamMap["nEventsPerFile"] > min_granularity:
                                                    nMaxFiles *= float(taskParamMap["nEventsPerFile"]) / float(min_granularity)
                                                    nMaxFiles = int(math.ceil(nMaxFiles))
                                            elif "nEventsPerJob" in taskParamMap:
                                                if taskParamMap["nEventsPerFile"] > taskParamMap["nEventsPerJob"]:
                                                    nMaxFiles *= float(taskParamMap["nEventsPerFile"]) / float(taskParamMap["nEventsPerJob"])
                                                    nMaxFiles = int(math.ceil(nMaxFiles))
                                        elif "useRealNumEvents" in taskParamMap:
                                            # reset nMaxFiles since it is unknown
                                            nMaxFiles = None
                            # use scout
                            useScout = False
                            if datasetSpec.isMaster() and taskSpec.useScout() and (datasetSpec.status != "toupdate" or not taskSpec.isPostScout()):
                                useScout = True
                            # the number of scout chunks for this dataset
                            if useScout:
                                nChunksForScoutDS = get_num_scout_chunks_for_dataset(nChunksForScout, num_remaining_scout_datasets)
                                num_remaining_scout_datasets -= 1
                                tmpLog.debug(f"{nChunksForScoutDS} scout chunks out of {nChunksForScout} for this dataset")
                            else:
                                nChunksForScoutDS = nChunksForScout
                            # use files with new attempt numbers
                            useFilesWithNewAttemptNr = False
                            if not datasetSpec.isPseudo() and fileList != [] and "useInFilesWithNewAttemptNr" in taskParamMap:
                                useFilesWithNewAttemptNr = True
                            # ramCount
                            ramCount = 0
                            # skip short input
                            if (
                                datasetSpec.isMaster()
                                and not datasetSpec.isPseudo()
                                and nEventsPerFile is not None
                                and nEventsPerJob is not None
                                and nEventsPerFile >= nEventsPerJob
                                and "skipShortInput" in taskParamMap
                                and taskParamMap["skipShortInput"] is True
                            ):
                                skipShortInput = True
                            else:
                                skipShortInput = False
                            # skip short output
                            if datasetSpec.isMaster() and not datasetSpec.isPseudo() and taskParamMap.get("skipShortOutput"):
                                skip_short_output = True
                            else:
                                skip_short_output = False
                            # skip empty input
                            if datasetSpec.isMaster() and not datasetSpec.isPseudo() and taskParamMap.get("skipEmptyInput"):
                                skip_empty_input = True
                            else:
                                skip_empty_input = False
                            # order by
                            if taskSpec.order_input_by() and datasetSpec.isMaster() and not datasetSpec.isPseudo():
                                orderBy = taskSpec.order_input_by()
                            else:
                                orderBy = None
                            # build LFN -> constituent datasetID map for this input dataset
                            lfn_constituent_map = {}
                            if datasetSpec.datasetID in constituent_by_master:
                                for c_id, c_name in constituent_by_master[datasetSpec.datasetID]:
                                    try:
                                        c_files = ddmIF.getFilesInDataset(c_name)
                                        for f_data in c_files.values():
                                            lfn_constituent_map[str(f_data["lfn"])] = c_id
                                    except Exception:
                                        tmpLog.warning(f"failed to get files for constituent dataset {c_name}")
                            # feed files to the contents table
                            tmpLog.debug("update contents")
                            res_dict = self.taskBufferIF.insertFilesForDataset_JEDI(
                                datasetSpec,
                                tmpRet,
                                tmpMetadata["state"],
                                stateUpdateTime,
                                nEventsPerFile,
                                nEventsPerJob,
                                maxAttempt,
                                firstEventNumber,
                                nMaxFiles,
                                nMaxEvents,
                                useScout,
                                fileList,
                                useFilesWithNewAttemptNr,
                                nFilesPerJob,
                                nEventsPerRange,
                                nChunksForScoutDS,
                                includePatt,
                                excludePatt,
                                noWaitParent,
                                taskSpec.parent_tid,
                                self.pid,
                                maxFailure,
                                useRealNumEvents,
                                respectLB,
                                tgtNumEventsPerJob,
                                skipFilesUsedBy,
                                ramCount,
                                taskSpec,
                                skipShortInput,
                                inputPreStaging,
                                orderBy,
                                maxFileRecords,
                                skip_short_output,
                                skip_empty_input,
                                lfn_constituent_map=lfn_constituent_map,
                            )
                            retDB = res_dict["ret_val"]
                            missingFileList = res_dict["missingFileList"]
                            nFilesUnique = res_dict["numUniqueLfn"]
                            diagMap = res_dict["diagMap"]
                            if retDB is False:
                                taskSpec.setErrDiag(f"failed to insert files for {datasetSpec.datasetName}. {diagMap['errMsg']}")
                                allUpdated = False
                                taskBroken = True
                                break
                            elif retDB is None:
                                # the dataset is locked by another or status is not applicable
                                allUpdated = False
                                tmpLog.debug("escape since task or dataset is locked")
                                break
                            elif missingFileList != []:
                                # files are missing
                                tmpErrStr = f"{len(missingFileList)} files missing in {datasetSpec.datasetName}"
                                tmpLog.debug(tmpErrStr)
                                taskSpec.setErrDiag(tmpErrStr)
                                allUpdated = False
                                taskOnHold = True
                                missingMap[datasetSpec.datasetName] = {"datasetSpec": datasetSpec, "missingFiles": missingFileList}
                            else:
                                # reduce the number of files to be read
                                if "nFiles" in taskParamMap:
                                    if datasetSpec.isMaster():
                                        taskParamMap["nFiles"] -= nFilesUnique
                                # reduce the number of files for scout
                                if useScout:
                                    nChunksForScout = max(nChunksForScout - diagMap["nChunksUsedForScout"], 0)
                                # number of master input files
                                if datasetSpec.isMaster():
                                    checkedMaster = True
                                    nFilesMaster += nFilesUnique
                                    nFilesMasterReady += res_dict.get("nReady", 0)
                                    master_offset = datasetSpec.getOffset()
                            # running task
                            if diagMap["isRunningTask"]:
                                runningTask = True
                            # no activated pending input for noWait
                            if (
                                (noWaitParent or inputPreStaging)
                                and diagMap["nActivatedPending"] == 0
                                and not (useScout and nChunksForScout < nChunksForScoutTotal)
                                and tmpMetadata["state"] != "closed"
                                and datasetSpec.isMaster()
                            ):
                                tmpErrStr = "insufficient inputs are ready. "
                                if inputPreStaging:
                                    # message for pending for staging
                                    tmpErrStr += "inputs are staging from a tape. "
                                tmpErrStr += diagMap["errMsg"]
                                tmpLog.debug(tmpErrStr + ". skipping secondary datasets from now")
                                taskSpec.setErrDiag(tmpErrStr)
                                taskOnHold = True
                                setFrozenTime = False
                                skip_secondaries = True
                    tmpLog.debug("end loop")
            # task holdup by workflow if not enough master inputs are ready and parent steps are not all done
            insufficient_ready_files = nFilesMasterReady == 0 or (nFilesPerJob and nFilesMasterReady < nFilesPerJob)
            if not taskOnHold and not taskBroken and allUpdated and insufficient_ready_files and checkedMaster and taskSpec.is_workflow_holdup():
                # hold up by the workflow
                taskOnHold = True
                tmpLog.debug("task to hold up by workflow")
            # no master input
            if not taskOnHold and not taskBroken and allUpdated and nFilesMaster == 0 and checkedMaster:
                tmpErrStr = "primary input dataset is empty or all files are excluded "
                if master_offset:
                    tmpErrStr += f" with offset={master_offset}"
                tmpLog.error(tmpErrStr)
                taskSpec.setErrDiag(tmpErrStr, None)
                if noWaitParent:
                    # parent is running
                    taskOnHold = True
                else:
                    # the task has no parent or parent is finished
                    if master_is_open and taskSpec.runUntilClosed():
                        # wait until the input dataset is closed
                        taskOnHold = True
                    elif not taskSpec.allowEmptyInput():
                        # empty input is not allowed
                        taskBroken = True
                    else:
                        # finish the task with empty input
                        taskToFinish = True
            # index consistency
            if not taskOnHold and not taskBroken and len(datasetsIdxConsistency) > 0:
                self.taskBufferIF.removeFilesIndexInconsistent_JEDI(jediTaskID, datasetsIdxConsistency)
            # update task status
            if taskBroken or taskToFinish:
                if taskBroken:
                    # task is broken
                    taskSpec.status = "tobroken"
                else:
                    taskSpec.status = "finishing"
                tmpMsg = f"set task_status={taskSpec.status}"
                tmpLog.info(tmpMsg)
                tmpLog.sendMsg(tmpMsg, self.msgType)
                self.taskBufferIF.updateTaskStatusByContFeeder_JEDI(jediTaskID, taskSpec, pid=self.pid)
            # change task status unless the task is running
            if not runningTask:
                # send prestaging request
                if taskSpec.inputPreStaging() and taskSpec.is_first_contents_feed():
                    tmpStat, prestagingErrStr = self.send_prestaging_request(taskSpec, taskParamMap, dsList, tmpLog)
                    if tmpStat:
                        taskSpec.set_first_contents_feed(False)
                    else:
                        tmpLog.debug(prestagingErrStr)
                        taskSpec.setErrDiag(prestagingErrStr)
                        taskOnHold = True
                if taskOnHold:
                    # go to pending state
                    if taskSpec.status not in ["broken", "tobroken", "finishing"]:
                        taskSpec.setOnHold()
                    tmpMsg = f"set task_status={taskSpec.status}"
                    tmpLog.info(tmpMsg)
                    tmpLog.sendMsg(tmpMsg, self.msgType)
                    self.taskBufferIF.updateTaskStatusByContFeeder_JEDI(jediTaskID, taskSpec, pid=self.pid, setFrozenTime=setFrozenTime)
                elif allUpdated:
                    # all OK
                    _, newTaskStatus = self.taskBufferIF.updateTaskStatusByContFeeder_JEDI(
                        jediTaskID, getTaskStatus=True, pid=self.pid, useWorldCloud=taskSpec.useWorldCloud()
                    )
                    tmpMsg = f"set task_status={newTaskStatus}"
                    tmpLog.info(tmpMsg)
                    tmpLog.sendMsg(tmpMsg, self.msgType)
                # just unlock
                retUnlock = self.taskBufferIF.unlockSingleTask_JEDI(jediTaskID, self.pid)
                tmpLog.debug(f"unlock not-running task with {retUnlock}")
            else:
                # just unlock
                retUnlock = self.taskBufferIF.unlockSingleTask_JEDI(jediTaskID, self.pid)
                tmpLog.debug(f"unlock task with {retUnlock}")
            # send message to job generator if new inputs are ready
            if not taskOnHold and not taskBroken and allUpdated and taskSpec.is_msg_driven():
                push_ret = self.taskBufferIF.push_task_trigger_message("jedi_job_generator", jediTaskID, task_spec=taskSpec)
                if push_ret:
                    tmpLog.debug("pushed trigger message to jedi_job_generator")
                else:
                    tmpLog.warning("failed to push trigger message to jedi_job_generator")
            tmpLog.debug("done")

    def expire_brokerage_holdup(self, taskSpec: JediTaskSpec, tmpLog: MsgWrapper) -> None:
        """
        Drop a task's brokerage holdup for good, leaving any other workflow hold in place

        Written through a spec carrying nothing but the split rule, since updateTask_JEDI writes
        every changed attribute and the feeder's own spec is mid-way through being updated.
        """
        taskSpec.set_workflow_holdup(False, WORKFLOW_HOLDUP_BROKERAGE)
        update_spec = JediTaskSpec()
        update_spec.jediTaskID = taskSpec.jediTaskID
        update_spec.status = taskSpec.status
        update_spec.splitRule = taskSpec.splitRule
        self.taskBufferIF.updateTask_JEDI(update_spec, {"jediTaskID": taskSpec.jediTaskID}, updateDEFT=False, setFrozenTime=False)
        tmpLog.info(f"brokerage holdup expired after the pending cycle; brokered without waiting for workflow {taskSpec.get_workflow_id()}")

    # update dataset
    def updateDatasetStatus(self, datasetSpec: JediDatasetSpec, datasetStatus: str, tmpLog: MsgWrapper, datasetState: str | None = None) -> None:
        # update dataset status
        datasetSpec.status = datasetStatus
        datasetSpec.lockedBy = None
        if datasetState:
            datasetSpec.state = datasetState
        tmpLog.info(f"update dataset status to {datasetSpec.status} state to {datasetSpec.state}")
        self.taskBufferIF.updateDataset_JEDI(datasetSpec, {"datasetID": datasetSpec.datasetID, "jediTaskID": datasetSpec.jediTaskID}, lockTask=True)

    # send prestaging request
    def send_prestaging_request(
        self, task_spec: JediTaskSpec, task_params_map: dict[str, Any], ds_list: list[JediDatasetSpec], tmp_log: MsgWrapper
    ) -> tuple[bool, str | None]:
        try:
            c = iDDS_Client(idds.common.utils.get_rest_host())
            ddm_if = self.ddmIF.getInterface(task_spec.vo, task_spec.cloud)
            if ddm_if is None:
                return False, f"no DDM interface for vo={task_spec.vo} cloud={task_spec.cloud}"
            for datasetSpec in ds_list:
                if datasetSpec.is_no_staging() or datasetSpec.datasetName is None:
                    # skip no_staging, and a nameless dataset the same way the split
                    # below skipped one through its except
                    continue
                # get rule
                try:
                    tmp_scope, tmp_name = datasetSpec.datasetName.split(":")
                    tmp_name = re.sub("/$", "", tmp_name)
                except Exception:
                    continue
                try:
                    if "prestagingRuleID" in task_params_map:
                        if tmp_name not in task_params_map["prestagingRuleID"]:
                            continue
                        rule_id = task_params_map["prestagingRuleID"][tmp_name]
                    elif "selfPrestagingRule" in task_params_map:
                        if not datasetSpec.isMaster() or datasetSpec.isPseudo():
                            continue
                        rule_id = ddm_if.make_staging_rule(tmp_scope + ":" + tmp_name, task_params_map["selfPrestagingRule"])
                        if not rule_id:
                            continue
                    else:
                        rule_id = ddm_if.getActiveStagingRule(tmp_scope + ":" + tmp_name)
                        if rule_id is None:
                            continue
                except Exception as e:
                    return False, f"DDM error : {str(e)}"
                # request
                tmp_log.debug(f"sending request to iDDS for {datasetSpec.datasetName}")
                req = {
                    "scope": tmp_scope,
                    "name": tmp_name,
                    "requester": "panda",
                    "request_type": idds.common.constants.RequestType.StageIn,
                    "transform_tag": idds.common.constants.RequestType.StageIn.value,
                    "status": idds.common.constants.RequestStatus.New,
                    "priority": 0,
                    "lifetime": 30,
                    "request_metadata": {
                        "workload_id": task_spec.jediTaskID,
                        "rule_id": rule_id,
                    },
                }
                tmp_log.debug(f"req {str(req)}")
                ret = c.add_request(**req)
                tmp_log.debug(f"got requestID={str(ret)}")
        except Exception as e:
            return False, f"iDDS error : {str(e)}"
        return True, None


# launch


def launcher(
    commuChannel: Connection,
    taskBufferIF: "JediTaskBufferInterface",
    ddmIF: "DDMInterface",
    vos: str | list[str] | None = None,
    prodSourceLabels: str | list[str] | None = None,
) -> None:
    p = ContentsFeeder(commuChannel, taskBufferIF, ddmIF, vos, prodSourceLabels)
    p.start()
