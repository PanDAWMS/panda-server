import datetime
import json
import os
import re
import socket
import sys
import time
import traceback
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from pandacommon.pandautils.PandaUtils import naive_utcnow

from pandajedi.jedibrokerage import workflow_affinity
from pandajedi.jedicore import Interaction
from pandajedi.jedicore.JediTaskBufferInterface import JediTaskBufferInterface
from pandajedi.jedicore.MsgWrapper import MsgWrapper
from pandajedi.jedicore.SiteCandidate import SiteCandidate
from pandaserver.brokerage.SiteMapper import SiteMapper
from pandaserver.dataservice import DataServiceUtils
from pandaserver.dataservice.DataServiceUtils import select_scope
from pandaserver.srvcore.hardware_matching import match_gpu_spec
from pandaserver.taskbuffer import JobUtils, ProcessGroups, SiteSpec
from pandaserver.taskbuffer.DdmSpec import (
    ACTIVITY_READ_WAN,
    ACTIVITY_WRITE_LAN,
    get_downtime_status,
    get_read_activity,
)
from pandaserver.taskbuffer.JediDatasetSpec import JediDatasetSpec
from pandaserver.taskbuffer.JediTaskSpec import JediTaskSpec
from pandaserver.taskbuffer.NucleusSpec import NucleusSpec


# get nuclei where data is available
def getNucleiWithData(
    siteMapper: SiteMapper,
    ddmIF: Interaction.CommandSendInterface,
    datasetName: str,
    candidateNuclei: Collection[str],
    deepScan: bool = False,
) -> tuple[Any, Any, bool | None]:
    """
    :return: (status, per-nucleus availability map on success or an error message on failure,
        whether a remote source is available)
    """
    # get replicas
    try:
        replica_map = ddmIF.listReplicasPerDataset(datasetName, deepScan)
    except Exception:
        errtype, errvalue = sys.exc_info()[:2]
        return errtype, f"ddmIF.listReplicasPerDataset failed with {errvalue}", None
    # check if remote source is available at any sites (not only nuclei)
    remote_source_available = False
    for tmp_replica_data in replica_map.values():
        for tmp_location, tmp_stat_data in tmp_replica_data.items():
            if tmp_stat_data[0]["total"] in [None, 0]:
                continue
            if tmp_stat_data[0]["total"] != tmp_stat_data[0]["found"]:
                continue
            if siteMapper.is_readable_remotely(tmp_location):
                remote_source_available = True
                break
    # loop over all clouds
    return_map = {}
    for tmpNucleus in candidateNuclei:
        tmpNucleusSpec = siteMapper.getNucleus(tmpNucleus)
        if tmpNucleusSpec is None:
            # a candidate the site mapper does not know has no endpoints to sum over
            continue
        # loop over all datasets
        totalNum = 0
        totalSize = 0
        avaNumDisk = 0
        avaNumAny = 0
        avaSizeDisk = 0
        avaSizeAny = 0
        can_be_remote_source = False
        for tmpDataset, tmpRepMap in replica_map.items():
            tmpTotalNum = 0
            tmpTotalSize = 0
            tmpAvaNumDisk = 0
            tmpAvaNumAny = 0
            tmpAvaSizeDisk = 0
            tmpAvaSizeAny = 0
            # loop over all endpoints
            for tmpLoc, locData in tmpRepMap.items():
                # get total
                if tmpTotalNum == 0:
                    tmpTotalNum = locData[0]["total"]
                    tmpTotalSize = locData[0]["tsize"]
                # check if the endpoint is associated
                if tmpNucleusSpec.is_associated_for_input(tmpLoc):
                    # check blacklist
                    if siteMapper.is_readable_remotely(tmpLoc):
                        can_be_remote_source = True
                    # sum
                    # is_associated_for_input above is the same test getEndpoint makes, so
                    # this is set whenever that one passed
                    tmpEndpoint = tmpNucleusSpec.getEndpoint(tmpLoc)
                    tmpAvaNum = locData[0]["found"]
                    tmpAvaSize = locData[0]["asize"]
                    # disk
                    if tmpEndpoint is not None and tmpEndpoint["is_tape"] != "Y":
                        # complete replica is available at DISK
                        if tmpTotalNum == tmpAvaNum and tmpTotalNum > 0:
                            tmpAvaNumDisk = tmpAvaNum
                            tmpAvaNumAny = tmpAvaNum
                            tmpAvaSizeDisk = tmpAvaSize
                            tmpAvaSizeAny = tmpAvaSize
                            break
                        if tmpAvaNum > tmpAvaNumDisk:
                            tmpAvaNumDisk = tmpAvaNum
                            tmpAvaSizeDisk = tmpAvaSize
                    # tape
                    if tmpAvaNumAny < tmpAvaNum:
                        tmpAvaNumAny = tmpAvaNum
                        tmpAvaSizeAny = tmpAvaSize
            # total
            totalNum = tmpTotalNum
            totalSize = tmpTotalSize
            avaNumDisk += tmpAvaNumDisk
            avaNumAny += tmpAvaNumAny
            avaSizeDisk += tmpAvaSizeDisk
            avaSizeAny += tmpAvaSizeAny
        # append
        if tmpNucleus in candidateNuclei or avaNumAny > 0:
            return_map[tmpNucleus] = {
                "tot_num": totalNum,
                "tot_size": totalSize,
                "ava_num_disk": avaNumDisk,
                "ava_num_any": avaNumAny,
                "ava_size_disk": avaSizeDisk,
                "ava_size_any": avaSizeAny,
                "can_be_remote_source": can_be_remote_source,
            }

    return Interaction.SC_SUCCEEDED, return_map, remote_source_available


# get sites where data is available and check if complete replica is available at online RSE
def get_sites_with_data(
    site_list: list[str],
    site_mapper: SiteMapper,
    ddm_if: Interaction.CommandSendInterface,
    dataset_name: str,
    element_list: list[str] | None,
    max_missing_input_files: int,
    min_input_completeness: int,
) -> tuple[Any, dict[str, Any] | str, bool | None, bool | None, bool | None, bool | None, bool | None, list[str]]:
    """
    Get sites where data is available and check if complete replica is available at online RSE
    1) regarded_as_complete_disk: True if a replica is regarded as complete at disk (missing files within threshold)
    2) complete_tape: True if a complete replica is available at tape
    3) truly_complete_disk: True if a truly complete replica is available at disk (no missing files)
    4) can_be_local_source: True if the site can read the replica locally over LAN
    5) can_be_remote_source: True if the site can read the replica remotely over WAN
    6) list_of_complete_replica_locations : list of RSEs where truly complete replica is available at disk
    Note that VP replicas are not taken into account for the above flags

    :param site_list: list of site names to be checked
    :param site_mapper: SiteMapper object
    :param ddm_if: the VO's DDM client, as DDMInterface.getInterface() returns it. It is the
        proxy, not the plugin class: it forwards each call to the plugin in a child process and
        hands back only the payload, with the status code already turned into an exception
    :param dataset_name: dataset name
    :param element_list: list of constituent datasets, or None when the dataset has none
    :param max_missing_input_files: maximum number of missing files to be regarded as complete
    :param min_input_completeness: minimum completeness (%) to be regarded as complete

    :return: tuple of (status code or exception type, dict of sites with data availability info, regarded_as_complete_disk, complete_tape, truly_complete_disk, can_be_local_source, can_be_remote_source, list_of_complete_replica_locations)
    """
    # get replicas
    try:
        replica_map = {
            dataset_name: ddm_if.listDatasetReplicas(dataset_name, use_vp=True, skip_incomplete_element=True, element_list=element_list, use_deep=True)
        }
    except Exception:
        errtype, errvalue = sys.exc_info()[:2]
        return errtype, f"ddmIF.listDatasetReplicas failed with {errvalue}", None, None, None, None, None, []

    # check completeness and storage availability
    is_tape = {}
    replica_availability_info = {}
    list_of_complete_replica_locations = []
    for tmp_rse, tmp_data_list in replica_map[dataset_name].items():
        # check tape attribute
        try:
            is_tape[tmp_rse] = ddm_if.getSiteProperty(tmp_rse, "is_tape")
        except Exception:
            is_tape[tmp_rse] = None
        # look for complete replicas
        tmp_regarded_as_complete_disk = False
        tmp_truly_complete_disk = False
        tmp_complete_tape = False
        tmp_can_be_local_source = False
        tmp_can_be_remote_source = False
        for tmp_data in tmp_data_list:
            if not tmp_data.get("vp"):
                if tmp_data["found"] == tmp_data["total"]:
                    # truly complete
                    truly_complete = True
                elif (
                    tmp_data["total"]
                    and tmp_data["found"]
                    and (
                        tmp_data["total"] - tmp_data["found"] <= max_missing_input_files
                        or tmp_data["found"] / tmp_data["total"] * 100 >= min_input_completeness
                    )
                ):
                    # regarded as complete
                    truly_complete = False
                else:
                    continue
                list_of_complete_replica_locations.append(tmp_rse)
                if is_tape[tmp_rse]:
                    tmp_complete_tape = True
                else:
                    tmp_regarded_as_complete_disk = True
                    if truly_complete:
                        tmp_truly_complete_disk = True
                # check if it is locally accessible over LAN
                if site_mapper.is_readable_locally(tmp_rse):
                    tmp_can_be_local_source = True
                # check if it is remotely accessible over WAN
                if site_mapper.is_readable_remotely(tmp_rse):
                    tmp_can_be_remote_source = True
        replica_availability_info[tmp_rse] = {
            "regarded_as_complete_disk": tmp_regarded_as_complete_disk,
            "truly_complete_disk": tmp_truly_complete_disk,
            "complete_tape": tmp_complete_tape,
            "can_be_local_source": tmp_can_be_local_source,
            "can_be_remote_source": tmp_can_be_remote_source,
        }

    # loop over all candidate sites
    regarded_as_complete_disk = False
    truly_complete_disk = False
    complete_tape = False
    can_be_local_source = False
    can_be_remote_source = False
    return_map: dict[str, Any] = {}
    for tmp_site_name in site_list:
        if not site_mapper.checkSite(tmp_site_name):
            continue
        # get associated DDM endpoints that jobs at the site can read now
        tmp_site_spec = site_mapper.getSite(tmp_site_name)
        scope_input, scope_output = select_scope(tmp_site_spec, JobUtils.ANALY_PS, JobUtils.ANALY_PS)
        input_endpoints: Collection[str]
        try:
            input_endpoints = tmp_site_spec.get_readable_input_endpoints(scope_input)
        except Exception:
            input_endpoints = {}
        # loop over all associated endpoints
        for tmp_rse in input_endpoints:
            if tmp_rse in replica_map[dataset_name]:
                # check completeness
                tmp_statistics = replica_map[dataset_name][tmp_rse][-1]
                if tmp_statistics["found"] is None:
                    tmp_dataset_completeness = "unknown"
                    # refresh request
                    pass
                elif tmp_statistics["total"] == tmp_statistics["found"]:
                    tmp_dataset_completeness = "complete"
                else:
                    tmp_dataset_completeness = "incomplete"
                # append
                if tmp_site_name not in return_map:
                    return_map[tmp_site_name] = {}
                return_map[tmp_site_name][tmp_rse] = {"tape": is_tape[tmp_rse], "state": tmp_dataset_completeness}
                if "vp" in tmp_statistics:
                    return_map[tmp_site_name][tmp_rse]["vp"] = tmp_statistics["vp"]
    # set flags
    for tmp_rse in replica_availability_info:
        if replica_availability_info[tmp_rse]["can_be_local_source"] or replica_availability_info[tmp_rse]["can_be_remote_source"]:
            if replica_availability_info[tmp_rse]["regarded_as_complete_disk"]:
                regarded_as_complete_disk = True
            if replica_availability_info[tmp_rse]["truly_complete_disk"]:
                truly_complete_disk = True
            if replica_availability_info[tmp_rse]["complete_tape"]:
                complete_tape = True
            if replica_availability_info[tmp_rse]["can_be_local_source"]:
                can_be_local_source = True
            if replica_availability_info[tmp_rse]["can_be_remote_source"]:
                can_be_remote_source = True

    return (
        Interaction.SC_SUCCEEDED,
        return_map,
        regarded_as_complete_disk,
        complete_tape,
        truly_complete_disk,
        can_be_local_source,
        can_be_remote_source,
        list_of_complete_replica_locations,
    )


# get analysis sites where data is available at disk
def getAnalSitesWithDataDisk(
    dataSiteMap: dict[str, dict[str, dict[str, Any]]], includeTape: bool = False, use_vp: bool = True, use_incomplete: bool = False
) -> list[str]:
    sites_with_complete_replicas = []
    sites_with_incomplete_replicas = []
    sites_with_non_vp_disk_replicas = set()
    sites_using_vp = set()
    for tmp_site_name, tmpSeValMap in dataSiteMap.items():
        for tmpSE, tmpValMap in tmpSeValMap.items():
            # VP
            if tmpValMap.get("vp"):
                sites_using_vp.add(tmp_site_name)
                if not use_vp:
                    continue
            # on disk or tape
            if includeTape or not tmpValMap["tape"]:
                # complete replica available at disk, tape, or VP
                if tmpValMap["state"] == "complete":
                    # has complete replica
                    if tmp_site_name not in sites_with_complete_replicas:
                        sites_with_complete_replicas.append(tmp_site_name)
                    # has non-VP disk replica
                    if not tmpValMap["tape"] and not tmpValMap.get("vp"):
                        sites_with_non_vp_disk_replicas.add(tmp_site_name)
                else:
                    # incomplete replica at disk
                    if tmp_site_name not in sites_with_incomplete_replicas:
                        sites_with_incomplete_replicas.append(tmp_site_name)
    # remove VP if complete non-VP disk replica is unavailable
    if sites_with_non_vp_disk_replicas:
        for tmpSiteNameVP in sites_using_vp:
            if tmpSiteNameVP in sites_with_complete_replicas:
                sites_with_complete_replicas.remove(tmpSiteNameVP)
            if tmpSiteNameVP in sites_with_incomplete_replicas:
                sites_with_incomplete_replicas.remove(tmpSiteNameVP)
    # return sites with complete
    if sites_with_complete_replicas:
        if not use_incomplete or sites_with_non_vp_disk_replicas:
            return sites_with_complete_replicas
        else:
            return sites_with_complete_replicas + sites_with_incomplete_replicas
    # return sites with incomplete if complete is unavailable
    return sites_with_incomplete_replicas


# get the number of jobs in a status
def getNumJobs(
    jobStatMap: dict[str, dict[Any, dict[str, int]]], computingSite: str, jobStatus: str, cloud: str | None = None, workQueue_tag: Any = None
) -> int:
    if computingSite not in jobStatMap:
        return 0
    nJobs = 0
    # loop over all workQueues
    for tmpWorkQueue, tmpWorkQueueVal in jobStatMap[computingSite].items():
        # workQueue is defined
        if workQueue_tag is not None and workQueue_tag != tmpWorkQueue:
            continue
        # loop over all job status
        for tmpJobStatus, tmpCount in tmpWorkQueueVal.items():
            if tmpJobStatus == jobStatus:
                nJobs += tmpCount

    return nJobs


def get_total_nq_nr_ratio(job_stat_map: dict[str, dict[Any, dict[str, int]]], work_queue_tag: Any = None) -> float | None:
    """
    Get the ratio of number of queued jobs to number of running jobs
    """
    nRunning = 0
    nQueue = 0

    # loop over all workQueues
    for siteVal in job_stat_map.values():
        for tmpWorkQueue in siteVal:
            # workQueue is defined
            if work_queue_tag is not None and work_queue_tag != tmpWorkQueue:
                continue
            tmpWorkQueueVal = siteVal[tmpWorkQueue]
            # loop over all job status
            for tmpJobStatus in ["defined", "assigned", "activated", "starting"]:
                if tmpJobStatus in tmpWorkQueueVal:
                    nQueue += tmpWorkQueueVal[tmpJobStatus]
            if "running" in tmpWorkQueueVal:
                nRunning += tmpWorkQueueVal["running"]
    try:
        ratio = float(nQueue) / float(nRunning)
    except Exception:
        ratio = None

    return ratio


def hasZeroShare(site_spec: SiteSpec.SiteSpec, task_spec: JediTaskSpec, ignore_priority: bool, tmp_log: MsgWrapper) -> bool:
    """
    Check if the site has a zero share for the given task. Zero share means there is a policy preventing the site to be used for the task.

    :param site_spec: SiteSpec object describing the site being checked in brokerage
    :param task_spec: TaskSpec object describing the task being brokered
    :param ignore_priority: Merging job chunks will skip the priority check
    :param tmp_log: Logger object

    :return: False means there is no policy defined and the site can be used.
             True means the site has a fair share policy that prevents the site to be used for the task
    """

    # there is no per-site share defined (CRIC "fairsharePolicy" field), the site can be used
    if site_spec.fairsharePolicy in ["", None]:
        return False

    try:
        # get the group of processing types from a pre-defined mapping
        processing_group = ProcessGroups.getProcessGroup(task_spec.processingType)

        # don't suppress test tasks - the site can be used
        if processing_group in ["test"]:
            return False

        # loop over all policies
        for policy in site_spec.fairsharePolicy.split(","):
            # Examples of policies are:
            # type=evgen:100%,type=simul:100%,type=any:0%
            # type=evgen:100%,type=simul:100%,type=any:0%,group=(AP_Higgs|AP_Susy|AP_Exotics|Higgs):0%
            # gshare=Express:100%,gshare=any:0%
            # priority>400:0
            tmp_processing_type = None
            tmp_working_group = None
            tmp_priority = None
            tmp_gshare = None
            tmp_fair_share = policy.split(":")[-1]

            # break down each fair share policy into its fields
            for tmp_field in policy.split(":"):
                if tmp_field.startswith("type="):
                    tmp_processing_type = tmp_field.split("=")[-1]
                elif tmp_field.startswith("group="):
                    tmp_working_group = tmp_field.split("=")[-1]
                elif tmp_field.startswith("gshare="):
                    tmp_gshare = tmp_field.split("=")[-1]
                elif tmp_field.startswith("priority"):
                    tmp_priority = re.sub("priority", "", tmp_field)

            # check for a matching processing type
            if tmp_processing_type is not None and tmp_processing_type != "any":
                if "*" in tmp_processing_type:
                    tmp_processing_type = tmp_processing_type.replace("*", ".*")
                # if there is no match between the site's fair share policy and the task's processing type,
                # so continue looking for other policies that trigger the zero share condition
                if re.search(f"^{tmp_processing_type}$", processing_group) is None:
                    continue

            # check for matching working group
            if tmp_working_group is not None and tmp_working_group != "any":
                # None causes an exception in re.search, so convert to empty string
                task_working_group = task_spec.workingGroup or ""
                if "*" in tmp_working_group:
                    tmp_working_group = tmp_working_group.replace("*", ".*")
                # if there is no match between the site's fair share policy and the task's working group
                # continue looking for other policies that trigger the zero share condition
                if re.search(f"^{tmp_working_group}$", task_working_group) is None:
                    continue

            # check for matching gshare. Note that this only works for "leave gshares" in the fairsharePolicy,
            # i.e. the ones that have no sub-gshares, since the task only gets "leave gshares" assigned
            if tmp_gshare is not None and tmp_gshare != "any" and task_spec.gshare is not None:
                # None causes an exception in re.search, so convert to empty string
                task_gshare = task_spec.gshare or ""
                if "*" in tmp_gshare:
                    tmp_gshare = tmp_gshare.replace("*", ".*")
                # if there is no match between the site's fair share policy and the task's gshare
                # continue looking for other policies that trigger the zero share condition
                if re.search(f"^{tmp_gshare}$", task_gshare) is None:
                    continue

            # check priority
            if tmp_priority is not None and not ignore_priority:
                try:
                    # eval to a local, since exec'ing into the module globals let concurrent
                    # checks for other sites and tasks overwrite the result
                    tmpStat = eval(f"{task_spec.currentPriority}{tmp_priority}")
                    if not tmpStat:
                        tmp_log.debug(f" priority check for {site_spec.sitename}, task.currentPriority={task_spec.currentPriority}{tmp_priority} = {tmpStat}")
                        continue
                except Exception as e:
                    tmp_log.error(f" priority check for {site_spec.sitename} failed with {str(e)}")

            # check fair share value
            # if 0, we need to skip the site
            # if different than 0, the site can be used
            if tmp_fair_share in ["0", "0%"]:
                return True
            else:
                return False

    except Exception:
        error_type, error_value = sys.exc_info()[:2]
        tmp_log.error(f"hasZeroShare failed with {error_type}:{error_value}")

    # if we reach this point, it means there is no policy preventing the site to be used
    return False


# check if site name is matched with one of list items
def isMatched(siteName: str, nameList: Collection[str]) -> bool:
    for tmpName in nameList:
        # ignore empty
        if tmpName == "":
            continue
        # wild card
        if "*" in tmpName:
            tmpName = tmpName.replace("*", ".*")
            if re.search(tmpName, siteName) is not None:
                return True
        else:
            # normal pattern
            if tmpName == siteName:
                return True

    return False


# get dict to set nucleus
def getDictToSetNucleus(nucleusSpec: NucleusSpec, tmpDatasetSpecs: Collection[JediDatasetSpec]) -> dict[str, Any]:
    # get destinations
    return_map: dict[str, Any] = {"datasets": [], "nucleus": nucleusSpec.name}
    for datasetSpec in tmpDatasetSpecs:
        # skip distributed datasets
        if DataServiceUtils.getDistributedDestination(datasetSpec.storageToken) is not None:
            continue
        # get endpoint relevant to token
        endPoint = nucleusSpec.getAssociatedEndpoint(datasetSpec.storageToken)
        if endPoint is None and not nucleusSpec.is_nucleus() and nucleusSpec.get_default_endpoint_out():
            # use default endpoint for satellite that doesn't have relevant endpoint
            endPoint = nucleusSpec.get_default_endpoint_out()
        if endPoint is None:
            continue
        token = endPoint["ddm_endpoint_name"]
        # add original token
        if datasetSpec.storageToken not in ["", None]:
            token += f"/{datasetSpec.storageToken.split('/')[-1]}"
        return_map["datasets"].append({"datasetID": datasetSpec.datasetID, "token": f"dst:{token}", "destination": f"nucleus:{nucleusSpec.name}"})
    return return_map


# remove problematic sites
def skipProblematicSites(
    candidateSpecList: list[SiteCandidate],
    ngSites: Collection[str],
    sitesUsedByTask: Collection[str],
    preSetSiteSpec: SiteCandidate | None,
    maxNumSites: int | None,
    tmpLog: MsgWrapper,
) -> list[SiteCandidate]:
    skippedSites = set()
    usedSitesGood = []
    newSitesGood = []
    # collect sites already used by the task
    for candidateSpec in candidateSpecList:
        # check if problematic
        if (candidateSpec.siteName in ngSites or candidateSpec.unifiedName in ngSites) and (
            preSetSiteSpec is None or candidateSpec.siteName != preSetSiteSpec.siteName
        ):
            skippedSites.add(candidateSpec.siteName)
        else:
            if candidateSpec.siteName in sitesUsedByTask or candidateSpec.unifiedName in sitesUsedByTask:
                usedSitesGood.append(candidateSpec)
            else:
                newSitesGood.append(candidateSpec)
    # set number of sites if undefined
    if maxNumSites in [0, None]:
        maxNumSites = len(candidateSpecList)
    newcandidateSpecList = usedSitesGood + newSitesGood
    newcandidateSpecList = newcandidateSpecList[:maxNumSites]
    # dump
    for skippedSite in skippedSites:
        tmpLog.debug(f"getting rid of problematic site {skippedSite}")
    return newcandidateSpecList


# get mapping between sites and input storage endpoints
def getSiteInputStorageEndpointMap(
    site_list: Collection[str], site_mapper: SiteMapper, prod_source_label: str | None, job_label: str | None
) -> dict[str, list[str]]:
    # make a map of panda sites to ddm endpoints
    ret_map = {}
    for site_name in site_list:
        tmp_site_spec = site_mapper.getSite(site_name)
        scope_input, scope_output = select_scope(tmp_site_spec, prod_source_label, job_label)

        # skip if scope not available
        if scope_input not in tmp_site_spec.ddm_endpoints_input:
            continue

        # add the endpoints that jobs at the site can read now
        ret_map[site_name] = tmp_site_spec.get_readable_input_endpoints(scope_input)

    return ret_map


def get_input_endpoints_unreadable_everywhere(site_endpoints: Iterable[tuple[Collection[str], Collection[str]]]) -> set[str]:
    """
    Get the input endpoints that no site can read now

    :param site_endpoints: per site, all its input endpoints and the readable ones among them (SiteSpec.get_readable_input_endpoints)

    :return: the endpoints that are input endpoints of some site but readable at none
    """
    all_endpoints: set[str] = set()
    readable_endpoints: set[str] = set()
    for tmp_all_endpoints, tmp_readable_endpoints in site_endpoints:
        all_endpoints.update(tmp_all_endpoints)
        readable_endpoints.update(tmp_readable_endpoints)
    return all_endpoints - readable_endpoints


# get to-running rate of sites from various resources
CACHE_SiteToRunRateStats: dict[Any, Any] = {}


def getSiteToRunRateStats(
    tbIF: JediTaskBufferInterface, vo: str | None, time_window: int = 21600, cutoff: int = 300, cache_lifetime: int = 600
) -> tuple[bool, dict[str, Any]]:
    # initialize
    ret_val = False
    ret_map = {}
    # DB cache keys
    dc_main_key = "AtlasSites"
    dc_sub_key = "SiteToRunRate"
    # arguments for process lock
    this_prodsourcelabel = "user"
    this_pid = f"{socket.getfqdn().split('.')[0]}-{os.getpid()}_{os.getpgrp()}-broker"
    this_component = "Cache.SiteToRunRate"
    # timestamps
    current_time = naive_utcnow()
    starttime_max = current_time - datetime.timedelta(seconds=cutoff)
    starttime_min = current_time - datetime.timedelta(seconds=time_window)
    # rounded with 10 minutes
    starttime_max_rounded = starttime_max.replace(minute=starttime_max.minute // 10 * 10, second=0, microsecond=0)
    starttime_min_rounded = starttime_min.replace(minute=starttime_min.minute // 10 * 10, second=0, microsecond=0)
    # local cache key
    local_cache_key = (starttime_min_rounded, starttime_max_rounded)
    # condition of query
    if local_cache_key in CACHE_SiteToRunRateStats and current_time <= CACHE_SiteToRunRateStats[local_cache_key]["exp"]:
        # query from local cache
        ret_val = True
        ret_map = CACHE_SiteToRunRateStats[local_cache_key]["data"]
    else:
        # try some times
        for _ in range(99):
            # skip if too long after original current time
            if naive_utcnow() - current_time > datetime.timedelta(seconds=min(10, cache_lifetime / 4)):
                # break trying
                break
            try:
                # query from DB cache
                cache_spec = tbIF.getCache_JEDI(main_key=dc_main_key, sub_key=dc_sub_key)
                if cache_spec is not None:
                    expired_time = cache_spec.last_update + datetime.timedelta(seconds=cache_lifetime)
                    if current_time <= expired_time:
                        # valid DB cache
                        ret_val = True
                        ret_map = json.loads(cache_spec.data)
                        # fill local cache
                        CACHE_SiteToRunRateStats[local_cache_key] = {"exp": expired_time, "data": ret_map}
                        # break trying
                        break
                # got process lock
                got_lock = tbIF.lockProcess_JEDI(
                    vo=vo,
                    prodSourceLabel=this_prodsourcelabel,
                    cloud=None,
                    workqueue_id=None,
                    resource_name=None,
                    component=this_component,
                    pid=this_pid,
                    timeLimit=5,
                )
                if not got_lock:
                    # not getting lock, sleep and query cache again
                    time.sleep(1)
                    continue
                # query from PanDA DB directly
                ret_val, ret_map = tbIF.getSiteToRunRateStats(vo=vo, exclude_rwq=False, starttime_min=starttime_min, starttime_max=starttime_max)
                if ret_val:
                    # expired time
                    expired_time = current_time + datetime.timedelta(seconds=cache_lifetime)
                    # fill local cache
                    CACHE_SiteToRunRateStats[local_cache_key] = {"exp": expired_time, "data": ret_map}
                    # json of data
                    data_json = json.dumps(ret_map)
                    # fill DB cache
                    tbIF.updateCache_JEDI(main_key=dc_main_key, sub_key=dc_sub_key, data=data_json)
                # unlock process
                tbIF.unlockProcess_JEDI(
                    vo=vo, prodSourceLabel=this_prodsourcelabel, cloud=None, workqueue_id=None, resource_name=None, component=this_component, pid=this_pid
                )
                # break trying
                break
            except Exception as e:
                # dump error message
                err_str = f"AtlasBrokerUtils.getSiteToRunRateStats got {e.__class__.__name__}: {e} \n"
                sys.stderr.write(err_str)
                # break trying
                break
        # delete outdated entries in local cache
        for lc_key in list(CACHE_SiteToRunRateStats.keys()):
            lc_time_min, lc_time_max = lc_key
            if lc_time_max < starttime_max_rounded - datetime.timedelta(seconds=cache_lifetime):
                try:
                    del CACHE_SiteToRunRateStats[lc_key]
                except Exception as e:
                    err_str = f"AtlasBrokerUtils.getSiteToRunRateStats when deleting outdated entries got {e.__class__.__name__}: {e} \n"
                    sys.stderr.write(err_str)

    return ret_val, ret_map


# anchor of a native workflow, as the workflow manager recorded it on the workflow
def get_workflow_anchor(tbIF: JediTaskBufferInterface, workflow_id: int) -> dict[str, Any] | None:
    """
    Read a native workflow's brokerage anchor

    Read afresh on every call, not cached in the process: the tasks a workflow held back are
    released the moment a new anchor is stored, and a cached copy would broker them against the
    one from before their siblings were placed. The caller shares one read among the chunks of a
    task, so the cost is one primary-key select per workflow task per generation pass.

    Args:
        tbIF: task buffer interface
        workflow_id: the native workflow to read

    Returns:
        dict | None: the anchor as the workflow manager stored it, or None if there is none yet
    """
    try:
        workflow_spec = tbIF.get_workflow(workflow_id)
        if workflow_spec is not None:
            anchor: dict[str, Any] | None = workflow_spec.get_parameter(workflow_affinity.WORKFLOW_ANCHOR_PARAM)
            return anchor
    except Exception:
        # A preference that cannot be read is not a reason to fail brokerage; the task is simply
        # brokered as any other would be.
        pass
    return None


# get users jobs stats from various resources
CACHE_UsersJobsStats: dict[str, Any] = {}


def getUsersJobsStats(tbIF: JediTaskBufferInterface, vo: str | None, prod_source_label: str | None, cache_lifetime: int = 60) -> tuple[bool, dict[str, Any]]:
    # initialize
    ret_val = False
    ret_map = {}
    # DB cache keys; separate for each prodSourceLabel since only jobs with the label are counted
    dc_main_key = "AtlasSites"
    dc_sub_key = f"UsersJobsStats_{prod_source_label}"
    # arguments for process lock
    this_prodsourcelabel = prod_source_label
    this_pid = this_pid = f"{socket.getfqdn().split('.')[0]}-{os.getpid()}_{os.getpgrp()}-broker"
    this_component = "Cache.UsersJobsStats"
    # local cache key; a must if not using global variable
    local_cache_key = dc_sub_key
    # timestamps
    current_time = naive_utcnow()
    # condition of query
    if local_cache_key in CACHE_UsersJobsStats and current_time <= CACHE_UsersJobsStats[local_cache_key]["exp"]:
        # query from local cache
        ret_val = True
        ret_map = CACHE_UsersJobsStats[local_cache_key]["data"]
    else:
        # try some times
        for _ in range(99):
            # skip if too long after original current time
            if naive_utcnow() - current_time > datetime.timedelta(seconds=min(15, cache_lifetime / 4)):
                # break trying
                break
            try:
                # query from DB cache
                cache_spec = tbIF.getCache_JEDI(main_key=dc_main_key, sub_key=dc_sub_key)
                if cache_spec is not None:
                    expired_time = cache_spec.last_update + datetime.timedelta(seconds=cache_lifetime)
                    if current_time <= expired_time:
                        # valid DB cache
                        ret_val = True
                        ret_map = json.loads(cache_spec.data)
                        # fill local cache
                        CACHE_UsersJobsStats[local_cache_key] = {"exp": expired_time, "data": ret_map}
                        # break trying
                        break
                # got process lock
                got_lock = tbIF.lockProcess_JEDI(
                    vo=vo,
                    prodSourceLabel=this_prodsourcelabel,
                    cloud=None,
                    workqueue_id=None,
                    resource_name=None,
                    component=this_component,
                    pid=this_pid,
                    timeLimit=(cache_lifetime * 0.75 / 60),
                )
                if not got_lock:
                    # not getting lock, sleep and query cache again
                    time.sleep(1)
                    continue
                # query from PanDA DB directly
                ret_map = tbIF.getUsersJobsStats_JEDI(prod_source_label=this_prodsourcelabel)
                if ret_map is not None:
                    # expired time
                    expired_time = current_time + datetime.timedelta(seconds=cache_lifetime)
                    # fill local cache
                    CACHE_UsersJobsStats[local_cache_key] = {"exp": expired_time, "data": ret_map}
                    # json of data
                    data_json = json.dumps(ret_map)
                    # fill DB cache
                    tbIF.updateCache_JEDI(main_key=dc_main_key, sub_key=dc_sub_key, data=data_json)
                    # make True return
                    ret_val = True
                # unlock process
                tbIF.unlockProcess_JEDI(
                    vo=vo, prodSourceLabel=this_prodsourcelabel, cloud=None, workqueue_id=None, resource_name=None, component=this_component, pid=this_pid
                )
                # break trying
                break
            except Exception as e:
                # dump error message
                err_str = f"AtlasBrokerUtils.getUsersJobsStats got {e.__class__.__name__}: {e} \n"
                sys.stderr.write(err_str)
                # break trying
                break

    return ret_val, ret_map


# the queued jobs or cores of a user or working group may reach this factor times their running cap,
# and this factor times their own running ones
USER_QUEUE_FACTOR = 2
# floor of the queued allowance of a user or working group when BASE_QUEUED_* is not set
DEFAULT_BASE_QUEUED_JOBS = 1000
DEFAULT_BASE_QUEUED_CORES = 8000


@dataclass(frozen=True)
class UserJobLimit:
    """Limits on the jobs or the cores of a user or working group"""

    # "jobs" or "cores"
    kind: str
    # config key and value of the cap on running ones; no cap when the value is None or 0
    cap_key: str
    cap: int | None
    # config key and value of the floor of the queued allowance
    base_key: str
    base: int


def get_user_job_limits(tbIF: JediTaskBufferInterface, is_user: bool) -> tuple[UserJobLimit, ...]:
    """
    Read the limits on the jobs and the cores of a user or working group from the prio_mgr config

    :param tbIF: task buffer interface
    :param is_user: True for a user, False for a working group
    :return: the limits on the jobs and then on the cores
    """
    target = "USER" if is_user else "GROUP"
    limits = []
    for kind, default_base in (("jobs", DEFAULT_BASE_QUEUED_JOBS), ("cores", DEFAULT_BASE_QUEUED_CORES)):
        cap_key = f"CAP_RUNNING_{target}_{kind.upper()}"
        base_key = f"BASE_QUEUED_{target}_{kind.upper()}"
        cap = tbIF.getConfigValue("prio_mgr", cap_key)
        base = tbIF.getConfigValue("prio_mgr", base_key)
        if base is None:
            base = default_base
        limits.append(UserJobLimit(kind=kind, cap_key=cap_key, cap=cap, base_key=base_key, base=base))
    return tuple(limits)


def check_user_job_limits(stat: Mapping[str, Any], limits: Iterable[UserJobLimit], threshold: float = 1.0) -> str | None:
    """
    Check the running and queued jobs and cores of a user or working group against their limits

    :param stat: nRunJobs, nQueuedJobs, nRunCores and nQueuedCores of the user or working group
    :param limits: the limits from get_user_job_limits
    :param threshold: fraction of the limits to check against
    :return: why the limits are exceeded, or None if they are not
    """
    factor = USER_QUEUE_FACTOR
    threshold_str = "" if threshold == 1.0 else f"x{threshold}"
    for limit in limits:
        n_run = stat[f"nRun{limit.kind.capitalize()}"]
        n_queued = stat[f"nQueued{limit.kind.capitalize()}"]
        if limit.cap:
            if n_run > limit.cap * threshold:
                return f"too many running {limit.kind} {n_run} > {limit.cap_key}={limit.cap}{threshold_str}"
            if n_queued > limit.cap * factor * threshold:
                return f"too many queued {limit.kind} {n_queued} > {limit.cap_key}={limit.cap}x{factor}{threshold_str}"
        # queue no more than the factor times the running ones, with a floor for those ramping up
        if n_queued > max(limit.base, factor * n_run) * threshold:
            return f"too many queued {limit.kind} {n_queued} > max({limit.base_key}={limit.base}, {factor}x{n_run} running {limit.kind}){threshold_str}"
    return None


# get gshare usage
def getGShareUsage(tbIF: JediTaskBufferInterface, gshare: str | None, fresher_than_minutes_ago: int = 15) -> tuple[bool, dict[str, Any]]:
    # initialize
    ret_val = False
    ret_map = {}
    # timestamps
    current_time = naive_utcnow()
    # try some times
    for _ in range(99):
        now_time = naive_utcnow()
        # skip if too long after original current time
        if now_time - current_time > datetime.timedelta(seconds=max(3, fresher_than_minutes_ago / 3)):
            # break trying
            break
        try:
            # query from PanDA DB directly
            sql_get_gshare = "SELECT m.value_json FROM ATLAS_PANDA.Metrics m WHERE m.metric=:metric AND m.gshare=:gshare AND m.timestamp>=:min_timestamp "
            var_map = {
                ":metric": "gshare_preference",
                ":gshare": gshare,
                ":min_timestamp": now_time - datetime.timedelta(minutes=fresher_than_minutes_ago),
            }
            # result
            res = tbIF.querySQL(sql_get_gshare, var_map)
            if res:
                value_json = res[0][0]
                # json of data
                ret_map = json.loads(value_json)
                # make True return
                ret_val = True
            # break trying
            break
        except Exception as e:
            # dump error message
            err_str = f"AtlasBrokerUtils.getGShareUsage got {e.__class__.__name__}: {e} \n"
            sys.stderr.write(err_str)
            # break trying
            break

    return ret_val, ret_map


# get user evaluation
def getUserEval(tbIF: JediTaskBufferInterface, user: str | None, fresher_than_minutes_ago: int = 20) -> tuple[bool, dict[str, Any] | None]:
    # initialize
    ret_val = False
    ret_map: dict[str, Any] | None = {}
    # timestamps
    current_time = naive_utcnow()
    # try some times
    for _ in range(99):
        now_time = naive_utcnow()
        # skip if too long after original current time
        if now_time - current_time > datetime.timedelta(seconds=max(3, fresher_than_minutes_ago / 3)):
            # break trying
            break
        try:
            # query from PanDA DB directly
            sql_get_user_eval = f'SELECT m.value_json."{user}" FROM ATLAS_PANDA.Metrics m WHERE m.metric=:metric AND m.timestamp>=:min_timestamp '
            var_map = {
                ":metric": "analy_user_eval",
                ":min_timestamp": now_time - datetime.timedelta(minutes=fresher_than_minutes_ago),
            }
            # result
            res = tbIF.querySQL(sql_get_user_eval, var_map)
            if res:
                value_json = res[0][0]
                # json of data
                ret_map = json.loads(value_json) if value_json else None
                # make True return
                ret_val = True
            # break trying
            break
        except Exception as e:
            # dump error message
            err_str = f"AtlasBrokerUtils.getUserEval got {e.__class__.__name__}: {e} \n"
            sys.stderr.write(err_str)
            # break trying
            break

    return ret_val, ret_map


# get user task evaluation
def getUserTaskEval(tbIF: JediTaskBufferInterface, taskID: int | None, fresher_than_minutes_ago: int = 15) -> tuple[bool, dict[str, Any] | None]:
    # initialize
    ret_val = False
    ret_map: dict[str, Any] | None = {}
    # timestamps
    current_time = naive_utcnow()
    # try some times
    for _ in range(99):
        now_time = naive_utcnow()
        # skip if too long after original current time
        if now_time - current_time > datetime.timedelta(seconds=max(3, fresher_than_minutes_ago / 3)):
            # break trying
            break
        try:
            # query from PanDA DB directly
            sql_get_task_eval = (
                "SELECT tev.value_json "
                "FROM ATLAS_PANDA.Task_Evaluation tev "
                "WHERE tev.metric=:metric "
                "AND tev.jediTaskID=:taskID "
                "AND tev.timestamp>=:min_timestamp "
            )
            var_map = {
                ":metric": "analy_task_eval",
                ":taskID": taskID,
                ":min_timestamp": now_time - datetime.timedelta(minutes=fresher_than_minutes_ago),
            }

            res = tbIF.querySQL(sql_get_task_eval, var_map)
            if res:
                value_json = res[0][0]
                # json of data
                ret_map = json.loads(value_json) if value_json else None
                # make True return
                ret_val = True
            # break trying
            break
        except Exception as e:
            # dump error message
            err_str = f"AtlasBrokerUtils.getUserTaskEval got {e.__class__.__name__}: {e} \n"
            sys.stderr.write(err_str)
            # break trying
            break

    return ret_val, ret_map


# get analysis sites class
def getAnalySitesClass(tbIF: JediTaskBufferInterface, fresher_than_minutes_ago: int = 60) -> tuple[bool, dict[str, Any]]:
    # initialize
    ret_val = False
    ret_map = {}
    # timestamps
    current_time = naive_utcnow()
    # try some times
    for _ in range(99):
        now_time = naive_utcnow()
        # skip if too long after original current time
        if now_time - current_time > datetime.timedelta(seconds=max(3, fresher_than_minutes_ago / 3)):
            # break trying
            break
        try:
            # query from PanDA DB directly
            sql_get_task_eval = "SELECT m.computingSite, m.value_json.class FROM ATLAS_PANDA.Metrics m WHERE m.metric=:metric AND m.timestamp>=:min_timestamp "
            var_map = {
                ":metric": "analy_site_eval",
                ":min_timestamp": now_time - datetime.timedelta(minutes=fresher_than_minutes_ago),
            }
            res = tbIF.querySQL(sql_get_task_eval, var_map)
            if res:
                for site, class_value in res:
                    ret_map[site] = int(class_value)
                    # make True return
                ret_val = True
            # break trying
            break
        except Exception as e:
            # dump error message
            err_str = f"AtlasBrokerUtils.getAnalySitesEval got {e.__class__.__name__}: {e} \n"
            sys.stderr.write(err_str)
            # break trying
            break

    return ret_val, ret_map


# check SW with json
class JsonSoftwareCheck:
    # constructor
    def __init__(
        self,
        site_mapper: SiteMapper,
        sw_map: dict[str, dict[str, Any]],
        wn_architecture_level_map: dict[str, Any],
        wn_gpu_map: dict[str, Any] | None = None,
    ) -> None:
        self.siteMapper = site_mapper
        self.sw_map = sw_map
        self.wn_architecture_level_map = wn_architecture_level_map
        self.wn_gpu_map = wn_gpu_map or {}

    # get lists
    def check(
        self,
        site_list: Collection[str],
        cvmfs_tag: str | None,
        sw_project: str | None,
        sw_version: str | None,
        cmt_config: str | None,
        need_cvmfs: bool,
        cmt_config_only: bool,
        need_container: bool = False,
        container_name: str | None = None,
        only_tags_fc: bool = False,
        host_cpu_specs: list[dict[str, Any]] | None = None,
        host_cpu_pref: dict[str, Any] | None = None,
        host_gpu_spec: dict[str, Any] | None = None,
        log_stream: MsgWrapper | None = None,
    ) -> tuple[list[str], list[str], dict[str, Any]]:
        ok_sites = []
        no_auto_sites = []
        preference_weight_map = {}

        # Does the task define a preferred architecture level?
        preferred_architecture_level = host_cpu_pref.get("preferred_architecture_level") if host_cpu_pref else None

        for tmp_site_name in site_list:
            tmp_site_spec = self.siteMapper.getSite(tmp_site_name)
            if tmp_site_spec.releases == ["AUTO"] and tmp_site_name in self.sw_map:
                go_ahead = False
                try:
                    # convert to a dict
                    architecture_map = {}
                    if "architectures" in self.sw_map[tmp_site_name]:
                        for arch_spec in self.sw_map[tmp_site_name]["architectures"]:
                            if "type" in arch_spec:
                                architecture_map[arch_spec["type"]] = arch_spec

                    # check if need CPU
                    if "cpu" in architecture_map:
                        need_cpu = False
                        for k in architecture_map["cpu"]:
                            if isinstance(architecture_map["cpu"][k], list):
                                if "excl" in architecture_map["cpu"][k]:
                                    need_cpu = True
                                    break
                        if need_cpu and host_cpu_specs is None:
                            continue

                    # check if need GPU
                    if "gpu" in architecture_map:
                        need_gpu = False
                        for k in architecture_map["gpu"]:
                            if isinstance(architecture_map["gpu"][k], list):
                                if "excl" in architecture_map["gpu"][k]:
                                    need_gpu = True
                                    break
                        if need_gpu and host_gpu_spec is None:
                            continue

                    # calculate the preference_weight_map for the site
                    if preferred_architecture_level:
                        preference_weight_map[tmp_site_name] = (
                            1 + self.wn_architecture_level_map.get(tmp_site_name, {}).get(preferred_architecture_level, {}).get("pct_within_queue", 0) / 100
                        )

                    if host_cpu_specs or host_gpu_spec:
                        # skip since the PQ doesn't describe HW spec
                        if not architecture_map:
                            continue
                        # check CPU
                        if host_cpu_specs:
                            host_ok = False
                            for host_cpu_spec in host_cpu_specs:
                                # CPU not specified
                                if "cpu" not in architecture_map:
                                    continue

                                # check architecture
                                if host_cpu_spec["arch"] == "*":
                                    if "excl" in architecture_map["cpu"]["arch"]:
                                        continue
                                else:
                                    if "any" not in architecture_map["cpu"]["arch"]:
                                        if host_cpu_spec["arch"] not in architecture_map["cpu"]["arch"]:
                                            # check with regex
                                            if not [True for iii in architecture_map["cpu"]["arch"] if re.search("^" + host_cpu_spec["arch"] + "$", iii)]:
                                                continue

                                # check vendor
                                if host_cpu_spec["vendor"] == "*":
                                    # task doesn't specify a vendor and PQ explicitly requests a specific vendor
                                    if "vendor" in architecture_map["cpu"] and "excl" in architecture_map["cpu"]["vendor"]:
                                        continue
                                else:
                                    # task specifies a vendor and PQ doesn't request any specific vendor
                                    if "vendor" not in architecture_map["cpu"]:
                                        continue
                                    # task specifies a vendor and PQ doesn't accept any vendor or the specific vendor
                                    if "any" not in architecture_map["cpu"]["vendor"] and host_cpu_spec["vendor"] not in architecture_map["cpu"]["vendor"]:
                                        continue

                                # check instruction set
                                if host_cpu_spec["instr"] == "*":
                                    if "instr" in architecture_map["cpu"] and "excl" in architecture_map["cpu"]["instr"]:
                                        continue
                                else:
                                    if "instr" not in architecture_map["cpu"]:
                                        continue
                                    if "any" not in architecture_map["cpu"]["instr"] and host_cpu_spec["instr"] not in architecture_map["cpu"]["instr"]:
                                        continue
                                host_ok = True
                                break
                            if not host_ok:
                                continue

                        # check GPU
                        if host_gpu_spec:
                            # CRIC is the GPU capability gate: skip queue if not GPU-capable per CRIC
                            if "gpu" not in architecture_map:
                                continue

                            # All attribute checks use WN GPU monitoring (MV_WORKER_NODE_GPU_SUMMARY)
                            # which has richer per-host data (vram, architecture, driver version).
                            # The minimum-requirement attributes are checked against all GPU entries of
                            # the queue, to prevent brokering to mixed sites where some nodes fall below
                            # the requirement
                            if not match_gpu_spec(host_gpu_spec, self.wn_gpu_map.get(tmp_site_name, [])):
                                continue
                    go_ahead = True
                except Exception as e:
                    if log_stream:
                        log_stream.error(f"json check {str(architecture_map)} failed for {tmp_site_name} {str(e)} {traceback.format_exc()} ")
                if not go_ahead:
                    continue
                # only HW check
                if not (cvmfs_tag or cmt_config or sw_project or sw_version or container_name) and (host_cpu_specs or host_gpu_spec):
                    ok_sites.append(tmp_site_name)
                    continue
                # check for fat container
                if container_name:
                    # check for container
                    if not only_tags_fc and ("any" in self.sw_map[tmp_site_name]["containers"] or "/cvmfs" in self.sw_map[tmp_site_name]["containers"]):
                        # any in containers
                        ok_sites.append(tmp_site_name)
                    elif container_name in set([t["container_name"] for t in self.sw_map[tmp_site_name]["tags"] if t["container_name"]]):
                        # logical name in tags or any in containers
                        ok_sites.append(tmp_site_name)
                    elif container_name in set([s for t in self.sw_map[tmp_site_name]["tags"] for s in t["sources"] if t["sources"]]):
                        # full path in sources
                        ok_sites.append(tmp_site_name)
                    elif not only_tags_fc:
                        # get sources in all tag list
                        if "ALL" in self.sw_map:
                            source_list_in_all_tag = [s for t in self.sw_map["ALL"]["tags"] for s in t["sources"] if t["container_name"] == container_name]
                        else:
                            source_list_in_all_tag = []
                        # prefix with full path
                        for tmp_prefix in self.sw_map[tmp_site_name]["containers"]:
                            if container_name.startswith(tmp_prefix):
                                ok_sites.append(tmp_site_name)
                                break
                            toBreak = False
                            for source_in_all_tag in source_list_in_all_tag:
                                if source_in_all_tag.startswith(tmp_prefix):
                                    ok_sites.append(tmp_site_name)
                                    toBreak = True
                                    break
                            if toBreak:
                                break
                    continue
                # only cmt config check
                if cmt_config_only:
                    ok_sites.append(tmp_site_name)
                    continue
                # check if CVMFS is available
                if "any" in self.sw_map[tmp_site_name]["cvmfs"] or cvmfs_tag in self.sw_map[tmp_site_name]["cvmfs"]:
                    # check if container is available
                    if "any" in self.sw_map[tmp_site_name]["containers"] or "/cvmfs" in self.sw_map[tmp_site_name]["containers"]:
                        ok_sites.append(tmp_site_name)
                    # check cmt config
                    elif not need_container and cmt_config in self.sw_map[tmp_site_name]["cmtconfigs"]:
                        ok_sites.append(tmp_site_name)
                elif not need_cvmfs:
                    if not need_container or "any" in self.sw_map[tmp_site_name]["containers"]:
                        # check tags
                        for tag in self.sw_map[tmp_site_name]["tags"]:
                            if tag["cmtconfig"] == cmt_config and tag["project"] == sw_project and tag["release"] == sw_version:
                                ok_sites.append(tmp_site_name)
                                break
                # don't pass to subsequent check if AUTO is enabled
                continue
            # use only AUTO for container or HW
            if container_name is not None or host_cpu_specs is not None or host_gpu_spec is not None:
                continue
            no_auto_sites.append(tmp_site_name)

        return ok_sites, no_auto_sites, preference_weight_map


# pattern to extract the architecture alternation of a cmt_config, e.g. (x86_64|aarch64)-el9-gcc15-opt
ARCH_ALTERNATION_IN_CMT_CONFIG = re.compile(r"^\(([A-Za-z0-9_.+-]+(?:\|[A-Za-z0-9_.+-]+)*)\)([A-Za-z0-9_.+-]+)$")


# get CPU architectures of a queue
def get_queue_cpu_architectures(queue_name: str, sw_map: dict[str, dict[str, Any]]) -> list[str]:
    """
    get CPU architectures of a queue
    :param queue_name: queue name
    :param sw_map: software map
    :return: list of CPU architectures. empty if unavailable
    """
    arch_list = []
    for arch_spec in sw_map.get(queue_name, {}).get("architectures", []):
        if arch_spec.get("type") == "cpu":
            arch_list += arch_spec.get("arch", [])
    return arch_list


# resolve the architecture of cmt_config
def resolve_arch_in_cmt_config(queue_name: str, cmt_config: str, sw_map: dict[str, dict[str, Any]]) -> str | None:
    """
    resolve the architecture alternation of a cmt_config with the queue's CPU architectures,
    e.g. (x86_64|aarch64)-el9-gcc15-opt to x86_64-el9-gcc15-opt at an x86_64 queue.
    Only a leading alternation followed by a literal remainder is supported
    :param queue_name: queue name
    :param cmt_config: cmt config to resolve
    :param sw_map: software map
    :return: resolved cmt config or None if unresolvable
    """
    match = ARCH_ALTERNATION_IN_CMT_CONFIG.search(cmt_config)
    if not match:
        return None
    # return None if the queue doesn't describe CPU architectures
    queue_arch_list = get_queue_cpu_architectures(queue_name, sw_map)
    if not queue_arch_list:
        return None
    # use the first architecture supported by the queue
    remainder = match.group(2)
    for arch in match.group(1).split("|"):
        if "any" in queue_arch_list or arch in queue_arch_list:
            return arch + remainder
    # return None if no architecture is supported by the queue
    return None


# resolve cmt_config
def resolve_cmt_config(queue_name: str, cmt_config: str, base_platform: str | None, sw_map: dict[str, dict[str, Any]]) -> str | None:
    """
    resolve cmt config at a given queue_name
    :param queue_name: queue name
    :param cmt_config: cmt confing to resolve
    :param base_platform: base platform
    :param sw_map: software map
    :return: resolved cmt config or None if unavailable or valid
    """
    # return None if queue_name is unavailable
    if queue_name not in sw_map:
        return None
    cmt_config_list = sw_map[queue_name].get("cmtconfigs", [])
    # return None if cmt_config is valid
    if cmt_config in cmt_config_list:
        return None
    resolved_cmt_config = None
    # check if cmt_config matches with any of the queue's cmt_configs
    try:
        for tmp_cmt_config in cmt_config_list:
            if re.search("^" + cmt_config + "$", tmp_cmt_config):
                resolved_cmt_config = tmp_cmt_config
                break
    except re.error:
        # ignore malformed cmt_config
        return None
    # resolve the architecture if the queue has no matching cmt_config
    if resolved_cmt_config is None:
        resolved_cmt_config = resolve_arch_in_cmt_config(queue_name, cmt_config, sw_map)
    # return None if cmt_config is unavailable
    if resolved_cmt_config is None:
        return None
    if base_platform:
        # add base_platform if necessary
        resolved_cmt_config = resolved_cmt_config + "@" + base_platform
    return resolved_cmt_config


def check_endpoints_with_blacklist(
    site_spec: SiteSpec.SiteSpec,
    scope_input: str,
    scope_output: str,
    sites_in_nucleus: list[str],
    remote_source_available: bool,
    storage_type: str | None = None,
    complete_replica_locations: set[str] | None = None,
) -> str | None:
    """
    Check if site's endpoints are in the blacklist

    :param site_spec: site spec
    :param scope_input: input scope
    :param scope_output: output scope
    :param sites_in_nucleus: list of sites in nucleus
    :param remote_source_available: if remote source is available
    :param storage_type: type of storage
    :param complete_replica_locations: set of locations with complete replicas for all datasets. An input
        endpoint of the site in it needs no input transfer when it is not a tape endpoint and jobs can read it,
        also at satellite sites: jobs read the files in place

    :return: description of blacklisted reason or None
    """
    tmp_msg = None
    receive_input_over_wan = False
    needs_input_transfer = False
    read_input = False
    write_output_over_lan = False
    send_output_over_wan = False
    tmp_site_name = site_spec.sitename
    if scope_input in site_spec.ddm_endpoints_input:
        for tmp_input_endpoint in site_spec.ddm_endpoints_input[scope_input].all.values():
            if storage_type and tmp_input_endpoint["type"] != storage_type:
                continue
            tmp_detailed_status = tmp_input_endpoint["detailed_status"]
            # can read input, over LAN or WAN depending on where the endpoint is
            is_readable = get_downtime_status(tmp_detailed_status, get_read_activity(tmp_input_endpoint)) is None
            if is_readable:
                read_input = True
            has_all_input = complete_replica_locations is not None and tmp_input_endpoint["ddm_endpoint_name"] in complete_replica_locations
            # input may have to be transferred to the site
            if tmp_site_name in sites_in_nucleus and (not complete_replica_locations or has_all_input):
                # NA for nucleus sites when input datasets are already available
                receive_input_over_wan = True
                remote_source_available = True
            elif has_all_input and is_readable and tmp_input_endpoint["is_tape"] != "Y":
                # jobs read complete replicas of all input in place, with no transfer to the site or remote source
                receive_input_over_wan = True
                remote_source_available = True
            else:
                # satellite sites
                needs_input_transfer = True
        # can receive input from remote at the endpoint that setupper sends it to
        if needs_input_transfer and not receive_input_over_wan and site_spec.get_input_transfer_destination(scope_input) is not None:
            receive_input_over_wan = True
    if scope_output in site_spec.ddm_endpoints_output:
        for tmp_output_endpoint in site_spec.ddm_endpoints_output[scope_output].all.values():
            if storage_type and tmp_output_endpoint["type"] != storage_type:
                continue
            tmp_detailed_status = tmp_output_endpoint["detailed_status"]
            # can write output to local
            if get_downtime_status(tmp_detailed_status, ACTIVITY_WRITE_LAN) is None:
                write_output_over_lan = True
            # can send output from local to remote
            if tmp_site_name not in sites_in_nucleus:
                # satellite sites
                if get_downtime_status(tmp_detailed_status, ACTIVITY_READ_WAN) is None:
                    send_output_over_wan = True
            else:
                # NA for nucleus sites
                send_output_over_wan = True
                remote_source_available = True
    # take the status for logging
    if not read_input:
        tmp_msg = (
            f"  skip site={tmp_site_name} since input endpoints cannot be read, read_lan of local ones or read_wan of remote ones is not ON "
            "criteria=-read_lan_blacklist"
        )
    elif not write_output_over_lan:
        tmp_msg = f"  skip site={tmp_site_name} since output endpoints cannot write over LAN, write_lan is not ON criteria=-write_lan_blacklist"
    elif not receive_input_over_wan:
        tmp_msg = (
            f"  skip site={tmp_site_name} since no input endpoint can receive files over WAN and serve them, "
            "neither the default read endpoint nor another of its type is readable with write_wan ON criteria=-write_wan_blacklist"
        )
    elif not send_output_over_wan:
        tmp_msg = f"  skip site={tmp_site_name} since output endpoints cannot send out files over WAN, read_wan is not ON criteria=-read_wan_blacklist"
    elif not remote_source_available:
        tmp_msg = f"  skip site={tmp_site_name} since source endpoints cannot transfer files over WAN and it is satellite criteria=-source_blacklist"
    return tmp_msg
