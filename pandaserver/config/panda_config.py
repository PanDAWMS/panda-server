import glob
import json
import os
import re
import socket
import sys
from typing import Any

from pandacommon.liveconfigparser.LiveConfigParser import (
    LiveConfigParser,
    expand_values,
)

from . import config_utils

# get ConfigParser
tmpConf = LiveConfigParser()

# read
tmpConf.read("panda_server.cfg")

# get server section
tmpDict = tmpConf.server

# read configmap
config_utils.load_config_map("server", tmpDict)

# expand all values
tmpSelf = sys.modules[__name__]
expand_values(tmpSelf, tmpDict)

# ---------------------------------------------------------------------------
# The attributes this module exposes are installed at import time by the
# expand_values() call above and by the defaults set below, so a type checker
# sees none of them. They are declared here without values, which records the
# name and its type without creating anything at runtime.
#
# The types are those the call sites rely on. Note that expand_values() derives
# them from the cfg text: "True"/"False" become bool, a run of digits becomes
# int, "None" becomes None, and anything else stays a str. So a cfg that writes
# a value in an unexpected form can still contradict the declaration below.
# ---------------------------------------------------------------------------
CO2_BEARER_TOKEN: str
CRIC_URL_CM: str
CRIC_URL_DDMBLACKLIST: str
CRIC_URL_DDMBLACKLIST_FULL: str
CRIC_URL_DDMBLACKLIST_READ: str
CRIC_URL_DDMENDPOINTS: str
CRIC_URL_SCHEDCONFIG: str
CRIC_URL_SITES: str
CRIC_URL_TAGS: str
NWS_URL: str
RUCIO_RSE_USAGE: str
backend: str
cache_dir: str
cache_retention_days: int
compress_file_names: str
dbhost: str
dbname: str
dbpasswd: str
dbuser: str
def_ddm: str
def_nickname: str
def_queue: str
def_sitename: str
def_status: str
def_type: str
emailLogin: str
emailPass: str
emailSMTPsrv: str
emailSender: str
endpoint_mapfile: str
keyDir: str
logdir: str
mq_configFile: str
pandaEmailNotification: str
pandaProxy_URLSSL: str
pandaProxy_ca_certs: str
pilot_secrets: str
proxy_cache_roles: str
pserveralias: str
pserverhost: str
pserverhosthttp: str
sandboxHostname: str
schemaDEFT: str
schemaGRISLI: str
schemaJEDI: str
schemaMETA: str
schemaPANDA: str
schemaPANDAARCH: str
token_audience: str
token_cache_config: str
userinfo_cache_dir: str
wn_script_base_url: str

db_read_call_timeout: int
db_read_probe_budget: int
dbport: int
dbtimeout: int
nDBConnection: int
nJobsInGetJob: int
nrun_hosts: int
nrun_interval: int
nrun_snum: int
pserverport: int
pserverportcache: int
pserverporthttp: int
userinfo_refresh_interval: int
userinfo_timeout: int

configurator_use_cert: bool
cursor_dump: bool
dbbridgeverbose: bool
disableHTTP: bool
disable_file_aggregation: bool
disable_file_dispatch: bool
dumpBadRequest: bool
dump_sql: bool
entryVerbose: bool
record_sandbox_info: bool
record_statuschange: bool
useJEDI: bool
usedbtimeout: bool

auth_config: dict[str, dict[str, str]]
auth_policies: dict[str, list[tuple[str, dict[str, str]]]]
auth_vo_dict: dict[str, dict[str, Any]]

# set to None when the cfg leaves it empty, see below
legacy_token_issuers: list[str] | None
# the read-only account of the async db_read requests, None when the cfg leaves it out
dbhost_reader: str | None
dbpasswd_reader: str | None
dbuser_reader: str | None
production_dns: list[str]
# compared against None in srvcore/panda_request.py
token_authType: str | None

# set hostname
if "pserverhost" not in tmpSelf.__dict__:
    tmpSelf.__dict__["pserverhost"] = socket.getfqdn()

# set port for http
if "pserverporthttp" not in tmpSelf.__dict__:
    tmpSelf.__dict__["pserverporthttp"] = 25080

# set host for http
if "pserverhosthttp" not in tmpSelf.__dict__:
    tmpSelf.__dict__["pserverhosthttp"] = tmpSelf.__dict__["pserverhost"]

# disable http
if "disableHTTP" not in tmpSelf.__dict__:
    tmpSelf.__dict__["disableHTTP"] = False

# DB backend
if "backend" not in tmpSelf.__dict__:
    tmpSelf.__dict__["backend"] = "oracle"
if "dbport" not in tmpSelf.__dict__:
    tmpSelf.__dict__["dbport"] = 0
if "dbtimeout" not in tmpSelf.__dict__:
    tmpSelf.__dict__["dbtimeout"] = 60

# most index lookups (keys x partitions touched) one request of the read APIs may cost
if "db_read_probe_budget" not in tmpSelf.__dict__:
    tmpSelf.__dict__["db_read_probe_budget"] = 1000

# read-only account the async db_read requests connect with. Without dbuser_reader those requests
# are refused rather than run on dbuser. dbhost_reader falls back to dbhost
if "dbhost_reader" not in tmpSelf.__dict__:
    tmpSelf.__dict__["dbhost_reader"] = None
if "dbuser_reader" not in tmpSelf.__dict__:
    tmpSelf.__dict__["dbuser_reader"] = None
if "dbpasswd_reader" not in tmpSelf.__dict__:
    tmpSelf.__dict__["dbpasswd_reader"] = None

# most seconds one round trip of an async db_read request may take on the read-only account
if "db_read_call_timeout" not in tmpSelf.__dict__:
    tmpSelf.__dict__["db_read_call_timeout"] = 30

# Directory for certs
if "certdir" not in tmpSelf.__dict__:
    tmpSelf.__dict__["certdir"] = "/data/atlpan"

# endpoint map file
if "endpoint_mapfile" not in tmpSelf.__dict__:
    tmpSelf.__dict__["endpoint_mapfile"] = (
        "/cvmfs/atlas.cern.ch/repo/sw/local/etc/cric_ddmendpoints.json,/cvmfs/atlas.cern.ch/repo/sw/local/etc/agis_ddmendpoints.json"
    )

# sandbox info
if "record_sandbox_info" not in tmpSelf.__dict__:
    tmpSelf.__dict__["record_sandbox_info"] = True

# days to keep files in cache_dir before copyArchive deletes them
if "cache_retention_days" not in tmpSelf.__dict__:
    tmpSelf.__dict__["cache_retention_days"] = 7

# secrets
if "pilot_secrets" not in tmpSelf.__dict__:
    tmpSelf.__dict__["pilot_secrets"] = "pilot secrets"

# schemas
if "schemaPANDA" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaPANDA"] = "ATLAS_PANDA"
if "schemaPANDAARCH" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaPANDAARCH"] = "ATLAS_PANDAARCH"
if "schemaMETA" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaMETA"] = "ATLAS_PANDAMETA"
if "schemaJEDI" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaJEDI"] = "ATLAS_PANDA"
if "schemaDEFT" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaDEFT"] = "ATLAS_DEFT"
if "schemaGRISLI" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaGRISLI"] = "ATLAS_GRISLI"
if "schemaEI" not in tmpSelf.__dict__:
    tmpSelf.__dict__["schemaEI"] = "ATLAS_EVENTINDEX"

# default site
if "def_sitename" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_sitename"] = "BNL_ATLAS_1"
if "def_queue" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_queue"] = "ANALY_BNL_ATLAS_1"
if "def_nickname" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_nickname"] = "BNL_ATLAS_1-condor"
if "def_ddm" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_ddm"] = "PANDA_UNDEFINED2"
if "def_type" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_type"] = "production"
if "def_status" not in tmpSelf.__dict__:
    tmpSelf.__dict__["def_status"] = "online"
if "token_authType" not in tmpSelf.__dict__:
    tmpSelf.__dict__["token_authType"] = "oidc"
if "auth_config" not in tmpSelf.__dict__:
    tmpSelf.__dict__["auth_config"] = "/opt/panda/etc/panda/auth/"
if "token_audience" not in tmpSelf.__dict__:
    tmpSelf.__dict__["token_audience"] = "https://pandaserver.cern.ch"
if "token_issuers" not in tmpSelf.__dict__:
    tmpSelf.__dict__["token_issuers"] = ""
if "legacy_token_issuers" not in tmpSelf.__dict__:
    tmpSelf.__dict__["legacy_token_issuers"] = "https://atlas-auth.cern.ch/,https://atlas-auth.web.cern.ch/"
if tmpSelf.__dict__["legacy_token_issuers"]:
    tmpSelf.__dict__["legacy_token_issuers"] = tmpSelf.__dict__["legacy_token_issuers"].split(",")
else:
    tmpSelf.__dict__["legacy_token_issuers"] = None
# userinfo of the users of access tokens that carry no name: the directory caching it, the hours
# it is used for before being got again, and the timeout in seconds of the request to the IdP
if "userinfo_cache_dir" not in tmpSelf.__dict__:
    tmpSelf.__dict__["userinfo_cache_dir"] = "/var/cache/panda/userinfo"
if "userinfo_refresh_interval" not in tmpSelf.__dict__:
    tmpSelf.__dict__["userinfo_refresh_interval"] = 24
if "userinfo_timeout" not in tmpSelf.__dict__:
    tmpSelf.__dict__["userinfo_timeout"] = 10
tmpSelf.__dict__["production_dns"] = [x for x in tmpSelf.__dict__.get("production_dns", "").split(",") if x]
tmpSelf.__dict__["pilot_owners"] = [x for x in tmpSelf.__dict__.get("pilot_owners", "").split(",") if x]
tmpSelf.__dict__["auth_policies"] = {}
tmpSelf.__dict__["auth_vo_dict"] = {}
try:
    data_dict = {}
    vo_data_dict = {}
    policy_dict: dict[str, Any] = {}
    for name in glob.glob(os.path.join(tmpSelf.__dict__["auth_config"], "*_auth_config.json")):
        with open(name) as f:
            data = json.load(f)
            data_dict[data["client_id"]] = data
            if "secondary_ids" in data:
                for tmp_id in data["secondary_ids"]:
                    data_dict[tmp_id] = data
        m = re.search("^(.+)_auth_config.json", os.path.basename(name))
        if m:
            # Extract the VO group from the filename
            tmp_vo_group = m.group(1)

            # Determine tmp_vo and tmp_group based on delimiters
            if tmp_vo_group.startswith("vo.") and ":" in tmp_vo_group:
                tmp_vo, tmp_group = tmp_vo_group.split(":", 1)
            elif ":" in tmp_vo_group:
                tmp_vo, tmp_group = tmp_vo_group.split(":", 1)
            elif tmp_vo_group.startswith("vo."):
                # If it starts with "vo." but has no ":", treat it as a single VO with "user" as the group
                tmp_vo = tmp_vo_group
                tmp_group = "user"
            elif "." in tmp_vo_group:
                tmp_vo, tmp_group = tmp_vo_group.split(".", 1)
            else:
                tmp_vo, tmp_group = tmp_vo_group, "user"

            policy_dict.setdefault(tmp_vo, [])
            policy_dict[tmp_vo].append([tmp_vo, {"group": tmp_group, "role": tmp_group}])
            vo_data_dict[tmp_vo_group.replace(":", ".")] = data
    tmpSelf.__dict__["auth_config"] = data_dict
    tmpSelf.__dict__["auth_policies"] = policy_dict
    tmpSelf.__dict__["auth_vo_dict"] = vo_data_dict
except Exception:
    tmpSelf.__dict__["auth_config"] = {}

if "token_cache_config" not in tmpSelf.__dict__:
    tmpSelf.__dict__["token_cache_config"] = "/opt/panda/etc/panda/token_cache_config.json"

# use cert in configurator
if "configurator_use_cert" not in tmpSelf.__dict__:
    tmpSelf.__dict__["configurator_use_cert"] = True

# adder serialization
if "add_serialized" not in tmpSelf.__dict__:
    tmpSelf.__dict__["add_serialized"] = False

# disable output file aggregation
if "disable_file_aggregation" not in tmpSelf.__dict__:
    tmpSelf.__dict__["disable_file_aggregation"] = False

# disable input file dispatch
if "disable_file_dispatch" not in tmpSelf.__dict__:
    tmpSelf.__dict__["disable_file_dispatch"] = False


# dict for plugins
g_pluginMap: dict[str, dict[str, type[Any]]] = {}


# parser for plugin setup
def parsePluginConf(modConfigName: str) -> None:
    global tmpSelf
    global g_pluginMap
    g_pluginMap.setdefault(modConfigName, {})
    # parse plugin setup
    try:
        for configStr in getattr(tmpSelf, modConfigName).split(","):
            configStr = configStr.strip()
            items = configStr.split(":")
            vos = items[0].split("|")
            moduleName = items[1]
            className = items[2]
            if len(items) > 3:
                group = items[3]
            else:
                group = None
            for vo in vos:
                # import
                mod = __import__(moduleName)
                for subModuleName in moduleName.split(".")[1:]:
                    mod = getattr(mod, subModuleName)
                # get class
                cls = getattr(mod, className)
                if group:
                    vo_key = f"{vo}_{group}"
                else:
                    vo_key = vo
                g_pluginMap[modConfigName][vo_key] = cls
    except Exception:
        pass


# accessor for plugin
def getPlugin(modConfigName: str, vo: str, group: str | None = None) -> type[Any] | None:
    if modConfigName not in g_pluginMap:
        return None
    if group:
        vo_group = f"{vo}_{group}"
        if vo_group in g_pluginMap[modConfigName]:
            # VO+group specified
            return g_pluginMap[modConfigName][vo_group]
    if vo in g_pluginMap[modConfigName]:
        # VO specified
        return g_pluginMap[modConfigName][vo]
    if "any" in g_pluginMap[modConfigName]:
        # catch all
        return g_pluginMap[modConfigName]["any"]
    # undefined
    return None


# plug-ins
def setupPlugin() -> None:
    parsePluginConf("adder_plugins")
    parsePluginConf("setupper_plugins")
