"""
ddm endpoint specification object

"""

import re
from collections.abc import Mapping
from typing import Any

# DDM endpoint activity statuses that indicate downtime (activity disabled)
DOWNTIME_STATUSES = ("OFF", "TEST")

# Activities in the detailed status of a DDM endpoint, as CRIC's ddmendpointstatus gives them.
# LAN and WAN are seen from the endpoint. These are not the roles of the endpoint in the
# astorages of a queue, even if read_lan is spelled the same
ACTIVITY_READ_LAN = "read_lan"
ACTIVITY_READ_WAN = "read_wan"
ACTIVITY_WRITE_LAN = "write_lan"
ACTIVITY_WRITE_WAN = "write_wan"


def get_downtime_status(detailed_status: Mapping[str, Any] | None, activity: str) -> str | None:
    """
    Get the status of an activity of a DDM endpoint when it means downtime.

    Args:
        detailed_status (Mapping | None): The detailed status of the endpoint, activity to status.
            None or a missing activity counts as available.
        activity (str): The activity, one of the ACTIVITY_* names.
    Returns:
        str or None: The status, e.g. OFF or TEST, when it is one of DOWNTIME_STATUSES, otherwise None.
    """
    if not detailed_status:
        return None
    status = detailed_status.get(activity)
    if isinstance(status, str) and status in DOWNTIME_STATUSES:
        return status
    return None


def get_read_activity(endpoint: Mapping[str, Any]) -> str:
    """
    Get the activity by which jobs of a queue read an input endpoint, from the access path.

    The path comes from is_local of the relation between the queue and the endpoint: an
    endpoint at the queue's ATLAS site is read over LAN, any other one over WAN, even when it
    is listed under read_lan in the astorages of the queue (e.g. the storage of a
    storageless site).

    Args:
        endpoint (Mapping): The endpoint as DdmSpec.all holds it. A missing is_local counts as
            local, as in DdmSpec.add.
    Returns:
        str: ACTIVITY_READ_LAN or ACTIVITY_READ_WAN.
    """
    if endpoint.get("is_local") == "N":
        return ACTIVITY_READ_WAN
    return ACTIVITY_READ_LAN


class DdmSpec(object):
    # constructor
    def __init__(self) -> None:
        # endpoint name -> the endpoint's properties merged with those of its relation, so the
        # values are whatever those two dicts hold
        self.all: dict[str, dict[str, Any]] = {}
        self.local: set[str] = set()
        self.default_read: str | None = None
        self.default_write: str | None = None
        self.tape: set[str] = set()

    def add(self, relation: dict[str, Any], endpoint_dictionary: dict[str, dict[str, Any]]) -> None:
        """
        Add an endpoint to the DDM specification.

        This method adds an endpoint to the DDM specification by copying all properties
        about the DDM endpoint and relation. It also updates local endpoints, default
        read/write endpoints, and tape endpoints.

        Args:
            relation (dict): A dictionary containing the relation properties.
            endpoint_dictionary (dict): A dictionary containing the endpoint properties.
        """
        name = relation["ddm_endpoint_name"]

        # Protection against inconsistent dict
        if name not in endpoint_dictionary:
            return

        # All endpoints, copy all properties about DDM endpoint and relation
        self.all[name] = {}
        for key in endpoint_dictionary[name]:
            value = endpoint_dictionary[name][key]
            self.all[name][key] = value
        for key in relation:
            value = relation[key]
            self.all[name][key] = value

        # Local endpoints
        if relation["is_local"] != "N":
            self.local.add(name)

        # Default read and write
        if relation["default_read"] == "Y":
            self.default_read = name
        if relation["default_write"] == "Y":
            self.default_write = name

        # Tape
        if relation["is_tape"] == "Y":
            self.tape.add(name)

    def get_readable_endpoints(self) -> list[str]:
        """
        Get the endpoints that jobs can read now.

        An endpoint is readable unless its read activity (see get_read_activity) is in
        downtime. Tape endpoints are always kept, since jobs do not read them: their files are
        staged to disk first.

        Returns:
            list: The readable endpoints, in the order of all.
        """
        readable = []
        for name, endpoint in self.all.items():
            if endpoint.get("is_tape") == "Y" or get_downtime_status(endpoint.get("detailed_status"), get_read_activity(endpoint)) is None:
                readable.append(name)
        return readable

    def get_transfer_destination(self) -> str | None:
        """
        Get the endpoint to transfer input to, e.g. for dispatch or prestaging.

        This is the default read endpoint (read_lan/0) as long as it can receive files and jobs
        can read them there. Otherwise it is the next endpoint in the read order that can,
        among those of the same type as the default read endpoint. Tape endpoints are never
        chosen.

        Returns:
            str or None: The endpoint, or None when there is no default read endpoint or no
                endpoint can serve.
        """
        default_endpoint = self.getEndPoint(self.default_read)
        if default_endpoint is None:
            return None
        default_type = default_endpoint.get("type")
        candidates = sorted(self.all.items(), key=lambda item: (item[1].get("order_read") is None, item[1].get("order_read") or 0))
        for name, endpoint in candidates:
            if endpoint.get("type") != default_type or endpoint.get("is_tape") == "Y":
                continue
            detailed_status = endpoint.get("detailed_status")
            if get_downtime_status(detailed_status, get_read_activity(endpoint)) is not None:
                continue
            if get_downtime_status(detailed_status, ACTIVITY_WRITE_WAN) is not None:
                continue
            return name
        return None

    def getAllEndPoints(self) -> list[str]:
        """
        Get all DDM endpoints. This method returns a list of all DDM endpoints.

        Returns:
            list: A list of all DDM endpoints.
        """
        return list(self.all)

    def getEndPoint(self, endpoint_name: str | None) -> dict[str, Any] | None:
        """
        Get a specific DDM endpoint.

        This method returns the properties of a specific DDM endpoint.

        Args:
            endpoint_name (str | None): The name of the DDM endpoint. None, which is what SiteSpec.ddm_input
                and ddm_output hold for a scope with no default endpoint, is not found like any unknown name.
        Returns:
            dict or None: A dictionary containing the properties of the DDM endpoint, or None if not found.
        """
        if endpoint_name in self.all:
            return self.all[endpoint_name]
        return None

    def getLocalEndPoints(self) -> list[str]:
        """
        This method returns a sorted list of local DDM endpoints.

        Returns:
            list: A sorted list of local DDM endpoints.
        """
        sorted_endpoints = sorted(self.local)
        return sorted_endpoints

    def getDefaultWrite(self) -> str | None:
        """
        This method returns the default write DDM endpoint.

        Returns:
            str or None: The default write DDM endpoint, or None if not set.
        """
        return self.default_write

    def getDefaultRead(self) -> str | None:
        """
        This method returns the default read DDM endpoint.

        Returns:
            str or None: The default write DDM endpoint, or None if not set.
        """
        return self.default_read

    def getTapeEndPoints(self) -> tuple[str, ...]:
        """
        This method returns a tuple of tape DDM endpoints.

        Returns:
            tuple: A tuple of tape DDM endpoints.
        """
        return tuple(self.tape)

    def isAssociated(self, endpoint_name: str) -> bool:
        """
        This method checks if a given endpoint name is associated with any DDM endpoint.

        Args:
            endpoint_name (str): The name of the DDM endpoint.

        Returns:
            bool: True if the endpoint is associated, False otherwise.
        """
        return endpoint_name in self.all

    def getAssociatedEndpoint(self, patt: str, mode: str = "output") -> dict[str, Any] | None:
        """
        This method returns the DDM endpoint associated with a given pattern and of the lowest order.

        Args:
            patt (str): The pattern to match.
            mode (str): The mode, either "input" or "output". Default is "output".
        Returns:
            dict or None: A dictionary containing the properties of the associated DDM endpoint, or None if not found.
        """
        patt = patt.split("/")[-1]
        if patt in self.all:
            return self.all[patt]

        endpoint = None
        order = 10**6  # Like infinite
        for tmp_ddm_endpoint_name in self.all:
            tmp_ddm_endpoint_dict = self.all[tmp_ddm_endpoint_name]
            # get the order of the current loop endpoint
            if mode == "input":
                tmp_order = tmp_ddm_endpoint_dict["order_read"]
            elif mode == "output":
                tmp_order = tmp_ddm_endpoint_dict["order_write"]
            # we already have a closer endpoint, so skip the looping one
            if tmp_order > order:
                continue

            # check name
            if re.search(patt, tmp_ddm_endpoint_name) is not None:
                endpoint = self.all[tmp_ddm_endpoint_name]
                order = tmp_order

            # check type
            pattern_without_vo = re.sub("ATLAS", "", patt)
            if self.all[tmp_ddm_endpoint_name]["type"] == pattern_without_vo:
                endpoint = self.all[tmp_ddm_endpoint_name]
                order = tmp_order

        return endpoint

    def getTokenMap(self, mode: str) -> dict[str, str]:
        """
        This method returns a mapping between space tokens and endpoint names based on the mode.

        Args:
            mode (str): The mode, either "input" or "output".
        Returns:
            dict: A dictionary mapping tokens to endpoint names.
        """
        ret_map = {}
        orders: dict[str, Any] = {}
        for tmp_ddm_endpoint_name in self.all:
            tmp_ddm_endpoint_dict = self.all[tmp_ddm_endpoint_name]
            token = tmp_ddm_endpoint_dict["ddm_spacetoken_name"]

            # get the order
            if mode == "input":
                order = tmp_ddm_endpoint_dict["order_read"]
            elif mode == "output":
                order = tmp_ddm_endpoint_dict["order_write"]

            # map already contains this token
            if token in ret_map and orders[token] < order:
                continue

            # add
            ret_map[token] = tmp_ddm_endpoint_name
            orders[token] = order

        return ret_map
