from pandaserver.config import panda_config
from pandaserver.srvcore.CoreUtils import CacheDict

if panda_config.token_authType is None:
    pass
elif panda_config.token_authType == "scitokens":
    import scitokens
else:
    from pandaserver.srvcore.oidc_utils import TokenDecoder, UserInfoCache

    token_decoder = TokenDecoder()
    userinfo_cache = UserInfoCache(panda_config.userinfo_cache_dir)

import datetime
import re
import traceback
from collections.abc import Mapping
from typing import Any

import jwt

cache_dict = CacheDict()


def make_dn_from_claims(claims: Mapping[str, Any]) -> str:
    """
    Make the DN standing for a user from the name and preferred_username claims, the same way for
    an ID token, a SciToken and a userinfo response, so that a user gets one DN whichever was used

    :param claims: claims that include name

    :return: DN such as "Firstname Lastname/CN=nickname:username"
    """
    dn = " ".join([t[:1].upper() + t[1:].lower() for t in str(claims["name"]).split()])
    if "preferred_username" in claims:
        dn += f"/CN=nickname:{claims['preferred_username']}"
    return dn


def needs_userinfo(token: Mapping[str, Any]) -> bool:
    """
    Check if the user of a decoded OIDC token is to be got from the userinfo endpoint. That is an
    access token on behalf of a user that carries no name. An ID token has name, the endpoint
    answers only a token with the openid scope, and a client_credentials token has no user behind
    it. The last is told by sub being the client itself, which holds for INDIGO IAM but not for
    every IdP, e.g. Keycloak gives the UUID of a service account

    :param token: claims of a decoded OIDC token

    :return: True if the userinfo endpoint is to be asked
    """
    if "name" in token:
        return False
    scope = token.get("scope")
    if not isinstance(scope, str) or "openid" not in scope.split():
        return False
    return token.get("sub") != token.get("extracted_client_id")


def make_working_group_fqans(vo: str, groups: Any) -> list[str]:
    """
    Make the FQANs of the production roles of working groups from the groups claim of a token, in
    the form x509 proxies give them, so that they are read the same way. E.g. the group
    /atlas/phys-hdbs/production makes /atlas/phys-hdbs/Role=production. The production role of the
    VO itself, /atlas/production, is given only by the role the request asks for, and usatlas is
    left out since its production role is taken as that of the VO

    :param vo: VO of the token
    :param groups: the groups claim, a list of group names with or without the leading slash

    :return: FQANs of the production roles of working groups, in the order of the groups claim
    """
    fqans: list[str] = []
    if not isinstance(groups, list):
        return fqans
    pattern = re.compile(rf"^/?{re.escape(vo)}/([^/]+)/production$")
    for group in groups:
        match = pattern.search(str(group))
        if match is None or match.group(1) == "usatlas":
            continue
        fqan = f"/{vo}/{match.group(1)}/Role=production"
        if fqan not in fqans:
            fqans.append(fqan)
    return fqans


def resolve_userinfo(serialized_token: str, token: Mapping[str, Any], tmp_log: Any) -> dict[str, Any]:
    """
    Get the userinfo of the user of an access token, from the cache while it is fresh, otherwise
    from the IdP and caching it

    :param serialized_token: serialized access token
    :param token: claims of the access token, decoded and verified
    :param tmp_log: logger

    :return: userinfo, which includes name
    :raises UserInfoError: when the IdP does not give a usable userinfo
    """
    issuer = str(token["iss"])
    sub = str(token["sub"])
    max_age = datetime.timedelta(hours=panda_config.userinfo_refresh_interval)
    userinfo = userinfo_cache.get(issuer, sub, max_age, tmp_log)
    if userinfo is not None:
        tmp_log.debug(f"userinfo from cache for iss={issuer} sub={sub}")
        return userinfo
    userinfo = token_decoder.get_userinfo(serialized_token, token["extracted_client_id"], panda_config.auth_config, sub, tmp_log, panda_config.userinfo_timeout)
    tmp_log.debug(f"userinfo from IdP for iss={issuer} sub={sub}")
    userinfo_cache.put(issuer, sub, userinfo, tmp_log)
    return userinfo


# decode token
def decode_token(serialized_token: str, env: dict[str, Any], tmp_log: Any) -> dict[str, Any]:
    authenticated = False
    message_str = None
    # False for a decision made on a transient failure, which is not to be reused
    cacheable = True
    # every entry becomes an environment variable for the subprocess, so the values are
    # strings even where the name they came from could have been None
    subprocess_env: dict[str, str] = {}
    # either an OIDC claim map or a scitokens SciToken, depending on which decoder the
    # configuration selected at import time
    token: Any
    # claims about the user of an access token without name, from the userinfo endpoint
    userinfo: dict[str, Any] | None = None
    # FQANs of the production roles of working groups in the groups claim
    working_group_fqans: list[str] = []
    try:
        vo = None
        role = None
        if panda_config.token_authType == "oidc":
            if "HTTP_ORIGIN" in env:
                # two formats, vo:role and vo.role
                vo = env["HTTP_ORIGIN"]
                # only vo.role for auth filename which is a key of auth_vo_dict
            else:
                vo = None
            if vo is None:
                # every check below keys auth_vo_dict or auth_policies by the VO, so there
                # is nothing to authenticate against without one. Said here rather than
                # reaching the caller as an AttributeError from the first use of it.
                raise ValueError("no HTTP_ORIGIN to identify the VO")
            # only vo.role for auth filename which is a key of auth_vo_dict
            vo_role = vo.replace(":", ".")
            token = token_decoder.deserialize_token(
                serialized_token, panda_config.auth_config, vo, tmp_log, panda_config.legacy_token_issuers, default_audience=panda_config.token_audience
            )
            # extract role
            if "vo" in token:
                vo_raw = token["vo"]  # Original input value of vo
                tmp_log.debug(f"Raw VO from token: {vo_raw}")

                if vo_raw.startswith("vo."):
                    # Handle vo names starting with "vo."
                    if ":" in vo_raw:
                        vo, role = vo_raw.split(":", 1)  # Split by ':' into vo and role
                    else:
                        vo, role = vo_raw, None  # No role present
                else:
                    # Handle cases without "vo." prefix
                    if ":" in vo_raw:
                        vo, role = vo_raw.split(":", 1)
                    elif "." in vo_raw:
                        parts = vo_raw.rsplit(".", 1)  # Split only on the last '.'
                        vo, role = parts[0], parts[1]
                    else:
                        vo, role = vo_raw, None  # Single part, no role

            tmp_log.debug(f"Parsed VO: {vo}, role: {role}")

            # check vo
            if vo not in panda_config.auth_policies:
                tmp_log.error(f"VO '{vo}' not found in auth_policies: {list(panda_config.auth_policies.keys())}")
                message_str = f"Unknown vo : {vo}"
            else:
                # groups claim name based on JWT profile
                groups_claim_name = "groups"
                if vo_role in panda_config.auth_vo_dict:
                    jwt_profile = panda_config.auth_vo_dict[vo_role].get("jwt_profile")
                    if jwt_profile == "wlcg":
                        groups_claim_name = "wlcg.groups"
                # robot
                if vo_role in panda_config.auth_vo_dict and "robot_ids" in panda_config.auth_vo_dict[vo_role]:
                    robot_ids = panda_config.auth_vo_dict[vo_role].get("robot_ids")
                    if isinstance(robot_ids, str):
                        robot_ids = robot_ids.split(",")
                    if not robot_ids:
                        robot_ids = []
                    robot_ids = [i for i in robot_ids if i]
                    client_id = token.get("extracted_client_id")
                    if client_id in robot_ids:
                        if groups_claim_name not in token:
                            if role:
                                token[groups_claim_name] = [f"{vo}/{role}"]
                            else:
                                token[groups_claim_name] = [f"{vo}"]
                        if "name" not in token:
                            token["name"] = f"robot {role}"
                # auto role assignment
                if not role:
                    # find a suitable role for the user based on the groups claim
                    for role_candidate in panda_config.auth_vo_dict[vo_role].get("auto_roles", []):
                        if f"{vo}/{role_candidate}" in token[groups_claim_name] or f"/{vo}/{role_candidate}" in token[groups_claim_name]:
                            role = role_candidate
                            tmp_log.debug(f"Auto-assigned role:{role}")
                            break
                # check role
                if role:
                    if f"{vo}/{role}" not in token[groups_claim_name] and f"/{vo}/{role}" not in token[groups_claim_name]:
                        message_str = f"Not a member of the {vo}/{role} group"
                    else:
                        subprocess_env["PANDA_OIDC_VO"] = vo
                        subprocess_env["PANDA_OIDC_GROUP"] = role
                        subprocess_env["PANDA_OIDC_ROLE"] = role
                        authenticated = True
                else:
                    for member_string, member_info in panda_config.auth_policies[vo]:
                        if member_string in token[groups_claim_name] or f"/{member_string}" in token[groups_claim_name]:
                            subprocess_env["PANDA_OIDC_VO"] = vo
                            subprocess_env["PANDA_OIDC_GROUP"] = member_info["group"]
                            subprocess_env["PANDA_OIDC_ROLE"] = member_info["role"]
                            authenticated = True
                            break
                    if not authenticated:
                        message_str = f"Not a member of the {vo} group"
                if authenticated:
                    working_group_fqans = make_working_group_fqans(vo, token.get(groups_claim_name))
            # the user of an access token without name. Groups and roles above stay those of the
            # token. Not needed when the DN comes from x509
            if authenticated and "SSL_CLIENT_S_DN" not in env and needs_userinfo(token):
                try:
                    userinfo = resolve_userinfo(serialized_token, token, tmp_log)
                except Exception as e:
                    # refused rather than taking sub as the DN, which would make a user named by the UUID
                    authenticated = False
                    cacheable = False
                    message_str = (
                        f"failed to get userinfo: {str(e)} : client_id={token.get('extracted_client_id')} iss={token.get('iss')} sub={token.get('sub')}"
                    )
        else:
            token = scitokens.SciToken.deserialize(serialized_token, audience=panda_config.token_audience)

        # check issuer
        if "iss" not in token:
            message_str = "Issuer is undefined in the token"
        else:
            if panda_config.token_authType == "scitokens":
                items = token.claims()
            else:
                items = token.items()
            for c, v in items:
                subprocess_env[f"PANDA_OIDC_CLAIM_{str(c)}"] = str(v)
            # use sub and scope as DN and FQAN
            if "SSL_CLIENT_S_DN" not in env:
                if "name" in token:
                    subprocess_env["SSL_CLIENT_S_DN"] = make_dn_from_claims(token)
                elif userinfo is not None:
                    subprocess_env["SSL_CLIENT_S_DN"] = make_dn_from_claims(userinfo)
                else:
                    subprocess_env["SSL_CLIENT_S_DN"] = str(token["sub"])
                i = 0
                for scope in token.get("scope", "").split():
                    if scope.startswith("role:"):
                        subprocess_env[f"GRST_CRED_AUTH_TOKEN_{i}"] = "VOMS " + str(scope.split(":")[-1])
                        i += 1
                if role:
                    subprocess_env[f"GRST_CRED_AUTH_TOKEN_{i}"] = f"VOMS /{vo}/Role={role}"
                    i += 1
                for fqan in working_group_fqans:
                    subprocess_env[f"GRST_CRED_AUTH_TOKEN_{i}"] = f"VOMS {fqan}"
                    i += 1
            else:
                # protection against cached decisions that miss x509-related variables due to token+x509 access
                subprocess_env["SSL_CLIENT_S_DN"] = env["SSL_CLIENT_S_DN"]
                for key in env:
                    if key.startswith("GRST_CRED_") or key.startswith("GRST_CONN_"):
                        subprocess_env[key] = env[key]

    except jwt.exceptions.InvalidTokenError as e:
        message_str = f"Invalid token. {str(e)}"
    except Exception as e:
        message_str = f"Token decode failure. {str(e)} {traceback.format_exc()}"
    return {"authenticated": authenticated, "message": message_str, "subprocess_env": subprocess_env, "cacheable": cacheable}


# PanDA request object
class PandaRequest:
    def __init__(self, env: dict[str, Any], tmp_log: Any) -> None:
        # environment
        self.subprocess_env = env
        # header
        self.headers_in: dict[str, Any] = {}
        # authentication
        self.authenticated = True
        # message
        self.message: str | None = None

        # content-length
        if "CONTENT_LENGTH" in self.subprocess_env:
            self.headers_in["content-length"] = self.subprocess_env["CONTENT_LENGTH"]

        # tokens
        try:
            if panda_config.token_authType in ["scitokens", "oidc"] and "HTTP_AUTHORIZATION" in env:
                serialized_token = env["HTTP_AUTHORIZATION"].split()[1]
                decision_key = f"""{serialized_token} : {env.get("HTTP_ORIGIN", None)} : {env.get("SSL_CLIENT_S_DN", None)}"""
                cached_decision = cache_dict.get(decision_key, tmp_log, decode_token, serialized_token, env, tmp_log)
                if not cached_decision["cacheable"]:
                    # so that the next request with the token is decided again
                    cache_dict.delete(decision_key)
                self.authenticated = cached_decision["authenticated"]
                self.message = cached_decision["message"]
                if self.message:
                    tmp_log.error(f"""{self.message} - Origin: {env.get("HTTP_ORIGIN", None)}, Token: {env["HTTP_AUTHORIZATION"]}""")
                self.subprocess_env.update(cached_decision["subprocess_env"])
        except Exception as e:
            self.message = f"Failed to instantiate request object. {str(e)}"
            tmp_log.error(
                f"""{self.message} - Origin: {env.get("HTTP_ORIGIN", None)}, Token: {env.get("HTTP_AUTHORIZATION", None)}\n{traceback.format_exc()}"""
            )

    # get remote host
    def get_remote_host(self) -> str:
        if "REMOTE_HOST" in self.subprocess_env:
            remote_host: str = self.subprocess_env["REMOTE_HOST"]
            return remote_host
        return ""

    # accept json
    def acceptJson(self) -> bool:
        try:
            if "HTTP_ACCEPT" in self.subprocess_env:
                return "application/json" in self.subprocess_env["HTTP_ACCEPT"]
        except Exception:
            pass
        return False
