import base64
import contextlib
import datetime
import hashlib
import json
import os
import tempfile
import time
from threading import Lock
from typing import Any

import jwt
import requests
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicNumbers
from jwt.exceptions import InvalidTokenError
from pandacommon.pandautils.PandaUtils import naive_utcnow

from pandaserver.srvcore.exceptions import UserInfoError


def decode_value(val: str | bytes) -> int:
    if isinstance(val, str):
        val = val.encode()
    decoded = base64.urlsafe_b64decode(val + b"==")
    return int.from_bytes(decoded, "big")


def rsa_pem_from_jwk(jwk: dict[str, Any]) -> bytes:
    public_num = RSAPublicNumbers(n=decode_value(jwk["n"]), e=decode_value(jwk["e"]))
    public_key = public_num.public_key(default_backend())
    pem: bytes = public_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return pem


def get_jwk(kid: str, jwks: dict[str, Any]) -> dict[str, Any]:
    keys: list[dict[str, Any]] = jwks.get("keys", [])
    for jwk in keys:
        if jwk.get("kid") == kid:
            return jwk
    raise InvalidTokenError(f"JWK not found for kid={kid}")


def get_expected_audiences(client_config: dict[str, Any], default_audience: str | None) -> list[str]:
    """
    Get the audiences an access token for a client is expected to carry

    :param client_config: auth config of the client
    :param default_audience: audience used when the client config has none

    :return: list of audiences, empty when nothing is configured
    """
    value = client_config.get("audience") or default_audience
    if isinstance(value, str):
        # space separated string of audiences, as clients send it in token requests
        return value.split()
    if isinstance(value, list):
        return [v for v in value if isinstance(v, str)]
    return []


def normalize_issuer(issuer: str) -> str:
    """
    Normalize an issuer, since access tokens and ID tokens of one IdP may differ in the trailing '/'

    :param issuer: issuer as the token carries it

    :return: issuer without the trailing '/'
    """
    return issuer.rstrip("/")


# token decoder
class TokenDecoder:
    # constructor
    def __init__(self, refresh_interval: int = 10, timeout: int = 30) -> None:
        self.lock = Lock()
        self.data: dict[str, dict[str, Any]] = {}
        self.refresh_interval = refresh_interval
        self.timeout = timeout

    # get cached data
    def get_data(self, url: str, log_stream: Any) -> Any:
        with self.lock:
            entry = self.data.get(url)
            if entry is not None and naive_utcnow() - entry["last_update"] <= datetime.timedelta(minutes=self.refresh_interval):
                return entry["data"]
        # fetched outside the lock, so that a slow IdP does not hold up the other threads of the
        # process. Threads refreshing the same URL at once each fetch it, and the last one is kept
        try:
            log_stream.debug(f"to refresh {url}")
            tmp_data = requests.get(url, timeout=self.timeout).json()
            log_stream.debug("refreshed")
        except Exception as e:
            log_stream.error(f"failed to refresh with {str(e)}")
            raise
        with self.lock:
            self.data[url] = {
                "data": tmp_data,
                "last_update": naive_utcnow(),
            }
        return tmp_data

    # decode and verify JWT token
    def deserialize_token(
        self,
        token: str,
        auth_config: dict[str, Any],
        vo: str | None,
        log_stream: Any,
        legacy_token_issuers: list[str] | None,
        default_audience: str | None = None,
    ) -> dict[str, Any]:
        try:
            # check audience
            unverified = jwt.decode(token, verify=False, options={"verify_signature": False})
            client_id = None
            client_id_from_aud = False
            audience = None
            aud_candidates: list[str] = []
            if "aud" in unverified:
                audience = unverified["aud"]
                # client ID from aud of ID token. aud is a string, or a list of strings when the
                # token has several audiences (RFC 7519 4.1.3)
                if isinstance(audience, str):
                    aud_candidates = [audience]
                elif isinstance(audience, list):
                    aud_candidates = [a for a in audience if isinstance(a, str)]
                for aud_candidate in aud_candidates:
                    if aud_candidate in auth_config:
                        client_id = aud_candidate
                        client_id_from_aud = True
                        break
            if not client_id:
                # client ID from access token including ID info with device code flow
                client_id = unverified.get("client_id")
                if client_id and client_id not in auth_config:
                    client_id = None
            if not client_id:
                # client ID from sub of access token with client_credentials flow
                client_id = unverified["sub"]
                if client_id and client_id not in auth_config:
                    client_id = None
            if not client_id:
                raise jwt.exceptions.InvalidTokenError("cannot extract client_id from token")
            discovery_endpoint = auth_config[client_id]["oidc_config_url"]
            # decode headers
            headers = jwt.get_unverified_header(token)
            # get key id
            if headers is None or "kid" not in headers:
                raise jwt.exceptions.InvalidTokenError("cannot extract kid from headers")
            kid = headers["kid"]
            # retrieve OIDC configuration and JWK set
            oidc_config = self.get_data(discovery_endpoint, log_stream)
            jwks = self.get_data(oidc_config["jwks_uri"], log_stream)
            # get JWK and public key
            jwk = get_jwk(kid, jwks)
            public_key = rsa_pem_from_jwk(jwk)
            # decode token only with RS256
            if unverified["iss"] and unverified["iss"] != oidc_config["issuer"] and oidc_config["issuer"].startswith(unverified["iss"]):
                # iss is missing the last '/' in access tokens
                issuer = unverified["iss"]
            else:
                issuer = oidc_config["issuer"]
            if legacy_token_issuers:
                issuers = list(dict.fromkeys([issuer] + legacy_token_issuers))
            else:
                issuers = [issuer]
            decoded: dict[str, Any] | None = None
            err_msg = None
            for tmp_issuer in issuers:
                try:
                    decoded = jwt.decode(
                        token,
                        public_key,
                        verify=True,
                        algorithms="RS256",
                        audience=audience,
                        issuer=tmp_issuer,
                    )
                    break
                except jwt.exceptions.InvalidIssuerError as e:
                    err_msg = str(e)
            if not decoded:
                raise jwt.exceptions.InvalidTokenError(f"failed to decode: {err_msg}")
            # warn, without refusing the token, when an access token lacks the audience PanDA
            # expects. An ID token is skipped since its aud carries the client ID itself
            if not client_id_from_aud:
                expected_audiences = get_expected_audiences(auth_config[client_id], default_audience)
                if expected_audiences:
                    # a client_credentials token has the client itself as sub, while a token on
                    # behalf of a user has the user. This holds for INDIGO IAM but not for every
                    # IdP, e.g. Keycloak gives the UUID of a service account
                    token_kind = "client_credentials" if decoded.get("sub") == client_id else "user"
                    token_owner = f"client_id={client_id} token={token_kind} iss={decoded.get('iss')} sub={decoded.get('sub')}"
                    if audience is None:
                        log_stream.warning(f"aud missing: expected one of {expected_audiences} : {token_owner}")
                    elif not set(aud_candidates) & set(expected_audiences):
                        log_stream.warning(f"aud mismatch: {audience} has none of {expected_audiences} : {token_owner}")
            if vo is not None:
                decoded["vo"] = vo
            else:
                decoded["vo"] = auth_config[client_id]["vo"]
            # client ID
            decoded["extracted_client_id"] = client_id
            return decoded
        except Exception:
            raise

    def get_userinfo(
        self,
        access_token: str,
        client_id: str,
        auth_config: dict[str, Any],
        expected_sub: str,
        log_stream: Any,
        timeout: int,
    ) -> dict[str, Any]:
        """
        Get the claims about the user of an access token from the userinfo endpoint of the IdP

        :param access_token: serialized access token, already verified by deserialize_token
        :param client_id: client ID that deserialize_token extracted from the token
        :param auth_config: auth config of all clients
        :param expected_sub: sub of the access token, which the response must carry
        :param log_stream: logger
        :param timeout: timeout in seconds for the request

        :return: claims of the userinfo response, which include name
        :raises UserInfoError: when the endpoint is unknown, the request fails, or the response cannot be used
        """
        try:
            oidc_config = self.get_data(auth_config[client_id]["oidc_config_url"], log_stream)
        except Exception as e:
            raise UserInfoError(f"failed to get the OIDC configuration: {e}") from e
        endpoint = oidc_config.get("userinfo_endpoint")
        if not endpoint:
            raise UserInfoError("no userinfo_endpoint in the OIDC configuration")
        # not under self.lock, so that a slow IdP does not hold up the other requests of the process
        try:
            response = requests.get(endpoint, headers={"Authorization": f"Bearer {access_token}"}, timeout=timeout)
            response.raise_for_status()
            userinfo = response.json()
        except Exception as e:
            raise UserInfoError(f"failed to get userinfo from {endpoint}: {e}") from e
        if not isinstance(userinfo, dict):
            raise UserInfoError(f"userinfo from {endpoint} is not a JSON object")
        # the response may be used only when it is about the subject of the token (OIDC Core 5.3.2)
        if userinfo.get("sub") != expected_sub:
            raise UserInfoError(f"sub={userinfo.get('sub')} in userinfo differs from the token")
        if not userinfo.get("name"):
            raise UserInfoError("no name in userinfo, the token may lack the profile scope")
        return userinfo


class UserInfoCache:
    """
    Cache of userinfo responses in a local directory, shared by the processes of a host and kept
    across their restarts. One file holds the response for one pair of issuer and subject. A file
    that cannot be read, or written, is logged and taken as a miss, so the cache never refuses a
    request by itself.
    """

    def __init__(self, directory: str) -> None:
        """
        :param directory: directory of the cache files, made with mode 0700 when it is missing
        """
        self.directory = directory

    def _path(self, issuer: str, sub: str) -> str:
        # a hash rather than sub itself, which is not meant to be a file name
        key = f"{normalize_issuer(issuer)}\n{sub}"
        return os.path.join(self.directory, hashlib.sha256(key.encode()).hexdigest() + ".json")

    def _read(self, path: str, issuer: str, sub: str, log_stream: Any) -> dict[str, Any] | None:
        try:
            with open(path) as f:
                entry = json.load(f)
        except FileNotFoundError:
            return None
        except Exception as e:
            log_stream.warning(f"ignored unreadable userinfo cache {path}: {e}")
            return None
        if (
            not isinstance(entry, dict)
            or entry.get("iss") != normalize_issuer(issuer)
            or entry.get("sub") != sub
            or not isinstance(entry.get("userinfo"), dict)
            or not isinstance(entry.get("fetched_at"), (int, float))
        ):
            log_stream.warning(f"ignored userinfo cache {path} that is not for iss={issuer} sub={sub}")
            return None
        return entry

    def get(self, issuer: str, sub: str, max_age: datetime.timedelta, log_stream: Any) -> dict[str, Any] | None:
        """
        Get the cached userinfo of a user

        :param issuer: issuer of the token
        :param sub: subject of the token
        :param max_age: age beyond which the cached userinfo is not used
        :param log_stream: logger

        :return: userinfo, or None when it is not cached or is older than max_age
        """
        entry = self._read(self._path(issuer, sub), issuer, sub, log_stream)
        if entry is None or time.time() - entry["fetched_at"] > max_age.total_seconds():
            return None
        userinfo: dict[str, Any] = entry["userinfo"]
        return userinfo

    def put(self, issuer: str, sub: str, userinfo: dict[str, Any], log_stream: Any) -> None:
        """
        Cache the userinfo of a user. The file is replaced atomically, so a reader sees either the
        old or the new one

        :param issuer: issuer of the token
        :param sub: subject of the token
        :param userinfo: userinfo response
        :param log_stream: logger
        """
        path = self._path(issuer, sub)
        try:
            os.makedirs(self.directory, mode=0o700, exist_ok=True)
            old_entry = self._read(path, issuer, sub, log_stream)
            if old_entry is not None and old_entry["userinfo"].get("name") != userinfo.get("name"):
                log_stream.warning(f"name changed from {old_entry['userinfo'].get('name')} to {userinfo.get('name')} for iss={issuer} sub={sub}")
            entry = {"iss": normalize_issuer(issuer), "sub": sub, "userinfo": userinfo, "fetched_at": time.time()}
            # mkstemp makes the file with mode 0600
            fd, tmp_path = tempfile.mkstemp(dir=self.directory, prefix=".", suffix=".tmp")
            try:
                with os.fdopen(fd, "w") as f:
                    json.dump(entry, f)
                os.replace(tmp_path, path)
            except Exception:
                with contextlib.suppress(OSError):
                    os.unlink(tmp_path)
                raise
        except Exception as e:
            log_stream.warning(f"failed to write userinfo cache {path}: {e}")


# get an access token with client_credentials flow
def get_access_token(
    token_endpoint: str, client_id: str, client_secret: str, scope: str | None = None, audience: str | None = None, timeout: int = 180
) -> tuple[bool, str]:
    """
    Get an access token with client_credentials flow

    :param token_endpoint: URL for token request
    :param client_id: client ID
    :param client_secret: client secret
    :param scope: space separated string of scopes
    :param audience: space separated string of audiences
    :param timeout: timeout in seconds

    :return: (True, access_token) or (False, error_str)
    """
    try:
        token_request = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
        if scope:
            token_request["scope"] = scope
        if audience:
            token_request["audience"] = audience
        token_response = requests.post(token_endpoint, data=token_request, timeout=timeout)
        token_response.raise_for_status()
        return True, token_response.json()["access_token"]
    except Exception as e:
        error_str = f"failed to get access token with {str(e)}"
        return False, error_str
