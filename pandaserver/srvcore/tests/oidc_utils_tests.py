# Description: Unit tests for how TokenDecoder.deserialize_token finds the client ID and checks aud,
# for TokenDecoder.get_userinfo and for UserInfoCache
import base64
import datetime
import json
import os
import stat
import tempfile
import time
import unittest
from typing import Any
from unittest import mock

import jwt
import requests
from cryptography.hazmat.primitives.asymmetric import rsa

from pandaserver.srvcore.exceptions import UserInfoError
from pandaserver.srvcore.oidc_utils import (
    TokenDecoder,
    UserInfoCache,
    get_expected_audiences,
)

CLIENT_ID = "panda-client"
# a client whose auth config has no audience
BARE_CLIENT_ID = "bare-client"
ISSUER = "https://idp.example.org/"
DISCOVERY_URL = "https://idp.example.org/.well-known/openid-configuration"
JWKS_URL = "https://idp.example.org/jwks"
USERINFO_URL = "https://idp.example.org/userinfo"
KID = "test-key"
SERVER_AUDIENCE = "https://pandaserver.cern.ch"
OTHER_AUDIENCE = "https://other-service.example.org"
DEFAULT_AUDIENCE = "https://default.example.org"

AUTH_CONFIG = {
    CLIENT_ID: {"oidc_config_url": DISCOVERY_URL, "vo": "atlas", "audience": SERVER_AUDIENCE},
    BARE_CLIENT_ID: {"oidc_config_url": DISCOVERY_URL, "vo": "atlas"},
}

PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _b64_int(value: int) -> str:
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


_PUBLIC_NUMBERS = PRIVATE_KEY.public_key().public_numbers()
JWKS = {"keys": [{"kty": "RSA", "kid": KID, "n": _b64_int(_PUBLIC_NUMBERS.n), "e": _b64_int(_PUBLIC_NUMBERS.e)}]}


def _fake_get_data(self: TokenDecoder, url: str, log_stream: Any) -> Any:
    if url == DISCOVERY_URL:
        return {"issuer": ISSUER, "jwks_uri": JWKS_URL, "userinfo_endpoint": USERINFO_URL}
    if url == JWKS_URL:
        return JWKS
    raise AssertionError(f"unexpected URL {url}")


def _make_token(**claims: Any) -> str:
    payload = {"iss": ISSUER, "sub": "some-user"}
    payload.update(claims)
    token: str = jwt.encode(payload, PRIVATE_KEY, algorithm="RS256", headers={"kid": KID})
    return token


class _DecoderTestCase(unittest.TestCase):
    def setUp(self) -> None:
        patcher = mock.patch.object(TokenDecoder, "get_data", _fake_get_data)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.decoder = TokenDecoder()
        self.log = mock.Mock()

    def _decode(self, token: str, default_audience: str | None = None) -> dict[str, Any]:
        return self.decoder.deserialize_token(token, AUTH_CONFIG, "atlas", self.log, None, default_audience=default_audience)

    def _warnings(self) -> list[str]:
        return [str(c.args[0]) for c in self.log.warning.call_args_list]


class TestDeserializeTokenClientId(_DecoderTestCase):
    def test_aud_string(self) -> None:
        decoded = self._decode(_make_token(aud=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)

    def test_aud_list_containing_client_id(self) -> None:
        decoded = self._decode(_make_token(aud=[SERVER_AUDIENCE, CLIENT_ID]))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)

    def test_aud_list_falls_back_to_client_id_claim(self) -> None:
        decoded = self._decode(_make_token(aud=[SERVER_AUDIENCE], client_id=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)

    def test_aud_list_falls_back_to_sub(self) -> None:
        decoded = self._decode(_make_token(aud=[SERVER_AUDIENCE], sub=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)

    def test_aud_list_with_non_string_element_is_invalid_token(self) -> None:
        with self.assertRaises(jwt.exceptions.InvalidTokenError):
            self._decode(_make_token(aud=[{"x": 1}, CLIENT_ID]))

    def test_no_aud_uses_client_id_claim(self) -> None:
        decoded = self._decode(_make_token(client_id=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)


class TestDeserializeTokenAudienceWarning(_DecoderTestCase):
    def test_id_token_is_not_checked(self) -> None:
        self._decode(_make_token(aud=CLIENT_ID), default_audience=DEFAULT_AUDIENCE)
        self.assertEqual(self._warnings(), [])

    def test_expected_aud_does_not_warn(self) -> None:
        self._decode(_make_token(aud=[OTHER_AUDIENCE, SERVER_AUDIENCE], client_id=CLIENT_ID))
        self.assertEqual(self._warnings(), [])

    def test_other_aud_warns_but_is_accepted(self) -> None:
        decoded = self._decode(_make_token(aud=OTHER_AUDIENCE, client_id=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)
        warnings = self._warnings()
        self.assertEqual(len(warnings), 1)
        self.assertTrue(warnings[0].startswith("aud mismatch:"), warnings[0])
        self.assertIn(f"client_id={CLIENT_ID} token=user", warnings[0])

    def test_missing_aud_warns_but_is_accepted(self) -> None:
        decoded = self._decode(_make_token(sub=CLIENT_ID))
        self.assertEqual(decoded["extracted_client_id"], CLIENT_ID)
        warnings = self._warnings()
        self.assertEqual(len(warnings), 1)
        self.assertTrue(warnings[0].startswith("aud missing:"), warnings[0])
        self.assertIn(f"client_id={CLIENT_ID} token=client_credentials", warnings[0])

    def test_iam_client_credentials_token(self) -> None:
        # as INDIGO IAM issues it: client_id claim, sub is the client, aud defaults to the WLCG "any" value
        self._decode(_make_token(aud="https://wlcg.cern.ch/jwt/v1/any", client_id=CLIENT_ID, sub=CLIENT_ID))
        warnings = self._warnings()
        self.assertEqual(len(warnings), 1)
        self.assertTrue(warnings[0].startswith("aud mismatch:"), warnings[0])
        self.assertIn(f"client_id={CLIENT_ID} token=client_credentials", warnings[0])

    def test_default_audience_when_config_has_none(self) -> None:
        self._decode(_make_token(aud=DEFAULT_AUDIENCE, client_id=BARE_CLIENT_ID), default_audience=DEFAULT_AUDIENCE)
        self.assertEqual(self._warnings(), [])
        self._decode(_make_token(aud=SERVER_AUDIENCE, client_id=BARE_CLIENT_ID), default_audience=DEFAULT_AUDIENCE)
        self.assertEqual(len(self._warnings()), 1)

    def test_nothing_expected_does_not_warn(self) -> None:
        self._decode(_make_token(aud=OTHER_AUDIENCE, client_id=BARE_CLIENT_ID))
        self.assertEqual(self._warnings(), [])


class TestGetExpectedAudiences(unittest.TestCase):
    def test_config_audience_wins(self) -> None:
        self.assertEqual(get_expected_audiences({"audience": SERVER_AUDIENCE}, DEFAULT_AUDIENCE), [SERVER_AUDIENCE])

    def test_space_separated(self) -> None:
        self.assertEqual(get_expected_audiences({"audience": f"{SERVER_AUDIENCE} {OTHER_AUDIENCE}"}, None), [SERVER_AUDIENCE, OTHER_AUDIENCE])

    def test_list(self) -> None:
        self.assertEqual(get_expected_audiences({"audience": [SERVER_AUDIENCE, 1]}, None), [SERVER_AUDIENCE])

    def test_default(self) -> None:
        self.assertEqual(get_expected_audiences({}, DEFAULT_AUDIENCE), [DEFAULT_AUDIENCE])
        self.assertEqual(get_expected_audiences({"audience": ""}, DEFAULT_AUDIENCE), [DEFAULT_AUDIENCE])

    def test_nothing(self) -> None:
        self.assertEqual(get_expected_audiences({}, None), [])


class TestGetData(unittest.TestCase):
    def setUp(self) -> None:
        self.decoder = TokenDecoder()
        self.log = mock.Mock()

    def _get(self, **kwargs: Any) -> tuple[Any, mock.Mock]:
        with mock.patch("pandaserver.srvcore.oidc_utils.requests.get", **kwargs) as get:
            data = self.decoder.get_data(DISCOVERY_URL, self.log)
        return data, get

    def test_cached_within_refresh_interval(self) -> None:
        data, get = self._get(return_value=_response({"issuer": ISSUER}))
        self.assertEqual(data, {"issuer": ISSUER})
        get.assert_called_once_with(DISCOVERY_URL, timeout=30)
        data, get = self._get(side_effect=AssertionError("not to be fetched"))
        self.assertEqual(data, {"issuer": ISSUER})

    def test_refreshed_when_old(self) -> None:
        self._get(return_value=_response({"issuer": ISSUER}))
        self.decoder.data[DISCOVERY_URL]["last_update"] -= datetime.timedelta(minutes=11)
        data, get = self._get(return_value=_response({"issuer": "https://new.example.org/"}))
        self.assertEqual(data, {"issuer": "https://new.example.org/"})
        get.assert_called_once()

    def test_fetched_outside_the_lock(self) -> None:
        def fetch(url: str, timeout: int) -> mock.Mock:
            # the lock is free while the IdP is asked
            acquired = self.decoder.lock.acquire(blocking=False)
            if acquired:
                self.decoder.lock.release()
            return _response({"lock_free": acquired})

        data, _ = self._get(side_effect=fetch)
        self.assertEqual(data, {"lock_free": True})

    def test_failure_raises_and_is_not_cached(self) -> None:
        with self.assertRaises(requests.ConnectionError):
            self._get(side_effect=requests.ConnectionError("down"))
        self.assertTrue(str(self.log.error.call_args.args[0]).startswith("failed to refresh with down"))
        self.assertNotIn(DISCOVERY_URL, self.decoder.data)
        data, _ = self._get(return_value=_response({"issuer": ISSUER}))
        self.assertEqual(data, {"issuer": ISSUER})


USER_SUB = "user-uuid"
USERINFO = {"sub": USER_SUB, "name": "Some User", "preferred_username": "suser"}


def _response(payload: Any = None, http_error: Exception | None = None) -> mock.Mock:
    response = mock.Mock()
    response.json.return_value = payload
    if http_error is not None:
        response.raise_for_status.side_effect = http_error
    return response


class TestGetUserinfo(_DecoderTestCase):
    def _get(self, response: mock.Mock) -> tuple[dict[str, Any], mock.Mock]:
        with mock.patch("pandaserver.srvcore.oidc_utils.requests.get", return_value=response) as get:
            userinfo = self.decoder.get_userinfo("the-token", CLIENT_ID, AUTH_CONFIG, USER_SUB, self.log, 7)
        return userinfo, get

    def test_userinfo_from_discovered_endpoint(self) -> None:
        userinfo, get = self._get(_response(dict(USERINFO)))
        self.assertEqual(userinfo, USERINFO)
        get.assert_called_once_with(USERINFO_URL, headers={"Authorization": "Bearer the-token"}, timeout=7)

    def test_other_sub_is_refused(self) -> None:
        with self.assertRaisesRegex(UserInfoError, "differs from the token"):
            self._get(_response(dict(USERINFO, sub="someone-else")))

    def test_missing_sub_is_refused(self) -> None:
        with self.assertRaisesRegex(UserInfoError, "differs from the token"):
            self._get(_response({"name": "Some User"}))

    def test_missing_name_is_refused(self) -> None:
        with self.assertRaisesRegex(UserInfoError, "no name"):
            self._get(_response({"sub": USER_SUB, "preferred_username": "suser"}))

    def test_http_error(self) -> None:
        with self.assertRaisesRegex(UserInfoError, "failed to get userinfo"):
            self._get(_response(http_error=requests.HTTPError("401 Client Error")))

    def test_not_an_object(self) -> None:
        with self.assertRaisesRegex(UserInfoError, "not a JSON object"):
            self._get(_response(["x"]))

    def test_no_endpoint(self) -> None:
        with mock.patch.object(TokenDecoder, "get_data", return_value={"issuer": ISSUER}):
            with self.assertRaisesRegex(UserInfoError, "no userinfo_endpoint"):
                self._get(_response(dict(USERINFO)))


class TestUserInfoCache(unittest.TestCase):
    def setUp(self) -> None:
        tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(tmp_dir.cleanup)
        self.directory = os.path.join(tmp_dir.name, "userinfo")
        self.cache = UserInfoCache(self.directory)
        self.log = mock.Mock()
        self.day = datetime.timedelta(hours=24)

    def _files(self) -> list[str]:
        return sorted(os.listdir(self.directory))

    def _warnings(self) -> list[str]:
        return [str(c.args[0]) for c in self.log.warning.call_args_list]

    def test_round_trip(self) -> None:
        self.assertIsNone(self.cache.get(ISSUER, USER_SUB, self.day, self.log))
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.assertEqual(self.cache.get(ISSUER, USER_SUB, self.day, self.log), USERINFO)
        self.assertIsNone(self.cache.get(ISSUER, "other-sub", self.day, self.log))
        # only the entry, no temporary file left behind
        self.assertEqual(len(self._files()), 1)
        self.assertTrue(self._files()[0].endswith(".json"))
        self.assertEqual(self._warnings(), [])

    def test_issuer_trailing_slash(self) -> None:
        self.cache.put("https://idp.example.org/", USER_SUB, USERINFO, self.log)
        self.assertEqual(self.cache.get("https://idp.example.org", USER_SUB, self.day, self.log), USERINFO)

    def test_too_old(self) -> None:
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        with mock.patch("pandaserver.srvcore.oidc_utils.time.time", return_value=time.time() + 2 * 3600):
            self.assertIsNone(self.cache.get(ISSUER, USER_SUB, datetime.timedelta(hours=1), self.log))
            self.assertEqual(self.cache.get(ISSUER, USER_SUB, datetime.timedelta(hours=3), self.log), USERINFO)

    def test_permissions(self) -> None:
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.assertEqual(stat.S_IMODE(os.stat(self.directory).st_mode), 0o700)
        path = os.path.join(self.directory, self._files()[0])
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)

    def test_broken_file_is_a_miss(self) -> None:
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        path = os.path.join(self.directory, self._files()[0])
        with open(path, "w") as f:
            f.write("{broken")
        self.assertIsNone(self.cache.get(ISSUER, USER_SUB, self.day, self.log))
        self.assertTrue(self._warnings()[0].startswith("ignored unreadable userinfo cache"), self._warnings())
        # and is replaced by the next put
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.assertEqual(self.cache.get(ISSUER, USER_SUB, self.day, self.log), USERINFO)

    def test_entry_of_another_user_is_a_miss(self) -> None:
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        path = os.path.join(self.directory, self._files()[0])
        with open(path) as f:
            entry = json.load(f)
        entry["sub"] = "someone-else"
        with open(path, "w") as f:
            json.dump(entry, f)
        self.assertIsNone(self.cache.get(ISSUER, USER_SUB, self.day, self.log))
        self.assertIn("is not for", self._warnings()[0])

    def test_name_change_warns(self) -> None:
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.assertEqual(self._warnings(), [])
        self.cache.put(ISSUER, USER_SUB, dict(USERINFO, name="New Name"), self.log)
        self.assertEqual(len(self._warnings()), 1)
        self.assertIn("name changed from Some User to New Name", self._warnings()[0])
        userinfo = self.cache.get(ISSUER, USER_SUB, self.day, self.log)
        assert userinfo is not None
        self.assertEqual(userinfo["name"], "New Name")

    def test_unusable_directory_is_not_fatal(self) -> None:
        # a regular file where the directory should be
        os.makedirs(os.path.dirname(self.directory), exist_ok=True)
        with open(self.directory, "w") as f:
            f.write("")
        self.cache.put(ISSUER, USER_SUB, USERINFO, self.log)
        self.assertTrue(self._warnings()[0].startswith("failed to write userinfo cache"), self._warnings())
        self.assertIsNone(self.cache.get(ISSUER, USER_SUB, self.day, self.log))


if __name__ == "__main__":
    unittest.main()
