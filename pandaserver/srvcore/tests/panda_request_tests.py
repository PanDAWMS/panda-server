# Description: Unit tests for how panda_request makes the DN of an OIDC token, getting the user of an
# access token without name from the userinfo endpoint
import tempfile
import unittest
from typing import Any
from unittest import mock

from pandaserver.config import panda_config
from pandaserver.srvcore import panda_request
from pandaserver.srvcore.CoreUtils import CacheDict
from pandaserver.srvcore.exceptions import UserInfoError
from pandaserver.srvcore.oidc_utils import UserInfoCache

CLIENT_ID = "panda-client"
ISSUER = "https://idp.example.org/"
USER_SUB = "user-uuid"

CONFIG: dict[str, Any] = {
    "token_authType": "oidc",
    "auth_config": {CLIENT_ID: {"oidc_config_url": "https://idp.example.org/.well-known/openid-configuration", "vo": "atlas"}},
    "auth_policies": {"atlas": [("atlas", {"group": "atlas", "role": "user"})]},
    "auth_vo_dict": {"atlas": {}},
    "legacy_token_issuers": None,
    "token_audience": "https://pandaserver.cern.ch",
    "userinfo_refresh_interval": 24,
    "userinfo_timeout": 10,
}

ID_TOKEN_CLAIMS = {"iss": ISSUER, "sub": USER_SUB, "groups": ["atlas"], "name": "some USER", "preferred_username": "suser"}
ACCESS_TOKEN_CLAIMS = {"iss": ISSUER, "sub": USER_SUB, "groups": ["atlas"], "scope": "openid profile email offline_access"}
USERINFO = {"sub": USER_SUB, "name": "some USER", "preferred_username": "suser", "email": "some.user@example.org"}
EXPECTED_DN = "Some User/CN=nickname:suser"


class _FakeDecoder:
    """Stands for TokenDecoder: the token is taken as already verified, and the IdP answers userinfo or error"""

    def __init__(self, claims: dict[str, Any], userinfo: dict[str, Any] | None = None, error: Exception | None = None) -> None:
        self.claims = claims
        self.userinfo = userinfo
        self.error = error
        self.userinfo_calls = 0

    def deserialize_token(self, token: str, auth_config: Any, vo: str | None, log_stream: Any, legacy: Any, default_audience: Any = None) -> dict[str, Any]:
        decoded = dict(self.claims)
        decoded["vo"] = vo
        decoded["extracted_client_id"] = CLIENT_ID
        return decoded

    def get_userinfo(self, access_token: str, client_id: str, auth_config: Any, expected_sub: str, log_stream: Any, timeout: int) -> dict[str, Any]:
        self.userinfo_calls += 1
        if self.error is not None:
            raise self.error
        assert self.userinfo is not None
        return dict(self.userinfo)


class _DecodeTestCase(unittest.TestCase):
    def setUp(self) -> None:
        for key, value in CONFIG.items():
            patcher = mock.patch.object(panda_config, key, value, create=True)
            patcher.start()
            self.addCleanup(patcher.stop)
        tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(tmp_dir.cleanup)
        cache_patcher = mock.patch.object(panda_request, "userinfo_cache", UserInfoCache(tmp_dir.name), create=True)
        cache_patcher.start()
        self.addCleanup(cache_patcher.stop)
        self.log = mock.Mock()

    def _use_decoder(self, decoder: _FakeDecoder) -> _FakeDecoder:
        patcher = mock.patch.object(panda_request, "token_decoder", decoder, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        return decoder

    def _decode(self, env: dict[str, Any] | None = None) -> dict[str, Any]:
        if env is None:
            env = {"HTTP_ORIGIN": "atlas"}
        return panda_request.decode_token("serialized-token", env, self.log)


class TestMakeDn(unittest.TestCase):
    def test_capitalized_name_and_nickname(self) -> None:
        self.assertEqual(panda_request.make_dn_from_claims({"name": "some  USER", "preferred_username": "suser"}), EXPECTED_DN)

    def test_without_nickname(self) -> None:
        self.assertEqual(panda_request.make_dn_from_claims({"name": "some user"}), "Some User")


class TestNeedsUserinfo(unittest.TestCase):
    def test_access_token_of_user(self) -> None:
        self.assertTrue(panda_request.needs_userinfo(dict(ACCESS_TOKEN_CLAIMS, extracted_client_id=CLIENT_ID)))

    def test_token_with_name(self) -> None:
        self.assertFalse(panda_request.needs_userinfo(dict(ACCESS_TOKEN_CLAIMS, name="x", extracted_client_id=CLIENT_ID)))

    def test_without_openid_scope(self) -> None:
        self.assertFalse(panda_request.needs_userinfo(dict(ACCESS_TOKEN_CLAIMS, scope="profile email", extracted_client_id=CLIENT_ID)))
        self.assertFalse(panda_request.needs_userinfo({"iss": ISSUER, "sub": USER_SUB, "extracted_client_id": CLIENT_ID}))

    def test_client_credentials(self) -> None:
        self.assertFalse(panda_request.needs_userinfo(dict(ACCESS_TOKEN_CLAIMS, sub=CLIENT_ID, extracted_client_id=CLIENT_ID)))


class TestDecodeToken(_DecodeTestCase):
    def test_id_token_does_not_ask_userinfo(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ID_TOKEN_CLAIMS))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], EXPECTED_DN)
        self.assertEqual(decoder.userinfo_calls, 0)

    def test_access_token_gets_the_dn_of_the_id_token(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, userinfo=USERINFO))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertTrue(decision["cacheable"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], EXPECTED_DN)
        self.assertEqual(decoder.userinfo_calls, 1)
        # the claims passed on are those of the token only
        self.assertNotIn("PANDA_OIDC_CLAIM_name", decision["subprocess_env"])
        self.assertNotIn("PANDA_OIDC_CLAIM_email", decision["subprocess_env"])
        self.assertEqual(decision["subprocess_env"]["PANDA_OIDC_CLAIM_sub"], USER_SUB)

    def test_cached_userinfo_does_not_ask_idp(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, userinfo=USERINFO))
        self._decode()
        # e.g. another process of the host, or after a restart
        decoder.error = UserInfoError("IdP is down")
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], EXPECTED_DN)
        self.assertEqual(decoder.userinfo_calls, 1)

    def test_failure_refuses_without_caching(self) -> None:
        self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, error=UserInfoError("401 Client Error")))
        decision = self._decode()
        self.assertFalse(decision["authenticated"])
        self.assertFalse(decision["cacheable"])
        self.assertTrue(decision["message"].startswith("failed to get userinfo: 401 Client Error"), decision["message"])
        self.assertIn(f"client_id={CLIENT_ID} iss={ISSUER} sub={USER_SUB}", decision["message"])

    def test_client_credentials_keeps_sub(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(dict(ACCESS_TOKEN_CLAIMS, sub=CLIENT_ID)))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], CLIENT_ID)
        self.assertEqual(decoder.userinfo_calls, 0)

    def test_without_openid_scope_keeps_sub(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(dict(ACCESS_TOKEN_CLAIMS, scope="profile")))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], USER_SUB)
        self.assertEqual(decoder.userinfo_calls, 0)

    def test_x509_dn_does_not_ask_userinfo(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, error=UserInfoError("not to be called")))
        decision = self._decode({"HTTP_ORIGIN": "atlas", "SSL_CLIENT_S_DN": "/DC=org/CN=Some User"})
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(decision["subprocess_env"]["SSL_CLIENT_S_DN"], "/DC=org/CN=Some User")
        self.assertEqual(decoder.userinfo_calls, 0)

    def test_non_member_does_not_ask_userinfo(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(dict(ACCESS_TOKEN_CLAIMS, groups=["other"]), userinfo=USERINFO))
        decision = self._decode()
        self.assertFalse(decision["authenticated"])
        self.assertEqual(decision["message"], "Not a member of the atlas group")
        self.assertEqual(decoder.userinfo_calls, 0)


class TestMakeWorkingGroupFqans(unittest.TestCase):
    def test_production_of_working_groups(self) -> None:
        groups = ["/atlas", "/atlas/phys-hdbs/production", "atlas/perf-muons/production", "/atlas/phys-hdbs/production"]
        self.assertEqual(panda_request.make_working_group_fqans("atlas", groups), ["/atlas/phys-hdbs/Role=production", "/atlas/perf-muons/Role=production"])

    def test_others_are_left_out(self) -> None:
        groups = [
            # the production role of the VO, and usatlas which stands for it
            "/atlas/production",
            "/atlas/usatlas/production",
            # membership without a role, a role other than production, deeper groups and another VO
            "/atlas/phys-hdbs",
            "/atlas/phys-hdbs/pilot",
            "/atlas/phys-hdbs/sub/production",
            "/cms/phys-hdbs/production",
        ]
        self.assertEqual(panda_request.make_working_group_fqans("atlas", groups), [])

    def test_groups_not_a_list(self) -> None:
        self.assertEqual(panda_request.make_working_group_fqans("atlas", None), [])
        self.assertEqual(panda_request.make_working_group_fqans("atlas", "/atlas/phys-hdbs/production"), [])


class TestWorkingGroupFqansOfToken(_DecodeTestCase):
    @staticmethod
    def _fqans(decision: dict[str, Any]) -> list[str]:
        # what get_fqan reads from the request
        return [value.split()[-1] for key, value in decision["subprocess_env"].items() if key.startswith("GRST_CRED_") and value.startswith("VOMS")]

    def test_production_of_working_groups(self) -> None:
        groups = ["/atlas", "/atlas/phys-hdbs/production", "/atlas/perf-muons/production"]
        self._use_decoder(_FakeDecoder(dict(ID_TOKEN_CLAIMS, groups=groups)))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(self._fqans(decision), ["/atlas/phys-hdbs/Role=production", "/atlas/perf-muons/Role=production"])

    def test_vo_production_only_with_the_role_asked(self) -> None:
        groups = ["/atlas", "/atlas/production", "/atlas/usatlas/production", "/atlas/phys-hdbs/production"]
        self._use_decoder(_FakeDecoder(dict(ID_TOKEN_CLAIMS, groups=groups)))
        decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(self._fqans(decision), ["/atlas/phys-hdbs/Role=production"])
        decision = self._decode({"HTTP_ORIGIN": "atlas:production"})
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(self._fqans(decision), ["/atlas/Role=production", "/atlas/phys-hdbs/Role=production"])

    def test_wlcg_profile(self) -> None:
        claims = {key: value for key, value in ID_TOKEN_CLAIMS.items() if key != "groups"}
        claims["wlcg.groups"] = ["/atlas", "/atlas/phys-hdbs/production"]
        self._use_decoder(_FakeDecoder(claims))
        with mock.patch.object(panda_config, "auth_vo_dict", {"atlas": {"jwt_profile": "wlcg"}}):
            decision = self._decode()
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(self._fqans(decision), ["/atlas/phys-hdbs/Role=production"])

    def test_x509_keeps_its_fqans(self) -> None:
        self._use_decoder(_FakeDecoder(dict(ID_TOKEN_CLAIMS, groups=["/atlas", "/atlas/phys-hdbs/production"])))
        decision = self._decode({"HTTP_ORIGIN": "atlas", "SSL_CLIENT_S_DN": "/DC=org/CN=Some User", "GRST_CRED_1": "VOMS 0 0 /atlas/Role=NULL"})
        self.assertTrue(decision["authenticated"], decision["message"])
        self.assertEqual(self._fqans(decision), ["/atlas/Role=NULL"])

    def test_non_member_gets_none(self) -> None:
        self._use_decoder(_FakeDecoder(dict(ID_TOKEN_CLAIMS, groups=["other", "/atlas/phys-hdbs/production"])))
        decision = self._decode()
        self.assertFalse(decision["authenticated"])
        self.assertEqual(self._fqans(decision), [])


class TestPandaRequestDecisionCache(_DecodeTestCase):
    def setUp(self) -> None:
        super().setUp()
        patcher = mock.patch.object(panda_request, "cache_dict", CacheDict())
        patcher.start()
        self.addCleanup(patcher.stop)

    def _request(self) -> panda_request.PandaRequest:
        return panda_request.PandaRequest({"HTTP_AUTHORIZATION": "Bearer serialized-token", "HTTP_ORIGIN": "atlas"}, self.log)

    def test_failure_is_decided_again(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, userinfo=USERINFO, error=UserInfoError("timeout")))
        self.assertFalse(self._request().authenticated)
        decoder.error = None
        request = self._request()
        self.assertTrue(request.authenticated, request.message)
        self.assertEqual(request.subprocess_env["SSL_CLIENT_S_DN"], EXPECTED_DN)
        self.assertEqual(decoder.userinfo_calls, 2)

    def test_success_is_reused(self) -> None:
        decoder = self._use_decoder(_FakeDecoder(ACCESS_TOKEN_CLAIMS, userinfo=USERINFO))
        self.assertTrue(self._request().authenticated)
        decoder.error = UserInfoError("not to be called")
        self.assertTrue(self._request().authenticated)
        self.assertEqual(decoder.userinfo_calls, 1)


if __name__ == "__main__":
    unittest.main()
