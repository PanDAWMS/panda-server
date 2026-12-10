# Description: Unit tests for the load of the DDM endpoints of the PanDA sites. No database is used
import json
import unittest
from typing import Any
from unittest import mock

from pandaserver.taskbuffer.db_proxy_mods.entity_module import EntityModule

ENDPOINT_COLUMNS = (
    "ddm_endpoint_name",
    "site_name",
    "ddm_spacetoken_name",
    "type",
    "is_tape",
    "blacklisted",
    "blacklisted_write",
    "blacklisted_read",
    "detailed_status",
)
RELATION_COLUMNS = (
    "panda_site_name",
    "ddm_endpoint_name",
    "is_local",
    "ddm_spacetoken_name",
    "is_tape",
    "default_read",
    "default_write",
    "roles",
    "order_read",
    "order_write",
    "scope",
)


def description(columns: tuple[str, ...]) -> list[tuple[str, None]]:
    return [(column.upper(), None) for column in columns]


class TestGetDdmEndpoints(unittest.TestCase):
    def load(self, backend: str) -> tuple[dict[str, Any], list[str]]:
        """Run getDdmEndpoints on one endpoint whose read_wan is OFF, read_lan/0 of SITE_A"""
        endpoint_rows = [("RSE_A", "SITE_A", "ATLASDATADISK", "DATADISK", "N", "Y", "Y", "Y", json.dumps({"read_wan": "OFF", "write_wan": "OFF"}))]
        relation_rows = [("SITE_A", "RSE_A", "Y", "ATLASDATADISK", "N", "Y", "Y", "read_lan,write_lan", 1, 1, "default")]
        proxy = mock.MagicMock()
        proxy.backend = backend
        descriptions = iter([description(ENDPOINT_COLUMNS), description(RELATION_COLUMNS)])
        statements: list[str] = []

        def execute(sql: str, *args: Any) -> None:
            statements.append(sql)
            proxy.cur.description = next(descriptions)

        proxy.cur.execute.side_effect = execute
        proxy.cur.fetchall.side_effect = [endpoint_rows, relation_rows]
        panda_endpoint_map, _ = EntityModule.getDdmEndpoints(proxy)
        return panda_endpoint_map, statements

    def test_endpoint_in_downtime_stays_an_input(self) -> None:
        for backend in ("oracle", "mysql"):
            with self.subTest(backend=backend):
                panda_endpoint_map, statements = self.load(backend)
                input_spec = panda_endpoint_map["SITE_A"]["default"]["input"]
                self.assertEqual(input_spec.getAllEndPoints(), ["RSE_A"])
                self.assertEqual(input_spec.getDefaultRead(), "RSE_A")
                # the status comes along, for those who use the endpoints to judge
                self.assertEqual(input_spec.getEndPoint("RSE_A")["detailed_status"], {"read_wan": "OFF", "write_wan": "OFF"})
                self.assertNotIn("blacklisted", statements[1])


if __name__ == "__main__":
    unittest.main()
