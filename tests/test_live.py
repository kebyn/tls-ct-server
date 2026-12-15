"""live 集成测试(标记 slow):真实访问 Hugging Face。

运行:pytest -m slow(需要网络,单次约 1-2 分钟)
基线均为 2026-12-14 实测值。
"""

import time

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture(scope="module")
def client():
    # 关闭启动自检(life test 自己验证路由),避免 import 时挂起
    import os
    os.environ["SELF_CHECK"] = "false"
    with TestClient(app) as c:
        yield c


@pytest.mark.slow
class TestHealthAndMeta:
    def test_healthz(self, client):
        r = client.get("/healthz")
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "ok"
        assert body["duckdb_version"] == "2.0.1"
        # 主表 256 分片上传中(2026-12-14 为 246)
        tls = body["shards"]["tls-ct"]
        assert 0 < tls["uploaded"] <= 256
        assert tls["shard_count"] == 256

    def test_datasets_endpoint(self, client):
        r = client.get("/api/v1/datasets")
        assert r.status_code == 200
        names = {d["name"] for d in r.json()}
        assert names == {"tls-ct", "tls-ct-meta"}

    def test_schema(self, client):
        r = client.get("/api/v1/schema", params={"dataset": "tls-ct"})
        assert r.status_code == 200
        cols = {c["name"] for c in r.json()["columns"]}
        assert {"domain", "rev_domain", "cert_sha256", "ct_sightings"} <= cols


@pytest.mark.slow
class TestLookupDomain:
    def test_google_tls_ct(self, client):
        """www.google.com -> md5('moc.elgoog')[0]=185 -> shard-185,实测 313 行。"""
        r = client.get("/api/v1/lookup/domain", params={"domain": "www.google.com"})
        assert r.status_code == 200
        body = r.json()
        assert body["shard"] == 185
        assert body["rev_domain"] == "moc.elgoog.www"
        assert body["row_count"] == 313
        assert body["elapsed_s"] < 60
        row = body["rows"][0]
        assert row["domain"] == "www.google.com"
        assert "issuer_cn" in row and "ct_sightings" in row
        # 证书哈希为 hex 字符串
        assert isinstance(row["cert_sha256"], str) and len(row["cert_sha256"]) == 64

    def test_ip_domain_tls_ct(self, client):
        """101.200.146.0 -> md5('0.641')[0]=0 -> shard-000,实测 4 行。"""
        r = client.get("/api/v1/lookup/domain", params={"domain": "101.200.146.0"})
        assert r.status_code == 200
        body = r.json()
        assert body["shard"] == 0
        assert body["row_count"] == 4

    def test_google_meta(self, client):
        """www.google.com -> hash%64=27 -> meta shard-027,秒级。"""
        r = client.get("/api/v1/lookup/domain",
                       params={"domain": "www.google.com", "dataset": "tls-ct-meta"})
        assert r.status_code == 200
        body = r.json()
        assert body["shard"] == 27
        assert body["row_count"] > 0
        assert all(row["domain"] == "www.google.com" for row in body["rows"])

    def test_bad_domain_422(self, client):
        r = client.get("/api/v1/lookup/domain", params={"domain": ""})
        assert r.status_code == 422

    def test_unknown_dataset_404(self, client):
        r = client.get("/api/v1/lookup/domain",
                       params={"domain": "www.google.com", "dataset": "nope"})
        assert r.status_code == 404


@pytest.mark.slow
class TestSubdomains:
    def test_google_subdomains_meta(self, client):
        """*.google.com 在 meta shard-027(实测前缀查询秒级)。"""
        r = client.get("/api/v1/subdomains", params={"root": "google.com", "limit": 50})
        assert r.status_code == 200
        body = r.json()
        assert body["shard"] == 27
        assert body["row_count"] > 0
        assert all(row["domain"].endswith(".google.com") or row["domain"] == "google.com"
                   for row in body["rows"])

    def test_active_only_filters(self, client):
        r = client.get("/api/v1/subdomains",
                       params={"root": "google.com", "active_only": "true", "limit": 50})
        assert r.status_code == 200
        now = time.time()
        assert all(row["not_after_unix"] > now for row in r.json()["rows"])


@pytest.mark.slow
class TestSqlEndpoint:
    def test_shard_view_query(self, client):
        sql = "SELECT count(*) AS n FROM tls_ct_shard_185 WHERE rev_domain = 'moc.elgoog.www'"
        r = client.post("/api/v1/sql", json={"query": sql})
        assert r.status_code == 200
        body = r.json()
        assert body["rows"][0][0] == 313
        assert body["advisory"] is None

    def test_insert_rejected(self, client):
        r = client.post("/api/v1/sql",
                        json={"query": "INSERT INTO tls_ct_all VALUES (1)"})
        assert r.status_code == 400

    def test_unknown_table_rejected(self, client):
        r = client.post("/api/v1/sql",
                        json={"query": "SELECT * FROM information_schema.tables"})
        assert r.status_code == 400

    def test_limit_enforced(self, client):
        sql = ("SELECT domain, not_after_unix FROM tls_ct_meta_shard_027 "
               "WHERE rev_domain >= 'moc.elgoog.' AND rev_domain < 'moc.elgoog/'")
        r = client.post("/api/v1/sql", json={"query": sql, "limit": 5})
        assert r.status_code == 200
        assert len(r.json()["rows"]) == 5

    def test_slow_advisory(self, client):
        sql = "SELECT count(*) FROM tls_ct_meta_all WHERE issuer_sha256_prefix = '00'"
        r = client.post("/api/v1/sql", json={"query": sql})
        assert r.status_code == 200
        assert r.json()["advisory"] is not None

    def test_explain(self, client):
        sql = "SELECT domain FROM tls_ct_meta_shard_027 WHERE rev_domain = 'moc.elgoog.www'"
        r = client.post("/api/v1/sql", json={"query": sql, "explain": True})
        assert r.status_code == 200
        plan = r.json()["plan"]
        # DuckDB 图形化计划:应包含 Limit(外层强制行数)与 READ_PARQUET 节点
        assert "Limit" in plan and "READ_PARQUET" in plan
        assert "Filters: rev_domain = 'moc.elgoog.www'" in plan


@pytest.mark.slow
class TestJobs:
    def test_job_lifecycle(self, client):
        sql = ("SELECT issuer_org, count(*) AS certs FROM tls_ct_shard_000 "
               "GROUP BY issuer_org ORDER BY certs DESC")
        r = client.post("/api/v1/jobs", json={"query": sql})
        assert r.status_code == 200
        job_id = r.json()["job_id"]

        deadline = time.time() + 120
        while time.time() < deadline:
            info = client.get(f"/api/v1/jobs/{job_id}").json()
            if info["status"] in ("done", "failed", "cancelled"):
                break
            time.sleep(1)
        assert info["status"] == "done", info
        assert info["row_count"] > 0

        res = client.get(f"/api/v1/jobs/{job_id}/result").json()
        assert res["columns"][0] == "issuer_org"
        # 实测 shard-000 Top 签发者:Let's Encrypt ~1995 万
        assert res["rows"][0][1] > 1_000_000

    def test_job_not_found(self, client):
        assert client.get("/api/v1/jobs/deadbeef").status_code == 404
