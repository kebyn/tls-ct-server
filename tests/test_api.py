"""API 层单元测试:限流器、认证、未上传分片 503、缓存(不触网络)。"""

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app.main import app
from app.cache import TTLCache


class TestRateLimiter:
    def test_burst_then_throttle(self):
        from app.main import RateLimiter

        rl = RateLimiter(per_min=6000, burst=2)  # rate 高,仅测突发
        assert rl.allow("ip") is True
        assert rl.allow("ip") is True
        assert rl.allow("ip") is False

    def test_independent_keys(self):
        from app.main import RateLimiter

        rl = RateLimiter(per_min=6000, burst=1)
        assert rl.allow("a") is True
        assert rl.allow("b") is True
        assert rl.allow("a") is False


class TestTTLCache:
    def test_set_get_expire(self):
        c = TTLCache()
        c.set("k", {"v": 1}, ttl_s=60)
        assert c.get("k") == {"v": 1}
        c.set("k2", 1, ttl_s=-1)  # 已过期
        assert c.get("k2") is None
        st = c.stats()
        assert st["entries"] == 1 and st["hits"] == 1


class TestAuth:
    def test_auth_required_when_configured(self, monkeypatch):
        monkeypatch.setattr(main_mod.settings, "auth_token", "secret-token")
        with TestClient(app) as client:
            r = client.get("/api/v1/datasets")
            assert r.status_code == 401
            r = client.get("/api/v1/datasets",
                           headers={"Authorization": "Bearer secret-token"})
            assert r.status_code == 200
            # /healthz 免认证
            assert client.get("/healthz").status_code == 200

    def test_no_auth_by_default(self, monkeypatch):
        monkeypatch.setattr(main_mod.settings, "auth_token", "")
        with TestClient(app) as client:
            assert client.get("/api/v1/datasets").status_code == 200


class TestShardNotUploaded:
    def test_lookup_503_when_shard_missing(self, monkeypatch):
        """模拟分片未上传:catalog 只返回 {0,1},google 路由到 185 -> 503。"""
        with TestClient(app) as client:
            engine = app.state.engine
            orig = engine.catalog.available
            monkeypatch.setattr(engine.catalog, "available", lambda spec: {0, 1})
            try:
                r = client.get("/api/v1/lookup/domain",
                                params={"domain": "www.google.com"})
                assert r.status_code == 503
                body = r.json()
                assert "尚未上传" in body["error"]
                assert body["shard"] == 185
                # 已上传分片(0/1)不受影响:100.200.146.0 -> shard 0 正常放行(网络查询)
            finally:
                monkeypatch.setattr(engine.catalog, "available", orig)


class TestRootAndDocs:
    def test_root_lists_endpoints(self):
        with TestClient(app) as client:
            r = client.get("/")
            assert r.status_code == 200
            endpoints = r.json()["endpoints"]
            assert any("/api/v1/lookup/domain" in e for e in endpoints)

    def test_openapi_available(self):
        with TestClient(app) as client:
            r = client.get("/openapi.json")
            assert r.status_code == 200
            paths = r.json()["paths"]
            assert "/api/v1/jobs" in paths
