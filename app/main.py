"""tls-ct-server:FastAPI 应用。

对 miniopendata/tls-ct(主表)与 miniopendata/tls-ct-meta(域名索引)提供:
- 秒级域名点查 / 子域枚举(MD5 / DuckDB-hash 分片路由,单分片直连);
- 受护栏的通用只读 SQL(表白名单、强制 LIMIT、超时);
- 慢 SQL 异步任务队列(job id 轮询取结果)。
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from app import revdns
from app.cache import TTLCache
from app.config import get_settings
from app.engine import (
    DuckConn,
    Engine,
    QueryTimeout,
    ShardNotUploaded,
    SqlRejected,
    _jsonify,
    validate_sql,
    wrap_limit,
)
from app.jobs import JobManager, job_info
from app.models import (
    JobCreateRequest,
    JobCreated,
    JobInfo,
    JobResult,
    LookupResponse,
    SqlRequest,
    SubdomainsResponse,
)
from app.registry import REGISTRY, ShardCatalog, get_spec

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("tlsct.main")

settings = get_settings()


# ---------------------------------------------------------------- 限流

class RateLimiter:
    """每 IP 令牌桶。"""

    def __init__(self, per_min: int, burst: int):
        self.rate = per_min / 60.0
        self.burst = max(1, burst)
        self._state: dict[str, tuple[float, float]] = {}
        self._lock = __import__("threading").Lock()

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        with self._lock:
            tokens, last = self._state.get(key, (float(self.burst), now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            if tokens < 1.0:
                self._state[key] = (tokens, now)
                return False
            self._state[key] = (tokens - 1.0, now)
            return True


# ---------------------------------------------------------------- 视图列集(响应 shape)

TLS_CT_COLUMNS = """
    domain, rev_domain, cert_sha256, cert_serial, spki_sha256, issuer_sha256,
    issuer_cn, issuer_org, subject_cn, validation_level, sig_alg,
    pubkey_alg, pubkey_bits,
    not_before_unix, not_after_unix,
    to_timestamp(not_before_unix) AS not_before_iso,
    to_timestamp(not_after_unix)  AS not_after_iso,
    validity_hours, is_ca, ct_poison, must_staple,
    embedded_sct_count, first_ct_timestamp_ms,
    len(ct_sightings) AS ct_log_count, ct_sightings
"""

TLS_CT_META_COLUMNS = """
    domain, issuer_sha256_prefix, cert_serial_hex, not_after_unix,
    to_timestamp(not_after_unix) AS not_after_iso, sighting_count
"""


def _rows_as_dicts(cols: list[str], rows: list[list[Any]]) -> list[dict[str, Any]]:
    return [dict(zip(cols, (_jsonify(v) for v in row))) for row in rows]


# ---------------------------------------------------------------- 应用工厂

@asynccontextmanager
async def lifespan(app: FastAPI):
    engine = Engine(settings)
    cache = TTLCache()
    jobs = JobManager(engine, settings)
    jobs.start()
    app.state.engine = engine
    app.state.cache = cache
    app.state.jobs = jobs
    app.state.limiter = RateLimiter(settings.rate_limit_per_min, settings.rate_limit_burst)
    app.state.routing_ok: dict[str, bool] = {"tls-ct": None, "tls-ct-meta": None}

    if settings.self_check:
        try:
            app.state.routing_ok = await run_in_threadpool(engine.self_check)
        except Exception as e:  # noqa: BLE001
            log.warning("self-check failed entirely: %s", e)
    log.info("tls-ct-server started (routing_ok=%s)", app.state.routing_ok)
    yield
    jobs.stop()
    engine.close()


app = FastAPI(
    title="tls-ct-server",
    description="DuckDB 远程查询 miniopendata/tls-ct / tls-ct-meta 的 HTTP 服务",
    version="1.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------- 中间件:认证 + 限流

PUBLIC_PATHS = {"/", "/healthz", "/docs", "/openapi.json", "/redoc"}


@app.middleware("http")
async def auth_and_ratelimit(request: Request, call_next):
    if request.url.path not in PUBLIC_PATHS and settings.auth_token:
        auth = request.headers.get("authorization", "")
        if auth != f"Bearer {settings.auth_token}":
            return JSONResponse({"error": "未授权:需要 Bearer token"}, status_code=401)
    ip = request.headers.get("x-forwarded-for", request.client.host if request.client else "?")
    if request.url.path != "/healthz" and not app.state.limiter.allow(ip):
        return JSONResponse({"error": "请求过于频繁,请稍后重试"}, status_code=429)
    return await call_next(request)


# ---------------------------------------------------------------- 服务层:路由查询

def _catalog_for(spec) -> ShardCatalog:
    return app.state.engine.catalog


def _check_shard(spec, shard: int) -> list[int]:
    try:
        available = _catalog_for(spec).available(spec)
        if available and shard not in available:
            missing = sorted(set(range(spec.shard_count)) - available)
            raise ShardNotUploaded(
                f"数据集 {spec.name} 的分片 {shard:03d} 尚未上传(共 {spec.shard_count} 分片,"
                f"已上传 {len(available)} 个),请稍后重试",
                shard=shard,
                missing=missing,
            )
    except ShardNotUploaded:
        raise
    except Exception as e:  # noqa: BLE001  # 目录 API 不可用时放行
        log.warning("shard catalog unavailable for %s: %s", spec.name, e)
    return []


def _routed_view(conn: DuckConn, spec, shard: int) -> str:
    """返回查询视图;自检失败时降级为 _all(仍按 rev_domain 裁剪)。"""
    routing_ok = app.state.routing_ok.get(spec.name)
    if routing_ok is False:
        return app.state.engine.ensure_dataset_views(conn, spec, None)
    return app.state.engine.ensure_dataset_views(conn, spec, shard)


def _lookup_impl(dataset: str, domain: str, limit: int) -> dict[str, Any]:
    spec = get_spec(dataset)
    cache: TTLCache = app.state.cache
    key = f"lookup:{spec.name}:{domain}:{limit}"
    hit = cache.get(key)
    if hit is not None:
        return hit
    rev = revdns.rev_domain(domain)
    engine: Engine = app.state.engine
    conn = engine.acquire()
    try:
        shard = engine.route(conn, spec, domain)
        _check_shard(spec, shard)
        view = _routed_view(conn, spec, shard)
        cols_expr = TLS_CT_COLUMNS if spec.name == "tls-ct" else TLS_CT_META_COLUMNS
        t0 = time.monotonic()
        cols, rows = conn.execute(
            f"SELECT {cols_expr} FROM {view} WHERE rev_domain = ? "
            f"ORDER BY not_after_unix DESC LIMIT {int(limit)}",
            [rev],
            timeout_s=settings.query_timeout_s,
        )
        elapsed = time.monotonic() - t0
        out = {
            "dataset": spec.name,
            "domain": domain,
            "rev_domain": rev,
            "shard": shard,
            "routed": app.state.routing_ok.get(spec.name, True) is not False,
            "row_count": len(rows),
            "elapsed_s": round(elapsed, 3),
            "rows": _rows_as_dicts(cols, rows),
        }
    finally:
        engine.release(conn)
    cache.set(key, out, ttl_s=settings.cache_ttl_s)
    return out


def _subdomains_impl(dataset: str, root: str, active_only: bool, limit: int) -> dict[str, Any]:
    spec = get_spec(dataset)
    cache: TTLCache = app.state.cache
    key = f"subdomains:{spec.name}:{root}:{active_only}:{limit}"
    hit = cache.get(key)
    if hit is not None:
        return hit
    root_rev = revdns.rev_root(root)
    lower, upper = revdns.prefix_range(root_rev)
    engine: Engine = app.state.engine
    conn = engine.acquire()
    try:
        shard = engine.route(conn, spec, root)
        _check_shard(spec, shard)
        view = _routed_view(conn, spec, shard)
        cols_expr = TLS_CT_COLUMNS if spec.name == "tls-ct" else TLS_CT_META_COLUMNS
        cond = "rev_domain >= ? AND rev_domain < ?"
        params: list[Any] = [lower, upper]
        if active_only:
            cond += " AND not_after_unix > ?"
            params.append(int(time.time()))
        t0 = time.monotonic()
        cols, rows = conn.execute(
            f"SELECT {cols_expr} FROM {view} WHERE {cond} "
            f"ORDER BY not_after_unix DESC LIMIT {int(limit)}",
            params,
            timeout_s=settings.query_timeout_s,
        )
        elapsed = time.monotonic() - t0
        out = {
            "dataset": spec.name,
            "root": root,
            "rev_root": root_rev,
            "shard": shard,
            "routed": app.state.routing_ok.get(spec.name, True) is not False,
            "active_only": active_only,
            "row_count": len(rows),
            "elapsed_s": round(elapsed, 3),
            "rows": _rows_as_dicts(cols, rows),
        }
    finally:
        engine.release(conn)
    cache.set(key, out, ttl_s=settings.cache_ttl_s)
    return out


# ---------------------------------------------------------------- 端点

@app.get("/")
def root() -> dict[str, Any]:
    return {
        "service": "tls-ct-server",
        "docs": "/docs",
        "endpoints": [
            "GET /healthz",
            "GET /api/v1/datasets",
            "GET /api/v1/schema?dataset=tls-ct|tls-ct-meta",
            "GET /api/v1/lookup/domain?domain=www.google.com",
            "GET /api/v1/subdomains?root=google.com",
            "POST /api/v1/sql",
            "POST /api/v1/jobs  ·  GET /api/v1/jobs/{id}  ·  GET /api/v1/jobs/{id}/result  ·  DELETE /api/v1/jobs/{id}",
        ],
    }


@app.get("/healthz")
def healthz() -> dict[str, Any]:
    engine: Engine = app.state.engine
    shards: dict[str, Any] = {}
    for name, spec in REGISTRY.items():
        try:
            available = engine.catalog.available(spec)
            missing = sorted(set(range(spec.shard_count)) - available)
            shards[name] = {
                "shard_count": spec.shard_count,
                "uploaded": len(available),
                "missing": missing[:64],
                "missing_count": len(missing),
            }
        except Exception as e:  # noqa: BLE001
            shards[name] = {"error": str(e)}
    return {
        "status": "ok",
        "duckdb_version": duckdb.__version__,
        "routing_ok": app.state.routing_ok,
        "shards": shards,
        "cache": app.state.cache.stats(),
        "pool": {"size": settings.pool_size, "workers": settings.workers},
    }


@app.get("/api/v1/datasets")
def datasets() -> list[dict[str, Any]]:
    return [
        {
            "name": spec.name,
            "repo": spec.repo,
            "shard_count": spec.shard_count,
            "shard_key": spec.shard_key,
            "sort_key": spec.sort_key,
            "description": spec.description,
        }
        for spec in REGISTRY.values()
    ]


@app.get("/api/v1/schema")
def dataset_schema(dataset: str) -> dict[str, Any]:
    spec = get_spec(dataset)
    cache: TTLCache = app.state.cache
    key = f"schema:{spec.name}"
    hit = cache.get(key)
    if hit:
        return hit
    engine: Engine = app.state.engine
    conn = engine.acquire()
    try:
        try:
            available = engine.catalog.available(spec)
            shard = min(available) if available else 0
        except Exception:  # noqa: BLE001
            shard = 0
        view = engine.ensure_dataset_views(conn, spec, shard)
        cols, rows = conn.execute(f"DESCRIBE {view}")
        out = {
            "dataset": spec.name,
            "columns": [{"name": r[0], "type": r[1]} for r in rows],
        }
    finally:
        engine.release(conn)
    cache.set(key, out, ttl_s=3600.0)
    return out


@app.get("/api/v1/lookup/domain", response_model=LookupResponse)
def lookup_domain(domain: str, dataset: str = "tls-ct", limit: int = 1000) -> dict[str, Any]:
    return _lookup_impl(dataset, domain, min(limit, settings.max_rows_hard))


@app.get("/api/v1/subdomains", response_model=SubdomainsResponse)
def subdomains(root: str, dataset: str = "tls-ct-meta", active_only: bool = False,
               limit: int = 1000) -> dict[str, Any]:
    return _subdomains_impl(dataset, root, active_only, min(limit, settings.max_rows_hard))


@app.post("/api/v1/sql")
def run_sql(req: SqlRequest) -> dict[str, Any]:
    engine: Engine = app.state.engine
    cleaned, tables, slow = validate_sql(req.query)
    limit = min(req.limit, settings.max_rows_hard)
    sql = wrap_limit(cleaned, limit)
    if req.offset:
        sql += f" OFFSET {int(req.offset)}"
    conn = engine.acquire()
    try:
        engine.ensure_views_for_tables(conn, tables)
        if req.explain:
            t0 = time.monotonic()
            _cols, rows = conn.execute(f"EXPLAIN {sql}", timeout_s=settings.sql_sync_timeout_s)
            plan = "\n".join(str(r[1]) for r in rows)
            return {"plan": plan, "elapsed_s": round(time.monotonic() - t0, 3)}
        t0 = time.monotonic()
        cols, rows = conn.execute(sql, timeout_s=settings.sql_sync_timeout_s)
        elapsed = time.monotonic() - t0
    finally:
        engine.release(conn)
    return {
        "columns": cols,
        "rows": [[_jsonify(v) for v in row] for row in rows],
        "row_count": len(rows),
        "elapsed_s": round(elapsed, 3),
        "advisory": (
            "语句引用 _all 全库视图且无 rev_domain 谓词,预计为慢查询;"
            "改用 POST /api/v1/jobs 异步提交(慢 SQL 分类见 README)"
            if slow else None
        ),
    }


@app.post("/api/v1/jobs", response_model=JobCreated)
def create_job(req: JobCreateRequest) -> dict[str, Any]:
    job = app.state.jobs.submit(req.query, min(req.limit, settings.max_rows_hard))
    return {"job_id": job.id, "status": job.status}


@app.get("/api/v1/jobs/{job_id}", response_model=JobInfo)
def get_job(job_id: str) -> dict[str, Any]:
    job = app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "job 不存在")
    return job_info(job)


@app.get("/api/v1/jobs/{job_id}/result", response_model=JobResult)
def job_result(job_id: str, offset: int = 0, limit: int = 1000) -> dict[str, Any]:
    job = app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "job 不存在")
    if job.status != "done":
        return {"job_id": job.id, "status": job.status, "offset": offset, "limit": limit,
                "error": f"job 未完成(当前状态 {job.status})"}
    offset = max(0, offset)
    limit = max(1, min(limit, settings.max_rows_hard))
    rows = job.rows or []
    page = rows[offset: offset + limit]
    return {
        "job_id": job.id,
        "status": job.status,
        "columns": job.columns,
        "rows": [[_jsonify(v) for v in row] for row in page],
        "offset": offset,
        "limit": limit,
        "truncated": job.truncated,
    }


@app.delete("/api/v1/jobs/{job_id}", response_model=JobInfo)
def cancel_job(job_id: str) -> dict[str, Any]:
    job = app.state.jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "job 不存在")
    app.state.jobs.cancel(job_id)
    return job_info(job)


# ---------------------------------------------------------------- 异常映射

@app.exception_handler(SqlRejected)
async def _sql_rejected(_req: Request, exc: SqlRejected):
    return JSONResponse({"error": str(exc)}, status_code=400)


@app.exception_handler(QueryTimeout)
async def _query_timeout(_req: Request, exc: QueryTimeout):
    return JSONResponse(
        {"error": str(exc), "hint": "慢查询请改用 POST /api/v1/jobs 异步执行"},
        status_code=408,
    )


@app.exception_handler(ShardNotUploaded)
async def _shard_missing(_req: Request, exc: ShardNotUploaded):
    return JSONResponse(
        {"error": str(exc),
         "detail": "主表 256 分片上传中,可用分片范围见 /healthz 的 shards 字段",
         "shard": exc.shard, "missing": exc.missing},
        status_code=503,
    )


@app.exception_handler(duckdb.IOException)
async def _io_error(_req: Request, exc: duckdb.IOException):
    return JSONResponse(
        {"error": f"查询执行失败:{exc}",
         "detail": "常见原因:引用了尚未上传的分片视图(可用分片见 /healthz),或 HF 网络错误"},
        status_code=503,
    )


@app.exception_handler(revdns.DomainValidationError)
async def _bad_domain(_req: Request, exc: revdns.DomainValidationError):
    return JSONResponse({"error": str(exc)}, status_code=422)


@app.exception_handler(KeyError)
async def _unknown_dataset(_req: Request, exc: KeyError):
    return JSONResponse({"error": str(exc)}, status_code=404)
