"""DuckDB 引擎:连接管理、懒视图注册、SQL 护栏、超时、类型转换、meta hash 路由。"""

from __future__ import annotations

import logging
import re
import threading
from collections import deque
from typing import Any

import duckdb

from app.config import Settings
from app.registry import DatasetSpec, all_view_names

log = logging.getLogger("tlsct.engine")


class SqlRejected(Exception):
    """SQL 被护栏拒绝(应映射为 400)。"""


class QueryTimeout(Exception):
    """查询超时(同步端点映射为 408;job 映射为 failed)。"""


class ShardNotUploaded(Exception):
    """路由命中的分片尚未上传(映射为 503,附缺失清单)。"""

    def __init__(self, message: str, shard: int, missing: list[int]):
        super().__init__(message)
        self.shard = shard
        self.missing = missing


# ---------------------------------------------------------------- SQL 护栏(纯函数)

# 词法黑名单:任何位置出现这些词(词边界)即拒绝。
# 注意 _mask_literals 已把字符串/标识符字面量内容替换为 '?',
# 因此 WHERE col='set' 之类的字面量不会误伤。
_FORBIDDEN_WORDS = re.compile(
    r"\b(insert|update|delete|create|drop|alter|copy|attach|detach|install|load|"
    r"export|pragma|call|set|use|checkpoint|vacuum|summarize|truncate|replace|merge|"
    r"read_parquet|read_csv|read_json|read_text|glob)\b",
    re.IGNORECASE,
)
_TABLE_EXTRACT = re.compile(r"\b(?:from|join)\s+([A-Za-z_][A-Za-z0-9_]*)", re.IGNORECASE)
_CTE_EXTRACT = re.compile(r"(?:\bwith|,)\s*([A-Za-z_][A-Za-z0-9_]*)\s+as\s*\(", re.IGNORECASE)


def _clean_and_mask(sql: str) -> tuple[str, str]:
    """扫描语句:剥注释(在引号外)、保留字面量;同时产出掩码版(字面量内容置 '?')。

    掩码版用于黑名单/URL/多语句/表名提取,避免字符串字面量引起误判。
    """
    out: list[str] = []
    masked: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if sql.startswith("--", i):                      # 行注释
            j = sql.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
            masked.append(" ")
        elif sql.startswith("/*", i):                    # 块注释(嵌套)
            depth, j = 1, i + 2
            while j < n and depth:
                if sql.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif sql.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            i = j
            out.append(" ")
            masked.append(" ")
        elif ch in ("'", '"'):                          # 字符串/带引号标识符
            q, j = ch, i + 1
            while j < n and sql[j] != q:
                j += 2 if sql[j] == "\\" else 1
            if j < n:
                j += 1
            out.append(sql[i:j])
            masked.append(q + "?" + q)
            i = j
        else:
            out.append(ch)
            masked.append(ch)
            i += 1
    return "".join(out), "".join(masked)


def validate_sql(sql: str, allowlist: set[str] | None = None) -> tuple[str, list[str], bool]:
    """校验并清洗用户 SQL。

    返回 (清洗后语句, 引用的表名, 是否为疑似慢查询)。
    慢查询启发式:引用任一 `_all` 全库视图且语句不含 rev_domain 谓词。
    """
    allowlist = allowlist or all_view_names()
    if not isinstance(sql, str) or not sql.strip():
        raise SqlRejected("SQL 不能为空")
    cleaned, masked = _clean_and_mask(sql)
    cleaned = re.sub(r"\s+", " ", cleaned).strip().rstrip(";").strip()
    masked = re.sub(r"\s+", " ", masked).strip().rstrip(";").strip()
    if not cleaned:
        raise SqlRejected("SQL 不能为空")
    if ";" in masked:
        raise SqlRejected("仅允许单条语句(检测到分号)")
    if not re.match(r"^(select|with)\b", cleaned, re.IGNORECASE):
        raise SqlRejected("仅允许以 SELECT 或 WITH 开头的只读查询")
    if "://" in masked:
        raise SqlRejected("语句中不允许出现 URL/路径")
    m = _FORBIDDEN_WORDS.search(masked)
    if m:
        raise SqlRejected(f"语句包含被禁止的关键字: {m.group(0).upper()}")
    # CTE 名作为可引用表(仅限本语句内)
    cte_names = set(_CTE_EXTRACT.findall(masked))
    tables = _TABLE_EXTRACT.findall(masked)
    for t in tables:
        if t not in allowlist and t not in cte_names:
            raise SqlRejected(
                f"表 {t!r} 不在白名单内;可用视图: *_all(全库)、*_shard_NNN(单分片)"
            )
    slow = any(t.endswith("_all") for t in tables) and "rev_domain" not in cleaned.lower()
    return cleaned, tables, slow


def wrap_limit(sql: str, limit: int) -> str:
    """外包一层 LIMIT,保证返回行数受控(不改变内层语义)。"""
    return f"SELECT * FROM ({sql}) LIMIT {int(limit)}"


# ---------------------------------------------------------------- 类型转换

def _jsonify(value: Any) -> Any:
    """DuckDB Python 值 -> JSON 可序列化值:bytes->hex,datetime->ISO,struct 递归。"""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, dict):
        return {k: _jsonify(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonify(v) for v in value]
    if hasattr(value, "isoformat"):  # datetime/date
        return value.isoformat()
    return value


# ---------------------------------------------------------------- 连接与执行

class DuckConn:
    """单条 DuckDB 连接:懒视图 + watchdog 超时执行。

    超时后连接视为"中毒"(后台线程可能仍占用),由 Engine.release() 丢弃换新。
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection, engine_settings: Settings,
                 created_views: set[str] | None, view_lock: threading.Lock | None):
        self._conn = conn
        self._settings = engine_settings
        self._created_views = created_views if created_views is not None else set()
        self._view_lock = view_lock or threading.Lock()
        self.broken = False

    def configure(self) -> None:
        self._conn.execute(f"SET threads={self._settings.duckdb_threads}")
        self._conn.execute(f"SET memory_limit='{self._settings.memory_limit}'")
        self._conn.execute("SET enable_object_cache=true")
        self._conn.execute("SET temp_directory='tmp_duckdb'")  # 允许聚合溢出落盘

    def ensure_view(self, view_name: str, select_sql: str) -> None:
        with self._view_lock:
            if view_name in self._created_views:
                return
            self._conn.execute(f"CREATE OR REPLACE VIEW {view_name} AS {select_sql}")
            self._created_views.add(view_name)
            log.info("registered view %s", view_name)

    def execute(self, sql: str, params: list | None = None,
                timeout_s: float | None = None) -> tuple[list[str], list[list[Any]]]:
        """执行查询;超时由 watchdog 线程 interrupt。返回 (列名, 行)。"""
        timeout = timeout_s if timeout_s is not None else self._settings.query_timeout_s
        result: dict[str, Any] = {}

        def _run() -> None:
            try:
                cur = self._conn.execute(sql, params or [])
                result["cols"] = [d[0] for d in cur.description]
                result["rows"] = cur.fetchall()
            except Exception as e:  # noqa: BLE001
                result["error"] = e

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        t.join(timeout)
        if t.is_alive():
            self.broken = True
            try:
                self._conn.interrupt()
            except Exception:  # noqa: BLE001
                pass
            t.join(5)
            raise QueryTimeout(f"查询超过 {timeout:.0f}s,已中断")
        if "error" in result:
            raise result["error"]
        return result["cols"], result["rows"]

    def fetch_value(self, sql: str, params: list | None = None) -> Any:
        cols, rows = self.execute(sql, params)
        return rows[0][0] if rows else None

    def interrupt(self) -> None:
        """外部中断(如 job 取消)。"""
        self._conn.interrupt()


class Engine:
    """快路径连接池(共享一个内存库,共享 footer/视图缓存)+ job worker 独立连接。"""

    def __init__(self, settings: Settings):
        self.settings = settings
        self._pool: deque[DuckConn] = deque()
        self._pool_lock = threading.Lock()
        self._sem = threading.BoundedSemaphore(settings.pool_size)
        self._view_lock = threading.Lock()
        self._created_views: set[str] = set()
        self._db = duckdb.connect(":memory:")
        self._job_db: duckdb.DuckDBPyConnection | None = None

        for _ in range(settings.pool_size):
            self._pool.append(self._new_conn())

        from app.registry import ShardCatalog

        self.catalog = ShardCatalog(settings.shard_catalog_ttl_s)
        self._hash_lock = threading.Lock()

    # -- 快路径池 ------------------------------------------------------------
    def _new_conn(self) -> DuckConn:
        conn = DuckConn(self._db.cursor(), self.settings, self._created_views, self._view_lock)
        conn.configure()
        return conn

    def acquire(self) -> DuckConn:
        self._sem.acquire()
        with self._pool_lock:
            return self._pool.popleft()

    def release(self, conn: DuckConn) -> None:
        if conn.broken:  # 超时中毒:丢弃换新,不放回池
            try:
                conn._conn.close()
            except Exception:  # noqa: BLE001
                pass
            conn = self._new_conn()
        with self._pool_lock:
            self._pool.append(conn)
        self._sem.release()

    # -- job 连接(job worker 独占,慢查询与快路径隔离内存)--------------------
    def job_connection(self) -> DuckConn:
        db = self._job_db if self._job_db is not None else duckdb.connect(":memory:")
        self._job_db = db
        conn = DuckConn(db.cursor(), self.settings, None, None)
        conn.configure()
        return conn

    # -- 视图注册(懒,幂等)---------------------------------------------------
    def ensure_dataset_views(self, conn: DuckConn, spec: DatasetSpec,
                             shard: int | None = None) -> str:
        """注册并返回视图名;shard=None 时为全库视图。"""
        if shard is None:
            conn.ensure_view(spec.view_all(), f"SELECT * FROM read_parquet('{spec.glob_url()}')")
            return spec.view_all()
        conn.ensure_view(spec.view_shard(shard), f"SELECT * FROM read_parquet('{spec.shard_url(shard)}')")
        return spec.view_shard(shard)

    def ensure_views_for_tables(self, conn: DuckConn, tables: list[str]) -> None:
        """把 SQL 中引用的视图名(白名单已验证)映射回数据集并注册。幂等。"""
        from app.registry import REGISTRY

        prefix_to_spec = {s.view_prefix: s for s in REGISTRY.values()}
        for t in set(tables):
            m = re.fullmatch(r"([a-z0-9_]+)_shard_(\d{3})", t)
            if m and m.group(1) in prefix_to_spec:
                self.ensure_dataset_views(conn, prefix_to_spec[m.group(1)], int(m.group(2)))
            elif t.endswith("_all") and t[:-4] in prefix_to_spec:
                self.ensure_dataset_views(conn, prefix_to_spec[t[:-4]], None)

    # -- meta 路由:DuckDB hash % 64(参数化)---------------------------------
    def duckdb_hash_mod64(self, conn: DuckConn, rev_root_str: str) -> int:
        with self._hash_lock:
            return int(conn.fetch_value("SELECT abs(hash(?)) % 64", [rev_root_str]))

    # -- 分片路由统一入口 ------------------------------------------------------
    def route(self, conn: DuckConn, spec: DatasetSpec, domain: str) -> int:
        """按 spec 的分片键把域名路由到分片号。"""
        from app import revdns

        if spec.shard_key == "rev_root_md5_first_byte":
            return revdns.md5_shard(revdns.rev_root(domain))
        if spec.shard_key == "rev_root_duckdb_hash_mod64":
            return self.duckdb_hash_mod64(conn, revdns.rev_root(domain))
        raise ValueError(f"未实现的分片键 {spec.shard_key!r}")

    # -- 启动自检 ---------------------------------------------------------------
    def self_check(self) -> dict[str, bool]:
        """对两个数据集做一次路由点查自检,结果进 /healthz。

        - tls-ct:www.google.com -> md5('moc.elgoog')[0]=185,rev_domain 点查应 >0 行;
        - tls-ct-meta:www.google.com -> abs(hash('moc.elgoog'))%64=27,点查应 >0 行。
        失败则该数据集路由标记不可用并降级(_all 视图 + rev_domain 过滤)。
        """
        from app import revdns
        from app.registry import get_spec

        results: dict[str, bool] = {}
        for name, domain, expect_shard in [
            ("tls-ct", "www.google.com", 185),
            ("tls-ct-meta", "www.google.com", 27),
        ]:
            spec = get_spec(name)
            ok = False
            try:
                conn = self.acquire()
                try:
                    shard = self.route(conn, spec, domain)
                    rev = revdns.rev_domain(domain)
                    view = self.ensure_dataset_views(conn, spec, shard)
                    n = conn.fetch_value(
                        f"SELECT count(*) FROM {view} WHERE rev_domain = ?", [rev]
                    )
                    ok = int(n or 0) > 0 and shard == expect_shard
                    if shard != expect_shard:
                        log.warning("self-check %s: routed shard %s != expected %s",
                                    name, shard, expect_shard)
                finally:
                    self.release(conn)
            except Exception as e:  # noqa: BLE001
                log.warning("self-check %s failed: %s", name, e)
            results[name] = ok
        log.info("self-check results: %s", results)
        return results

    def close(self) -> None:
        for db in (self._db, self._job_db):
            if db is None:
                continue
            try:
                db.close()
            except Exception as e:  # noqa: BLE001  # worker 连接可能仍持有游标
                log.debug("close skipped: %s", e)
        self._job_db = None
