"""慢 SQL 异步任务队列:worker 线程 + 进程内 job 存储。

域名点查已全部秒级化(分片路由),本队列仅服务长 SQL(全库聚合/非排序键过滤等,
耗时分类见 README);护栏与 /api/v1/sql 完全复用(engine.validate_sql)。
"""

from __future__ import annotations

import logging
import queue
import threading
import time
import uuid
from typing import Any

from app.config import Settings
from app.engine import DuckConn, Engine, QueryTimeout, SqlRejected, validate_sql, wrap_limit

log = logging.getLogger("tlsct.jobs")


class _Job:
    def __init__(self, job_id: str, sql: str, tables: list[str], limit: int,
                 advisory: str | None):
        self.id = job_id
        self.sql = sql
        self.tables = tables
        self.limit = limit
        self.advisory = advisory
        self.status = "queued"
        self.submitted_at = time.time()
        self.started_at: float | None = None
        self.finished_at: float | None = None
        self.columns: list[str] | None = None
        self.rows: list[list[Any]] | None = None
        self.truncated = False
        self.error: str | None = None
        self.cancel_requested = False
        self.conn: DuckConn | None = None


class JobManager:
    def __init__(self, engine: Engine, settings: Settings):
        self.engine = engine
        self.settings = settings
        self._jobs: dict[str, _Job] = {}
        self._lock = threading.Lock()
        self._queue: "queue.Queue[str]" = queue.Queue()
        self._workers: list[threading.Thread] = []
        self._worker_conns: list[DuckConn] = []
        self._stop = False

    def start(self) -> None:
        for i in range(self.settings.workers):
            t = threading.Thread(target=self._worker_loop, args=(i,), daemon=True, name=f"job-worker-{i}")
            t.start()
            self._workers.append(t)

    def stop(self) -> None:
        self._stop = True
        for _ in self._workers:
            self._queue.put(None)
        for t in self._workers:
            t.join(timeout=10)
        for conn in self._worker_conns:
            try:
                conn._conn.close()
            except Exception:  # noqa: BLE001
                pass

    def submit(self, query: str, limit: int) -> _Job:
        cleaned, tables, slow = validate_sql(query)  # 护栏同 /sql
        job_id = uuid.uuid4().hex[:16]
        advisory = (
            "语句引用 _all 全库视图且无 rev_domain 谓词,预计为慢查询(见 README 慢 SQL 分类)"
            if slow else None
        )
        job = _Job(job_id, wrap_limit(cleaned, limit), tables, limit, advisory)
        with self._lock:
            self._jobs[job_id] = job
        self._queue.put(job_id)
        log.info("job %s submitted (slow=%s)", job_id, slow)
        return job

    def get(self, job_id: str) -> _Job | None:
        with self._lock:
            return self._jobs.get(job_id)

    def cancel(self, job_id: str) -> _Job | None:
        """取消 job:排队中直接标记;运行中 interrupt 其连接并等待状态翻转。"""
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            if job.status in ("done", "failed", "cancelled"):
                return job
            job.cancel_requested = True
            if job.status == "queued":  # 还没被 worker 取走:直接标记取消
                job.status = "cancelled"
                job.finished_at = time.time()
                job.error = "已取消"
                return job
            conn = job.conn
        if conn is not None:
            try:
                conn.interrupt()
            except Exception:  # noqa: BLE001
                pass
        deadline = time.time() + 5  # 等 worker 感知中断(最多 5s)
        while time.time() < deadline and job.status == "running":
            time.sleep(0.1)
        return job

    def _worker_loop(self, worker_id: int) -> None:
        conn: DuckConn = self.engine.job_connection()
        self._worker_conns.append(conn)
        while not self._stop:
            job_id = self._queue.get()
            if job_id is None:
                break
            with self._lock:
                job = self._jobs.get(job_id)
                if job is None or job.status != "queued":
                    continue
                job.status = "running"
                job.started_at = time.time()
            log.info("job %s running on worker-%d", job_id, worker_id)
            job.conn = conn
            try:
                if job.cancel_requested:
                    raise QueryTimeout("job cancelled")
                self.engine.ensure_views_for_tables(conn, job.tables)
                cols, rows = conn.execute(job.sql, timeout_s=self.settings.query_timeout_s)
                cap = self.settings.job_result_rows_cap
                job.columns = cols
                job.rows = rows[:cap]
                job.truncated = len(rows) > cap
                job.status = "done"
                log.info("job %s done: %d rows", job_id, len(job.rows))
            except Exception as e:  # noqa: BLE001
                if job.cancel_requested:
                    job.status = "cancelled"
                    job.error = "已取消"
                else:
                    job.status = "failed"
                    job.error = str(e)
                log.warning("job %s %s: %s", job_id, job.status, e)
            finally:
                job.conn = None
                job.finished_at = time.time()
                if conn.broken:  # 超时/中断后连接不可复用,换新
                    conn = self.engine.job_connection()


def job_info(job: _Job) -> dict[str, Any]:
    elapsed = (
        (job.finished_at or time.time()) - job.started_at
        if job.started_at else None
    )
    return {
        "job_id": job.id,
        "status": job.status,
        "submitted_at": job.submitted_at,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
        "elapsed_s": round(elapsed, 3) if elapsed else None,
        "row_count": len(job.rows) if job.rows is not None else None,
        "truncated": job.truncated,
        "advisory": job.advisory,
        "error": job.error,
    }
