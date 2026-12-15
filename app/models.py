"""pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class SqlRequest(BaseModel):
    query: str = Field(min_length=1, max_length=20000)
    limit: int = Field(default=1000, ge=1, le=10000)
    offset: int = Field(default=0, ge=0)
    explain: bool = False


class SqlResponse(BaseModel):
    columns: list[str]
    rows: list[list[Any]]
    row_count: int
    elapsed_s: float
    advisory: str | None = None


class ExplainResponse(BaseModel):
    plan: str
    elapsed_s: float


class JobCreateRequest(BaseModel):
    query: str = Field(min_length=1, max_length=20000)
    limit: int = Field(default=1000, ge=1, le=10000)


class JobCreated(BaseModel):
    job_id: str
    status: str


class JobInfo(BaseModel):
    job_id: str
    status: Literal["queued", "running", "done", "failed", "cancelled"]
    submitted_at: float
    started_at: float | None = None
    finished_at: float | None = None
    elapsed_s: float | None = None
    row_count: int | None = None
    truncated: bool = False
    advisory: str | None = None
    error: str | None = None


class JobResult(BaseModel):
    job_id: str
    status: str
    columns: list[str] | None = None
    rows: list[list[Any]] | None = None
    offset: int = 0
    limit: int = 1000
    truncated: bool = False
    error: str | None = None


class LookupResponse(BaseModel):
    dataset: str
    domain: str
    rev_domain: str
    shard: int
    routed: bool
    row_count: int
    elapsed_s: float
    rows: list[dict[str, Any]]


class SubdomainsResponse(BaseModel):
    dataset: str
    root: str
    rev_root: str
    shard: int
    routed: bool
    active_only: bool
    row_count: int
    elapsed_s: float
    rows: list[dict[str, Any]]


class ErrorOut(BaseModel):
    error: str
    detail: str | None = None
    shard: int | None = None
    available_shards: list[int] | None = None
