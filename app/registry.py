"""通用数据集/索引注册器(声明式 spec)。

新索引数据集(cert_sha256 / spki / serial / issuer 等维度)上线后,
只需在 REGISTRY 中追加一条 DatasetSpec,视图、路由、表白名单、
/api/v1/datasets 全部自动获得,无需改其他代码。
"""

from __future__ import annotations

import re
import threading
import time
from dataclasses import dataclass
from typing import Literal

import httpx

ShardKey = Literal[
    "rev_root_md5_first_byte",       # 主表:md5(rev_root) 首字节,256 分片
    "rev_root_duckdb_hash_mod64",    # tls-ct-meta:DuckDB hash(rev_root) % 64
]


@dataclass(frozen=True)
class DatasetSpec:
    name: str                 # 端点 dataset 参数值(如 "tls-ct")
    repo: str                 # HF 数据集仓库
    path: str                 # 分片路径模板,含 {n:03d}
    shard_count: int
    shard_key: ShardKey
    sort_key: str = "rev_domain"
    description: str = ""

    @property
    def view_prefix(self) -> str:
        """视图名前缀:`-` -> `_`(如 tls-ct -> tls_ct_all / tls_ct_shard_185)。"""
        return self.name.replace("-", "_")

    def view_all(self) -> str:
        return f"{self.view_prefix}_all"

    def view_shard(self, shard: int) -> str:
        return f"{self.view_prefix}_shard_{shard:03d}"

    def shard_path(self, shard: int) -> str:
        return self.path.format(n=shard)

    def shard_url(self, shard: int) -> str:
        return f"hf://datasets/{self.repo}/{self.shard_path(shard)}"

    def glob_url(self) -> str:
        return f"hf://datasets/{self.repo}/" + self.path.replace("{n:03d}", "*")


REGISTRY: dict[str, DatasetSpec] = {
    spec.name: spec
    for spec in [
        DatasetSpec(
            name="tls-ct",
            repo="miniopendata/tls-ct",
            path="base/v1/data/shard-{n:03d}.parquet",
            shard_count=256,          # md5 首字节 0-255;上传中,当前 246
            shard_key="rev_root_md5_first_byte",
            description="主表:全量 X.509/预证书明细(123 亿行,2.12 TiB)",
        ),
        DatasetSpec(
            name="tls-ct-meta",
            repo="miniopendata/tls-ct-meta",
            path="data/shard-{n:03d}.parquet",
            shard_count=64,            # DuckDB hash % 64
            shard_key="rev_root_duckdb_hash_mod64",
            description="域名索引:domain/serial/sightings 轻量表(73 亿行)",
        ),
        # 预留:cert_sha256 / spki / serial / issuer 等索引数据集上线后追加 spec
    ]
}


def get_spec(name: str) -> DatasetSpec:
    spec = REGISTRY.get(name)
    if spec is None:
        raise KeyError(f"未知数据集 {name!r},可选:{sorted(REGISTRY)}")
    return spec


def all_view_names() -> set[str]:
    """SQL 表白名单:全部 {dataset}_all 与 {dataset}_shard_{n} 视图名。"""
    names: set[str] = set()
    for spec in REGISTRY.values():
        names.add(spec.view_all())
        for shard in range(spec.shard_count):
            names.add(spec.view_shard(shard))
    return names


class ShardCatalog:
    """通过 HF datasets 仓库文件树 API 探测已上传分片(带 TTL 缓存)。

    主表 256 个分片仍在上传中;路由命中未上传分片时返回"未上传"提示。
    """

    def __init__(self, ttl_s: float = 600.0):
        self._ttl = ttl_s
        self._cache: dict[str, tuple[float, set[int]]] = {}
        self._lock = threading.Lock()

    def available(self, spec: DatasetSpec) -> set[int]:
        now = time.monotonic()
        with self._lock:
            hit = self._cache.get(spec.name)
            if hit and now < hit[0]:
                return hit[1]
        shards = self._fetch(spec)
        with self._lock:
            self._cache[spec.name] = (now + self._ttl, shards)
        return shards

    def invalidate(self, name: str) -> None:
        with self._lock:
            self._cache.pop(name, None)

    @staticmethod
    def _fetch(spec: DatasetSpec) -> set[int]:
        # 路径模板 -> 目录(glob 部分):'base/v1/data/shard-{n:03d}.parquet' -> 'base/v1/data'
        directory = spec.path.split("shard-")[0].rstrip("/")
        url = f"https://huggingface.co/api/datasets/{spec.repo}/tree/main/{directory}"
        shards: set[int] = set()
        pattern = re.compile(re.escape(directory) + r"/shard-(\d{3})\.parquet$")
        with httpx.Client(timeout=30.0, follow_redirects=True) as client:
            while url:
                resp = client.get(url)
                resp.raise_for_status()
                for item in resp.json():
                    m = pattern.search(item.get("path", ""))
                    if m:
                        shards.add(int(m.group(1)))
                # 树 API 按页返回;Link 头带下一页
                url = resp.links.get("next", {}).get("url")
        return shards
