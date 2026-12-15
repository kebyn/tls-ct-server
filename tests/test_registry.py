"""注册器单元测试:视图命名、URL 生成、表白名单完整性。"""

from app.registry import REGISTRY, all_view_names, get_spec


def test_registry_contents():
    assert set(REGISTRY) == {"tls-ct", "tls-ct-meta"}


def test_view_names():
    spec = get_spec("tls-ct")
    assert spec.view_all() == "tls_ct_all"
    assert spec.view_shard(185) == "tls_ct_shard_185"
    meta = get_spec("tls-ct-meta")
    assert meta.view_all() == "tls_ct_meta_all"
    assert meta.view_shard(27) == "tls_ct_meta_shard_027"


def test_urls():
    spec = get_spec("tls-ct")
    assert spec.shard_url(7) == "hf://datasets/miniopendata/tls-ct/base/v1/data/shard-007.parquet"
    assert spec.glob_url() == "hf://datasets/miniopendata/tls-ct/base/v1/data/shard-*.parquet"
    meta = get_spec("tls-ct-meta")
    assert meta.shard_url(27) == "hf://datasets/miniopendata/tls-ct-meta/data/shard-027.parquet"


def test_allowlist_covers_all_views():
    names = all_view_names()
    # tls-ct: 1 个 _all + 256 个分片;meta: 1 + 64
    assert len([n for n in names if n.startswith("tls_ct_shard_")]) == 256
    assert len([n for n in names if n.startswith("tls_ct_meta_shard_")]) == 64
    assert "tls_ct_all" in names and "tls_ct_meta_all" in names


def test_unknown_dataset():
    try:
        get_spec("nope")
        raise AssertionError("应当抛 KeyError")
    except KeyError:
        pass
