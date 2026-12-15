# tls-ct-server

DuckDB 远程查询 [miniopendata/tls-ct](https://huggingface.co/datasets/miniopendata/tls-ct)(全球 CT 证书透明度主表,123 亿行 / 2.12 TiB / 256 分片)与 [miniopendata/tls-ct-meta](https://huggingface.co/datasets/miniopendata/tls-ct-meta)(域名索引,73 亿行 / 64 分片)的 HTTP 服务。

全程 `hf://` 远程按需读取 Parquet 行组,无需下载数据集。

## 核心机制

### 分片路由(点查秒级的关键)

两个数据集都按"反转域名"物理排序(`www.google.com` → `moc.elgoog.www`,`linux.do` → `od.xunil`),
并按反转两级根域名哈希分片,因此**一个域名的全部行必然落在唯一分片**,直连单分片查询:

| 数据集 | 分片规则 | 分片数 | 已实测验证 |
|---|---|---|---|
| `tls-ct` | `md5(rev_root)` 首字节 | 256(0–255) | `www.google.com` → `md5('moc.elgoog')[0]=185` → shard-185(313 行全在此)✓ |
| `tls-ct-meta` | `abs(hash(rev_root)) % 64`(DuckDB `hash()`) | 64 | `google.com` → shard-027(*.google.com 144,267 行)✓ |

其中 `rev_root` = 反转域名前两段(`www.google.com` → `moc.elgoog`)。
服务端固定 **duckdb==2.0.1**(meta 的 `hash()` 路由与该实现绑定),启动时做自检点查,
失败自动降级为 `_all` 视图 + `rev_domain` 过滤(`/healthz` 可见 `routing_ok`)。

### 查询规则(重要)

- 过滤/查找一律用 **`rev_domain`**(排序键),才能触发行组裁剪:
  实测单分片按 `rev_domain` 点查 1.7s,按 `domain` 要 36s;
- 子域枚举用前缀区间:`rev_domain >= 'moc.elgoog.' AND rev_domain < 'moc.elgoog/'`;
- 主表 `domain` 列含通配符叶标签(`*.example.com`)与 IP/IPv6(零填充规范化形式);
- `ct_poison=true` 的行是 CT 预证书,统计"证书数"时需按 `cert_sha256` 去重。

## 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 版本、路由自检、分片上传情况、缓存统计 |
| GET | `/api/v1/datasets` | 已注册数据集 spec |
| GET | `/api/v1/schema?dataset=tls-ct` | 列名/类型 |
| GET | `/api/v1/lookup/domain?domain=www.google.com` | 域名全部证书明细(默认 `dataset=tls-ct`,可选 `tls-ct-meta`) |
| GET | `/api/v1/subdomains?root=google.com` | 子域枚举(`dataset`、`active_only`、`limit`) |
| POST | `/api/v1/sql` | 受护栏只读 SQL(`query`/`limit`/`offset`/`explain`) |
| POST | `/api/v1/jobs` | 慢 SQL 异步任务 `{"query": ...}` |
| GET | `/api/v1/jobs/{id}` · `.../result` | 状态/结果(分页) |
| DELETE | `/api/v1/jobs/{id}` | 取消(中断执行) |

## curl 示例

```bash
# 域名点查:实测 ~2.5s 返回 www.google.com 的 313 行(shard-185)
curl 'http://127.0.0.1:8000/api/v1/lookup/domain?domain=www.google.com&limit=5'

# 子域枚举(走 meta 索引,秒级)
curl 'http://127.0.0.1:8000/api/v1/subdomains?root=google.com&active_only=true&limit=5'

# 只读 SQL:单分片视图
curl -X POST http://127.0.0.1:8000/api/v1/sql -H 'content-type: application/json' \
  -d '{"query":"SELECT count(*) AS n FROM tls_ct_shard_185 WHERE rev_domain = '\''moc.elgoog.www'\''"}'
# -> {"columns":["n"],"rows":[[313]],...,"elapsed_s":0.2}

# 慢 SQL 走 job(全库聚合约 20s-数分钟)
curl -X POST http://127.0.0.1:8000/api/v1/jobs -H 'content-type: application/json' \
  -d '{"query":"SELECT issuer_org, count(*) AS certs FROM tls_ct_shard_000 GROUP BY issuer_org ORDER BY certs DESC"}'
# -> {"job_id":"75223b6cb5904896","status":"queued"}
curl http://127.0.0.1:8000/api/v1/jobs/75223b6cb5904896/result?limit=5
```

## SQL 护栏(/api/v1/sql 与 job 共用)

- 仅允许单条以 `SELECT`/`WITH` 开头的语句;注释与字面量被正确解析(注释剥除、字面量掩码后检查关键字,`WHERE col='set'` 不会误伤);
- 关键字黑名单:`INSERT/UPDATE/DELETE/CREATE/DROP/ALTER/COPY/ATTACH/INSTALL/LOAD/EXPORT/PRAGMA/CALL/SET/...` 及 `read_parquet/read_csv/glob`;
- **表白名单**:仅允许注册器生成的视图 `{dataset}_all` 与 `{dataset}_shard_{000..255}`(CTE 别名除外);
- 强制外层 `LIMIT`(默认 1000,硬上限 10000);
- 同步超时 30s(408 + 建议转 job),job 总超时 300s;
- `explain=true` 返回 DuckDB 计划(可看读取行数)。

## 慢 SQL 分类(选同步还是 job)

实测基准:单分片单列读取 14–36s;主表 256 分片、meta 64 分片。
**快路径(秒级)**:`rev_domain` 等值/前缀(路由单分片)、单分片视图任意查询、`count(*)`(仅读 footer)。

| 慢查询形态 | 示例 | 预估耗时 |
|---|---|---|
| 非排序键全库过滤 | `cert_sha256` / `spki_sha256` / `issuer_*` / `validation_level` / 时间范围 | 主表 10–60 分钟 |
| `domain` 过滤(应换 `rev_domain`) | `WHERE domain = 'www.google.com'` | 全库 20 分钟+ |
| 前导通配符 | `rev_domain LIKE '%google'` | 同全库扫 |
| TLD 级 / 跨根域聚合 | `*.com` 全部证书 | 10–60 分钟 |
| 全库 GROUP BY | 按 `issuer_org`/时间桶 | 15–60 分钟 |
| 高基数去重 / 分位数 | `count(DISTINCT spki_sha256)` | 30 分钟+ |
| `UNNEST(ct_sightings)` | 日志级分析 | 数小时级(先限定单分片或 `rev_domain`) |
| 跨数据集 JOIN | `tls_ct_all ⋈ tls_ct_meta_all` | 30 分钟+ |
| meta 全库非路由查询 | `meta_all WHERE issuer_sha256_prefix=x` | 5–20 分钟(已配 `memory_limit`+溢出) |

> 数据集作者将陆续发布五个专用索引数据集(域名维度为 tls-ct-meta);
> cert/spki/serial/issuer 等维度索引上线后,对应"非排序键全库过滤"类查询将转为秒级。
> 本服务采用声明式注册器(`app/registry.py` 的 `DatasetSpec`),新索引数据集只需追加一条配置。

## 运行

```bash
# 依赖:Python 3.11+(项目含 .venv)
uv venv .venv && uv pip install -r requirements.txt --python .venv/bin/python

# 开发
cp .env.example .env   # 可选,全部项有默认值
.venv/bin/python -m uvicorn app.main:app --port 8000

# 测试
.venv/bin/python -m pytest                      # 单元测试(离线)
.venv/bin/python -m pytest -m slow              # live 集成(真实访问 HF,约 2 分钟)
```

部署:见 `Dockerfile`(容器)与 `systemd/tls-ct-server.service`(主机部署,`install` 时替换路径)。
可选配置(全部环境变量,见 `.env.example`):`AUTH_TOKEN`(Bearer 认证)、
`RATE_LIMIT_PER_MIN/BURST`(每 IP 限流)、`POOL_SIZE/WORKERS`、`MEMORY_LIMIT`、
`MAX_ROWS/MAX_ROWS_HARD`、`SQL_SYNC_TIMEOUT_S/QUERY_TIMEOUT_S`、`CACHE_TTL`、`SELF_CHECK`。

## CI 与发布(GitHub Actions)

`.github/workflows/ci.yml`:

- **push / PR** → 离线单元测试(`pip install -r requirements.lock` + `pytest`);
- **push 到 main** → 测试通过后构建 `linux/amd64` 镜像并发布到
  `ghcr.io/kebyn/tls-ct-server`(标签 `latest` + `sha-<短sha>`),`GITHUB_TOKEN` 免密推送。

拉取已发布镜像:

```bash
docker pull ghcr.io/kebyn/tls-ct-server:latest
docker run -p 8000:8000 ghcr.io/kebyn/tls-ct-server:latest
```

## 可复现构建

- `requirements.lock`:全部依赖精确版本(由 `uv pip freeze` 从测试通过的环境生成),
  Docker 镜像与 CI 测试均按 lock 安装;`requirements.txt` 仅作人类可读声明;
- 基础镜像按 digest 锁定(`Dockerfile` 内 `python:3.12-slim@sha256:...`);
- 等级为**版本可复现**:同一 commit 构建永远得到相同基础镜像与依赖集合;
  字节级 bit-for-bit 不承诺(镜像 config 与 `.pyc` 含构建时间戳);
- 依赖升级流程:改 `requirements.txt` → 重建 venv 并 freeze 新 lock → 跑全部测试
  (含 `pytest -m slow`)→ 提交两者。

## 已知限制(构建相关)

- 覆盖率快照 2026-12-01:static_ct 80.34%、rfc6962 17.9%(Google 系日志部分处理),统计有偏;
  证书由 `first_ct_timestamp_ms`、`ct_sightings` 提供 CT 日志视角明细。
- 主表 256 分片(2026-12-14 已全部上传);若点查命中未上传分片,返回 503 + 缺失清单(见 `/healthz`)。
- IPv6 以数据集存储形式(零填充规范化)匹配;`localhost` 类单标签域名按整串反转规则路由。
- job 结果与查询缓存在进程内存(快照式数据集,点查缓存 TTL 默认 60s)。

## 项目结构

```
app/
├── main.py        # FastAPI 路由、中间件(认证/限流)、异常映射
├── config.py      # pydantic-settings 配置
├── registry.py    # 声明式数据集注册器 + HF 文件树分片目录(识别未上传分片)
├── engine.py      # DuckDB 连接池、懒视图、SQL 护栏、watchdog 超时、类型转换
├── revdns.py      # rev_domain / rev_root / MD5 路由 / 前缀区间(纯函数)
├── jobs.py        # 慢 SQL worker 队列(提交/轮询/取消)
├── cache.py       # TTL+LRU 缓存
└── models.py      # pydantic 模型
tests/             # 单元(离线)+ live(真实 HF,-m slow)
```
