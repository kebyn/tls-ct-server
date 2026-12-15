# 可复现构建:基础镜像按 digest 锁定(升级时更新此 digest 并重跑测试)
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

WORKDIR /srv

COPY requirements.lock ./
RUN pip install --no-cache-dir -r requirements.lock
# 预热 DuckDB httpfs 扩展(运行时 hf:// 远程读取需要;失败不阻断构建)
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')" || true

COPY app ./app

ENV PYTHONUNBUFFERED=1
EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
