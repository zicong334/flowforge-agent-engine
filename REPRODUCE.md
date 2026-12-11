# FlowForge 零 API Key 一键复算手册

> 所有步骤均使用离线确定性 mock provider，无需配置任何 LLM API Key。

## 1. 全量单测与验收门

```bash
python hygiene.py
python -m pytest -q
python -m eval.gen_cases --check
python -m eval.run_benchmark
python -m eval.ablation
python acceptance.py
```

## 2. 缓存、并发与冷/热压测

```bash
# 缓存与 fail-open 单测（无本地 Redis 也可全绿）
python -m pytest tests/test_cache.py -v

# 若本地或 CI 已启动 Redis 7：
# export REDIS_URL=redis://127.0.0.1:6379/0
python benchmarks/concurrency_load_bench.py
```

## 3. Docker 全栈启动（需本机安装 Docker）

```bash
docker compose up --build -d
curl -fsS http://127.0.0.1:8000/health
```
