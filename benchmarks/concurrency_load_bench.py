"""FlowForge 离线高并发压测（零外部 LLM API 依赖，mock provider）。

场景（确定性、可复现）：
- wave_a: 50 并发 GET /api/runs/{id}/events 建立 SSE 长连接，中途放行审批令 run 终结，
  验证每个读者从首个 seq 起完整重放 + 尾随到 end 事件；记录建连/收全延迟 P50/P95/P99。
- wave_b: 30 并发 POST 同一 approval 决策（批准/驳回混砸），验证 409 防重：恰好 1 胜者。
- wave_c: 50 线程同幂等键并发重放（进程内 IdempotencyGuard，副作用带确定性抖动），
  验证账本 1 行、副作用 1 次、全员共享同一结果。

用法：python -X utf8 benchmarks/concurrency_load_bench.py
退出码 0 = 三条不变量全部成立；1 = 任一被破坏（如实报告）。
报告落盘 docs/evaluation/concurrency_load_report.json，禁止手改。
"""
from __future__ import annotations

import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

N_SSE = 50
N_APPROVAL = 30
N_REPLAY = 50
SEED = 20261210
REPORT_PATH = ROOT / "docs" / "evaluation" / "concurrency_load_report.json"


def _git_rev() -> str:
    proc = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=str(ROOT), capture_output=True, text=True, timeout=5
    )
    return proc.stdout.strip() if proc.returncode == 0 else ""


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _percentile(values: List[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round(q / 100 * (len(ordered) - 1))))
    return round(ordered[idx], 2)


def _latency_stats(values: List[float]) -> Dict[str, float]:
    return {
        "p50": _percentile(values, 50),
        "p95": _percentile(values, 95),
        "p99": _percentile(values, 99),
        "max": round(max(values), 2) if values else 0.0,
        "n": len(values),
    }


def start_server(tmpdir: str) -> subprocess.Popen:
    port = _free_port()
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", "api.main:app",
            "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning",
        ],
        cwd=str(ROOT),
        env={
            **os.environ,
            "FLOWFORGE_DATA_DIR": tmpdir,
            "FLOWFORGE_PROVIDER": "mock",
            "PYTHONPATH": str(ROOT),
            "PYTHONIOENCODING": "utf-8",
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    return proc, port


def wait_healthy(client, proc) -> None:
    deadline = time.time() + 45
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early: {proc.stdout.read()[-1500:]}")
        try:
            if client.get("/health").status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.4)
    raise RuntimeError("server not healthy in 45s")


def wave_a_sse(http, rng: random.Random) -> Dict[str, Any]:
    run = http.post(
        "/api/runs",
        json={
            "workflow_id": "canary_rollout_high_risk",
            "inputs": {"env": "prod", "version": "load-a"},
            "mode": "async",
        },
    ).json()
    run_id = run["run_id"]
    for _ in range(100):
        row = http.get(f"/api/runs/{run_id}").json()
        if row["status"] == "WAITING_APPROVAL":
            break
        time.sleep(0.1)
    approval_id = next(
        a["approval_id"]
        for a in http.get(f"/api/runs/{run_id}/approvals").json()["approvals"]
        if a["status"] == "PENDING"
    )

    stats: List[Dict[str, Any]] = []
    lock = threading.Lock()

    def reader(i: int) -> None:
        connect_ms = 0.0
        events: List[int] = []
        got_end = False
        t0 = time.perf_counter()
        try:
            with http.stream("GET", f"/api/runs/{run_id}/events", timeout=60.0) as resp:
                connect_ms = (time.perf_counter() - t0) * 1000
                assert resp.status_code == 200
                current_event = ""
                for line in resp.iter_lines():
                    if line.startswith("event:"):
                        current_event = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        payload = line.split(":", 1)[1].strip()
                        if current_event == "end":
                            got_end = True
                            break
                        try:
                            obj = json.loads(payload)
                            if isinstance(obj, dict) and "seq" in obj:
                                events.append(int(obj["seq"]))
                        except (ValueError, TypeError):
                            pass
        except Exception as exc:  # noqa: BLE001
            with lock:
                stats.append({"thread": i, "error": f"{type(exc).__name__}: {exc}"[:160]})
            return
        with lock:
            stats.append(
                {
                    "thread": i,
                    "connect_ms": round(connect_ms, 2),
                    "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                    "events": len(events),
                    "seq_monotonic": all(b - a == 1 for a, b in zip(events, events[1:])),
                    "from_first_seq": bool(events) and events[0] == 1,
                    "got_end": got_end,
                }
            )

    t_wall0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=N_SSE) as pool:
        futures = [pool.submit(reader, i) for i in range(N_SSE)]
        dec = http.post(
            f"/api/runs/{run_id}/approvals/{approval_id}",
            json={"decision": "APPROVED", "actor": "load-bench", "comment": "wave_a release"},
        )
        for f in futures:
            f.result()
    ok = [s for s in stats if "error" not in s]
    return {
        "name": "wave_a_sse_50_readers",
        "concurrency": N_SSE,
        "approval_status": dec.status_code,
        "readers_ok": len(ok),
        "readers_errors": [s for s in stats if "error" in s],
        "all_got_end": all(s["got_end"] for s in ok) if ok else False,
        "all_seq_monotonic_from_first": all(s["seq_monotonic"] and s["from_first_seq"] for s in ok) if ok else False,
        "events_per_reader_min": min((s["events"] for s in ok), default=0),
        "connect_ms": _latency_stats([s["connect_ms"] for s in ok]),
        "total_ms": _latency_stats([s["total_ms"] for s in ok]),
        "wall_s": round(time.perf_counter() - t_wall0, 3),
        "final_run_status": http.get(f"/api/runs/{run_id}").json()["status"],
    }


def wave_b_approval_race(http) -> Dict[str, Any]:
    run = http.post(
        "/api/runs",
        json={
            "workflow_id": "canary_rollout_high_risk",
            "inputs": {"env": "prod", "version": "load-b"},
            "mode": "async",
        },
    ).json()
    run_id = run["run_id"]
    for _ in range(100):
        row = http.get(f"/api/runs/{run_id}").json()
        if row["status"] == "WAITING_APPROVAL":
            break
        time.sleep(0.1)
    approval_id = next(
        a["approval_id"]
        for a in http.get(f"/api/runs/{run_id}/approvals").json()["approvals"]
        if a["status"] == "PENDING"
    )

    outcomes: List[Dict[str, Any]] = []
    lock = threading.Lock()
    barrier = threading.Barrier(N_APPROVAL)

    def racer(i: int) -> None:
        decision = "APPROVED" if i % 2 == 0 else "REJECTED"
        barrier.wait()
        t0 = time.perf_counter()
        resp = http.post(
            f"/api/runs/{run_id}/approvals/{approval_id}",
            json={"decision": decision, "actor": f"racer-{i}", "comment": "wave_b"},
        )
        with lock:
            outcomes.append(
                {
                    "thread": i,
                    "decision": decision,
                    "status": resp.status_code,
                    "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                }
            )

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=N_APPROVAL) as pool:
        for f in [pool.submit(racer, i) for i in range(N_APPROVAL)]:
            f.result()
    final = http.get(f"/api/runs/{run_id}").json()["status"]
    winners = [o for o in outcomes if o["status"] == 200]
    conflicts = [o for o in outcomes if o["status"] == 409]
    other = [o for o in outcomes if o["status"] not in (200, 409)]
    return {
        "name": "wave_b_approval_30_race",
        "concurrency": N_APPROVAL,
        "winners": len(winners),
        "winning_decision": winners[0]["decision"] if winners else None,
        "conflicts_409": len(conflicts),
        "unexpected": other,
        "final_run_status": final,
        "latency_ms": _latency_stats([o["latency_ms"] for o in outcomes]),
        "wall_s": round(time.perf_counter() - t0, 3),
    }


def wave_c_idempotency_replay() -> Dict[str, Any]:
    import asyncio

    from engine.factory import build_engine
    from guards.idempotency import IdempotencyGuard

    workdir = tempfile.mkdtemp(prefix="flowforge-replay-", dir=str(ROOT / ".tmp"))
    built = build_engine(Path(workdir), provider_kind="mock")
    guard = IdempotencyGuard(built.store, wait_timeout=20.0, poll_interval=0.02)
    rng = random.Random(SEED)

    side_effects = []
    outcomes: List[Dict[str, Any]] = []
    lock = threading.Lock()
    barrier = threading.Barrier(N_REPLAY)

    async def side_effect() -> Dict[str, Any]:
        delay = rng.uniform(0.05, 0.2)
        await asyncio.sleep(delay)
        with lock:
            side_effects.append(delay)
        return {"ticket_id": "CHG-LOAD"}

    def racer(i: int) -> None:
        async def run() -> None:
            barrier.wait()
            t0 = time.perf_counter()
            outcome = await guard.run(
                run_id="load-replay",
                node_id="change",
                action_name="create_change_ticket",
                params={"title": "load"},
                fn=side_effect,
            )
            with lock:
                outcomes.append(
                    {
                        "thread": i,
                        "key": outcome.idempotency_key,
                        "executed": bool(outcome.executed),
                        "deduplicated": bool(outcome.deduplicated),
                        "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
                    }
                )

        asyncio.run(run())

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=N_REPLAY) as pool:
        for f in [pool.submit(racer, i) for i in range(N_REPLAY)]:
            f.result()

    rows = [
        r
        for r in built.store.list_actions("load-replay")
        if r["action_name"] == "create_change_ticket"
    ]
    executed = sum(1 for o in outcomes if o["executed"])
    built.store.close()
    built.service.close()
    shutil.rmtree(workdir, ignore_errors=True)
    return {
        "name": "wave_c_same_key_replay_50",
        "concurrency": N_REPLAY,
        "side_effect_executions": len(side_effects),
        "executed_threads": executed,
        "deduplicated_threads": sum(1 for o in outcomes if o["deduplicated"]),
        "unique_keys": len({o["key"] for o in outcomes}),
        "ledger_rows": len(rows),
        "latency_ms": _latency_stats([o["latency_ms"] for o in outcomes]),
        "wall_s": round(time.perf_counter() - t0, 3),
    }


class _InMemoryCacheBackend:
    def __init__(self) -> None:
        self._store: Dict[str, str] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> str | None:
        with self._lock:
            return self._store.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        with self._lock:
            self._store[key] = value
        return True


def wave_d_cache_cold_warm() -> Dict[str, Any]:
    import asyncio

    from engine.cache import CachedProvider
    from llm.mock import DeterministicMockProvider

    cases_path = ROOT / "data" / "eval" / "workflow_cases.jsonl"
    cases = [
        json.loads(line)
        for line in cases_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    backend_name = "in-memory-fallback"
    client: Any = _InMemoryCacheBackend()
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            import redis

            live = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=1.0)
            live.ping()
            client = live
            backend_name = "redis"
        except Exception:
            pass

    prefix = f"flowforge:bench:{SEED}:{int(time.time() * 1000)}:"
    provider = CachedProvider(
        DeterministicMockProvider(latency_ms=2.0),
        client=client,
        ttl=600,
        prefix=prefix,
        backend_name=backend_name,
    )

    async def run_pass() -> List[float]:
        latencies: List[float] = []
        for idx, case in enumerate(cases):
            cid = str(case.get("id") or f"case-{idx}")
            prompt = f"case={cid} workflow={case.get('workflow_id', '')} inputs={json.dumps(case.get('inputs', {}), sort_keys=True)}"
            t0 = time.perf_counter()
            await provider.complete(
                prompt,
                role="planner",
                schema="planner_plan",
                context={"goal": f"benchmark case {cid}"},
            )
            latencies.append((time.perf_counter() - t0) * 1000.0)
        return latencies

    t_cold0 = time.perf_counter()
    cold_lat = asyncio.run(run_pass())
    cold_wall = round(time.perf_counter() - t_cold0, 3)
    cold_hits = provider.hits
    cold_misses = provider.misses

    t_warm0 = time.perf_counter()
    warm_lat = asyncio.run(run_pass())
    warm_wall = round(time.perf_counter() - t_warm0, 3)
    warm_hits = provider.hits - cold_hits
    warm_misses = provider.misses - cold_misses
    n_cases = len(cases)

    return {
        "name": "wave_d_cache_cold_warm",
        "cases": n_cases,
        "cache_backend": backend_name,
        "cold_hits": cold_hits,
        "cold_misses": cold_misses,
        "cold_ms": _latency_stats(cold_lat),
        "cold_wall_s": cold_wall,
        "warm_hits": warm_hits,
        "warm_misses": warm_misses,
        "warm_hit_rate": round(warm_hits / n_cases, 4) if n_cases else 0.0,
        "warm_ms": _latency_stats(warm_lat),
        "warm_wall_s": warm_wall,
        "wall_diff_s": round(cold_wall - warm_wall, 3),
        "wall_s": round(cold_wall + warm_wall, 3),
    }


def main() -> int:
    import httpx

    tmpdir = tempfile.mkdtemp(prefix="flowforge-load-", dir=str(ROOT / ".tmp"))
    proc, port = start_server(tmpdir)
    report: Dict[str, Any] = {
        "project": "FlowForge Agent Engine",
        "git_sha": _git_rev(),
        "python": sys.version.split()[0],
        "provider": "offline mock",
        "seed": SEED,
        "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "waves": [],
    }
    try:
        http = httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30.0)
        wait_healthy(http, proc)
        rng = random.Random(SEED)
        wa = wave_a_sse(http, rng)
        wb = wave_b_approval_race(http)
        report["waves"].append(wa)
        report["waves"].append(wb)
        http.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)
    wc = wave_c_idempotency_replay()
    report["waves"].append(wc)
    wd = wave_d_cache_cold_warm()
    report["waves"].append(wd)

    invariants = {
        "sse_all_readers_completed": wa["readers_ok"] == N_SSE
        and not wa["readers_errors"]
        and wa["all_got_end"]
        and wa["all_seq_monotonic_from_first"],
        "approval_single_winner": wb["winners"] == 1 and wb["conflicts_409"] == N_APPROVAL - 1,
        "replay_one_execution_one_row": wc["side_effect_executions"] == 1
        and wc["executed_threads"] == 1
        and wc["deduplicated_threads"] == N_REPLAY - 1
        and wc["ledger_rows"] == 1
        and wc["unique_keys"] == 1,
        "cache_warm_hits_all": wd["cold_hits"] == 0 and wd["warm_hit_rate"] == 1.0,
    }
    report["invariants"] = invariants
    report["passed"] = all(invariants.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"passed": report["passed"], "invariants": invariants}, ensure_ascii=True, indent=2))
    for wave in report["waves"]:
        lat = wave.get("latency_ms") or wave.get("total_ms")
        print(f"{wave['name']}: wall={wave['wall_s']}s lat={lat}")
    print(f"report -> {REPORT_PATH.relative_to(ROOT)}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
