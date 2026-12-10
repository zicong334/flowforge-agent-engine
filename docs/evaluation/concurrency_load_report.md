# 离线高并发压测报告（SSE / 审批竞态 / 幂等重放）

零外部 API（offline mock provider，固定种子 20261210），本机真实 uvicorn 服务 + 50 并发线程实测。
复跑：`python -X utf8 benchmarks/concurrency_load_bench.py`；
原始逐线程数据：[concurrency_load_report.json](concurrency_load_report.json)（含 git_sha 绑定）。

## 结果（本机实测）

| 波次 | 并发 | 不变量 | 延迟 P50 / P95 / P99 (ms) | 墙钟 |
|---|---:|---|---|---:|
| wave_a SSE 长连接读者 | 50 | 50/50 从首个 seq 连续重放到 `end`，run 终态 SUCCEEDED | 402 / 415 / 455（收全） | 0.48 s |
| wave_b 同 approval 决策竞态（批准/驳回混砸） | 30 | **恰好 1 胜者，29 个 409**，终态唯一 SUCCEEDED | 55 / 64 / 65 | 0.08 s |
| wave_c 同幂等键并发重放 | 50 | **副作用恰 1 次、账本恰 1 行、49 路去重共享、键唯一** | 239 / 782 / 997 | 1.10 s |

要点：

1. SSE 通道对 50 个并发读者完整可重放：每个读者都拿到从首个序号开始的连续事件流直到 `end`，
   无跳号、无丢尾（hub 有界缓冲 + 数据库快照兜底的行为在并发读者下成立）。
2. 审批决策的原子单胜者在 HTTP 层复现：`ConcurrentApprovalError → 409` 恰 29 次，无一漏防。
3. 幂等护栏在 50 路同键并发下只放行一次副作用，其余全部 `deduplicated` 共享同一结果行；
   等待方 P99≈1s 是轮询间隔与首写者副作用时长的合成，非缺陷。
4. 所有数字来自脚本终端原始输出与 JSON 工件；延迟为单次本机观测，不同机器会漂移。
