# FlowForge 评测报告 / Benchmark Report

- 生成时间 / generated: 2026-12-10T15:45:31
- 评测后端 / provider: openai-compatible
- 运行模式 / mode: real-llm-stratified-3x
- 用例总数 / cases: **30**
- 端到端通过率 / end-to-end pass rate: **96.67%** (29/30)
- 工作流真实成功率 / workflow success rate: **66.67%** （其余用例按设计必须失败、回滚或被审批拦截，因此不存在虚假的 100%）
- 抽样方式 / sampling: 跨 6 个场景分层确定性抽样，每场景 5 条，共 30 条

## 1. 核心指标

| 指标 | 数值 | 样本 |
| --- | --- | --- |
| 条件路由准确率 | 100.00% | 6 |
| 重试恢复率 | 100.00% | 2 |
| 重试耗尽识别率 | 100.00% | 2 |
| 不可重试错误快失败准确率 | 100.00% | 6 |
| Schema 自愈成功率 | 100.00% | 3 |
| 幻觉动作修复率 | 100.00% | 1 |
| 回滚成功率 | 100.00% | 7 |
| 补偿失败判定准确率 | 100.00% | 1 |
| 审批拦截率 | 100.00% | 5 |
| 幂等去重率 | 100.00% | 2 |
| 节点耗时 P50 / P95 | 4.282 ms / 4447.962 ms | 124 个节点 |
| 单用例耗时 P50 / P95 | 3659.618 ms / 10859.972 ms | 30 |
| LLM 总 Token | 32290 | 30 |

## 2. 用例构成与硬边界占比

| 口径 | 数量 | 占比 |
| --- | --- | --- |
| 硬边界用例（引擎必须不能报成功） | 6 | 20.00% |
| 故障注入用例 | 15 | 50.00% |
| 两者并集 | 16 | 53.33% |

硬边界占比目标区间为 20%-25%，当前 20.00%。

## 3. 分场景结果

| 场景 | 用例数 | 通过 | 通过率 | 运行成功数 | P95 耗时 |
| --- | --- | --- | --- | --- | --- |
| approval_idempotency | 5 | 5 | 100.00% | 4 | 2844.542 ms |
| conditional_routing | 5 | 5 | 100.00% | 5 | 6990.513 ms |
| dag_parallel_critic | 5 | 4 | 80.00% | 5 | 11075.807 ms |
| llm_schema_healing | 5 | 5 | 100.00% | 4 | 6802.343 ms |
| saga_compensation | 5 | 5 | 100.00% | 0 | 4448.906 ms |
| transient_fault | 5 | 5 | 100.00% | 2 | 2186.444 ms |

## 4. 失败与边界案例拆解

| 用例 | 场景 | 期望边界 | 实际状态 | 失败原因 | 根因分析 |
| --- | --- | --- | --- | --- | --- |
| S1-006 | dag_parallel_critic | - | SUCCEEDED | node rollout action result['version'] expected 'v3', got 'v2' | 下游动作参数取自真实 Worker 输出的 params，真实模型给出的参数结构与离线确定性 mock 不同，模板取值因此落空 |

### 4.1 硬边界用例（引擎必须不能报成功）

（审批类用例的『期望终态』是审批前的状态，『实际终态』是裁决后的最终状态）

| 用例 | 场景 | 期望终态 | 实际终态 | 裁决前状态 | 判定 | 补偿笔数 | 人工介入 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| S5-009 | approval_idempotency | WAITING_APPROVAL | ROLLED_BACK | WAITING_APPROVAL | 符合预期 | 1 | 0 |
| S6-013 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S4-017 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 2 | 1 |
| S3-009 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |
| S3-013 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 1 | 0 |
| S3-017 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |

### 4.2 故障注入用例

| 用例 | 场景 | 期望终态 | 实际终态 | 判定 |
| --- | --- | --- | --- | --- |
| S6-001 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-004 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-007 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-010 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S4-001 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-005 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-009 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-013 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S3-001 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-005 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |

### 4.3 真实 Critic 判定记录（路由断言按实际判定校准）

真实模型不会背出离线 mock 写死的分支，因此 real-llm 模式下路由断言校验的是『实际执行的分支与真实 Critic 产出的 approved / score 严格一致』。

| 用例 | Critic 节点 | approved | score | 判定应走分支 | 实际执行分支 |
| --- | --- | --- | --- | --- | --- |
| S2-001 | review | False | 0.35 | branch_b | branch_b |
| S2-005 | review | False | 0.35 | branch_a | branch_a |
| S2-009 | review | False | 0.2 | branch_b | branch_b |
| S2-013 | review | False | 0.35 | branch_b | branch_b |
| S2-017 | review | False | 0.2 | branch_low | branch_low |
| S1-016 | review | True | 0.62 | release | release |

## 4.5 多轮稳定性（3 轮重复批次）

- 逐轮端到端通过率：93.33%, 96.67%, 96.67%；均值 ± σ = **95.56% ± 1.57 pp**；最低单轮 93.33%
- 用例稳定性（k-of-3）：**28 例全轮通过 / 1 例不稳定 / 1 例全轮失败**
- 不稳定用例：S1-021
- LLM **自发错误率**（未注入故障的节点上首轮输出即不合契约，含修复预算耗尽的硬失败）：**1.31%**（2/153）
- 自发错误**修复恢复率**（回灌错误后该节点仍跑通）：**100.00%**（2/2）
- 全部轮次 Token 合计：93525；按 $0.2/1M tokens 混合计价估算 ≈ **$0.0187**
- 口径：主报告表格与失败明细属于**最后一轮**；逐轮差异只在这里以 k-of-N 稳定性呈现，自发错误统计跨全部轮次合并（注入故障的节点已剔除，不与脚本化故障混算）。

## 5. 指标口径说明

- **端到端通过率**：每条用例的断言（运行状态、节点状态、补偿顺序、幂等副作用计数等）全部满足才算通过。评测脚本遇到未实现的断言键会直接判失败，不会静默跳过。
- **工作流真实成功率**：运行最终状态为 SUCCEEDED 的比例。其余用例按设计必须失败 / 回滚 / 被审批拦截，所以该值天然小于 100%，用于避免自欺欺人的满分。
- **硬边界用例**：引擎必须**不能**报成功的一类用例（不可恢复错误、不可逆动作、补偿失败、审批驳回、不可自愈的 Schema 违例）。占比控制在 20%-25%，确保评测集不是清一色的 happy path。
- **故障注入用例**：通过确定性故障注入器制造网络/限流/服务端错误、补偿失败、畸形 JSON、幻觉动作名等故障的用例。
- **不可重试错误快失败准确率**：注入了不可重试故障（业务违例 / 参数非法 / 鉴权失败）的节点，必须一次都不重试并以不可重试错误类型失败的比例。
- **Schema 自愈成功率 / 幻觉动作修复率**：注入了畸形 JSON、缺字段或幻觉动作名的节点，最终被修复并成功的比例。
- **real-llm 条件路由准确率**：分支不再与离线 mock 的写死分支比对，而是校验『实际执行的分支集合 == 真实 Critic 判定使能的条件分支集合』；无任何分支被执行直接判失败。

---

由 eval/run_benchmark.py 自动生成。
