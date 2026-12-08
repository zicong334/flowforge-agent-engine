# FlowForge 评测报告 / Benchmark Report

- 生成时间 / generated: 2026-12-08T15:50:27
- 评测后端 / provider: deterministic-mock
- 运行模式 / mode: offline
- 用例总数 / cases: **121**
- 端到端通过率 / end-to-end pass rate: **100.00%** (121/121)
- 工作流真实成功率 / workflow success rate: **66.12%** （其余用例按设计必须失败、回滚或被审批拦截，因此不存在虚假的 100%）

## 1. 核心指标

| 指标 | 数值 | 样本 |
| --- | --- | --- |
| 条件路由准确率 | 100.00% | 25 |
| 重试恢复率 | 100.00% | 11 |
| 重试耗尽识别率 | 100.00% | 6 |
| 不可重试错误快失败准确率 | 100.00% | 26 |
| Schema 自愈成功率 | 100.00% | 9 |
| 幻觉动作修复率 | 100.00% | 2 |
| 回滚成功率 | 100.00% | 23 |
| 补偿失败判定准确率 | 100.00% | 5 |
| 审批拦截率 | 100.00% | 20 |
| 幂等去重率 | 100.00% | 7 |
| 节点耗时 P50 / P95 | 4.558 ms / 24.039 ms | 504 个节点 |
| 单用例耗时 P50 / P95 | 36.599 ms / 341.713 ms | 121 |
| LLM 总 Token | 34327 | 121 |

## 2. 用例构成与硬边界占比

| 口径 | 数量 | 占比 |
| --- | --- | --- |
| 硬边界用例（引擎必须不能报成功） | 26 | 21.49% |
| 故障注入用例 | 59 | 48.76% |
| 两者并集 | 63 | 52.07% |

硬边界占比目标区间为 20%-25%，当前 21.49%。

## 3. 分场景结果

| 场景 | 用例数 | 通过 | 通过率 | 运行成功数 | P95 耗时 |
| --- | --- | --- | --- | --- | --- |
| approval_idempotency | 20 | 20 | 100.00% | 16 | 378.138 ms |
| conditional_routing | 20 | 20 | 100.00% | 20 | 647.638 ms |
| dag_parallel_critic | 25 | 25 | 100.00% | 25 | 371.544 ms |
| llm_schema_healing | 16 | 16 | 100.00% | 11 | 355.668 ms |
| saga_compensation | 20 | 20 | 100.00% | 0 | 362.455 ms |
| transient_fault | 20 | 20 | 100.00% | 8 | 341.713 ms |

## 4. 失败与边界案例拆解

本次运行没有失败用例。

### 4.1 硬边界用例（引擎必须不能报成功）

（审批类用例的『期望终态』是审批前的状态，『实际终态』是裁决后的最终状态）

| 用例 | 场景 | 期望终态 | 实际终态 | 裁决前状态 | 判定 | 补偿笔数 | 人工介入 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| S3-009 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |
| S3-010 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |
| S3-011 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 1 | 0 |
| S3-012 | transient_fault | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S3-013 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 1 | 0 |
| S3-014 | transient_fault | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S3-015 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |
| S3-016 | transient_fault | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S3-017 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 2 | 0 |
| S3-018 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 1 | 0 |
| S3-019 | transient_fault | ROLLED_BACK | ROLLED_BACK | ROLLED_BACK | 符合预期 | 1 | 0 |
| S3-020 | transient_fault | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S4-015 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 2 | 1 |
| S4-016 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 2 | 1 |
| S4-017 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 2 | 1 |
| S4-018 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 2 | 1 |
| S4-020 | saga_compensation | COMPENSATION_FAILED | COMPENSATION_FAILED | COMPENSATION_FAILED | 符合预期 | 1 | 1 |
| S5-007 | approval_idempotency | WAITING_APPROVAL | ROLLED_BACK | WAITING_APPROVAL | 符合预期 | 1 | 0 |
| S5-008 | approval_idempotency | WAITING_APPROVAL | ROLLED_BACK | WAITING_APPROVAL | 符合预期 | 1 | 0 |
| S5-009 | approval_idempotency | WAITING_APPROVAL | ROLLED_BACK | WAITING_APPROVAL | 符合预期 | 1 | 0 |
| S5-010 | approval_idempotency | WAITING_APPROVAL | ROLLED_BACK | WAITING_APPROVAL | 符合预期 | 1 | 0 |
| S6-012 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S6-013 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S6-014 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S6-015 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |
| S6-016 | llm_schema_healing | FAILED | FAILED | FAILED | 符合预期 | 0 | 0 |

### 4.2 故障注入用例

| 用例 | 场景 | 期望终态 | 实际终态 | 判定 |
| --- | --- | --- | --- | --- |
| S1-002 | dag_parallel_critic | SUCCEEDED | SUCCEEDED | 符合预期 |
| S1-004 | dag_parallel_critic | SUCCEEDED | SUCCEEDED | 符合预期 |
| S1-010 | dag_parallel_critic | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-001 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-002 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-003 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-004 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-005 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-006 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-007 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S3-008 | transient_fault | SUCCEEDED | SUCCEEDED | 符合预期 |
| S4-001 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-002 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-003 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-004 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-005 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-006 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-007 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-008 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-009 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-010 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-011 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-012 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-013 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-014 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S4-019 | saga_compensation | ROLLED_BACK | ROLLED_BACK | 符合预期 |
| S6-001 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-002 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-003 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-004 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-005 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-006 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-007 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-008 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-009 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-010 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |
| S6-011 | llm_schema_healing | SUCCEEDED | SUCCEEDED | 符合预期 |

## 5. 指标口径说明

- **端到端通过率**：每条用例的断言（运行状态、节点状态、补偿顺序、幂等副作用计数等）全部满足才算通过。评测脚本遇到未实现的断言键会直接判失败，不会静默跳过。
- **工作流真实成功率**：运行最终状态为 SUCCEEDED 的比例。其余用例按设计必须失败 / 回滚 / 被审批拦截，所以该值天然小于 100%，用于避免自欺欺人的满分。
- **硬边界用例**：引擎必须**不能**报成功的一类用例（不可恢复错误、不可逆动作、补偿失败、审批驳回、不可自愈的 Schema 违例）。占比控制在 20%-25%，确保评测集不是清一色的 happy path。
- **故障注入用例**：通过确定性故障注入器制造网络/限流/服务端错误、补偿失败、畸形 JSON、幻觉动作名等故障的用例。
- **不可重试错误快失败准确率**：注入了不可重试故障（业务违例 / 参数非法 / 鉴权失败）的节点，必须一次都不重试并以不可重试错误类型失败的比例。
- **Schema 自愈成功率 / 幻觉动作修复率**：注入了畸形 JSON、缺字段或幻觉动作名的节点，最终被修复并成功的比例。

---

由 eval/run_benchmark.py 自动生成。
