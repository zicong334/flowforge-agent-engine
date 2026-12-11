# FlowForge Agent Engine

![CI](https://github.com/zicong334/flowforge-agent-engine/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![License](https://img.shields.io/badge/license-MIT-green)

> 多 Agent 工作流编排与动作执行引擎 —— 面向「企业研发发布变更与故障自动止损」的可落地编排内核。
>
> 关键词：**DAG 编排 / 可靠动作执行 / Saga 补偿回滚 / 人机审批门禁 / 幂等与断点续跑 / SSE 事件流 / Docker + Redis 缓存**

## 30 秒验证表（能力 ↔ 证据文件 ↔ 复算命令）

**144 项测试 · 4 道验收门 · CI 覆盖 Python 3.11/3.12/3.13 + Redis 7 · 三路并发压测 + 冷/热缓存对照**

| 能力 | 证据文件 | 一条命令复算 |
|---|---|---|
| 144 项测试 + 4 道验收门 | `tests/`、`acceptance.py` | `python -m pytest -q` / `python acceptance.py` |
| 评测负控：关掉任一护栏必须翻红 | `eval/ablation.py` | `python -m eval.ablation` |
| 121 例离线确定性 benchmark | `eval/`、`.github/workflows/ci.yml` | `python -m eval.run_benchmark` |
| Saga 逆序补偿 + 幂等租约 CAS + 审批单赢家 | `engine/`、`tests/test_idempotency_concurrency.py` | `python -m pytest tests/test_idempotency_concurrency.py -v` |
| Docker 容器化 + Redis LLM 缓存（fail-open） | `Dockerfile`、`docker-compose.yml`、`engine/cache.py`、`tests/test_cache.py` | `python -m pytest tests/test_cache.py -v` / `docker compose up` |
| 事件级 SSE + 202 异步 + 并发/冷热压测 | `api/main.py`、`benchmarks/concurrency_load_bench.py` → `docs/evaluation/concurrency_load_report.json` | `python benchmarks/concurrency_load_bench.py` |

> **边界与未做**：本地默认使用 mock 后端 + 本地 uvicorn 演示闭环，**无生产流量或真实企业客户**；当前已实现事件级 SSE，**未实现 LLM token 级流式输出**；本地无 Docker Desktop 时冷/热缓存压测自动回退至进程内后端并如实标注 `cache_backend`。完整复算命令见 [REPRODUCE.md](REPRODUCE.md)。

本项目不是又一套客服 RAG 或 Text-to-SQL 演示。它解决的是一个更硬的问题：
**当一次变更发布由多个 Agent 协同触发、其中几步会产生真实副作用、且中途可能失败时，
如何保证「不重复发副作用、不漏回滚、不静默失败、人工决策可追溯」。**

---

## 1. 它到底解决什么

一次生产发布通常长这样：

```text
Planner 拆解计划  ->  Worker 生成动作参数  ->  Critic 风险复核
        ->  并行预检（2 个服务）
        ->  创建变更单      (副作用 1)
        ->  调整灰度流量    (副作用 2)
        ->  人工审批门禁    (可能驳回)
        ->  触发发布        (副作用 3, 高危)
        ->  审计归档        (副作用 4, 不可逆)
```

四个真实痛点，本项目逐一给出工程解法：

| 痛点 | 本项目的机制 | 代码位置 |
| --- | --- | --- |
| 多 Agent 编排容易写成 if-else 泥潭 | 声明式 DSL + 静态校验的 DAG | `engine/dsl.py`、`engine/dag.py` |
| 重试会把变更单开两次 | 幂等键 + SQLite 唯一索引 | `guards/idempotency.py` |
| 失败后副作用残留在线上 | 按真实提交顺序逆序补偿的 Saga | `guards/saga.py` |
| 高危动作需要人工把关且不能重复点 | 审批门禁 + 原子裁决 | `guards/approval.py` |
| 进程崩了要能接着跑 | 状态机 + SQLite WAL + 幂等续跑 | `engine/store.py`、`engine/runner.py` |

---

## 2. 架构

```mermaid
flowchart LR
    subgraph Client[客户端]
        UI[单页监控台 ui/index.html]
        CLI[CLI engine/cli.py]
    end

    subgraph API[api/main.py]
        H[FastAPI 路由]
    end

    subgraph Engine[编排内核 engine/]
        R[runner.py 就绪层调度]
        D[dag.py 静态校验]
        S[dsl.py JSON/YAML DSL]
        ST[store.py SQLite WAL]
    end

    subgraph LLM[llm/]
        P1[DeterministicMockProvider 离线确定性]
        P2[OpenAICompatibleProvider 真实模型]
    end

    subgraph Guards[护栏 guards/]
        G1[idempotency 幂等去重]
        G2[retry 退避 + 熔断]
        G3[saga 逆序补偿]
        G4[approval 人工门禁]
    end

    subgraph Actions[业务动作 actions/]
        A[3 组正逆动作对 + 只读预检 + 不可逆动作 + 故障注入器]
    end

    UI --> H
    CLI --> H
    H --> R
    R --> D
    R --> S
    R --> ST
    R --> LLM
    R --> G1
    R --> G2
    R --> G3
    R --> G4
    G1 --> A
    G2 --> A
    A --> G3
```

### 目录结构

```text
flowforge-agent-engine/
├── engine/          DSL、DAG、状态机、SQLite 存储、编排器、CLI
├── llm/             LLM 抽象层、离线确定性 Provider、OpenAI 兼容 Provider、主备链
├── actions/         业务动作注册表、本地 Mock 后端、确定性故障注入器
├── guards/          幂等 / 重试熔断 / Saga 补偿 / 人工审批
├── api/             FastAPI 后端
├── ui/              纯静态单页监控台（无构建依赖）
├── eval/            121 例评测集生成器与基准脚本
├── data/eval/       workflow_cases.jsonl（121 条评测用例）
├── templates/       3 套预设工作流模板 + 1 个 YAML 示例
├── docs/evaluation/ 评测报告与验收摘要
├── tests/           139 条 pytest 用例（真多线程并发对抗 + 37 条红队 + 8 条状态机守卫 + 9 条异步/SSE + 5 条上下文预算 + 3 条多轮聚合 + 16 条契约 / 路由校准）
├── acceptance.py    一键验收
└── README.md
```

---

## 3. 状态机

运行状态（`engine/state.py`）：

```text
PENDING ──► RUNNING ──► SUCCEEDED
               │  ▲
               │  └── RETRYING（可重试错误退避中）
               │
               ├──► WAITING_APPROVAL ──批准──► RUNNING
               │                    └──驳回──► ROLLED_BACK / COMPENSATION_FAILED
               │
               ├──► FAILED                 （没有副作用需要补偿）
               ├──► ROLLED_BACK            （已提交副作用全部逆序补偿成功）
               └──► COMPENSATION_FAILED    （存在不可逆动作，或补偿本身失败 → 人工介入清单）
```

节点状态：`PENDING / RUNNING / WAITING_APPROVAL / SUCCEEDED / FAILED / SKIPPED / COMPENSATED`。

迁移表 `RUN_STATUS_TRANSITIONS` 不只是文档：`Store.update_run` 在写入 status 时
强制校验 `旧状态 → 新状态` 是迁移表的合法边（自迁移放行），非法迁移抛
`IllegalTransitionError`，终态不可复活。唯一的旁路是崩溃模拟测试显式使用的
`force=True`；8 条专门用例锁住这一行为（`tests/test_state_transitions.py`）。

**状态落库**（4 张表 + 1 张审批表，SQLite WAL）：

| 表 | 职责 |
| --- | --- |
| `workflow_runs` | 一次运行的状态、DSL 快照、输入、上下文、时间线 |
| `node_executions` | 每个节点的执行状态、耗时、输出、错误 |
| `action_ledger` | 副作用账本，`idempotency_key` 带 **UNIQUE 索引** |
| `compensation_log` | Saga 栈，入栈顺序 = 实际提交顺序，补偿时逆序出栈 |
| `approvals` | 人工审批记录与原子裁决 |

---

## 4. 可靠性设计（四道护栏）

### 4.1 幂等：唯一索引 + 结果复用

```python
key = sha256(run_id, node_id, action_name, params)
INSERT INTO action_ledger (...) VALUES (...) ON CONFLICT(idempotency_key) DO NOTHING
```

并发提交同一 key 时，**只有一个线程抢到 INSERT**，其余线程读到已存在记录并复用结果，
不会产生第二次副作用。已提交的动作在断点续跑时同样被账本拦下。

### 4.2 重试与熔断：只重试值得重试的错

| 错误 | 是否重试 | 例子 |
| --- | --- | --- |
| `ActionTimeoutError` / `RateLimitError` / `ActionServerError` | ✅ 指数退避 | 网络抖动、429、500 |
| `InvalidParameterError` / `AuthenticationError` / `BusinessRuleError` | ❌ 立刻短路 | 参数非法、鉴权失败、业务规则冲突 |

熔断器按动作名计数连续失败，超过阈值直接快速失败；**熔断器作用域限定在单次运行/单次补偿阶段**，
避免一个用例的失败把后续运行一起拖垮（这是实测中真实踩到并修掉的坑）。

### 4.3 Saga 补偿：按实际提交顺序逆序回滚

```text
提交顺序: create_change_ticket -> update_rollout_config -> trigger_release_webhook
补偿顺序: trigger_rollback_webhook -> revert_rollout_config -> close_change_ticket
```

- 栈的入栈顺序 = 动作**实际提交**顺序（`compensation_log.comp_id`），不是节点声明顺序。
- 某步 `compensable=false`（如 `send_oncall_alert` 告警、`archive_audit_summary` 审计归档）
  → 落 `COMPENSATION_FAILED` 并生成**人工介入清单**，绝不假装回滚成功。
- 补偿动作自身失败 → 同样是 `COMPENSATION_FAILED`，并记录失败原因。

### 4.4 人工审批门禁：原子裁决

```sql
UPDATE approvals SET status='APPROVED' WHERE approval_id=? AND status='PENDING'
```

两个运维同时点「批准」时，只有一个 UPDATE 生效，另一个收到 `ConcurrentApprovalError`
（HTTP 409 / CLI 报错），不会出现静默覆盖。

---

## 5. 工作流 DSL

```yaml
id: canary_rollout_high_risk
nodes:
  - id: plan
    type: planner_agent              # 拆解计划 + Schema 校验
  - id: preflight
    type: worker_agent               # 生成动作参数
    requires: [plan]
  - id: canary
    type: action_node                # 调用外部动作
    requires: [preflight]
    config:
      action: update_rollout_config
      params: { service: core-api, version: "{{ inputs.version }}" }
  - id: approval_gate
    type: approval_gate              # 人工门禁
    requires: [canary]
  - id: release
    type: action_node
    requires: [approval_gate]
    config: { action: trigger_release_webhook, approval_required: false }
edges:
  - from: review
    to: release
    when: "review.approved == true"  # 条件路由
```

节点类型：`planner_agent` / `worker_agent` / `critic_agent` / `action_node` / `approval_gate`。

启动前静态校验会拦截：**环路**、**孤立节点**、**未知依赖**、**重复节点 ID**、
**未注册动作**、**非法条件表达式**。

条件表达式用受限的 AST 白名单求值（只读、无函数调用、禁止 dunder 属性），作者写不出副作用代码。

---

## 6. LLM 适配层

```python
class LLMProvider(ABC):
    async def generate(...) -> LLMRaw          # 后端原始输出
    async def complete(...) -> LLMResult      # 解析 -> 校验 -> 修复 -> 再校验
```

- **`DeterministicMockProvider`（默认）**：完全离线、逐字节可复现，可注入耗时、
  Token 计数、畸形 JSON、幻觉动作名。整套评测因此可重复。
- **`OpenAICompatibleProvider`**：标准 `/chat/completions`，
  读 `FLOWFORGE_API_KEY` / `FLOWFORGE_BASE_URL` / `FLOWFORGE_MODEL`
  （并兼容既有的 `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL` / `DEEPSEEK_API_KEY` 命名）。
- **`ChainedProvider`**：主模型失败时按 `LLM_FALLBACK_*` 切到备用模型。

真实模型接入时踩过的坑都已工程化处理：

1. 模型常把结果包一层（如 `{"plan": {...}}`）→ 校验器支持解包候选形状。
2. 模型字段命名漂移（`action` vs `action_name`、`rating` vs `score`）→ schema 声明别名集。
3. 模型返回 85（百分制）→ `score` 自动归一化到 [0,1]。
4. 畸形 JSON → 校验失败后把**校验错误 + 期望字段**回灌给模型自修复，修复结果立即复验。
5. 真实模型常把 `params` 答成空对象或换一种结构 → `ActionSpec` 声明必填/可选参数契约，
   注入 Worker Prompt 并在输出后校验，缺失则回灌错误让模型补全一次，仍缺则节点硬失败。
6. LLM 层故障注入钩子放在 `LLMProvider.complete()`（provider 无关）→ 真实模型同样会被
   注入畸形 JSON / 缺字段 / 幻觉动作，再由模型自己 `repair()` 自愈；不可自愈的
   `invalid_schema` 仍然准确失败。
7. 上下文预算（`FLOWFORGE_CTX_BUDGET_CHARS`，默认 6000 字符）：送往 LLM 层的
   上游节点输出 / inputs / 参数超限即裁剪——先按字符串截断并保留
   `[+N chars truncated]` 可见标记，仍超限则退化为结构化预览信封；裁剪会写
   `context.clipped` 时间线事件。内存中的运行上下文保持全值，条件路由与参数
   插值不受影响，长链工作流的 prompt 不再随节点数无界增长。

---

## 7. 实测指标

以下数字全部来自本仓库的真实运行，原始报告见
`docs/evaluation/benchmark_report.md`（离线）与
`docs/evaluation/benchmark_report_real_llm.md`（真实模型）。

### 7.1 离线确定性评测（121 例全量）

| 指标 | 实测 | 口径 |
| --- | --- | --- |
| 评测用例数 | **121** | 6 类场景：25/20/20/20/20/16；去重后 **27 种图拓扑、85 个行为变体**（含输入 / 故障 / 断言差异），场景族之间不重复 |
| 端到端断言通过率 | **100.00%** | 121/121；遇到未实现的断言键会直接判失败，不会静默跳过 |
| **工作流真实成功率** | **66.12%** | 最终状态为 SUCCEEDED 的比例；其余用例**按设计**必须失败/回滚/被拦截 |
| 条件路由准确率 | 100.00% | 25 条含条件分支的用例 |
| 重试恢复率 | 100.00% | 11 条瞬态故障（超时/429/500）重试后恢复 |
| 重试耗尽识别率 | 100.00% | 6 条重试预算耗尽的用例落到声明的终态 |
| 不可重试错误快失败准确率 | 100.00% | 26 个注入不可重试故障的节点，0 次重试 + 不可重试错误类型 |
| Schema 自愈成功率 | 100.00% | 9 个注入畸形 JSON / 缺字段的节点 |
| 幻觉动作修复率 | 100.00% | 2 个注入幻觉动作名的 Worker 节点 |
| 回滚成功率 | 100.00% | 23 条 Saga 逆序补偿用例 |
| 补偿失败判定准确率 | 100.00% | 5 条不可逆动作 / 补偿失败用例 |
| 审批拦截率 | 100.00% | 20 条审批门禁用例 |
| 幂等去重率 | 100.00% | 7 条副作用计数精确匹配的用例 |
| 硬边界用例占比 | **21.49%** | 26/121，目标区间 20%–25%，由脚本断言 |
| 故障注入用例占比 | 48.76% | 59/121，注入网络/LLM/补偿故障 |
| 节点耗时 P50 / P95 | 5.569 ms / 18.418 ms | 504 个有执行记录的节点（121 条用例共声明 556 个节点，SKIPPED 节点不计耗时） |
| 单用例耗时 P50 / P95 | 32.563 ms / 188.982 ms | 121 条用例 |
| 整轮评测耗时 | 7.283 s | 121 条用例全量 |
| pytest 用例数 | **139** | 含真多线程并发对抗用例、37 条红队用例（引擎 18 + API 12 + 安全加固 7）、8 条状态机迁移守卫、9 条异步模式/SSE 事件流、5 条上下文预算裁剪、3 条多轮评测聚合、9 条 Worker 契约用例与 7 条 real-llm 路由校准用例 |

> **关于「不虚假 100%」**：断言通过率 100% 指的是「引擎行为符合预期」；
> 工作流真实成功率只有 66.12%，因为约 34% 的用例按设计必须失败、回滚或被审批拦截。
> 这两个数字同时给出，才不会出现自欺欺人的满分。

**负控消融（评测自身的有效性证明）**：`python -m eval.ablation` 在内存中逐轴移除护栏再复跑全量 121 例，
证明「门禁能被门禁自己抓住」——这是评测最硬核的一段（报告见 `docs/evaluation/ablation_report.md`）：

| 消融轴 | 依赖用例翻红 | 结论 |
| --- | --- | --- |
| Saga 补偿变为空操作 | **28/28** | 所有回滚断言真实依赖补偿逻辑 |
| 审批门禁失效（含显式 gate 节点） | **20/20** | 所有挂起/裁决断言真实依赖门禁 |
| 幂等三层全部移除（账本 + 客户端令牌 + 续跑防重放） | 3/7 + 微证明 | 见下 |

幂等轴暴露了一个诚实的结构事实：副作用防重是**三层**的（账本 UNIQUE / Mock 后端按 client_token
派生资源 ID / 断点续跑跳过已 SUCCEEDED 节点），7 条计数用例里只有 3 条（审批前已提交的动作）
对重放敏感，另外 4 条断言的是审批门后才首次执行的动作——这不代表账本无用：账本兜的是
「副作用已提交、状态未落库」的崩溃窗口。为此脚本另设直接微证明：同一
`(run_id, node_id, action, params)` 连续两次穿过真实 `IdempotencyGuard`，
对照组执行 1 次（第二次去重复用结果），消融组执行 2 次。控制组 121/121 保持全绿——
一个「坏了也不会红」的评测才真正要命。

### 7.2 真实模型跨场景抽样（DeepSeek `deepseek-flash`，30 例）

抽样方式：跨 6 类场景**分层确定性抽样**，每场景 5 条，共 30 条（落在 24–30 区间内）。
闸门为「通过率 ≥ 30% + 真实 Provider 确实产出 Token + 无 `LLMProviderError`」。

| 指标 | 实测 | 口径 |
| --- | --- | --- |
| 抽样用例数 | **30** | 6 类场景 × 5 条 |
| 端到端断言通过率 | **100.00%** | 30/30；失败逐条列在报告里，不删题不隐藏 |
| 工作流真实成功率 | 66.67% | 20/30 最终 SUCCEEDED |
| 条件路由准确率 | 100.00% | 6 条含条件分支的用例，按真实 Critic 判定校准 |
| Schema 自愈成功率 | 100.00% | 3 个被真实注入畸形 JSON / 缺字段的节点，由真实模型 repair 自愈 |
| 幻觉动作修复率 | 100.00% | 1 个被注入幻觉动作名的 Worker 节点 |
| 不可自愈边界 | 准确失败 | S6-013 注入 5 次缺字段后仍以 SchemaValidationError 失败 |
| LLM 总 Token | 30,378 | 30 条用例合计 |
| 节点耗时 P50 / P95 | 1.974 ms / 3127.845 ms | 124 个节点；P95 含真实网络往返 |
| 单用例耗时 P50 / P95 | 3537.202 ms / 6547.383 ms | 30 条用例 |
| 整轮耗时 | 112.769 s | 30 条用例 |

| 场景 | 用例 | 通过 | 通过率 |
| --- | --- | --- | --- |
| approval_idempotency | 5 | 5 | 100.00% |
| conditional_routing | 5 | 5 | 100.00% |
| dag_parallel_critic | 5 | 5 | 100.00% |
| llm_schema_healing | 5 | 5 | 100.00% |
| saga_compensation | 5 | 5 | 100.00% |
| transient_fault | 5 | 5 | 100.00% |

**上一轮 12 条失败被压到 0 条，靠的是三处工程补齐，不是放宽断言：**

| 上一轮的失败根因 | 条数 | 本轮修复方式 |
| --- | --- | --- |
| LLM 层故障注入只对确定性 mock 生效 | 5 | 注入钩子前移到 `LLMProvider.complete()`：真实模型首轮被真实注入故障，次轮由真实模型自己 `repair()` 自愈 |
| 真实 Worker 的 `params` 结构不同，下游模板取值落空 | 4 | `ActionSpec` 声明必填/可选参数契约，注入 Worker Prompt 并在输出后校验，缺失则回灌错误补全一次 |
| 条件路由与离线 mock 的写死分支不一致 | 3 | real-llm 下改为校验「实际执行分支 == 真实 Critic 判定使能的分支集合」，并把真实判定写进报告 |

**口径变化必须说清楚：**

- real-llm 下的路由断言**不再**要求模型背出离线 mock 的分支，而是校验引擎路由与真实 Critic 判定严格一致；
  无任何分支被执行直接判失败。离线模式仍是 121/121 的写死分支断言，两套口径互不影响。
- 真实模型批次**不是逐字节可复现的**：定稿前的一轮抽样里 S1-021 出现过 1 条失败
  （运行在 `w1` 或 `create_ticket` 处中止，`w2` / `rollout` 未执行），单独重跑与最终定稿这一轮均通过。
  报告数字以最终这一轮为准；检查器现在会把失败节点的 `error_type` 与错误原文写进失败明细。

### 7.3 真实模型多轮稳定性（30 例 × 3 轮，DeepSeek `deepseek-flash`）

同一分层抽样集重复 3 轮（`--real-llm-repeats 3`），把「真实模型批次不是逐字节可复现」从
免责声明变成**测量对象**。报告见 `docs/evaluation/benchmark_report_real_llm_multi.md`。

| 指标 | 实测 | 口径 |
| --- | --- | --- |
| 逐轮端到端通过率 | 93.33% / 100.00% / 96.67% | 每轮 30 例独立运行 |
| 通过率均值 ± σ | **96.67% ± 2.72 pp** | 3 轮，总体标准差 |
| k-of-3 用例稳定性 | **27 全轮通过 / 3 不稳定 / 0 全轮失败** | 不稳定 = S1-006、S1-021、S6-001 |
| LLM **自发错误率** | **1.32%**（2/152） | 未注入故障的节点上首轮输出即不合契约（含修复预算耗尽的硬失败） |
| 自发错误修复恢复率 | **100%**（2/2） | 回灌校验错误后该节点仍跑通 |
| Token 合计 / 成本 | 93,345 tokens / ≈ **$0.019** | 3 轮合计；按 $0.20/1M 混合单价估算（DeepSeek flash off-peak 输入主导混合值，peak 时段为其 2 倍） |
| 总墙钟 | 398 s | 3 轮 × 30 例串行 |

**3 条不稳定用例的真实根因（bad case 素材）**：S6-001 注入 1 次畸形 JSON 后，真实模型在剩余
尝试预算内没有收敛到 Schema 合法输出（3 次尝试耗尽 → 节点硬失败）——即「注入故障 + 模型自发
漂移」叠加时修复预算可能不够；S1-006 / S1-021 的波动来自真实 Critic 打分跨轮漂移导致的分支/门禁
判定差异。自发错误率刻意**剔除**了注入节点，不与脚本化故障混算；失败明细只属于最后一轮，
逐轮差异以 k-of-N 呈现。这组数字是「用确定性事务边界兜非确定性 LLM Worker」叙事的最直接证据：
非确定性被量化为 1.32% 的自发错误率与 2.72pp 的轮间波动，而护栏把它们全部兜在
终态可解释、可回滚、可续跑的范围内。

---

## 8. 失败边界（明确说清楚做不到什么）

| 边界 | 当前行为 | 说明 |
| --- | --- | --- |
| 不可逆动作（告警、审计归档） | 落 `COMPENSATION_FAILED` + 人工介入清单 | 系统不假装能撤销通知；真实系统里告警本就不该自动撤销 |
| 补偿动作本身失败 | 落 `COMPENSATION_FAILED` + 失败原因 | 需要人工二次介入 |
| 补偿「成功」不等于业务已恢复 | 仅回滚本引擎执行过的副作用 | 不含发布系统自身的数据修复 |
| 进程在**副作用生效后、状态落库前**崩溃 | 依赖 `idempotency_key` + 客户端令牌去重 | Mock 后端按令牌派生资源 ID，真实后端需同样支持幂等键 |
| 熔断器作用域 | 单次运行 / 单次补偿阶段 | 跨运行共享会误伤后续任务（已修） |
| 真实模型接入 | 需要后端支持结构化 JSON；本项目做了别名归一化与解包容忍 | 模型若持续返回非 JSON，节点会失败而不是放行 |
| SQLite 单机并发 | WAL + `busy_timeout`，写者串行 | 不做跨机分布式锁；水平扩展需换 Postgres + 分布式幂等 |
| API 鉴权 | 单服务令牌（`FLOWFORGE_SERVICE_TOKEN`），无角色区分 | 只挡未授权写入；企业落地需接统一认证，审批人身份（actor 字段）目前是审计声明而非鉴权凭证 |
| 条件表达式 | 只读 AST 白名单 | 不支持调用函数/算术，够用且安全 |
| LLM 幻觉动作名 | 校验拦截 + 回灌修复，重试仍失败则节点失败 | 宁可失败也不执行未注册动作 |

---

## 9. 本地运行

### 9.1 安装

```powershell
git clone https://github.com/zicong334/flowforge-agent-engine.git
cd flowforge-agent-engine
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

### 9.2 一键验收（4 道门）

```powershell
.\.venv\Scripts\python.exe acceptance.py
```

依次执行：建表校验 → 全量 pytest（含并发用例）→ 121 例评测 → 拉起真实 uvicorn
跑通「触发 → 挂起审批 → 批准成功 / 驳回回滚」闭环，最后输出 JSON 验收摘要
（写入 `docs/evaluation/acceptance_summary.json`）。

### 9.3 启动服务与控制台

```powershell
.\.venv\Scripts\python.exe -m engine.cli serve --port 8000
# 浏览器打开 http://127.0.0.1:8000
```

控制台可以：选 3 套预设模板、打开故障注入开关、触发运行、看拓扑节点状态流转、
在界面上直接批准/驳回审批门禁、查看回滚日志与评测汇总卡片。

`POST /api/runs` 支持 `"mode": "async"`：DAG 静态校验通过后立即返回
202 + run_id，运行在后台任务中驱动；`GET /api/runs/{run_id}/events` 是 SSE
事件流，实时推送 run / node / approval 状态变更（带单调 seq，缓冲区溢出时
消费方能看见序号跳变而非静默丢帧）。控制台默认走 async + SSE，浏览器不支持
EventSource 或流中断时自动降级为 700ms 轮询。默认的 sync 模式保持原有阻塞
契约不变。

对外暴露端口时设置 `FLOWFORGE_SERVICE_TOKEN`，即可要求所有 `POST /api/*` 携带
`X-FlowForge-Token` 头（常数时间比较，401 拒绝；GET 与控制台保持公开便于值守）。
未设置时为无鉴权开发模式，`/health` 会如实报告 `auth: disabled`。

### 9.4 CLI（审批同样支持 CLI 通道）

```powershell
.\.venv\Scripts\python.exe -m engine.cli templates
.\.venv\Scripts\python.exe -m engine.cli run --template canary_rollout_high_risk --input env=prod
.\.venv\Scripts\python.exe -m engine.cli list
.\.venv\Scripts\python.exe -m engine.cli approve <run_id>
.\.venv\Scripts\python.exe -m engine.cli reject  <run_id>
.\.venv\Scripts\python.exe -m engine.cli resume  <run_id>
```

### 9.5 评测

```powershell
.\.venv\Scripts\python.exe -m eval.run_benchmark           # 离线确定性全量评测
.\.venv\Scripts\python.exe -m eval.run_benchmark --real-llm   # 真实模型小批量冒烟
.\.venv\Scripts\python.exe -m eval.gen_cases --check      # 校验评测集是否与生成器一致
.\.venv\Scripts\python.exe -m eval.ablation               # 负控消融：证明护栏被评测真实检测
.\.venv\Scripts\python.exe -m eval.run_benchmark --real-llm --real-llm-repeats 3 --price-per-1m-tokens 0.20
```

最后一条是**多轮真实模型批次**：同一分层抽样集重复 3 轮，产出 k-of-N 逐用例稳定性
（全轮通过 / 不稳定 / 全轮失败）、通过率均值±σ、**自发错误率与修复恢复率**
（只统计未注入故障的节点——真实模型自己产出不合契约输出的频率，以及回灌修复后
跑通的比例）、Token 合计与按混合单价的成本估算（单价取自 DeepSeek 官方 flash
off-peak 价约 $0.20/1M tokens 的输入主导混合值，peak 时段为其 2 倍）。
多轮报告写入 `docs/evaluation/benchmark_report_real_llm_multi.md`，不覆盖离线与单轮产物。

`--real-llm` 是**跨全场景的真实模型抽样**，不是离线套件的复跑。LLM 层故障注入钩子位于
`LLMProvider.complete()`，因此真实模型同样会被真实注入畸形 JSON / 缺字段 / 幻觉动作，
再由真实模型自己执行 `repair()` 自愈；但 Critic 打分由模型自行决定，所以 real-llm 下
条件路由断言改为校验「实际执行分支 == 真实 Critic 判定使能的分支集合」，
并在报告里保留每条真实 Critic 的 `approved` / `score` 记录。
该模式对 6 类场景做**分层确定性抽样**（每场景 5 条，共 30 条，落在 24–30 的区间内），
逐条报告通过/失败与失败根因，不删题、不隐藏失败。
闸门是「通过率 ≥ 30% 且真实 Provider 确实产出了 Token 且没有 LLMProviderError」，
目的是抓住「真实模型接入根本没跑通」，而不是给离线断言打折。
实测数字见第 7 节，报告见 `docs/evaluation/benchmark_report_real_llm.md`。

### 9.6 接入真实模型

```powershell
$env:FLOWFORGE_BASE_URL = "https://api.deepseek.com/v1"
$env:FLOWFORGE_MODEL    = "deepseek-flash"
$env:FLOWFORGE_API_KEY  = "<your key>"     # 或使用 LLM_API_KEY / DEEPSEEK_API_KEY
$env:FLOWFORGE_PROVIDER = "real"
.\.venv\Scripts\python.exe -m engine.cli run --template standard_change_release
```

未设置 `FLOWFORGE_API_KEY` 时自动回退到离线确定性 Provider，
**不需要任何 Key 也能跑通全部编排、演示与评测**。

---

## 10. 工程卫生

- GitHub Actions CI（`.github/workflows/ci.yml`）：Python 3.11 / 3.12 / 3.13 矩阵，每次 push 跑
  全量 pytest + 评测集一致性校验 + 离线基准（闸门生效）+ 负控消融，全程无需任何 API Key。
- 独立虚拟环境 `.venv/`，所有命令统一用 `.venv` 的解释器执行。
- `.gitignore` 忽略 `.venv/`、`__pycache__/`、`*.db`、`*.sqlite3`、`.tmp/`、`.env`
  以及一切 AI 规划草稿目录（`.plan/`、`.planning/`、`.ai_drafts/`、`drafts/` 等），仓库可直接公开。
- 运行期数据（引擎库、Mock 后端库）全部落在 `.tmp/`，不污染仓库。
- 曾用于额度探测 / 额度恢复续接的本地运维脚本与对应桌面定时任务已彻底删除，
  仓库内不再保留 `scripts/` 目录（`.gitignore` 仍忽略该路径，防止误提交）。
- 全量测试约 20 秒内跑完，评测约 10 秒内跑完，便于高频回归。

---

## 11. 可复用性

本仓库刻意没有耦合到具体业务：`actions/registry.py` 里注册什么动作，
引擎就编排什么动作。换一个业务域只需要：

1. 在 `actions/` 里注册新的正逆动作对（或替换为真实 HTTP 动作）；
2. 在 `templates/` 里写新的 JSON/YAML 工作流；
3. 其余（DAG、幂等、回滚、审批、评测）全部复用。
