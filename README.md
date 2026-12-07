# FlowForge Agent Engine

> 多 Agent 工作流编排与动作执行引擎 —— 面向「企业研发发布变更与故障自动止损」的可落地编排内核。
>
> 关键词：**DAG 编排 / 可靠动作执行 / Saga 补偿回滚 / 人机审批门禁 / 幂等与断点续跑**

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
        A[5 组正逆动作对 + 故障注入器]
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
new_project/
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
├── scripts/         额度恢复自动续接脚本
├── tests/           57 条 pytest 用例（含并发用例）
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

---

## 7. 实测指标

以下数字来自本仓库 `python acceptance.py` 的真实运行（离线确定性 Provider，121 条用例），
原始报告见 `docs/evaluation/benchmark_report.md`。

| 指标 | 实测 | 口径 |
| --- | --- | --- |
| 评测用例数 | **121** | 6 类场景：25/20/20/20/20/16 |
| 端到端断言通过率 | **100.00%** | 每条用例的运行状态、节点状态、补偿顺序、幂等计数全部满足 |
| **工作流真实成功率** | **66.94%** | 最终状态为 SUCCEEDED 的比例；其余用例**按设计**必须失败/回滚/被拦截 |
| 条件路由准确率 | 100.00% | 45 条含条件分支的用例 |
| 重试恢复率 | 100.00% | 8 条瞬态故障（超时/429/500）重试后恢复 |
| 重试耗尽识别率 | 100.00% | 6 条重试预算耗尽的用例被正确判定为失败 |
| 回滚成功率 | 100.00% | 14 条 Saga 逆序补偿用例 |
| 补偿失败判定准确率 | 100.00% | 6 条不可逆动作 / 补偿失败用例 |
| 审批拦截率 | 100.00% | 20 条审批门禁用例 |
| 幂等去重率 | 100.00% | 副作用计数精确匹配的用例 |
| 硬边界用例占比 | **21.49%** | 目标区间 20%–25%，由脚本断言 |
| 故障注入用例占比 | 48.76% | 注入网络/LLM/补偿故障的用例 |
| 节点耗时 P50 / P95 | 5.989 ms / 27.092 ms | 521 个节点的执行耗时分布 |
| 单用例耗时 P50 / P95 | 39.451 ms / 264.357 ms | 121 条用例 |
| 整轮评测耗时 | 8.929 s | 121 条用例全量 |
| pytest 用例数 | **57** | 含 4 类并发用例（并发幂等撞车 / 并发重复审批 / 并发扇出 / 断点续跑） |

> **关于「不虚假 100%」**：断言通过率 100% 指的是「引擎行为符合预期」；
> 工作流真实成功率只有 66.94%，因为 33% 的用例按设计必须失败、回滚或被审批拦截。
> 这两个数字同时给出，才不会出现自欺欺人的满分。
> 工作流真实成功率只有 66.94%，因为 33% 的用例按设计必须失败、回滚或被审批拦截。
> 这两个数字同时给出，才不会出现自欺欺人的满分。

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
| 条件表达式 | 只读 AST 白名单 | 不支持调用函数/算术，够用且安全 |
| LLM 幻觉动作名 | 校验拦截 + 回灌修复，重试仍失败则节点失败 | 宁可失败也不执行未注册动作 |

---

## 9. 本地运行

### 9.1 安装

```powershell
cd .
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
```

`--real-llm` 是**真实模型冒烟**，不是离线套件的复跑：真实模型不受 mock 故障注入器控制，
且 Critic 打分由模型自行决定，因此该模式只跑与 Critic 判定无关的场景
（`transient_fault` / `saga_compensation` / `approval_idempotency`），默认 6 例、不施加通过率闸门。
它验证的是「真实 HTTP 调用 + Schema 校验 + 修复链路能跑通」，而不是离线断言。
实测（DeepSeek `deepseek-flash`）：6/6 通过，节点耗时 P50 179 ms / P95 2306 ms（含网络往返），
报告见 `docs/evaluation/benchmark_report_real_llm.md`。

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

## 10. 额度恢复自动续接

长时间构建可能撞上会话的滚动额度上限。`scripts/` 下提供了一套可断点续接的机制：

```powershell
.\.venv\Scripts\python.exe scripts\continue_after_quota.py status     # 看阶段台账
.\.venv\Scripts\python.exe scripts\continue_after_quota.py plan       # 看剩余步骤
.\.venv\Scripts\python.exe scripts\continue_after_quota.py continue   # 额度可用则继续
.\.venv\Scripts\python.exe scripts\continue_after_quota.py watch --interval 300
powershell -ExecutionPolicy Bypass -File scripts\continue_after_quota.ps1 -IntervalSeconds 300
```

- 阶段台账落在 `.tmp/continuation_state.json`（已被 `.gitignore` 忽略）。
- 额度探测是可插拔的外部命令（`scripts/quota_probe.cmd` / `.sh`），
  退出码 0 表示额度可用；设置 `FLOWFORGE_QUOTA_COMMAND` 即可接入自己的探测逻辑。
- `watch` / `.ps1` 包装器会持续轮询，额度恢复后自动重跑 pytest、评测与验收。

---

## 11. 工程卫生

- 独立虚拟环境 `.venv/`，所有命令统一用 `.venv` 的解释器执行。
- `.gitignore` 忽略 `.venv/`、`__pycache__/`、`*.db`、`*.sqlite3`、`.tmp/`、`.env`
  以及一切 AI 规划草稿目录（`.plan/`、`.planning/`、`.ai_drafts/`、`drafts/` 等），仓库可直接公开。
- 运行期数据（引擎库、Mock 后端库、续接台账）全部落在 `.tmp/`，不污染仓库。
- 全量测试在 15 秒内跑完，评测在 10 秒内跑完，便于高频回归。

---

## 12. 可复用性

本仓库刻意没有耦合到具体业务：`actions/registry.py` 里注册什么动作，
引擎就编排什么动作。换一个业务域只需要：

1. 在 `actions/` 里注册新的正逆动作对（或替换为真实 HTTP 动作）；
2. 在 `templates/` 里写新的 JSON/YAML 工作流；
3. 其余（DAG、幂等、回滚、审批、评测）全部复用。
