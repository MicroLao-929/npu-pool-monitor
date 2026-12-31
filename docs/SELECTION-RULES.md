# 昇腾 NPU 机器池选机规则

> 2026-12-10 依据 `D:\tools\aitools\npu-pool-monitor\scripts\` 现行代码整理。
> 规则以代码为准，本文是它的可读版本；两者冲突时改代码或改本文，不要各说各话。

## 适用范围

本规则只约束**需要用到 NPU 的任务**（训练、推理、基准/压测、NPU 编译等会占用加速卡的任务）：这类任务的选机、派发、预约必须走本机器池服务。
**不需要 NPU 的任务**（纯 CPU 运算、文件读写/搬运、日志分析、git 操作、代码查看/编辑、简单 shell 查询等）不要求走本服务、不占用租约，可直接连接指定或任意可达的远程机器（但仍遵守远程操作在容器内、宿主机只读与不干扰他人 NPU 任务的规范）。

## 0. 一句话

只有**采样成功、八卡全空闲健康、容器在跑、没人持锁、且已连续空闲超过配置门槛（默认 180 秒，网页可改）**的机器才进候选；
候选之间按历史占用从低到高排，`<host>` 永远排最后。

---

## 1. 数据来源

- 本机后台服务每 **10 秒**（`PERIOD = 10`）一轮，并行 SSH 查询每台机器，单机超时窗口 **9 秒**（`PERIOD - 1`）。
- 每轮采三样东西：`npu-smi info`（卡、健康、进程）、`docker inspect` 容器状态、宿主机租约锁 `/run/lock/npu-pool.lock` 是否被别人持有。
- 产物：
  - 快照 `D:\tools\aitools\npu-pool-monitor\.npu-pool\latest.json`（看板同源）
  - 历史 `observations.sqlite3`（逐 tick 记录 busy_cards / reserved / eligible / external_busy）
  - 原始 `npu-smi` 文本，保留 7 天
- **快照有效期 30 秒**（`STALE = 30`）。超过 30 秒的快照不得用于派发。

单台机器查询超时 → 该机本轮记为 `unknown`，其余机器照常发布；同一台机器最多一个查询在途，迟到的结果丢弃。

---

## 2. 一票否决：能派发必须同时满足

判定入口 `dispatch_eligible()` = `external_idle_s > min_external_idle_s`（默认 180）**且** `fits()`，而 `fits()` = 容器 `running` **且** `idle_host()`。

| # | 条件 | 代码位置 |
|---|---|---|
| 1 | 本轮采样成功（`known`）：SSH 通、`npu-smi` 退出码 0、**8 张卡全部上报** | `inspect_node` / `process_table` |
| 2 | 每张卡 `health ∈ {OK, Normal, Healthy}`（大小写不敏感） | `idle_host` |
| 3 | 每张卡都有「No running processes found」的空闲标记，且进程表为空 | `idle_host` |
| 4 | 每张卡型号 = `Ascend950DT` | `idle_host` |
| 5 | 容器处于 `running`（容器名取自 `ascend_npu_hosts.json`，现在全部是 `<container>`） | `fits` |
| 6 | 当前没有外部租约（锁未被别人持有，`reserved = false`） | `inspect_node` |
| 7 | 连续外部空闲 **超过配置门槛**（默认 180 秒，网页可改；正好等于不算，180 秒的门槛第一个合格点是 190 秒） | `external_idle_seconds` |
| 8 | 快照年龄 ≤ 30 秒 | 客户端 `service.cached` |

任何一条不满足就不进候选，`-Only` / 冲突重试同样受这些门槛约束。

> 注意：只要**任何一张卡**有进程（包括本项目租约内的），`idle_host` 就不成立，该机不进候选；租约内的进程只是不重置「外部空闲」计时，不会让机器变成可重复派发。

---

## 3. 「连续空闲门槛」怎么算（默认 180 秒）

从最新 tick 往回扫 `external_busy == 0` 的样本，容忍短暂采集失败（`IDLE_GAP_TOLERANCE_S = 300` 秒）：

- 出现外部进程（`external_busy == 1`）→ 清零；
- 查询失败 / 缺测（`unknown`，`busy_cards` 为 NULL）→ **不清零**；**单次连续缺测 ≤300 秒（30 tick）**时跳过并把这段时间计入连续空闲（SSH 抖动不打断计时），恢复后空闲时间连续；
- 缺测/无样本的时间跨度 >300 秒（服务停过、长时间断网）→ 从恢复点重新计时；
- 本项目租约内的进程记 `external_busy = 0`，**不**清零（但见上一节，卡被占仍不可派发）。

所以：短暂的 SSH 抖动不会让该机回到 0 秒；确认的外部占用或长时间观测中断仍会重新排队。

---

## 4. 排序规则

`ranked()` 对**已通过门槛**的机器生成排序键，逐项比较，从低到高：

| 序 | 键 | 说明 |
|---|---|---|
| 1 | 是否 `LAST_RESORT_HOSTS` | `<host>` 恒排最后 |
| 2 | 冲突概率是否已知 | 仅 `-ExpectedMinutes` 时有此项：有估计的排在没有估计的前面 |
| 3 | `0.6×冲突概率 + 0.4×busyness` | 仅 `-ExpectedMinutes` 时；概率未知时退回 `busyness` |
| 4 | `busyness`（低者优先） | 见 4.1；无 `-ExpectedMinutes` 时它取代旧 `busy_rate` 键 |
| 5 | 近 2 小时外部占卡比例 `ext_card_rate_2h` | 平局次键，未知按 1 |
| 6 | 近 24 小时有效样本数（多者优先，取负） | 样本多说明数据可信 |
| 7 | 是否 `PREFERRED`（`<host>`） | 前面全平才轮到它 |
| 8 | `ascend_npu_hosts.json` 清单顺序 | 最终打破平局 |

指标定义：

- 2 小时窗口 = 最近 720 个 tick（720 × 10 s），24 小时 = 8640 个 tick。
- `busy_rate` = 有卡被占的**有效**样本数 / 有效样本数（`unknown` 不计入分母）。
- `card_rate` = 占用卡数之和 / (8 × 有效样本数)，即平均占卡比例。
- 重装过的机器历史样本少，忙率天然是 0，会被排序顶到前面——要固定机器就用 `-Only`。

冲突概率（`ascend_npu_risk.py`）：

- 取 **7 天**历史，把「空闲起点」追到「被占用」或右删失，按 300 秒间距取起点；
- 加权 Kaplan–Meier：时间衰减 `2^(-age/2天)`，外加日内时刻距离衰减 `2^(-clock/3h)`，即同时考虑「多久以前」和「一天里的哪个时刻」；
- 已知结局少于 **12** 个 → 概率为 `None`（未知，排在已知之后）；
- 估计窗口超出观测范围 → 也为 `None`；
- 只有传 `-ExpectedMinutes` 才算，否则该项对所有机器相同。

### 4.1 忙碌度 `busyness` 与按预计机时准入

`busyness ∈ [0, 1]`，在 `report()` 同一遍 24h 扫描里算完（不额外查库），只看**外部**活动（本机干净租约 `own` 的样本既不计分子也不计分母）：

```
busyness = 0.60·r_2h + 0.15·r_day + 0.15·B_arr + 0.10·B_heat
B_occ  = 0.80·r_2h + 0.20·r_day   (总权 0.75·B_occ + 0.15·B_arr + 0.10·B_heat)
  r_2h    = (ext_2h + 30·0.35) / (valid_2h + 30)   # 最近 2h 外部占用率（总权重 60%）
  r_short = (Σ 2^(-age/2h)·ext + 30·0.35) / (Σ 2^(-age/2h) + 30)
  r_day   = (Σ 2^(-age/12h)·ext + 180·0.35) / (Σ 2^(-age/12h) + 180)
B_arr  = 1 − exp(−0.5·λ̂)   λ̂ = (Σ_arrivals 2^(-age/6h) + 0.5·0.5) / (Σ_ext=0 2^(-age/6h)·h + 0.5)
B_heat = exp(−external_idle_s / 1800)
```

- 闯入事件：上一有效样本距当前 ≤60s 且 `external_busy` 从 0 变 1，且两次计入至少间隔 60s（6 tick 去抖）。
- `external_idle_s` 是**真实连续外部空闲秒数**（上限 24h），不再被门槛截断到 310s；短暂观测失败按 §3 规则容忍（≤300s 不打断并计入），不会每次 SSH 抖动都清零。
- 快照 `rows[host]` 增加 `busyness`、`busyness_detail{occ,arr,heat,r_2h,r_short,r_day,arrival_rate_per_h,ext_transitions_24h,ext_busy_rate_2h,ext_busy_rate_24h,ext_card_rate_2h}`；原 `usage/usage_2h` 保留不变（仍含本机样本，仅作历史参考）。

按预计机时 `D`（`-ExpectedMinutes`）准入，全部由服务判定：

| D | 条件 |
|---|---|
| `D ≤ short_task_max_minutes`（默认 10） | 直接申请，不做低忙门控 |
| `D > 10` | 同时满足：`external_idle_s > req_idle_s`、`busyness ≤ max_busyness(D)`、已知冲突概率 `≤ max_conflict_prob`（随当前方案，见 4.3；中等档 0.60；未知/样本不足不拦） |

- `req_idle_s = min_external_idle_s`（页面「连续空闲门槛」；所有任务同一空闲门槛，不再随 D 或方案变化；默认 180 秒）
- `max_busyness(D) = busyness_at_short − (busyness_at_short−busyness_at_long)·min(1, ln(D/10)/ln(6))`（中等档 15m→0.64，30m→0.55，≥60m→0.45；激进档 15m→0.80，30m→0.73，≥60m→0.65）
- `risk = beyond_observed_horizon`（7 天内没空过这么久）→ 拦下并给原因。
- `"admission"` 块的 `short_task_max_minutes`（10）与 `long_task_ref_minutes`（60）仍取配置；`max_conflict_prob`、`busyness_at_short`、`busyness_at_long` 由当前 `preset` 覆盖（见 4.3）。`GET /api/admit?expected_minutes=D&only=&exclude=` 返回 `{tier,action,thresholds,admitted,deferred,preset}`。

### 4.2 如实申报机时与预约队列（2026-12-17）

**如实申报**：`--run` 与 `--reserve` 必须传 `--expected-minutes`（`0 < D ≤ 1440`，缺失/非法退出 2、HTTP 400）；`-Select`/`-Count`/查询仍可选。`-FallbackOnWaitTimeout` 对长任务默认禁用（`enforcement.allow_fallback_bypass=false`），不能用它绕过低忙准入。

有效机时 `effective_minutes = max(申报, 历史 P80) × 项目惩罚乘数`：

- `task_key`：`--task-key` 显式指定，否则从 argv 推（`bash x.sh`→`x.sh`、`python3 x.py`→`x.py`、`bash -lc ...` 归 `generic`，`generic` 不参与历史抬升）。
- 历史：近 30 天同 `(project, task_key)` 最近 20 条有效 runs（≥15s、`done`/`duration_exceeded`），样本 ≥3 才取 P80 作为下限。
- 惩罚：近 7 天同项目 `severe` 次数 ≤1→1.0、=2→1.25、≥3→1.50 且**撤销短任务直通**（`effective ≥ 11 分钟`，强制走低忙门控）。
- 硬上限 `hard_cap`：短任务（`effective ≤ 10`）`min(max(1.5D, D+3), 15)`；10<D<60 `max(1.5D, D+10)`；≥60 `max(1.5D, D+30)`。运行到 `hard_cap` 由远端清理并返回 **78**（`duration_exceeded`，与 130 区分），不自动按原值重排。
- 事后审计：`runs` 表记录每次运行的 `declared/effective/hard_cap`、实际时长、退出码、`outcome`、`violation_level`。`none`/`warn`/`severe`：`78` 强杀、短任务直通实际 >12 分钟、或超申报 1.5 倍且绝对超出 >5 分钟 → `severe`；超申报 1.25 倍且 >2 分钟 → `warn`。

**预约队列**（服务端持久化，`observations.sqlite3` 的 `reservations` 表）：

- 状态：`queued → admitted → running → done/failed/expired/cancelled`；`76/77` 且可重试未超次/未过期 → 回 `queued`（原机 avoided 600s）；`75`（锁被占）回 `queued` 不耗 attempt；`78/130`/超次 → `failed`；服务重启：`admitted→queued`，`running` 收口 `service_restarted`（不计违规）后按可重试回 `queued` 或 `failed`。
- 调度：服务内独立线程（每次采样完成只做 `notify_snapshot`，不阻塞 10s 采样）；FIFO + 保守回填 + 饥饿预留（等 >30 分钟且某空闲机 10 分钟内可达标时预留）；单项目并发 ≤2、总并发 ≤4；`expires_at` 默认 24h 后过期；重复命令活跃时默认 409（`--allow-duplicate` 放行），`idempotency_key` 幂等。注：连续空闲门槛统一为界面门槛后，`idle=` 缺口的饥饿预留基本不再触发（仅作兼容保留），长任务主要等忙碌度/风险门控。
- CLI：`-Reserve`（提交即返回 id）、`-Follow`（跟踪日志到结束）、`-Queue`、`-ReservationStatus/-ReservationLogs/-ReservationCancel`、`-TaskKey`、`-MaxAttempts`、`-AllowDuplicate`、`-Tail`；`-Wait -Run` 收口为 `-Reserve -Follow`。
- 续接：注入 `NPU_POOL_RESERVATION_ID`、`NPU_POOL_ATTEMPT`、`NPU_POOL_RESUME` 等环境变量，共享盘脚本可自续；不做进程级热迁移。
- API：`POST /api/dispatch/prepare`、`POST/GET /api/runs`、`POST/GET /api/reservations`、`GET /api/reservations/<id>[/logs]`、`POST /api/reservations/<id>/cancel`。所有 POST 校验 127.*、Host 仅 `127.0.0.1:18868`/`localhost:18868`、Origin/Referer 同源、`Content-Type: application/json`；`/api/reservations*` 还需 `X-NPU-Pool-Token`（`.npu-pool/api.token`，CLI 自动读）。
- argv 脱敏：敏感键值/URL 凭据替换为 `***`；`reservations.argv_json` 仅本机执行用，进入终态立即置 NULL。

### 4.3 抢断容忍方案（保守 / 中等 / 激进）

页面顶部可选择三档方案，落盘 `.npu-pool/config.json` 的 `"preset"`（`POST /api/preset`，仅 loopback+CSRF；非法值回落 `moderate`），对所有会话立即生效。**方案只控制忙碌度上限与可接受冲突概率；空闲门槛只由页面「连续空闲门槛」决定**（所有方案同一门槛，不重复、不受方案覆盖）。`short_task_max_minutes`(10)、`long_task_ref_minutes`(60) 仍取 admission；`effective/hard_cap/违规惩罚/队列` 逻辑不变。

| 方案 | `max_conflict_prob` | `busyness_at_short → busyness_at_long` |
|---|---:|---|
| 保守 `conservative` | 0.20 | 0.40 → 0.12 |
| 中等 `moderate`（默认） | 0.60 | 0.70 → 0.45 |
| 激进 `aggressive` | 0.85 | 0.85 → 0.65 |

即：保守档要求更低忙碌度与更低可接受冲突概率；中等档沿用原激进档门槛；激进档进一步放宽上限。切换方案**立即作用于后续准入判断与正在排队中的预约**（调度按当前配置评估）；快照带 `preset` 与 `presets`（各档合并后的阈值），`/api/admit`、`/api/dispatch/prepare` 结果带 `preset`。**连续空闲门槛可在页面修改**（默认 180 秒，`/api/config`），是唯一空闲门槛；preset 不再包含 `max_req_idle_s`/`idle_scale_s_per_min`。

**单机覆盖（优先于全局）**：机器优先级表的「抢断方案」下拉框可对每台机器单独选择「跟随全局 / 保守 / 中等 / 激进」，落盘 `.npu-pool/config.json` 的 `"host_presets": {"<ip>": "<preset>"}`（仅保存覆盖项；`POST /api/host-preset` `{"host":"<ip>","preset":"conservative|moderate|aggressive|global"}`，`global`/`inherit` 清除该机覆盖；仅 loopback+CSRF；未知主机或非法值 400）。**生效优先级：单机覆盖 > 全局 `preset`**——`host_preset(policy, host) = host_presets.get(host) or policy["preset"]`；该机的 `busyness` 上限与可接受冲突概率按它自己的方案计算，空闲门槛仍是页面「连续空闲门槛」（所有方案相同）。只影响按预计机时的低忙准入，不改变第 4 节的候选排序。快照每行带 `preset_override`（`null` = 跟随全局）与 `preset_effective`（本机生效方案），顶层带 `host_presets`；`/api/admit`、`/api/dispatch/prepare` 额外返回 `preset_by_host` 与 `thresholds_by_host`（`thresholds` 仍为全局档阈值）。

### 4.4 NPU 代际（A5 / A3）与申请参数

- 代际映射：**A5 = `Ascend950DT`**（8 NPU，每 NPU 1 chip，HBM 96 GiB/chip）；**A3 = `Ascend910`**（8 NPU，每 NPU 2 chip，HBM 64 GiB/chip，按 NPU 槽位聚合占用/HBM）。看板「机器优先级」有 **A5 / A3 两个 Tab**，各 Tab 只显示及排该代际的主机；机器池（HCCL 连通组）底色仍按连通池。
- 首次出现 A3 声明文件 `scripts/ascend_npu_host_arch.json`（缺省 A5）：`{"80.5.17.101":"A3","80.5.17.103":"A3"}`。实际代际由 `npu-smi` 的卡片型号识别（解析器同时支持 A5 单 chip 与 A3 双 chip 输出），行内带 `arch`、`arch_model`、`arch_declared`；快照顶层带 `arch_models` 与 `default_arch`。
- **默认只申请 A5**：`-Select`、`-Count`、`-Pick`、`-Wait -Run`、`-Reserve`、`-Follow` 与接口 `/api/admit`、`/api/dispatch/prepare`、`/api/reservations` 的默认 `arch=A5`。显式选用 A3：PowerShell 加 `-Arch A3`，Python 加 `--arch A3`，HTTP query/JSON 传 `"arch":"A3"`。只接受 `A5`/`A3`（大小写不敏感），非法值退出 2 / HTTP 400。
- `arch` 绑定到任务：A5 任务的运行期 `model` 为 `Ascend950DT`，A3 为 `Ascend910`；预约队列按提交的 `arch` 只在对应代际的机器里调度，不会混用。`-Count`/`-Pick` 等同池约束仍只在该代际内生效。
- 当前状态：`80.5.17.101`（`<node>`）与 `80.5.17.103`（`<node>`）已入清单并经 `~/.ssh/config` 的 `ProxyJump root@<host>` 观测（本地到 `80.5.17.0/24` 无直连路由），本机 SSH 公钥已补装。两台**尚未创建项目容器 `<container>`**（现有容器属于其他用户），且其 `/mnt/share` 是另一套 A3 NFS（`<ip>:/Share`），没有 `/mnt/share/<user>`；容器未就绪前不满足派发条件，`-Arch A3` 选机结果为空属正常。

---

## 5. 用户级覆盖（不改门槛，只改候选集合）

| 参数 | 作用 |
|---|---|
| `-Only <ip>` | 只在指定机器里选（该机仍要过全部门槛） |
| `-Exclude <ip>` | 本次派发跳过，可重复；不影响观测 |
| `-ExpectedMinutes N` | 打开冲突概率估计，按预计占用 N 分钟排序 |
| `-MaxWaitMinutes N` | 配合 `-Wait`：最多为低忙窗口等待 N 分钟；超时默认退出码 1 |
| `-LatestStart <时间>` | 最晚开始时间（`--latest-start-epoch`）；只约束开始前等待，到点不再等 |
| `-FallbackOnWaitTimeout` | 等待低忙窗口超时后，仍用普通候选立即派发 |
| `-Project <名字>` | 占用方标识，显示在网页/表格的「本机项目 xxx 占用」里；默认取当前目录名（如 `megakernel`） |
| `-StopAt <时间>` | 到点停止派发并结束本次作业（`--stop-at-epoch`） |
| `-Wait` | 当前没有候选时，等下一次采样再试，不立即失败 |
| `-RetryOnConflict` | 返回 76（外部占用冲突）时按最新快照重选 |
| `-RetryOnFailure` | 任务已确认退出且可重跑时换机重试（130/143/255 除外） |
| `-Reserve` / `-Follow` | 提交持久化预约 / 提交并跟踪到结束（需 `-ExpectedMinutes`） |
| `-Queue` / `-ReservationStatus` / `-ReservationLogs` / `-ReservationCancel` | 查队列、查状态、看日志、取消预约 |
| `-TaskKey` / `-MaxAttempts` / `-AllowDuplicate` | 任务签名（历史时长下限）、最大尝试次数、允许同命令多活跃预约 |

现行约定（非代码强制，写在这里避免忘）：

- `<host>` 已于 2026-12-12 迁到标准容器 `<container>`（共享盘 `day20261105` 镜像），不再需要 `-Exclude`；
- `<host>` 自 2026-12-11 起恢复派发（容器重建，镜像 `day20261105`，与标准的 `day20261103` 不同）；
- `<host>` 拉黑，不在清单里；
- `<host>` / `.124` 是最低优先级（用户 2026-12-09 指定）。

---

## 5.1 客户端契约：只看服务给的候选

- 机器是否合格（空闲时长、八卡状态、容器、健康、拉黑）全部由**服务**判定，结果就是快照里的
  `eligible` 数组，且已按第 4 节排好序。
- 其他会话**不要自己再算门槛时间（默认 180 秒）或逐台检查门槛**：`-Select` 取第一个；需要多机时用 `-Count N`（自动取同池最优 N 台）或 `-Pick A,B[,C]`（显式指定，客户端会校验候选与同池）。
- 客户端只做两件事：按需 `-Only` / `-Exclude`，以及在给了 `-ExpectedMinutes` 时按冲突概率重排。
- 传了 `-ExpectedMinutes` 时，用快照/接口给的 `admission.admitted`（或 `-Json` 里的 `admitted`）当候选，不要自己套 `busyness` 阈值；`deferred` 里是不满足低忙门控的主机及原因。

## 5.2 网页上可改的项（落盘 `.npu-pool/config.json`）

| 项 | 接口 | 说明 |
|---|---|---|
| 抢断容忍方案 | `POST /api/preset` `{"preset": "conservative|moderate|aggressive"}` | 见 4.3；默认 `moderate`；立即对后续准入/调度生效（看板快照下一轮刷新） |
| 单机抢断方案 | `POST /api/host-preset` `{"host":"<ip>","preset":"conservative|moderate|aggressive|global"}` | 见 4.3；优先级高于全局；`global` 清除该机覆盖（改回跟随全局）；也可在主机表「抢断方案」下拉框选择 |
| 连续空闲门槛 | `POST /api/config` `{"min_external_idle_s": N}` | 默认 180 秒；下一轮采样生效；`0` 表示不做空闲观察 |
| 机器拉黑 | `POST /api/blacklist` `{"host": "...", "blocked": true}` | 拉黑后不进候选，观测与看板照常显示「已拉黑」 |
| 准入参数 | `.npu-pool/config.json` 的 `"admission"` 块（高级项，不在网页表单） | 仅 `short_task_max_minutes`(10)、`long_task_ref_minutes`(60) 仍取此块；`max_conflict_prob`/`busyness_at_*` 由 `preset` 覆盖（见 4.3） |

在线看板 `http://127.0.0.1:18868/` 顶部有「连续空闲门槛」输入框与保存按钮、「保守/中等/激进」方案按钮与「应用」，每行主机名旁有「拉黑/解禁」按钮；
主机表有「机器池」列与图例：同一 HCCL 连通池（`.npu-pool/clusters.json`，由 `-HcclProbe` 更新）的主机共享同一底色，便于按池选机。
离线快照 `NPU机器池.html` 是静态文件，按钮置灰。改完配置对**所有会话**立即生效，不需要重启服务。

## 6. 派发期规则（拿到机器之后）

`run_reserved()` 在选中的机器上执行：

1. 取远端锁 `/run/lock/npu-pool.lock`（非阻塞，拿不到返回 75 重试）。
2. **两次现场复核**：立刻查一次 + 等 2 秒再查一次，两次都必须 `fits()`，否则放弃（返回 75）。
3. 以 `docker exec -w /mnt/share/<user> -e NPU_POOL_TOKEN=<uuid> <容器> <命令>` 启动任务。
4. 取锁后写占用方信息 `/run/lock/npu-pool.owner`（JSON：token / project / argv / started / pid），观测端读它并核对 token 与锁文件一致，网页显示「本机项目 xxx 占用」；释放锁时删除该文件。
5. 运行期持续读观测：出现外部 PID（不属于本 token、不在本容器、启动时间对不上）→ 判定冲突（76），并**只终止本 token 的进程**，不碰别人的。
6. 到 `-StopAt` 或收到信号 → 结束本次作业（130 / 143）。

归属核对三要素：容器 PID 范围、`NPU_POOL_TOKEN` 环境变量、进程启动时间；三者一致才算「我们的」。

## 6.1 执行纪律：只在容器里操作，不污染宿主机

派发和临时排查都遵守，对所有会话生效（已写入用户级全局指令 `~/.dsh/AGENTS.md`）：

- 训练、推理、编译、装依赖、数据处理**一律在容器内**：`docker exec -w /mnt/share/<user> <容器> <命令>`；
  容器名取自主机清单（现在统一是 `<container>`）。
- 宿主机只允许：**只读检查**（`npu-smi info`、`docker ps/inspect/images`、`df`、`ls`）与
  **容器生命周期**（`docker start/stop`、`docker exec`）。
- 禁止在宿主机上 `apt`/`yum`/`pip` 安装、改 `/etc` 或 `/usr/local`、改 sshd/网络/驱动、
  直接跑 Python 训练推理、编译工程。
- 产物只写 `/mnt/share/<user>`，不写宿主机本地盘；宿主机缺工具时进容器装，不改进宿主。

---

## 6.2 多机任务与 HCCL 连通池

多机任务必须来自**同一个已探测互通**的池，不能拿两台各自空闲、但互相不通的机器凑数。

- **探测方法**：N 个 rank、每节点 1 张卡、1 MB 张量 `all_reduce`，用 `torch_npu` 的 `hccl` 后端跑通即视为连通；
  超时 90 秒，各 rank 结果一致才算通过。
- **资源策略**：只要该机有 **1 张空闲卡**就能探测，占用该卡约 30–60 秒；没有空闲卡的机器跳过（`skipped`），不会生成假集群。
- **拓扑**：星型。第一台种子机建池；之后每台机器对每个已有池的**代表机**（池内清单中最靠前的一台）测一次，
  连通就入池；同时对多个池连通则合并。不做全互测（11 台要 55 对）。
- **存储**：`.npu-pool/clusters.json`，形如
  `{"updated":…, "clusters":[{"id":"1e3efc","members":["<host>",…],"evidence":{"method":"torch-hccl-allreduce","ts":…,"size":3}}]}`
- **命令**：
  - 全量重建：`observe_ascend_pool.ps1 -HcclProbe`
  - 单机加入/复测：`observe_ascend_pool.ps1 -HcclProbe -HcclHosts <host>`
  - 多机取机：`observe_ascend_pool.ps1 -Count 2` → 打印 2 台同属一个池、且当前可调度的机器（按第 4 节优先级，池内取最优的一段）
  - 指定选择：`observe_ascend_pool.ps1 -Pick "<host>,<host>"`（Python `--pick A,B`）→ 校验每台都在当前候选（`eligible`；带 `-ExpectedMinutes` 时为 `admitted`）内且所选 ≥2 台同属一个已记录的 HCCL 连通池（单台不校验池），按**给定顺序**一行一台输出；任一不满足时退出码 1，stderr 逐台给出原因。`-Pick` 与 `-Count` 同时给出时数量必须一致；`-Pick` 不与 `-Select`/`-Run` 同用。可用 `-Json` 或 `/api/latest` 的 `eligible` 与 `clusters` 查看候选和池成员后再指定。
- **约束**：`-Count` 只在当前 `eligible` 的机器里挑；池成员不够或都不空闲就返回退出码 1 并说明原因。
  探测用的是快照里的空闲卡，与派发存在极小竞争窗口——探测前后各看一次卡状态即可。

## 6.3 网络恢复接口（`-Recover` / `POST /api/recover`）

远端全部 `unknown` 时先调这个，**不需要提权、不需要动路由和 vpn.ini**：

- **判定**：TCP 连 `<host>:22` 失败（`ping` 可能仍然通）；
- **动作**：`rasdial <profile> /disconnect` 断开陈旧 PPP 会话 → VPN 客户端自动重拨（约 10–40 秒）；
- **返回**：`{"ok":true,"action":"none|redial","elapsed":…,"profiles":["usg0"]}`；
  `action=none` 表示本来就通，未做任何操作；
- **冷却**：60 秒内重复调用直接返回 `cooldown`，避免反复断开；
- **恢复顺序（从便宜到贵，前一步无效再做下一步）**：

1. `-Recover`：断开陈旧 PPP 会话（免提权），客户端自动重拨；
2. **关掉 Wi-Fi，等 30 秒左右再打开**（需要管理员或系统托盘的飞行模式开关）。
   2026-12-12 10:15 那次正是这样恢复的：WLAN 8003 断开 → 8001 重连 → 14 秒后 SSH 恢复，
   说明重建无线链路能清掉卡住的过滤状态；
3. `D:\tools\aitools\vpn-fix\fix-vpn.cmd`（UAC）：删默认路由 / `vpn.ini` / 重启客户端，最后的兜底。

接口在 90 秒内没恢复会返回 `action=timeout`，此时按上面的 2、3 继续。

调用方式：`observe_ascend_pool.ps1 -Recover`，或直接 `POST http://127.0.0.1:18868/api/recover`。

为什么不需要提权：`VPNClient.exe` 是提权进程、普通权限杀不掉，但 `rasdial … /disconnect` 是用户态 RAS 操作；
断开后客户端会自己重拨。2026-12-12 11:36 实测：断开后 45 秒恢复 SSH。

## 6.4 打断事件与看板

- 只有 `run_reserved` 运行中触发的两类事件入库：`external_conflict`（出现外部 PID，**被打断次数主口径**）与
  `observer_abort`（观测失联，副口径，看板默认不显示）。75（抢锁/复核失败）、130/143 与任务自身失败都不算。
- 运行期短暂观测失联（≤300 秒）不会杀任务：任务在主机本机用 `npu-smi info` + 容器 PID 复核，无外部 PID 就继续；只有确认外部占用才立即判 76，本机复核也不可用超过宽限才判 77。
- 存储：`observations.sqlite3` 的 `interruptions` 表，保留 90 天；`lease_id = sha256(token)[:16]` 做幂等去重，
  不落原始 token。`POST /api/interruptions` 可写入，服务不可达时由客户端直接写同一张表。
- 快照 `interruptions` 字段给出 `windows.{24h,7d,30d}.by_host`（count/abort/loss_s/projects/last_ts，`total`）与 `recent` 最近 20 条；
  看板「本机程序被打断统计」面板（热力图下方）按这些字段渲染，支持时间窗/项目筛选/含观测中止开关。

## 7. 退出码

| 码 | 含义 |
|---|---|
| 0 | 任务成功 |
| 1 | 没有候选（或 `-Select` 无合格机） |
| 2 | 运行错误（脚本异常、服务不可用） |
| 75 | `RETRY`：锁被别人拿走，或复核时机器不再合格 |
| 76 | 冲突：运行中出现外部占用（`external_conflict`，主口径「被打断」） |
| 77 | 运行中观测连续失联超过 300 秒且本机复核也不可用（`observer_abort`，对外仍折回 `76`） |
| 78 | 达到机时硬上限被强制结束（`duration_exceeded`，记 severe，不自动重排） |
| 130 | 到 `-StopAt` 截止 |
| 143 / 255 | 被信号终止 |

---

## 8. 代码索引

| 规则 | 位置 |
|---|---|
| 采样与 HTTP 服务、10 秒一轮 | `scripts/ascend_npu_service.py`（`serve` / `collect` / `Handler`） |
| 可派发判定 | `ascend_npu_service.py` → `dispatch_eligible` → `fits` / `idle_host`（实现在 `ascend_npu_pool.py`） |
| 空闲计时 | `ascend_npu_service.py` → `external_idle_seconds` |
| 忙碌度 | `ascend_npu_service.py` → `report` 内的 `stats` / `busyness_of` |
| 按机时准入 | `ascend_npu_service.py` → `admission_thresholds` / `evaluate_admission`，`GET /api/admit` |
| 打断事件 | `ascend_npu_service.py` → `interruptions` 表 / `record_interruption` / `interruptions_summary` |
| 历史指标 | `ascend_npu_service.py` → `report` / `usage` |
| 排序 | `ascend_npu_service.py` → `ranked` |
| 冲突概率 | `scripts/ascend_npu_risk.py` → `forecast` / `conflict_probability` |
| 派发与租约 | `scripts/ascend_npu_pool.py` → `run_reserved` / `host_lease` / `foreign_pids` |
| 主机与容器清单 | `scripts/ascend_npu_hosts.json` |

常量：`PERIOD=10`、`STALE=30`、`MIN_EXTERNAL_IDLE_SECONDS=180`、`IDLE_GAP_TOLERANCE_S=300`、`OBSERVER_GRACE_S=300`（客户端运行期观测宽限）、`LOCAL_CHECK_INTERVAL_S=10`、`LAST_RESORT_HOSTS={<host>}`、`PREFERRED=<host>`、`RETRY=75`、风险模型 `HISTORY_DAYS=7`、`MIN_KNOWN_OUTCOMES=12`。

---

## 9. 本机采集代码异常（local_error）

一轮采样里**所有主机**都失败、原因字符串完全相同、且以 Python 异常开头
（TypeError / NameError / AttributeError / SyntaxError / ImportError /
ModuleNotFoundError / UnboundLocalError / KeyError / IndexError）时，快照写入
`local_error: "<异常信息>"`：

- 看板顶部出**红色横幅**「本机采集代码异常…不是服务器故障」，CLI 表格首行也会打印；
- 这是**本机脚本**的问题，不是机器掉线；服务会继续每轮重试，修好脚本并重启后自动恢复；
- 服务每轮把 `ascend_npu_pool.py` 的当前内容流式发到远端执行，所以**磁盘上的代码就是运行中的代码**，改坏会立刻影响下一轮，没有“重启前安全期”。

多个主机同时 unknown 但原因不同（例如部分 SSH 拒绝、部分超时），不判为本机异常。

## 10. 原因列对照（看板/表格最后一列）

| 显示 | 含义 |
|---|---|
| `—` | 合格，可以派发 |
| `空闲观察 N 秒，需超过 180 秒` | 已全空闲，但连续空闲时间不够（阈值可配） |
| `0,1,2,...` | 这些卡上有进程（可能是本项目租约） |
| `本机项目 xxx 占用` | 锁被本机某个项目持有，进程归属已核实（xxx 来自派发时的 `-Project` 或工作目录名） |
| `本机项目 xxx 占用（含外部冲突）` | 锁是我们持的，但卡上还有不属于本 token 的进程 |
| `型号、健康状态或容器不匹配` | 至少一条硬门槛不满足（常见：容器不在跑、卡 Alarm、型号不符、8 卡没齐） |
| `Host key verification failed` | 主机键变了，先核对再重建信任 |
| `Permission denied (publickey…)` | 公钥缺失或被禁；按技能里的「凭据失效时补公钥」处理 |
| `ssh: connect to host … port 22: Permission denied` | 本机 VPN 直连被拒，跑 `vpn-fix\fix-vpn.cmd` |
| `本轮未按时收到 SSH 观测` | 单机查询超过 9 秒窗口 |
