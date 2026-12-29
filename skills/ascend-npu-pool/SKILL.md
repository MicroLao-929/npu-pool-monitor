---
name: ascend-npu-pool
description: 昇腾 NPU 机器池的选机与派发手册。描述本机 10 秒观测服务、看板与快照位置、可派发门槛、排序规则、持锁复核与新机准入流程，用于查询远程服务器是否空闲、按规则选机跑八卡实验，或判断某台机器为何不可派发。
whenToUse: 需要查询远程 NPU 机器池状态、挑选机器派发八卡实验、排查某台机器为什么被排除、接入新机器、或核对一段时间的占用历史时加载。读实验日志、分析模型代码、写报告时不用本技能。
metadata:
  origin: 会话「复制 Antigravity 会话内容」（原在 D:\workspace\megakernel，2026-12-10 迁到 <repo>）
  canonical_install: <repo>
  inherited: "2026-12-07"
---

# 昇腾 NPU 机器池

远程十四台昇腾服务器（12 台 A5 + 2 台 A3）由 **`<repo>`** 里的观测服务、选机客户端和看板管理（2026-12-10 从 `D:\workspace\megakernel` 迁入，旧位置只留一个转发脚本）。
本工作区（default-workspace）是**客户端**：只调用那套脚本，不复制、不另起服务。

**适用范围**：只有需要使用 **NPU** 的任务（训练、推理、基准/压测、NPU 编译等会占用加速卡的任务）才必须通过本机器池选机/派发/排队。不需要 NPU 的任务（纯 CPU、文件读写/搬运、日志分析、git 操作、代码查看/编辑、简单 shell 查询等）不要求走选机服务、不占租约，可直接连接指定或任意可达远程机器；仍须遵守容器内操作、宿主机只读等规范，不干扰他人 NPU 任务。

## 唯一权威副本

| 路径（相对 `<repo>`） | 作用 |
|---|---|
| `scripts/ascend_npu_pool.py` | CLI、选机、持锁复核、派发（仅标准库，不挑解释器） |
| `scripts/ascend_npu_service.py` | 10 秒一轮的采样服务，监听 `127.0.0.1:18868` |
| `scripts/ascend_npu_dashboard.py` / `.html` | 看板渲染 |
| `scripts/ascend_npu_risk.py` | 按历史估计冲突概率 |
| `scripts/ascend_npu_hosts.json` | 主机 → 容器清单，唯一机器清单 |
| `scripts/observe_ascend_pool.ps1` | PowerShell 包装（参数转发 + 解释器回退） |
| `.npu-pool/latest.json` | 最近一次完整快照 |
| `.npu-pool/observations.sqlite3` | 历史观测（数天，约 370 MB） |
| `.npu-pool/service.json` | 服务 PID / URL / workspace |
| `NPU机器池.html` | 看板快照，与 `/` 同源 |

硬规则：

- 不要在本工作区或其他目录复制这些脚本，也不要再运行一次 `--serve`。`WORKSPACE` 由脚本位置推导，健康检查还校验 `workspace` 字符串，第二个实例会抢 18868 端口并各自采样，两边看到的“空闲”会互相矛盾。
- 选机和轮询只用这套服务与脚本，不为查进度维持 ad-hoc SSH 会话。

## 常用命令

服务本身可以用 `<repo>\start-service.bat` 起停（幂等，已在跑就直接报状态）：

```
start-service.bat            启动；已在运行则只打印状态，退出码 0
start-service.bat status     打印 pid / workspace / url / 快照年龄 / 可达台数
start-service.bat stop       按 service.json 的 PID 停，先核对命令行含 ascend_npu_pool.py
```

从任意目录调用 canonical 路径即可（脚本会自己定位 workspace）：

```powershell
$pool = '<repo>\scripts\observe_ascend_pool.ps1'
& $pool              # 打印快照总表（服务未起时自动拉起）
& $pool -Select      # 只输出排名第一的可派发主机（默认 A5）；无合格机时退出码 1
& $pool -Arch A3 -Select   # 申请 A3 机器（本批为 80.5.17.101 / .103；默认 A5）
& $pool -Details     # 表后附每张卡的 HBM 与 PID 数
& $pool -Json        # 输出整份快照 JSON（含 eligible、usage、conflict_forecast）
& $pool -Only <host>
& $pool -Exclude <host> -Exclude <host>
& $pool -Project megakernel -Select     # 指定占用方标识（默认取当前目录名）
& $pool -Count 2                        # 多机：取 2 台同属一个 HCCL 连通池且可调度的机器
& $pool -Pick "<host>,<host>" -ExpectedMinutes 60   # 显式指定多机：校验候选与同池，按给定顺序输出
& $pool -HcclProbe                      # 全量重测连通池（每台占 1 张空闲卡 30-60 秒）
& $pool -HcclProbe -HcclHosts <host>   # 新机器接入后单机测一次并入池
& $pool -Recover                        # 连不上远端的首选动作：断开陈旧 PPP 会话让 VPN 重拨（无需提权）
& $pool -Select -ExpectedMinutes 60     # 选机（只读）：按实际预估机时做低忙准入判断
& $pool -Reserve -ExpectedMinutes 60 -Run @('bash','/mnt/share/<user>/x.sh')   # 无窗口则持久排队
& $pool -Follow -ExpectedMinutes 60 -Run @('bash','/mnt/share/<user>/x.sh')   # 提交并跟踪到结束
& $pool -Queue                          # 查看预约队列（状态/等待原因）
```

看板：<http://127.0.0.1:18868/>，`/api/latest` 是同一份 JSON，`/health` 返回服务身份与 workspace。页面顶部可改「连续空闲门槛」（默认 180 秒，`POST /api/config`）并可选「保守/一般/激进」抢断容忍方案（`POST /api/preset`，默认 moderate；三档只控制冲突概率与忙碌度阈值，空闲门槛只看上方配置，见 SELECTION-RULES 4.3），每行主机名旁有「拉黑/解禁」（`POST /api/blacklist`）。**主机表每行有「抢断方案」下拉框**：可单独选择「跟随全局 / 保守 / 一般 / 激进」，单机覆盖优先于全局（`POST /api/host-preset`，`{"host":"<ip>","preset":"..."|"global"}`；快照行带 `preset_override`/`preset_effective`，`/api/admit` 带 `preset_by_host`/`thresholds_by_host`）。改动落盘 `.npu-pool/config.json`、下一轮采样生效、对所有会话有效。主机表有「机器池」列与图例：同一 HCCL 连通池（`.npu-pool/clusters.json`）的主机共享同一底色。
快照新鲜度上限 30 秒：更旧的快照不得用于派发。

## 可以派发的门槛

一台机器要同时满足才进候选：

1. 本轮采样成功（`known`），8/8 张卡都上报，`npu-smi` 正常退出。
2. 每张卡 `health ∈ {OK, Normal, Healthy}`、有空闲标记、无进程、型号 = `Ascend950DT`。
3. 容器 `<container>`（或清单里登记的容器）处于 `running`。
4. 当前没有外部租约（`/run/lock/npu-pool.lock` 未被别的作业持有）。
5. 连续 **超过配置门槛（默认 180 秒）** 没有观测到外部占用（`min_external_idle_s`，网页可改）。看到外部进程会清零；短暂查询失败/缺测（**单次连续** ≤300 秒即 30 tick）**不清零**并把这段时间计入（SSH 抖动不打断空闲计时）；单次无样本跨度 >300 秒（≥31 tick）才重置。
6. 快照年龄 ≤ 30 秒。

属于本项目租约的进程显示“本服务占用”：不重置空闲计时，但持有租约期间同样不能重复派发。

单台 SSH 查询超出本轮 9 秒窗口时，该机记为 `unknown`，其余机器照常发布；迟到的结果丢弃，同一台机器最多一个查询在途。

## 排序

完整、与代码一一对应的规则见 `<repo>\SELECTION-RULES.md`（门槛、空闲计时、排序键、派发期约束、退出码、原因列对照）。下面是摘要。

合格的机器按下列键**从低到高**排队：

1. 是否 `LAST_RESORT`（`<host>` 排在所有合格机之后）
2. 冲突概率（有 `-ExpectedMinutes` 时按该窗口估计；样本不足视为未知，排在有估计的之后）
3. 近 2 小时“有进程”样本占比
4. 近 2 小时占卡比例
5. 近 24 小时忙频率
6. 近 24 小时占卡比例
7. 近 2 小时、近 24 小时有效样本数（取负，样本多者优先）
8. 是否 `PREFERRED`（`<host>` 优先）
9. `ascend_npu_hosts.json` 里的清单顺序

## 派发与租约

```powershell
& $pool -Wait -Run @('bash', '/mnt/share/<user>/workspace/.../run_xxx.sh')
& $pool -Wait -RetryOnConflict -Exclude <host> -Exclude <host> -Run @('bash', '...')
& $pool -ExpectedMinutes 90 -StopAt (Get-Date).AddHours(2) -Run @('bash', '...')
```

- `-Wait`：当下没有合格机时等下一次采样，不立刻失败。
- `-RetryOnConflict`：可从头安全重跑的任务，遇外部占用按最新快照自动重选。
- `-RetryOnFailure`：已确认退出且可重跑的任务，失败后换机重试。
- `-StopAt`：带时区的时间点，到点停止派发并结束本次作业；为清理租约留余量。
- `-ExpectedMinutes`：预计占用时长，用于冲突概率估计。
- `-Project`：占用方标识，派发后网页与表格显示「本机项目 xxx 占用」；默认取调用时的当前目录名，工具目录会回退成「本服务占用」。

执行期语义：先取远端锁 `/run/lock/npu-pool.lock`，再做两次现场复核；客户端通过原 SSH 连接把服务采到的 PID 发给持锁进程，按容器范围、`NPU_POOL_TOKEN` 环境变量、进程启动时间核对归属。观测中断或发现外部占用时，只清理本次 token 的进程，不碰别人的。短暂观测失联（≤300 秒）不杀任务：任务在本机用 `npu-smi info` + 容器 PID 复核，无外部 PID 就继续；本机复核也不可用超过宽限才以 77 中止。

## 机器清单与固定规则

十四台（12 台 A5 + 2 台 A3），SSH 用户 `root`，共享 `/mnt/share`；全部使用容器 `<container>`：

`<host>`、`.118`、`.122`、`.180`、`.184`、`.188`、`.192`、`<host>`、`<host>`、`<host>`、`<host>`、`<host>`、`80.5.17.101`（A3）、`80.5.17.103`（A3）
`<host>` 已于 2026-12-12 迁到标准容器 `<container>`，不再需要 `-Exclude`。

- `<host>` 已拉黑，不参与观测；收到明确恢复指令才加回清单。
- `<host>` 已按要求从机器清单移除（不可用），不再观测或派发。
- `<host>` 于 2026-12-25 重新接入：重装后主机键变更（旧 known_hosts 备份为 `known_hosts.bak-122-20261225`），一次性密码登录补装项目公钥、从 `.118` 导出 `<image-id>` 镜像并 `docker load`，按固定 docker run 重建 `<container>`，随后用 `-HcclProbe -HcclHosts <host>` 重新并入池。
- `<host>` 的容器曾缺失（11-28 起暂停派发）。2026-12-11 用共享盘 `day20261105` 包重建、暂停已解除；它的镜像比机池标准的 `day20261103` 新两天，跨机数值对比要单独标注。
- `<host>` / `.104` 的 key 认证曾整体失败（`Permission denied (publickey…)`）。2026-12-07 21:41 用用户给的 root 密码一次性登录补装项目公钥后已恢复观测，`.104` 为 `<container>`、`.103` 当时是旧容器 `vllm-ascend11`（2026-12-12 已迁到 `<container>`）。
- `.103` / `.104` 曾处于 `exited`：观测服务发现容器是 `created/exited` 且节点全空闲时，会自己 `docker start` 项目容器（每 60 秒重试一次），不必手工起。
- 重装过的机器历史样本少，近 2 小时 / 24 小时忙率都是 0，排序会把它顶到最前面。要固定用某台就显式 `-Only`，不要指望排序的稳定偏好。
- `<host>` 是用户指定的**最低优先级**机器：即使全空闲也排在其他合格机之后（`LAST_RESORT_HOSTS`），派发重试时同理。只有其余机器都不可用时才会轮到它。
- 所有远程机器共享 `/mnt/share`（容器内同样是 `/mnt`）；用户主目录 `/mnt/share/<user>`，产物与仓库都放这里。Git 凭据在 `/mnt/share/<user>/.git-credentials`（600，仅 root 可读），不要打印或复制其内容。GLM-5.3 Flash 工程在 `/mnt/share/<user>/workspace/megakernel-agent/mega-glm`。
- 服务器容器里的 Claude 只做已明确的测试、日志对账、制品校验和报告生成；关键源码、并行语义、异常处理和实机验收由主设计者负责。记录实际命令、退出状态和产物路径。
- `<host>` / `.116`（2026-12-16 由 Antigravity 加入）：容器里是 **python 3.12.13 + torch 2.13.0 + torch_npu 2.13.0.post1**，镜像是 `nightly-ci-main-a5-...-20261211-r290`，和主力机的 3.11.10 / torch 2.10 不是同一套。HCCL 探针已改成自动选解释器（优先 `/usr/local/python3.11.10/bin/python3`，找不到就用 `python3`）。跨机数值对比要单独标注。

## NPU 代际与申请参数（A5 / A3）

- **默认只申请 A5**（`Ascend950DT`）；需要 A3（`Ascend910`）时显式传 `-Arch A3`（Python `--arch A3`；HTTP `/api/admit?arch=A3`，`/api/dispatch/prepare` 与 `/api/reservations` body 的 `"arch":"A3"`）。只接受 `A5`/`A3`。
- 看板「机器优先级」有 **A5 / A3 两个 Tab**；A3 声明在 `scripts/ascend_npu_host_arch.json`（缺省 A5），实际型号由 `npu-smi` 识别（A3 每台 8 NPU × 2 chip，按 NPU 槽位聚合占用/HBM）。预约按提交的 `arch` 只在对应代际调度。
- A3 两台 `80.5.17.101` / `80.5.17.103` 已加入清单并观测：SSH 走 `~/.ssh/config` 的 `ProxyJump root@<host>`（本机无 80.5.17.0/24 直连路由），已补装本机公钥。**两台尚无项目容器 `<container>`**（现有容器属于其他用户），且其 `/mnt/share` 是另一套 A3 NFS，没有 `/mnt/share/<user>`；容器未就绪前不满足派发条件。

## 连上机器后：先确认容器

- `docker inspect --type container --format '{{.State.Status}}' <容器>`
  - `running` → `docker exec -w /mnt/share/<user> <容器> …`
  - `created`/`exited` → `docker start <容器>`，等几秒确认（池服务也会自愈）
  - 不存在 → 按 `<repo>\CONTAINER-SPEC.md` 的固定命令创建；镜像只认 `<image-id>`
- Ubuntu 基底的镜像 `.bashrc` 对非交互 shell 提前 return，`source` 不生效，需把 node/npm/claude 软链到 `/usr/local/bin`（见 CONTAINER-SPEC 第 5 节）。
## 新机器准入（用户给出 IP + 密码后）

**用户目录必须由用户选择**：接入新机器或首次配置某个架构的共享目录时，Agent 必须先询问用户“这台机器共享盘上使用哪个用户目录”（例如 `/mnt/share/<用户确认的目录名>`），再把确认值通过 `--workdir` 传给 `machine_cli add`（只保存在本机 `.npu-pool/settings.json`）。不得从仓库、模板、历史命令或旧配置中猜测/复制用户名，也不得在仓库中写死真实用户目录；仓库内只允许 `/mnt/share/<user>` 这类占位符。共享盘不存在或用户未选择时停下报告，不创建目录/容器。

密码只用于本次 SSH 登录，不写入任何文件、命令参数、报告、日志或持久环境变量。任一步失败就停下并报告实际命令、退出状态和原因。

1. 以 `root` 登录，先确认 `/mnt/share/<user>` 存在；不存在立即结束，不改 SSH 和 Docker 配置。
2. 确认 `/root/.ssh/authorized_keys` 含项目公钥（`ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIM3sOhG6ZWcQOBW6oQreecMNbFBWmO9uLgknDhyv0q7E china\<user>@AM2209011136MLV`），只在缺失时追加，`.ssh` 保持 `700`、`authorized_keys` 保持 `600`。
3. `machine_cli add` 默认容器名 `vllm-ascend-latest1313`，并自动确保容器：先在本地镜像中取 repository/tag 匹配 `vllm-ascend` 或 `vllm_ascend` 的最新镜像（按 `CreatedAt`，按 A5/A3 排除显式标注另一代际的 tag）；本地没有时只在 `/mnt/share` 顶层和 `/mnt/share/images` 中按 mtime 取最新的匹配归档并 `docker load`；随后按 `docs/CONTAINER-SPEC.md` 的固定 `docker run` 创建。已有同名容器不删除不重建（running 复用，created/exited 启动）；找不到镜像/归档或共享目录不存在就停止报告。可用 `--container` 覆盖容器名，`--no-create`/`--no-verify` 跳过自动创建。
4. 以 `/mnt/share/<user>` 为工作目录进容器，`~/.bashrc` 缺 `source /mnt/share/<user>/set_env.sh` 时追加（见 CONTAINER-SPEC 第 5 节）。
5. `source ~/.bashrc` 后验证 `npm`、`claude` 都可用且退出码为 0；两项都过才算接入完成。

## 凭据失效时补公钥（密码登录一次）

已入池机器如果突然报 `Permission denied (publickey…)`，说明公钥被清掉了（重装、换账号）。用户给出 root 密码后，按下面做，**只登录这一次**：

Windows 的 OpenSSH 没有 `sshpass`，但它认 `SSH_ASKPASS`。密码只放进当前进程的环境变量，askpass 脚本本身不含密码，用完即删：

```powershell
$ask = Join-Path $env:TEMP 'onetime-askpass.cmd'
Set-Content -LiteralPath $ask -Value '@echo %NPU_ONETIME_PW%' -Encoding ascii
$env:SSH_ASKPASS = $ask; $env:SSH_ASKPASS_REQUIRE = 'force'; $env:DISPLAY = ':0'
$env:NPU_ONETIME_PW = '<一次性口令>'
ssh -o PreferredAuthentications=password -o NumberOfPasswordPrompts=1 root@<host> `
  "mkdir -p /root/.ssh; chmod 700 /root/.ssh; touch /root/.ssh/authorized_keys; chmod 600 /root/.ssh/authorized_keys; grep -qF '<项目公钥>' /root/.ssh/authorized_keys || echo '<项目公钥>' >> /root/.ssh/authorized_keys"
$env:NPU_ONETIME_PW = $null; $env:SSH_ASKPASS = $null; $env:SSH_ASKPASS_REQUIRE = $null
Remove-Item -LiteralPath $ask -Force
```

随后立刻用 `ssh -o BatchMode=yes root@<host> hostname` 复核密钥登录，通过后不再保留任何密码痕迹。
`Host key verification failed` 是另一类问题（known_hosts 里的主机键变了），不要用这条流程绕过，先查清楚再动。

## 排错

- 全局 `unknown` 且原因是 `Host key verification failed`：主机键变更，先核对再决定是否重建信任；`Permission denied (publickey…)` 则是公钥缺失，按上一节补。
- 全局 `unknown` 且原因是 `ssh: connect to host … port 22: Permission denied`：这不是 SSH 凭据问题，是本机到 `<host>/8` 的直连被 VPN 策略拒了（ICMP 还通、HTTPS 走代理正常、`github.com:22` 一起被拒）。按下一节恢复。
- 全局 `unknown` 且原因都以 `TypeError:` / `NameError:` 等 Python 异常开头：**本机采集代码坏了**，不是服务器故障。服务每轮把 `ascend_npu_pool.py` 的当前内容流式发到远端执行，磁盘代码即运行代码。看板会出红色横幅、快照带 `local_error`；修好脚本并重启服务即可。
- `-Select` 退出码 1：没有合格机，用不带参数的调用看每台的原因列（“空闲观察 N 秒，需超过 180 秒”常见，阈值可配）。
- 服务没起来：`& $pool` 会尝试 `--ensure-service`；仍失败看 `.npu-pool/service.log`，并确认 `127.0.0.1:18868/health` 里的 `workspace` 是 `<repo>`。
- 快照超过 30 秒：服务卡住或被杀，先修服务再派发；不要用旧快照抢机器。
- PATH 上的 `python` 可能是 Microsoft Store 占位符：`observe_ascend_pool.ps1` 已按 Codex runtime → DSH runtime → PATH 的顺序选解释器，直接调用包装脚本即可。
- 历史数据 `observations.sqlite3` 增长很快（每 10 秒 × 10 台），只读查询用 `mode=ro`，导出原始 `npu-smi` 文本用 `--raw-dir`。

## 本机 VPN / 网络掉线的恢复（用户 2026-12-10 验证有效）

症状：11 台全 `unknown`、报 `port 22: Permission denied`；`ping` 通、TCP 立即被拒、HTTPS 正常。**观测服务无需重启**，它会继续每 10 秒重试，网络一恢复就自动重新采样（短暂断网造成的观测缺口 ≤300 秒不再清零连续空闲；更长的断网才从恢复点重新累积）。

恢复步骤（需要管理员权限的 cmd）：

> **恢复顺序**：① `& $pool -Recover`（断开陈旧 PPP，免提权）→ ② 关 Wi-Fi 等 30 秒再开（需管理员；12-12 10:15 实测这样恢复了）→ ③ `vpn-fix\fix-vpn.cmd`（UAC，删路由/ini/重启客户端）。
> 已封装成 `D:\tools\aitools\vpn-fix\fix-vpn.cmd`：双击运行（UAC 提权），它会删路由、删 `vpn.ini`、清 OpenVPN 配置、重启客户端，然后每 10 秒探测 `<host>:22`，通了自动退出。`/dry` 只打印计划，`/y` 跳过确认。

1. 连接外网和 xGate。
2. 以管理员身份运行 cmd，删掉默认路由：`route delete 0.0.0.0`
3. 删 `C:\Program Files (x86)\VPNClient\config\vpn.ini`。
4. 删 `C:\Program Files\OpenVPN\config` 下的所有配置文件。
5. 重新运行 VPN Client，连接“绿区实验室”。
6. **每次网络断开重连都要重做第 2、3 步**，否则又会退回到“直连被拒”的状态。

恢复后先 `ssh -o BatchMode=yes root@<host> hostname` 验证，再看池表。
