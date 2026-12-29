# 远程容器规范（所有会话）

> 目标：任何会话连上远程昇腾主机后，**工作都在对应容器里完成**；宿主机只做只读检查与容器生命周期。
> 容器不存在时按本文件创建，不要退回宿主机干活，也不要换用别的镜像。

## 1. 对应关系

- 容器名以 `D:\tools\aitools\npu-pool-monitor\.npu-pool\machines.json` 为准；
- 现在全部是 `<container>`（`.103` 也已在 2026-12-12 迁到标准容器）。

## 2. 连接后的标准动作

```bash
docker inspect --type container --format '{{.State.Status}}' <容器> 2>/dev/null || echo absent
```

| 结果 | 动作 |
|---|---|
| `running` | 直接进容器：`docker exec -w /mnt/share/<user> <容器> bash -lc '<命令>'` |
| `created` / `exited` | `docker start <容器>`，等 3 秒再确认 `running`（池服务的自愈也会在 60 秒内拉起） |
| `absent`（不存在） | 按第 3、4 节创建 |

宿主机上只允许：`npu-smi info`、`docker ps/inspect/images`、`df`、`ls`、`cat` 日志，以及 `docker start/stop`、`docker exec`。

## 3. 新机器建容器前先选镜像

新添加到机器池的机器默认容器名是 `vllm-ascend-latest1313`（可用 `machine_cli add --container <name>` 覆盖）。`machine_cli add` 默认会自动执行以下流程：

1. 在目标机本地 `docker images` 中查找 repository/tag 匹配 `vllm-ascend` 或 `vllm_ascend` 的镜像，跳过 `<none>` tag 以及显式标注另一代际的 tag（A5 排除含 `a3`、A3 排除含 `a5` 的镜像），按 `CreatedAt` 取最新。
2. 本地没有可用候选时，只在 `/mnt/share` 顶层和 `/mnt/share/images` 查找文件名匹配 `vllm-ascend` / `vllm_ascend` 的镜像归档（`.tar`、`.tar.gz`、`.tgz`、`.tar.xz`、`.tar.zst`、`.tar.bz2`），按 mtime 取最新，`docker load -i <归档>` 后再用加载出的镜像；不扫描其他人的子目录，不拉取远程镜像。
3. 仍找不到镜像/归档 → **停止并报告**，不换用其他镜像。
4. 已有同名容器不删除不重建：`running` 直接复用，`created`/`exited` 执行 `docker start`。用户共享目录不存在时停止并先询问用户目录，不自动创建目录。

旧机器原有的容器不受影响；镜像归档内部 tag 可能与文件名不一致，以 `docker load` 输出为准。

## 4. 固定 `docker run`

```bash
docker run --runtime=runc -u root -it -d --name <container> --net=host --privileged=true --shm-size=500g \
  --device=/dev/davinci_manager --device=/dev/hisi_hdc --device=/dev/ummu --device=/dev/uburma \
  --device=/dev/davinci0 --device=/dev/davinci1 --device=/dev/davinci2 --device=/dev/davinci3 \
  --device=/dev/davinci4 --device=/dev/davinci5 --device=/dev/davinci6 --device=/dev/davinci7 \
  -v /usr/local/Ascend/driver:/usr/local/Ascend/driver \
  -v /usr/local/Ascend/firmware:/usr/local/Ascend/firmware \
  -v /root/host:/root/host \
  -v /usr/local/sbin/npu-smi:/usr/local/sbin/npu-smi \
  -v /usr/local/sbin:/usr/local/sbin \
  -v /usr/local/dcmi:/usr/local/dcmi \
  -v /var/log/npu/:/var/log/npu/ \
  -v /mnt:/mnt -v /tmp:/tmp -v /data:/data \
  -v /etc/ascend_install.info:/etc/ascend_install.info:ro \
  -v /usr/share/zoneinfo/Asia/Shanghai:/etc/localtime \
  -v /usr/lib64:/usr/lib64 \
  -v /usr/local/bin/npu-smi:/usr/local/bin/npu-smi \
  -v /home/:/home/ -v /etc/hixlep:/etc/hixlep -v /etc/hccn.conf:/etc/hccn.conf -v /opt/DPC:/opt/DPC \
  --entrypoint /bin/bash \
  <image-id>
```

命名规则：以 `.npu-pool/machines.json` 中每台机器的 `container` 为准；新机器默认 `vllm-ascend-latest1313`。

## 5. 建完必须做的三件事

```bash
# 1) 只在缺失时追加环境脚本
docker exec <容器> bash -c 'grep -qF "source /mnt/share/<user>/set_env.sh" /root/.bashrc 2>/dev/null || echo "source /mnt/share/<user>/set_env.sh" >> /root/.bashrc'

# 2) 验证工具链（三项都要有输出）
docker exec <容器> bash -c 'source /root/.bashrc >/dev/null 2>&1; command -v npm; command -v claude; npu-smi info | grep -c Ascend'

# 3) 八卡齐全（应为 8）
```

**已知坑：Ubuntu 基底的镜像**里 `/root/.bashrc` 顶部有“非交互 shell 直接 return”，`source ~/.bashrc` 不会执行追加的那行，
`npm`/`claude` 会找不到。这类镜像改用软链落到默认 PATH：

```bash
docker exec <容器> bash -c 'B=/mnt/share/<user>/node-v24.14.0-linux-arm64/bin
for f in node npm npx corepack claude; do [ -x "$B/$f" ] && ln -sf "$B/$f" /usr/local/bin/$f; done'
```

## 6. 禁止事项

- 不在宿主机 `apt`/`yum`/`pip` 安装、不改 `/etc` 或 `/usr/local`、不改 sshd/网络/驱动；
- 不在宿主机直接跑训练、推理、编译；
- 不把产物写到宿主机本地盘，统一放 `/mnt/share/<user>`。

## 7. 与机器池的关系

- **选机器/派发任务**仍然只走机器池（`observe_ascend_pool.ps1`），它会用租约的 `docker exec` 自动在容器里执行；
- 本文件管的是**人工/排查性的直接连接**：连上就进容器，容器没了就按规范建。
