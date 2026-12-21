# Task Dispatcher 使用指南

本文说明如何在本机（broker 所在主机，如 `pve`）部署并运行 `task-dispatcher` 服务，实现**按需唤醒远端主机 → 通过 Tailscale SSH 拉起 `pi` 执行任务 → 回调结果供工作台查询**的完整闭环。

> 所有真实 IP、token、webhook URL 与密钥都保存在本地私有配置中，本文仅包含脱敏占位符。

## 1. 运行方式概览

- **单点 systemd**：只需在 broker 主机上运行一个用户级 `systemd` 服务（`task-dispatcher-broker.service`），远端主机（如 `grok-bot`）不需要安装常驻守护进程或 systemd。
- **按需唤醒（无定时器）**：任务提交或重试后，如果远端主机休眠，broker 会通过 `src/wake.py` 发送带简短任务介绍的 webhook 唤醒它，等待 Tailscale 上线后，自动用 `tailscale ssh` 拉起远端 `worker --once` 逐条执行，队列清空后自动停止。
- **双类型任务**：
  - `prompt`：自然语言任务，交由远端本机 `pi --print` 执行，可在指定工作目录（默认 `/workspace`）及其相对子目录运行，工具权限受 `TASK_DISPATCHER_PROMPT_TOOLS` 限制。
  - `command`：manifest 中预先登记的白名单 argv 命令（无 shell 解释）。

## 2. 部署与启动（pve 用户级 systemd）

### 2.1 准备状态目录与凭证

```sh
mkdir -p -m 700 ~/.local/state/task-dispatcher
```

1. 创建 `~/.local/state/task-dispatcher/tasks.json`（仅用 API 提交任务时，`tasks` 可留空 `[]`）：

```json
{
  "version": 1,
  "source_sha": "0123456789ab",
  "commands": {
    "echo-ok": ["echo", "dispatcher-ok"]
  },
  "tasks": []
}
```

2. 生成两枚独立的 48 字节随机 token（`0600` 权限，worker 与 submit 必须不同）：

```sh
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 init-token --token-file ~/.local/state/task-dispatcher/worker.token
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 init-token --token-file ~/.local/state/task-dispatcher/submit.token
```

3. 创建私有 `~/.local/state/task-dispatcher/broker.env`（`chmod 600`，变量名见 [`.env.example`](../.env.example)）：

```sh
TASK_DISPATCHER_STATE_DIR=/home/USER/.local/state/task-dispatcher
TASK_DISPATCHER_DB=/home/USER/.local/state/task-dispatcher/state.sqlite3
TASK_DISPATCHER_MANIFEST=/home/USER/.local/state/task-dispatcher/tasks.json
TASK_DISPATCHER_TOKEN_FILE=/home/USER/.local/state/task-dispatcher/worker.token
TASK_DISPATCHER_SUBMIT_TOKEN_FILE=/home/USER/.local/state/task-dispatcher/submit.token
TASK_DISPATCHER_LISTEN=100.x.y.z
TASK_DISPATCHER_PORT=18958
TASK_DISPATCHER_WORKER_PEER=100.a.b.c
TASK_DISPATCHER_DISPATCH_SSH=REMOTE_USER@grok-bot
TASK_DISPATCHER_REMOTE_DIR=~/.local/state/task-dispatcher
TASK_DISPATCHER_REMOTE_WORKTREE=/workspace
TASK_DISPATCHER_PI_PROVIDER=magpie
TASK_DISPATCHER_PI_MODEL=group/default
TASK_DISPATCHER_PI_THINKING=off
TASK_DISPATCHER_PROMPT_TOOLS=read
TASK_DISPATCHER_WAKE_PEER=grok-bot
```

4. 将按需唤醒变量写入仓库根目录被忽略的 `.env`（`chmod 600`）：

```sh
SVC_DASHBOARD_GROK_WAKE_CONFIG=/home/USER/.local/state/svc-dashboard/grok-wake.json
SVC_GROK_WAKE_URL=https://...
SVC_GROK_WAKE_SECRET=...
```

### 2.2 同步代码与 worker token 到远端主机

```sh
tar czf - src | tailscale ssh REMOTE_USER@grok-bot 'mkdir -p -m 700 ~/.local/state/task-dispatcher/app && cd ~/.local/state/task-dispatcher/app && tar xzf -'
cat ~/.local/state/task-dispatcher/tasks.json | tailscale ssh REMOTE_USER@grok-bot 'cat > ~/.local/state/task-dispatcher/tasks.json'
cat ~/.local/state/task-dispatcher/worker.token | tailscale ssh REMOTE_USER@grok-bot 'umask 077; cat > ~/.local/state/task-dispatcher/worker.token; chmod 600 ~/.local/state/task-dispatcher/worker.token'
```

### 2.3 安装并启动用户级 systemd 服务

复制模板 [`systemd/task-dispatcher-broker.service`](../systemd/task-dispatcher-broker.service) 到 `~/.config/systemd/user/task-dispatcher-broker.service`，确认用户已开启 `linger`（`loginctl enable-linger $USER`），然后执行：

```sh
systemctl --user daemon-reload
systemctl --user enable --now task-dispatcher-broker.service
systemctl --user status task-dispatcher-broker.service
```

常用运维命令：

```sh
systemctl --user restart task-dispatcher-broker.service
systemctl --user stop task-dispatcher-broker.service
journalctl --user -u task-dispatcher-broker.service -n 50 --no-pager
```

## 3. HTTP API 用法（供工作台或脚本调用）

所有提交/查询接口均需携带 `Authorization: Bearer <SUBMIT_TOKEN>`，且请求来源 IP 必须在允许列表内（默认为 broker 监听地址，可通过 `--submit-peer` 追加）。

```sh
BROKER="http://100.x.y.z:18958"
TOKEN="$(cat ~/.local/state/task-dispatcher/submit.token)"
```

### 3.1 提交 `prompt` 任务

```sh
curl -sS -X POST "$BROKER/v1/tasks" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "type": "prompt",
    "title": "检查仓库状态",
    "prompt": "读取当前目录 README 并总结成两句话。",
    "tools": ["read"],
    "workdir": "my-project"
  }'
```

- `tools`：可选，默认 `["read"]`；允许值 `read` / `bash` / `edit` / `write`，实际执行时受远端 `TASK_DISPATCHER_PROMPT_TOOLS` 上限约束。
- `workdir`：可选，相对于 `TASK_DISPATCHER_REMOTE_WORKTREE`（如 `/workspace`）的安全相对路径，禁止绝对路径与 `..`。
- `id`：可选，自定义任务 ID（如 `zircon-m00`），不传则自动生成。
- `depends_on`：可选，前置任务 ID 列表（如 `["zircon-m00"]`）。前置任务全部为 `done` 后才会被认领；若前置 `failed` 或 `blocked`，后续任务自动暂停等待人工介入。
- `require_verdict`：可选布尔值（默认 `false`）。设为 `true` 时，worker 会在 prompt 末尾附加机器校验的回执要求，`pi` 必须写入 `verdict.json`（`verdict: "passed" | "blocked" | "failed"`、`summary`、`artifacts`）；仅 `passed` 且退出码为 0 才算 `done`，`blocked` 会立即停机且不盲目重试。
- `progress_file` / `progress_item`：可选。指定 broker 本机 `TASK_DISPATCHER_PROGRESS_ROOT`（默认 `~/development`）下的进度 JSON 文件及对应条目 ID；每当任务进入 `running`、`done` 或 `blocked` 时，broker 会按同一 `progress_item` 下所有子任务的完成比例自动原子更新 `progress`（0–100）与 `status`，无需由 agent 手改。
- 返回 `201`：`{"id": "t2026...", "wake": "scheduled"}`。

### 3.1.1 批量提交顺序/依赖计划（`POST /v1/plans`）

适合 M00–M16 这种多阶段验收流水线（`sequential: true` 时自动把相邻任务串成 `depends_on`；重复提交会自动跳过已存在的 ID）：

```sh
curl -sS -X POST "$BROKER/v1/plans" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "version": 1,
    "sequential": true,
    "workdir": "mir2ei-test-reports",
    "tools": ["read", "bash", "edit", "write"],
    "lease_seconds": 3600,
    "require_verdict": true,
    "tasks": [
      {"id": "zircon-m00", "title": "M00 基线", "prompt": "..."},
      {"id": "zircon-m01", "title": "M01 验收", "prompt": "..."}
    ]
  }'
```

也支持命令行导入文件：

```sh
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 \
  submit-plan /path/to/plan.json
```

### 3.2 提交白名单 `command` 任务

```sh
curl -sS -X POST "$BROKER/v1/tasks" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"type": "command", "command": "echo-ok", "title": "健康检查"}'
```

### 3.3 查询任务列表与详情

```sh
# 列表（可选 ?status=pending|running|done|failed|stalled&limit=50）
curl -sS "$BROKER/v1/tasks?limit=20" -H "Authorization: Bearer $TOKEN"

# 单条详情（含 prompt 与 summary）
curl -sS "$BROKER/v1/tasks/<TASK_ID>" -H "Authorization: Bearer $TOKEN"
```

### 3.4 取消与重试

```sh
# 仅可取消 pending 状态的任务
curl -sS -X POST "$BROKER/v1/tasks/<TASK_ID>/cancel" -H "Authorization: Bearer $TOKEN"

# 重试 failed 状态的任务（自动触发按需唤醒与派发）
curl -sS -X POST "$BROKER/v1/tasks/<TASK_ID>/retry" -H "Authorization: Bearer $TOKEN"
```

### 3.5 查询 worker 状态与队列计数

```sh
curl -sS "$BROKER/v1/worker" -H "Authorization: Bearer $TOKEN"
# 返回示例：{"workers":[{"id":"grok-bot","last_seen":"...","online":true}],"pending":0,"running":0}
```

## 4. CLI 用法

```sh
# 本地直接提交一条任务并按需唤醒
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 \
  submit '{"type":"prompt","title":"demo","prompt":"Reply OK","tools":["read"]}'

# 查看任务列表
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 tasks

# 手动测试按需唤醒（先探测，在线则跳过）
set -a && . ./.env && set +a
python3 src/task_dispatcher.py wake --peer grok-bot --message "task manual | command | wake check"
```

## 5. 安全与排障提示

- **Token 隔离**：`worker.token` 只能调用 `/v1/claim` 与 `/v1/result`；`submit.token` 只能调用 `/v1/tasks*` 与 `/v1/worker`。两者不可相同。
- **权限收敛**：默认 `TASK_DISPATCHER_PROMPT_TOOLS=read`（只读）。如需允许改代码或跑命令，请在 `broker.env` 中显式放开，例如 `TASK_DISPATCHER_PROMPT_TOOLS=read,bash,edit,write` 后重启服务。
- **端口冲突**：部署前先用 `ss -ltn` 确认 `TASK_DISPATCHER_PORT` 未被其他服务占用。
- **唤醒验证**：如果任务长期停留在 `pending`，先查 `journalctl --user -u task-dispatcher-broker.service`，再运行 `python3 src/task_dispatcher.py wake` 确认 Tailscale 连通性与 webhook 返回码。
