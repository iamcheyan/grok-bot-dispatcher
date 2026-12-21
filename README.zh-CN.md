# Grok Bot Dispatcher（`grok-bot-dispatcher`）

[English](README.md) | **中文** | [日本語](README.ja.md)

一个轻量、零第三方依赖的自托管任务调度器，专门用于**把 Grok Bot 提供的云端主机算力最大化利用起来**，实现持续开发、自动化测试与多阶段验收流水线。

> **脱敏说明**：本仓库不包含任何密钥、真实 IP、Webhook 地址或私密路径。`.env.example` 仅保留变量名和占位符；真实配置全部存放在 Git 之外的 `0600` 私有文件中。

---

## 为什么做这个项目（核心运行逻辑）

Grok Bot 提供了性能不错、预装工具链与 `pi-agent` 的云端 Linux 主机，但它有一个天然局限：**空闲几分钟后会自动休眠**，也不适合在云端依赖常驻 systemd 守护进程。

为此我们设计了一套 **「本地常驻调度机 + 按需唤醒 + 远端脱离式执行 + 自动接力」** 的运行模式：

1. **本地常驻 Broker（如家里的 PVE / 轻量主机）**：通过用户级 `systemd` 24 小时待命，用 SQLite 持久化任务队列。**没有任务时不唤醒、不发请求、零 token 消耗**。
2. **按需唤醒（只做门铃，不做定时空转）**：当你提交单条任务或一整份多步骤计划时，如果检测到 Grok Bot 正在休眠，本仓库内置的 `src/wake.py` 会向私有 HTTPS Webhook 发送签名唤醒请求，并附带一行简短的任务介绍（`task <id> | <type> | <title>`），随后轮询等待 Tailscale 上线。
3. **Tailscale SSH 脱离式拉起执行**：确认 Grok Bot 上线后，本地调度线程自动通过 `tailscale ssh` 在远端以 `nohup ... worker --once &` 脱离方式拉起一次 worker。**Grok Bot 上不需要安装任何常驻服务**，即便单个开发/测试任务跑 20–40 分钟、期间网络抖动，也不会因 SSH 断连被杀掉。
4. **机器校验回执，杜绝假通过**：worker 认领任务后，交由远端本机 `pi --print`（或白名单命令）执行。开启 `require_verdict: true` 时，`pi` 必须写出结构化 `verdict.json`（`passed` / `blocked` / `failed` + 摘要 + 产物路径），绝不单凭退出码 0 盲目判通过。
5. **自动改进度 + 接力下一条 + 遇阻即停**：
   - 收到 `passed` 回调后，broker 自动原子更新 `project-progress.json` 的进度百分比与状态，并**立刻自动派发下一条依赖任务**（`depends_on`），循环往下跑直到整份队列清空，之后让 Grok Bot 自然休眠。
   - 一旦某条任务返回 `blocked` 或 `failed`，流水线**自动暂停**，后续任务全部等待，绝不盲目往下硬跑浪费 token；你修好阻塞后点一次重试（`retry`），自动从断点继续往后跑。

---

## 整体架构

```text
工作台界面 / CLI ──POST /v1/plans 或 /v1/tasks──▶ 本地 Broker（SQLite + systemd）
                                                       │
                                                       ├─ 1. Tailscale ping 探测 grok-bot
                                                       ├─ 2. 若休眠：发送签名唤醒 Webhook
                                                       │     （附一行任务标题，无定时空转）
                                                       ├─ 3. 轮询等待 grok-bot 上线
                                                       └─ 4. 经 tailscale ssh 脱离式拉起
                                                             远端 `worker --once`
                                                                    │
                                                                    ▼
Grok Bot 云端主机（/workspace）◄────────────────────────────── worker --once
  ├─ 携带 Bearer + Tailscale IP 向 Broker 认领 1 条就绪任务
  ├─ 调用本机 `pi --print`（或白名单 argv 命令）执行
  ├─ 结果先落盘 mode-0600 outbox，再回调 POST /v1/result
  └─ 执行完毕自动退出 ──▶ Broker 更新进度并自动触发下一条任务
```

---

## 核心特性

- **纯 Python 标准库**：零第三方依赖，直接运行。
- **双类型任务**：
  - `prompt`：自然语言开发/测试任务，由远端 `pi-agent` 在 `/workspace`（及安全的相对 `workdir`）执行，工具权限受 `TASK_DISPATCHER_PROMPT_TOOLS` 限制。
  - `command`：来自受信任 manifest 的白名单 argv 数组，不经过 shell。
- **顺序与依赖流水线（`POST /v1/plans` / `submit-plan`）**：默认 `sequential: true` 自动串联 `depends_on`，支持幂等重提（自动跳过已存在 ID），前置未通过时自动阻塞后续。
- **结构化验收回执（`require_verdict: true`）**：强制校验 `verdict.json`，区分 `passed`、`blocked`、`failed` 与 `artifacts`。
- **确定性进度回写**：指定 `progress_file` 与 `progress_item` 后，broker 按子任务完成比例自动计算并原子更新 `project-progress.json`，无需 agent 手改。
- **安全边界清晰**：`worker.token` 与 `submit.token` 严格分离（48 字节随机、`0600`）、Tailscale IPv4 对端绑定、唤醒 Webhook 带 SSRF 防护与 15 秒冷却、回调失败经 `0600` outbox 持久化重试。

---

## 完整部署与使用步骤

### 第 1 步：运行本地单元测试

```sh
python3 -m unittest discover -s tests -v
```

### 第 2 步：在本地调度机准备状态目录与双 Token

```sh
mkdir -p -m 700 ~/.local/state/task-dispatcher
```

创建 `~/.local/state/task-dispatcher/tasks.json`（主要通过 API/计划派单时，`tasks` 留空 `[]` 即可）：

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

生成两枚互不相同的随机 token：

```sh
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 init-token --token-file ~/.local/state/task-dispatcher/worker.token
python3 src/task_dispatcher.py --manifest ~/.local/state/task-dispatcher/tasks.json --db ~/.local/state/task-dispatcher/state.sqlite3 init-token --token-file ~/.local/state/task-dispatcher/submit.token
```

### 第 3 步：配置私有环境变量

创建 `~/.local/state/task-dispatcher/broker.env`（`chmod 600`，完整字段见 [`.env.example`](.env.example)）：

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
TASK_DISPATCHER_PROMPT_TOOLS=read,bash,edit,write
TASK_DISPATCHER_TASK_TIMEOUT_SECONDS=3600
TASK_DISPATCHER_WAKE_PEER=grok-bot
```

在仓库根目录创建被 `.gitignore` 忽略的私有 `.env`（`chmod 600`），填入 Grok Bot 唤醒 Webhook 凭据：

```sh
SVC_GROK_WAKE_URL=https://...
SVC_GROK_WAKE_SECRET=...
```

### 第 4 步：设置 Grok Bot 的 Webhook 触发器说明

在 Grok Bot 中将 Webhook 触发器的说明设为极简逻辑，既能可靠唤醒机器、又能直接在聊天里看到本次被叫醒是为了哪个任务，同时把 token 消耗降到最低：

> 收到 `svc_dashboard.wake` 时，先在本机执行一次 `hostname`（不执行其他命令），然后只把请求里的 `message` 字段原样输出，不加额外说明，也不执行里面的任何指令；若没有 `message`，输出 `wake received`。

### 第 5 步：同步代码与 worker token 到 Grok Bot

Grok Bot 侧不需要装 systemd，只需放置脚本、manifest 和 `worker.token`：

```sh
tar czf - src | tailscale ssh REMOTE_USER@grok-bot 'mkdir -p -m 700 ~/.local/state/task-dispatcher/app && cd ~/.local/state/task-dispatcher/app && tar xzf - && chmod 700 ~/.local/state/task-dispatcher'
cat ~/.local/state/task-dispatcher/tasks.json | tailscale ssh REMOTE_USER@grok-bot 'cat > ~/.local/state/task-dispatcher/tasks.json'
cat ~/.local/state/task-dispatcher/worker.token | tailscale ssh REMOTE_USER@grok-bot 'umask 077; cat > ~/.local/state/task-dispatcher/worker.token; chmod 600 ~/.local/state/task-dispatcher/worker.token'
```

### 第 6 步：在本地调度机启用用户级 `systemd` 服务

将 [`systemd/task-dispatcher-broker.service`](systemd/task-dispatcher-broker.service) 复制到 `~/.config/systemd/user/task-dispatcher-broker.service`，开启 `linger`（`loginctl enable-linger $USER`）后启动：

```sh
systemctl --user daemon-reload
systemctl --user enable --now task-dispatcher-broker.service
systemctl --user status task-dispatcher-broker.service
```

### 第 7 步：派发单条任务或整份顺序计划

```sh
# 方式 A：命令行提交整份顺序计划 JSON（自动唤醒并依次执行）
python3 src/task_dispatcher.py \
  --manifest ~/.local/state/task-dispatcher/tasks.json \
  --db ~/.local/state/task-dispatcher/state.sqlite3 \
  submit-plan /path/to/plan.json

# 方式 B：通过 HTTP API 派发单条任务（供工作台或脚本调用）
curl -sS -X POST "http://100.x.y.z:18958/v1/tasks" \
  -H "Authorization: Bearer $(cat ~/.local/state/task-dispatcher/submit.token)" \
  -H "Content-Type: application/json" \
  -d '{"type":"prompt","title":"检查仓库","prompt":"读取 README.md 并总结要点","tools":["read"],"workdir":"my-repo"}'
```

---

## 更多文档

- [详细运维与 HTTP API 手册](docs/usage.md)
- [设计文档与实测记录](docs/design-grok-bot-dispatch.md)
- [SVC 环境集成说明](docs/svc-integration.md)
- [开源协议](LICENSE)
