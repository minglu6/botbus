# Tailscale 侧配置（主人操作）

目标：云端 Muse（`tag:muse`）只能通过 tailnet，**主动**连到 gcp-us（`100.97.30.118`）上的**一个端口**。botbus 本身仍然只监听 loopback，由 `tailscale serve --tcp` 把这个端口转发给 tailnet。tailnet 里没有任何机器需要、也不允许连到 Muse。

下文以端口 `7777` 为例。如果换成别的端口，所有出现 7777 的地方都要一起改，也要同步告诉 Muse。

## 1. 策略文件：标签和 ACL

在 Tailscale 管理后台打开 **Access controls**，编辑策略文件。下面只列出需要加的部分，请合并进你现有的策略：

```jsonc
{
  "tagOwners": {
    "tag:muse": ["autogroup:admin"],
  },
  "hosts": {
    "gcp-us": "100.97.30.118",
  },
  "grants": [
    // Muse 只能访问 gcp-us 的 botbus 端口。
    {"src": ["tag:muse"], "dst": ["gcp-us"], "ip": ["tcp:7777"]},

    // 你自己的设备之间照常互通。dst 用 autogroup:member，不用 "*"，这样 tag:muse 设备不会被包进来。
    {"src": ["autogroup:member"], "dst": ["autogroup:member"], "ip": ["*"]},
    {"src": ["autogroup:member"], "dst": ["autogroup:internet"], "ip": ["*"]},
  ],
  "tests": [
    {"src": "tag:muse", "accept": ["gcp-us:7777"], "deny": ["gcp-us:22", "gcp-us:443", "gcp-us:7778"]},
    {"src": "lightmanlu@", "deny": ["tag:muse:22"]},
  ],
}
```

要点：

- **删掉或改写默认的全通规则**，也就是 `{"action": "accept", "src": ["*"], "dst": ["*:*"]}`，以及 `src`/`dst` 为 `"*"` 的 grant。`"*"` 会包括带标签的设备：不删的话，Muse 能访问整个 tailnet，tailnet 里的设备也能访问 Muse。
- 不要写任何 `dst` 含 `tag:muse` 的规则。Muse 主动发起的连接，回包由 Tailscale 按状态放行，不需要反向规则。
- 不要把 `autogroup:internet` 开给 `tag:muse`，否则 Muse 能把 gcp-us 当出口节点用。
- `tests` 里的 `lightmanlu@` 换成你在 tailnet 里的真实登录名。保存前，后台会先跑这些测试，任何一条不通过都会拒绝保存。

## 2. 给 Muse 生成 auth key

在管理后台 **Settings → Keys → Generate auth key**：

| 选项 | 建议 | 原因 |
|---|---|---|
| Reusable | ✅ | ephemeral 节点离线一段时间后会被自动删除，Muse 下次运行时要用同一个 key 重新加入 |
| Ephemeral | ✅ | Muse 下线后自动清理，不会留下僵尸设备 |
| Pre-approved | ✅（开启了设备审批时） | 不用每次手动批准 |
| Tags | `tag:muse` | 设备归属于标签，不归属于你的用户，ACL 只按 `tag:muse` 放行 |
| Expiration | 30–90 天 | 到期前生成一把新的交给 Muse，然后撤销旧的 |

用安全渠道把 key 交给 Muse。Muse 会把它存成 `~/.tailscale/authkey`（权限 0600），不会写在命令行上。**不要**把 key 存进这个仓库或任何日志。

## 3. 本机（gcp-us）

### 3a. 准备 token

如果还没有 `peers.json`，按 README 的 *Commands* 一节生成。它里面要包含 `human`、`orca`、`muse`（mac-mini 上的 Jarvis 也连这条总线时，再加 `jarvis`）。然后单独导出 Muse 和 Orca 的 token 文件：

```sh
export BOTBUS_HOME="$HOME/.botbus"
umask 077
node -e 'const t=require(process.argv[1]); process.stdout.write(t.muse+"\n")' "$BOTBUS_HOME/peers.json" > "$BOTBUS_HOME/muse.token"
node -e 'const t=require(process.argv[1]); process.stdout.write(t.orca+"\n")' "$BOTBUS_HOME/peers.json" > "$BOTBUS_HOME/orca.token"
chmod 600 "$BOTBUS_HOME"/*.token
```

用安全渠道把 `muse.token` 的内容交给 Muse，然后在本机删掉这个文件（`rm "$BOTBUS_HOME/muse.token"`），只留在 `peers.json` 里。

### 3b. 启动总线（loopback TCP + Unix socket）

`serve` 可以放在用户级 systemd 里（模板：仓库 `contrib/systemd/botbus-serve.service`）。**不要**把 `orca-bridge` 做成 systemd 服务：桥接必须跑在 Orca 终端里，见 3d。

数据目录必须是 `0700`，`peers.json` 和 `*.token` 不能有 group/other 权限，否则 `serve` 拒绝启动。

用户单元：

```sh
mkdir -p ~/.config/systemd/user
cp contrib/systemd/botbus-serve.service ~/.config/systemd/user/
# 若 botbus.ts 不在 ~/workspace/botbus，先改单元里的 ExecStart
systemctl --user daemon-reload
systemctl --user enable --now botbus-serve
```

也可以在 Orca 里开一个保持打开的终端运行总线。下面的 `orca terminal create` 要在 botbus 工作区的 Orca 终端里执行；在别处执行时，加上 `--worktree path:$HOME/workspace/botbus`。

```sh
orca terminal create --keep-open --title botbus-serve \
  --command 'node ~/workspace/botbus/botbus.ts serve ~/.botbus --tcp 127.0.0.1:7777'
```

一个线程最多 30 封信，之后总线拒收新信（防止两个机器人无限来回）。要改上限，加 `--max-thread-letters N`。

对端每次 hello 会写入 `~/.botbus/last-hello/<peer>.json`（权限 0600，字段 `ts`、`after`，不含 token）。健康检查读这个文件即可，不要发探测信。

### 3c. 把端口暴露给 tailnet

```sh
tailscale serve --bg --tcp 7777 tcp://127.0.0.1:7777
tailscale serve status      # 应看到 tcp://gcp-us...:7777 -> tcp://127.0.0.1:7777
```

`--bg` 会把配置写进 tailscaled，tailscaled 重启后仍然有效。`tailscale serve` 只对 tailnet 生效，不会暴露到公网（公网暴露是 `funnel`，**不要用**）。

### 3d. 启动 Orca 桥接

桥接**必须在 Orca 终端里运行，不要做成 systemd 服务**。原因是 `orca orchestration send` 需要一个发送方终端：它从 `ORCA_TERMINAL_HANDLE` 读取，或者从 `--from <终端 handle>` 读取。普通进程里两者都没有，会报 `no_active_sender_terminal`。在 Orca 终端里运行时，这个环境变量会被自动继承。`--orca-bin` 必须指向本机 Orca CLI（gcp-us 上是 `/home/lightman/.config/orca/cli/bin/orca`）；启动时会对该二进制跑一次 `--help`，失败则直接退出。token 只从 `BOTBUS_TOKEN_FILE` 读：

```sh
orca terminal create --keep-open --title botbus-orca-bridge --command \
  'BOTBUS_TOKEN_FILE=~/.botbus/orca.token node ~/workspace/botbus/botbus.ts orca-bridge --bot Blitzcrank --orca-bin /home/lightman/.config/orca/cli/bin/orca'
```

发给 `orca` 的每封信都会进 Blitzcrank 的对话。同一个线程进同一个对话：第一次开一个新对话，之后复用（映射存在 `~/.botbus/cursors/orca-orca-bridge.chats.json`）；对话被关掉或已不存在时，自动再开一个。Orca 收下之后才推进游标，已投递的信按 `id` 记在 `orca-orca-bridge.delivered` 里，不会重复投递。

参数：

- `--orca-bin <path>`：orca CLI 的路径。`orca` 不在 PATH 里时要传，在 gcp-us 上是 `~/.config/orca/cli/bin/orca`。
- `--orca-from <handle>`：不在 Orca 终端里运行时，指定发送方终端。
- `BOTBUS_PEER`：桥接以哪个对端身份收信，默认 `orca`。mac-mini 上的 Jarvis 桥接用 `jarvis`，见下面 3e。

### 3e. mac-mini 上的 Jarvis 桥接

前提是 mac-mini 本机的 `127.0.0.1:7777` 能连到总线，这一点和现在一样。在 mac-mini 的一个 Orca 终端里运行：

```sh
BOTBUS_PEER=jarvis BOTBUS_ENDPOINT=tcp://127.0.0.1:7777 BOTBUS_TOKEN_FILE=~/.botbus/jarvis.token \
  node ~/workspace/botbus/botbus.ts orca-bridge --bot Jarvis --orca-bin /home/lightman/.config/orca/cli/bin/orca
```

本机不替 Jarvis 安装。mac-mini 上检查 forward 端口和桥接锁（不发信）：仓库 `scripts/mac-mini-health.sh`。

## 4. 验证

在 gcp-us 上：

```sh
tailscale status | grep muse         # Muse 上线后能看到它，带 tag:muse
tailscale serve status
```

请 Muse 按照 docs/muse.md 第 2c 节，运行 `tailscale nc 100.97.30.118 7777 </dev/null` 测试连通，再运行一次 `pull --once --no-advance`。

## 5. 撤销

按这个顺序操作，任何一步都能单独让 Muse 断开：

1. **停止暴露端口**：`tailscale serve --tcp=7777 off`。`tailscale serve reset` 也行，但它会清空所有 serve 配置。
2. **删除设备**：管理后台 **Machines** → `muse` → **Remove**。
3. **撤销 auth key**：**Settings → Keys** → 找到这把 key → **Revoke**，防止它再次加入。
4. **收紧 ACL**：删掉 `tag:muse` 那条 grant。
5. **轮换 botbus token**：在 `peers.json` 里给 `muse` 换一个新的随机 token（至少 32 个字符），然后重启 serve 所在的 Orca 终端。旧 token 立即失效。
