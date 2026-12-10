# wrtunnel v2.2.2

基于 WebRTC 的内网穿透 / 端口转发工具。无需组网、无需公网 IP：内网机器主动连出到一台可访问的
信令服务器加入受密码保护的「社区」，社区成员之间优先 **P2P 直连**（ICE 打洞，数据端到端加密），
打洞失败时自动降级为 **relay 中继**（由信令服务器桥接）。附带中文 Web 可视化控制台。

本项目受 [pojntfx/weron](https://github.com/pojntfx/weron) 架构启发实现（信令交换 SDP/ICE + pion/webrtc 打洞），
采用 Go 单二进制发布，全部依赖编译期内嵌。

## 平台支持

| 平台 | 文件 |
| --- | --- |
| Windows x64 | `wrtunnel-windows-amd64.exe` |
| Windows x86 | `wrtunnel-windows-386.exe` |
| Windows ARM64 | `wrtunnel-windows-arm64.exe` |
| Linux x64 | `wrtunnel-linux-amd64` |
| Linux x86 | `wrtunnel-linux-386` |
| Linux ARMv6/7 | `wrtunnel-linux-arm` |
| Linux ARM64 | `wrtunnel-linux-arm64` |
| Linux RISC-V 64 | `wrtunnel-linux-riscv64` |
| macOS Intel | `wrtunnel-darwin-amd64` |
| macOS Apple Silicon | `wrtunnel-darwin-arm64` |
| FreeBSD x64 | `wrtunnel-freebsd-amd64` |

全部为 CGO 关闭的静态编译（`CGO_ENABLED=0`），无任何运行时依赖，单文件即可运行。
校验和见 `SHA256SUMS.txt`。

## 快速开始（三步）

**1. 有公网（或双方都可达）的机器上启动信令服务器：**

```bash
wrtunnel server --listen :8898 --console-listen 127.0.0.1:8899 --token 你的控制台令牌
```

**2. 打开 Web 控制台，创建社区**（浏览器访问 `http://服务器IP:8899/`，输入 token）：

控制台里点「新建社区」，填写社区 ID 与密码，页面会显示该社区的信令密钥。
也可直接调 API。**实际上这一步通常可以省略**：客户端默认开启 `--auto-create`，
社区不存在时自动通过管理 API 创建并立即重连。

```bash
curl -X POST "http://服务器IP:8898/api/communities?community=myhome&password=secret"
```

**3. 内网机器暴露端口，外部机器转发到本地：**

```bash
# 内网机器：把本机 127.0.0.1:8080 暴露到社区
wrtunnel client --server ws://服务器IP:8898/ws --community myhome --password secret \
  --expose 127.0.0.1:8080

# 外网机器：本地 9000 端口自动转发到「暴露了 8080 服务」的那个对端（无需填对端 ID）
wrtunnel tcp --server ws://服务器IP:8898/ws --community myhome --password secret \
  --forward 9000:8080
```

短格式 `9000:8080` 会自动发现暴露了 8080 服务的对端；若多个对端都暴露了同一端口，
需要用完整格式 `--forward 127.0.0.1:9000:<对端ID>:8080` 明确指定。之后访问
`http://127.0.0.1:9000/` 即等同访问内网机器的 8080 服务。

链路建立顺序：先尝试 P2P 直连（默认等 15s），失败自动走 relay（`--force-relay` 可强制中继）。

## 命令行参数

### server

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--listen` | `:8898` | 信令 + 管理 API 监听地址 |
| `--console-listen` | `127.0.0.1:8899` | Web 控制台监听地址（空串关闭） |
| `--token` | 自动生成 | 控制台访问令牌（回环绑定时可自动生成） |
| `--api-password` | 空 | 管理 API 独立密码（空表示沿用控制台鉴权） |
| `--config` | 空 | JSON 配置文件路径（社区、设置持久化） |
| `--p2p-timeout` / `--relay-timeout` | 15s / 30s | 直连等待 / 中继等待时长 |
| `--ice` | 空 | STUN/TURN 服务器，可重复：`stun:host:port` 或 `user:pass@turn:host:port`；**客户端为空时自动使用内置公共 STUN 列表（v2.1.0 起）**，传 `none` 彻底关闭；非法条目会输出告警不再静默忽略。服务端 relay 连接仅使用此处显式配置 |
| `--public-ip` | 空 | 服务器在 NAT 后时对外公告的公网地址（可重复，relay 用） |
| `--relay-udp-port` | 0 | 固定 relay 中继的 UDP 端口（0=系统随机；公网部署建议固定以便放行防火墙） |
| `--verbose` | 关 | 开启 DEBUG 级日志 |

### client / tcp

| 参数 | 说明 |
| --- | --- |
| `--config` | 客户端配置 JSON 文件，预置 server/community/password/exposes/forwards 等 |
| `--server` / `--community` / `--password` | 信令地址与社区凭据（可用环境变量 `WRTUNNEL_SERVER` / `WRTUNNEL_COMMUNITY` / `WRTUNNEL_PASSWORD` 预置） |
| `--expose` | client 专用，暴露的本地 TCP 地址，可重复 |
| `--expose-udp` | client 专用，暴露的本地 **UDP** 地址（v2.2.0 起），可重复，如 `127.0.0.1:53` |
| `--forward` | tcp 专用，TCP 短格式 `本地端口:服务端口`（自动发现对端）或完整格式 `本地地址:对端ID:服务端口`，可重复 |
| `--forward-udp` | tcp 专用，**UDP** 转发（v2.2.0 起），格式同上，可重复，如 `5353:53` |
| `--key` | 端到端加密密钥（默认取社区密码） |
| `--force-relay` | 跳过 P2P，强制走中继 |
| `--ice` | STUN/TURN 服务器，可重复；**空 = 自动使用内置公共 STUN 列表（v2.1.0 起）**，`none` = 彻底关闭（仅环回/直连场景） |
| `--auto-create` | 社区不存在时自动创建（**v2.0 起默认开启**，用 `--auto-create=false` 关闭；需服务端未设置 --api-password） |
| `--web-listen` | 本地只读 Web 面板监听地址，如 `127.0.0.1:9100`（仅允许回环，空则不启用） |
| `--quiet` | 只输出错误 |
| `--verbose` | 输出调试日志（ICE 候选、连接状态变化、relay 信令） |

配置优先级：命令行参数 > 环境变量 > `--config` 文件。配置文件格式
（兼容 UTF-8 BOM）：

```json
{
  "server": "ws://203.0.113.10:8898/ws",
  "community": "home",
  "password": "secret",
  "exposes": ["127.0.0.1:8080"],
  "exposesUdp": ["127.0.0.1:53"],
  "forwards": ["9000:8080"],
  "forwardsUdp": ["5353:53"],
  "ice": ["stun:stun.l.google.com:19302"],
  "forceRelay": false
}
```

写好配置文件后，日常启动只需：

```bash
wrtunnel client --config myhome.json      # 内网机器
wrtunnel tcp --config myhome.json         # 内网机器（文件里带 exposes）
```

## UDP 转发（v2.2.0+）

除 TCP 外，wrtunnel 支持转发 UDP 服务（DNS、游戏、WireGuard 等）：

```bash
# 内网机器：暴露本机 UDP 服务
wrtunnel client ... --expose-udp 127.0.0.1:53

# 访问端：本地 5353 → 对端 UDP 53（短格式自动发现对端）
wrtunnel tcp ... --forward-udp 5353:53
```

实现要点：UDP 走与 TCP 多路复用通道并行的**独立非有序、不可靠 DataChannel**
（`MaxRetransmits=0`），保留 UDP 低延迟语义，不会因丢包重传阻塞；
同一链路的 TCP 与 UDP 通道独立工作、互不影响。每条客户端地址一个 NAT 式会话绑定，
空闲 60 秒自动回收；单个数据报上限 60 KB。relay 模式下 UDP 数据同样经服务端
桥接（两条不可靠通道直通桥接，服务端不缓存）。

## 吞吐基准（scripts/bench.ps1）

Windows 环境可运行内置基准脚本测量 P2P / relay 两种模式的上下行吞吐（自包含，
无需外部工具）：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\bench.ps1 -SizeMB 64 -Mode both
```

用于版本间的性能回归对比；实际跨网吞吐取决于两端带宽与 RTT。

## 客户端面板（v1.3.0+）

client / tcp 子命令可各自带一个本机只读 Web 面板（仅回环可访问）：

```bash
wrtunnel client ... --web-listen 127.0.0.1:9100   # 浏览器打开 http://127.0.0.1:9100/
```

面板每 3 秒刷新，展示：连接状态、社区、信令服务器、本机暴露的服务、对端链路表（模式 p2p/relay、
持续时间、双向字节流量）以及最近 200 条事件日志。只读设计，不提供任何修改操作。

## 日志

客户端默认输出关键事件（带时间戳）：连接信令服务器、对端加入/离开、链路建立（P2P/relay）与断开重连、
每个连接的开启与关闭（含双向字节数与持续时长）。`--verbose` 额外输出 ICE 候选收集、连接状态机变化、
relay 信令细节；`--quiet` 则只保留错误。服务端加 `--verbose` 开启 DEBUG 级日志。

## Web 控制台

- 社区管理：新建 / 删除社区，查看密钥、在线成员
- 客户端视图：在线客户端、暴露的服务、链路模式（p2p / relay）、收发字节数
- 实时事件流（SSE），配置在线编辑并写回 JSON 文件
- 非回环绑定时强制要求 token

## 安全模型

- **P2P 模式**：数据走 WebRTC DataChannel，DTLS 加密，端到端只有两个客户端可见，服务器不可见明文。
- **relay 模式**：数据在服务端桥接两条 WebRTC 连接，服务器进程能看到明文——relay 服务器应是
  你自己信任的机器。
- 社区成员身份用社区密码派生的密钥加密信令（AES-256-GCM），未知密码者无法加入。
- 控制台令牌走明文 HTTP，仅建议绑定回环或置于反代/TLS 之后使用。

## 部署 relay 服务器

wrtunnel 的 relay **内建于信令服务器**：P2P 打洞失败时由 server 为两端各建一条 WebRTC 连接桥接数据，
无需单独部署中继服务。所谓"relay 服务器"就是一台对双方可达、运行 wrtunnel server 的机器。

### 情形一：服务器有公网 IP（VPS / 云主机 EIP）

```bash
wrtunnel server --listen :8898 --console-listen 127.0.0.1:8899 --token 你的令牌 \
  --public-ip 203.0.113.10 --relay-udp-port 34790 --config /etc/wrtunnel/server.json
```

防火墙放行两个口：8898/tcp（信令 + 控制台 API）与 34790/udp（relay 数据面）。

### 情形二：服务器在 NAT 后（家宽、端口映射）

同上参数，--public-ip 填映射后的公网地址，并把 34790/udp 与 8898/tcp 在路由器/安全组上
映射到该内网机。不设置这两个参数时，relay 使用随机 UDP 端口且候选地址为内网 IP，公网客户端
将无法建立中继——务必配置。

### 情形三：无法开放 UDP 入站

改用标准 TURN（如 coturn）承载中继，两端客户端均配置：

```bash
--ice user:pass@turn:turn.example.com:3478
```

此时 ICE 会优先使用 TURN relay 候选，通常无需触发 wrtunnel 内建桥接。

### systemd 示例

```ini
[Unit]
Description=wrtunnel relay server
After=network.target

[Service]
ExecStart=/usr/local/bin/wrtunnel-linux-amd64 server --listen :8898 \
  --console-listen 127.0.0.1:8899 --token 你的令牌 \
  --public-ip 203.0.113.10 --relay-udp-port 34790 --config /etc/wrtunnel/server.json
Restart=always

[Install]
WantedBy=multi-user.target
```

### 验证中继通路

两个客户端都加 --force-relay 建立链路，然后访问转发端口：

```bash
# A 机
wrtunnel client --server ws://公网IP:8898/ws --community c --password p \
  --expose 127.0.0.1:8080 --force-relay
# B 机（用 A 的 client id）
wrtunnel tcp --server ws://公网IP:8898/ws --community c --password p \
  --forward 127.0.0.1:9000:A的ID:8080 --force-relay
curl http://127.0.0.1:9000/    # 应返回 8080 服务内容
```

服务端状态接口（`/api/status`）里能看到 `"mode":"relay"` 的桥接链路与字节数。

### 安全建议

- 公网部署务必设置 --api-password（管理 API 鉴权）并把控制台留在回环地址；
- 社区密码即端到端密钥，使用强口令；
- relay 模式数据在服务端桥接（服务器可见明文），请部署在自己信任的机器上；
- 需要 HTTPS 控制台时在 8899 前挂 TLS 反向代理。

## 重新构建

```powershell
# 需要 Go 1.21+
powershell -ExecutionPolicy Bypass -File build-all.ps1 -Version 2.2.2
```

产物输出到 `dist/`，并自动生成 `SHA256SUMS.txt`。

## 已知限制

- relay 流量经服务器中转（P2P 建立失败时的兜底路径），带宽受服务器限制。
- 未内置 TURN；在对称 NAT 场景可通过 `--ice` 挂外部 TURN 提升打通率（客户端默认已内置公共 STUN 列表，`--ice none` 可关闭）。
- 同一 DataChannel 上的一条慢流会对其他流产生背压（v2.1.0 起以背压代替丢帧，优先保证数据完整性；v2.2.2 起发送队列有 1 MiB 水位上限，慢对端不再无界积压内存）。
- 控制台令牌为明文 HTTP，生产环境请置于 TLS 反向代理之后。

> AI生成
