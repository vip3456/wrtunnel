# wrtunnel 开发全过程记录

> 本文记录 wrtunnel 从立项到 v2.2.1 的完整开发历程：需求来源、架构决策、每个版本做了什么、
> 发现并修复的关键 bug、测试方法论与已知限制。作为项目的技术档案与后续迭代的上下文。

## 0. 项目概况

| 项 | 内容 |
| --- | --- |
| 产品 | wrtunnel —— 基于 WebRTC 的内网穿透 / 端口转发工具 |
| 语言 | Go（单二进制，CGO 关闭，纯静态编译） |
| 版本 | v2.2.1（本档记录终点） |
| 依赖 | gorilla/websocket、pion/webrtc/v3 及其传递依赖 |
| 参考 | [pojntfx/weron](https://github.com/pojntfx/weron)（架构启发，代码为自研实现） |
| 核心特性 | 免组网（双方主动连出到信令服务器）、P2P 优先 + relay 兜底、
  服务端 Web 控制台、客户端只读面板、全平台二进制 |

## 1. 需求与立项

**原始需求**：基于 weron 的开源思路，开发一个"不需要组网就可以进行内外穿透、端口转发"的工具，
同时支持 P2P 与 relay 模式，带 Web 可视化控制面板，主动完成测试并生成全平台二进制。

**架构解读**（为什么不需要组网）：

- 双方都只**主动连出**到一台信令服务器加入受密码保护的「社区」，无需任何一方具备公网 IP 或端口映射；
- 数据面按优先级自动选择路径：P2P 直连（ICE/STUN 打洞，DTLS 端到端加密，服务器不可见明文）→
  失败自动降级 relay（服务端为两端各建一条 WebRTC 连接桥接，无需独立 TURN）。

**与 weron 的差异**：

| | weron | wrtunnel |
| --- | --- | --- |
| relay | 依赖外部 TURN | 信令服务器内建桥接 |
| 多路复用 | 每条转发一条 DataChannel | 自研 11 字节帧头 mux，一条 DataChannel 承载任意多 TCP 流 |
| 控制台 | 无 | 服务端管理控制台 + 客户端只读面板 |
| 分发 | 多命令 | 单二进制 CLI + 配置文件/环境变量 |

## 2. v1.0.0 —— 初始实现

### 代码结构

```
wrtunnel/
├── main.go                  # CLI：server / client / tcp 三个子命令
├── internal/
│   ├── wire/                # 信令协议 + AES-256-GCM 端到端加密信封
│   ├── mux/                 # DataChannel 上的 TCP 流多路复用
│   ├── signal/              # 信令+relay 服务器（含 Web 控制台）
│   ├── tunnel/              # 客户端：P2P 建立、relay 降级、重连
│   ├── console/             # 服务端控制台前端（内嵌 HTML）
│   └── panel/               # 客户端面板前端（v1.3.0 加入）
└── build-all.ps1            # 全平台交叉编译脚本
```

### 关键设计决策

1. **多路复用帧格式**：`4B 长度 + 1B 类型 + 4B 流 ID + 2B 服务端口`，一条 TCP 流一个 stream ID，
   单条 DataChannel 上的 mux 让任意多端口转发共享一条 WebRTC 连接。
2. **信令安全**：社区密码派生密钥（SHA-256 → AES-256-GCM）加密 P2P 信令，服务器只见密文；
   少量服务器侧控制帧（hello/relay-req/bye）设计为明文。
3. **防 glare**：确定性发起——客户端 ID 较小的一方发 offer，彻底规避 SDP 冲突。
4. **relay 桥接**：两端各自与服务器建 WebRTC 连接，服务端 io.Copy 双向桥接；桥接协调
   （relay-req/relay-ok）通过信令通道完成，无需额外组件。
5. **回环之外的 Web 控制台强制 token**；管理 API 可选独立密码。

### v1.0.0 期间修复的重要 bug（开发中逐一发现）

- pion DataChannel 必须 Detach 后传入 mux（一次 Read 返回整条 SCTP 消息，缓冲区小于消息即
  `io.ErrShortBuffer`，ReadFrame 改为整帧读取）；
- 服务端读协程首条消息后误 return 导致会话立即断开；
- 成员列表在注册前计算（否则新成员收到自己的 hello）；
- relay 协调的一串竞态：requestRelay 因 link 不存在静默返回、relay-req 转发丢 From、
  relay-ok 收件人写反、第二次 relay-ok 并发替换进行中的 relay link 导致激活丢失；
- 单条链接路下发起方流不应启动 reader（否则入站数据被丢弃）。

### 验证

15 项单元与集成测试（帧/加密/信令/管理 API/端到端 P2P/强制 relay），vet 干净，
11 个平台交叉编译 + 二进制格式头逐个核验（PE/ELF/Mach-O），Windows 实机冒烟通过。

## 3. IPv6 支持确认（v1.0.0 后的专项验证）

用户提问"是否支持 IPv6"，做了三层实测：

1. **监听/拨号**：`net.Listen("tcp")` 天然双栈，`--listen :8898` 实测同时绑定 `0.0.0.0` 与 `[::]`；
2. **全链路 `::1` 实测**：server `[::1]:8898` → client `ws://[::1]:8898/ws` → tcp `[::1]:9000` →
   curl HTTP 200，控制台与状态 API 同样通过；
3. **ICE 数据面**：确认 pion/ice 按 RFC 8445 只收集全局/ULA IPv6 候选，排除 link-local 与回环
   ——这是 WebRTC 标准行为而非缺陷；STUN/TURN URL 的 v6 字面量原样透传支持。

结论：控制面与转发面完整支持，P2P 数据面需双方有全局/ULA v6 地址（无则自动回落 v4/relay）。
使用要点：v6 字面量一律加方括号。

## 4. v1.1.x —— 日志增强与错误诊断

**需求**：命令行日志不够详细。

**实现**：

- 三级日志：默认 INFO（连接/对端上下线/链路 UP-DOWN/每连接流量摘要）、`--verbose`（ICE 候选
  地址与类型、连接状态机变化、relay 信令）、`--quiet`（仅错误）；
- 每个转发连接输出关闭摘要：`sent 155 B, received 160 B, duration 146ms`；
- 服务端补 `--verbose` DEBUG 级。

**期间发现并修复的真实缺陷**：暴露端本地 TCP 连接从未被主动关闭（mux 的 reader 只关流不关本地端点），
半开连接泄漏——修复后由流结束统一关闭端点。

**bad handshake 事件驱动的改进**：用户实测遇到 `websocket: bad handshake`，逐层诊断后：

- 握手失败时输出实际 HTTP 状态码 + 响应体片段 + 场景化提示（路径少 `/ws` / 连到控制台端口 /
  社区不存在 / 密码错误，四种场景四种指引）——所有场景均实测复现验证；
- 重连改为指数退避（3s→6s→…→30s 封顶），配置性错误不再刷屏。

## 5. v2.0.0 之前的体验打磨

### v1.2.0：--auto-create

用户第二次遇到 "community not found"。与其反复教手动建社区，不如消除摩擦点：客户端遇到
社区不存在时自动 POST 管理 API 创建（服务端 upsert 幂等）并 0 延迟重连。实测：
server 不建社区 → client 首连 → 自动创建 → 立即重连 → 隧道 GET 200。

### v1.3.0：客户端只读面板

用户问"client 有没有单独的控制台"——当时没有。补上：

- `--web-listen 127.0.0.1:9100` 启动本机只读面板（连接状态、链路表含 p2p/relay 模式与双向字节、
  最近 200 条事件日志，3 秒自动刷新）；
- 刻意只读 + 强制回环：定位是排障观测窗而非管理入口，避免引入本地攻击面（绑非回环直接拒绝，
  已实测）；
- tunnel 层为此新增 `Snapshot()` 状态导出与 DataChannel 字节计数（dcCounter 包装）。

### v1.4.0：relay 服务器部署能力

用户问"如何设置 relay 服务器"。审查内建 relay 的网络实现时发现公网部署两个真实坑：

- **随机 UDP 端口**：防火墙无法放行 → 新增 `--relay-udp-port`（ICE UDPMux 绑定固定端口）；
- **NAT 后候选是内网 IP**：公网客户端无法回连 → 新增 `--public-ip`（NAT 1:1 映射公告）。

服务端启动日志会明确打印生效的 relay 配置；新增 TestRelayUDPPortBinding 验证绑定与冲突路径。
README 增加"部署 relay 服务器"章节（三种形态 + systemd 单元 + 验证方法 + 安全建议）。

## 6. v2.0.0 —— 两遍全量代码审查驱动的版本

**需求背景**：用户要求"完整分析并审核源代码至少两遍，做必要优化；--auto-create 应该默认完成社区创建，
执行命令有些繁琐"。

**第一遍（按模块通读）+ 第二遍（并发/生命周期/资源释放专项）确认的问题清单与处置**：

| 问题 | 处置 |
| --- | --- |
| 命令繁琐（5-7 个参数） | **配置文件 + 环境变量 + 短格式 forward + auto-create 默认开**（见下） |
| server：新成员入会 `cc.out <- msg` 无防满（两处） | 慢消费者可致 goroutine 永久阻塞泄漏 → select+default 丢弃记日志 |
| server：握手早期 3 条失败路径不关 ws | 补齐 Close |
| mux：流写入持全局锁 | 单慢流阻塞所有流（队头阻塞）→ 写路径只持 wmu |
| server：不可识别消息静默丢弃 | 加 debug 日志 |
| randomID 三处重复实现 | 收敛为 wire.RandomID |

**命令简化成果**（全部真实验证）：

```bash
# 旧（5-7 参数，还要先建社区、查对端 ID）
wrtunnel client --server ws://ip:8898/ws --community home --password pw --expose 127.0.0.1:8080
wrtunnel tcp --server ws://ip:8898/ws --community home --password pw --forward 127.0.0.1:9000:<64位ID>:8080

# 新（auto-create 默认开 + 短格式 forward 自动发现对端）
wrtunnel client --config myhome.json
wrtunnel tcp --config myhome.json          # 或纯环境变量 WRTUNNEL_*
wrtunnel tcp --forward 9000:8080           # 短格式：本地端口:服务端口
```

优先级：命令行 > 环境变量（`WRTUNNEL_SERVER/COMMUNITY/PASSWORD/CONFIG`）> 配置文件。
自动发现规则：恰好一个对端暴露该服务端口则直用；多个则报错列出 ID 提示显式指定。

**开发中踩的坑（记录以儆效尤）**：

- PowerShell 5.1 对 LF 换行的 `.ps1` 不认反引号续行 → 所有脚本统一 CRLF；
- Windows 记事本/PowerShell 5.1 生成的 JSON 带 UTF-8 BOM，Go json 解析失败 →
  客户端配置读取容忍 BOM（这本身就是一个真实用户会撞上的 bug，主动修掉）；
- 新写的 auto-peer 测试首跑失败，系统性排查（独立复现脚本 → 定位 ServeListener 错误 →
  发现测试固定端口被残留进程占用）后确认是测试问题而非产品缺陷，改临时端口通过——
  副产品：让 ServeListener 的 listen 错误从被 goroutine 吞掉变得可见。

## 7. v2.0.1 —— 全量功能测试 + 源码整理

**测试体系（19 项真实进程级 + 17 项单元/集成，全绿）**：

| 组 | 覆盖 |
| --- | --- |
| 参数与错误路径 | 缺参退出码、`--auto-create=false` 提示、面板拒绝非回环 |
| 隧道能力 | P2P 打通、强制 relay、短格式自动发现、10 并发 |
| 配置形态 | 配置文件（含 BOM）、环境变量 |
| 可视化 | 服务端控制台、双端面板状态对账（字节计数双向吻合） |
| 网络栈 | 纯 IPv6 全链路（server/client/tcp 均 `[::1]`） |
| 稳定性 | 对端退出通知、新 visitor 重加入、server 重启指数退避重连 + 社区持久化恢复 |

**源码整理**：删除死代码（link.retried 字段、无消费者的 failedCh/onceFailed、无调用方的
mux.WriteFrameSafe、3 处赋值即丢弃语句、第 4 处重复 ID 生成器 main.randomToken）；
usage() 与错误提示文案同步 v2 语义。

**本档记录时的状态**：vet/gofmt 干净，全部测试通过，11 平台二进制 + SHA256SUMS。

## 8. v2.1.0 —— 精读 RustDesk WebRTC 代码后的借鉴改造

**需求背景**：要求参考 RustDesk 的 WebRTC 相关实现（hbb_common/src/webrtc.rs、
rendezvous_mediator.rs、port_forward_mux.rs），对比找出可借鉴之处并按优先级实施。

### 采纳项与实施

| # | 问题 | 借鉴点 | 实施 |
| --- | --- | --- | --- |
| 1 | mux 慢消费者丢帧：`handle()` 对满队列直接丢弃，上游 io.Copy 无感知 → **静默数据损坏** | RustDesk port_forward_mux 不丢弃载荷 | 改为阻塞投递（背压代替丢帧）；投递移出全局锁外防止与 stream.Read 死锁；消费者死亡/流关闭通过 s.done 解除阻塞；代价是跨流队头阻塞（背压而非丢数据）。**顺带发现并修复更严重的历史别名 bug：ReadFrame 返回的 Payload 直接引用 readLoop 复用缓冲区，入队后被下一帧覆盖**——新增序列完整性测试暴露，投递前复制修复 |
| 2 | 客户端三处 `OnConnectionStateChange` 把 Disconnected 也触发拆链重试 | RustDesk 明确 Disconnected 是瞬态（ICE consent 短暂中断，Wi-Fi 漫游等） | 仅 Failed/Closed 拆链；Disconnected 只记 DEBUG。同步修正服务端 relay PC 状态处理 |
| 3 | relay 请求无限制：恶意社区成员可刷桥接耗尽服务端内存 | RustDesk AnswererSlot(16)/PunchPool(32) 槽位模式 | 每客户端并发 relay 链路上限 16、全局桥接上限 128、parked 通道上限 128；超限拒绳并向两端发 relay-fail。新增两个单测直接操纵服务端状态验证拒绝路径 |
| 4 | 远端 DataChannel 来者不拒：mux 依赖有序可靠传输，非 ordered/带重传上限的通道会静默损坏流 | RustDesk 三行模式校验 | 客户端 onOffer 与服务端 OnDataChannel 均校验 `Ordered()` 且无 `MaxRetransmits/MaxPacketLifeTime`，不合格直接 Close 并告警 |
| 5 | 默认零 STUN：不配 `--ice` 则无 srflx 候选，P2P 必然失败只能 relay；非法 `--ice` 值被静默忽略 | RustDesk 内置 4 个 STUN（含 443/UDP 的 nextcloud） | 客户端内置默认 STUN 列表（cloudflare/google/antisip/nextcloud:443），`--ice none` 显式关闭；malformed 条目输出告警。e2e 测试改用 `--ice none` 保持密闭性 |

**不照搬项**（分析后放弃）：SCTP 关闭拥塞控制（wrtunnel 转发通用 TCP 流，无应用层重传，保留默认 CC 是正确的）；
KCP 多传输竞争（无对应需求）；webrtc-rs 特有 bug 规避（pion 无对应问题）；RustDesk 完整 credit 窗口机制
（wrtunnel 保留阻塞背压，内存开销更低，机制升级留作候选）。

### 验证

- mux 包新增 3 项测试：慢消费者不丢帧（300 块×200B，旧实现必丢）、序列完整性（逐块顺序校验）、
  关闭前冲刷（close 帧后缓冲数据必须可读完再 EOF）；
- signal 包新增 2 项限流测试（每客户端链路上限、全局桥接上限）；
- tunnel 包新增 3 项 iceServers 测试（默认注入、none 关闭、malformed 告警）；
- 全量回归：gofmt/vet 干净，5 个测试包全绿；11 平台重建（v2.1.0）；
- 进程级冒烟 9 项全过：默认 STUN 下 P2P 打通且日志可见 srflx 候选（真实公网反射地址）、
  强制 relay、`--ice none` 环回 P2P、非法 `--ice` 告警、默认运行无告警、连续请求无失败。

## 8.5 v2.2.0 —— 精读 rtctunnel 源码后的功能扩展

**需求背景**：要求精读 github.com/rtctunnel/rtctunnel 源码（Ben Johnson 的 WebRTC 隧道 PoC，
约 2000 行）与 wrtunnel 对比、借鉴优点。对比结论：rtctunnel 的 UDP 转发、吞吐基准、
配置 0600、密钥对身份模型四项有价值；其每连接一 DC、非 trickle ICE、静态双端路由表均劣于
wrtunnel 现有设计（确认不采纳）。

### 采纳与实施

| # | 借鉴项 | 实施 |
| --- | --- | --- |
| 1 | UDP 转发 | **v2.2.0 主功能**（见下），且比 rtctunnel 更正确：rtctunnel 把 UDP 塞进 ordered+reliable DC（丢失 UDP 低延迟语义），wrtunnel 用独立非有序、`MaxRetransmits=0` 的不可靠 DC |
| 2 | 配置文件 0600 | 核对：wrtunnel 服务端 SaveConfig 已是 `0o600`（临时文件原子替换），客户端配置只读不写，无需改动 |
| 3 | 吞吐基准 | 新增 `scripts/bench.ps1`（自包含：HttpListener 流式端点 + curl 计速，P2P/relay 双模式，上下行） |
| 4 | 每对 peer 独立信令密钥 | **留作 3.0 协议演进**（见 §11），本次不动协议 |

### 实施过程中发现并修复的历史 bug（benchmark 首跑暴露）

**mux 大帧 bug（严重，v1.0.0 起）**：`stream.Write` 把整个写入缓冲作为单帧发送，而
io.Copy 默认 32KB 缓冲 > 16KB 帧上限，接收端 readLoop 缓冲不足 → `ErrFrameTooLarge` →
**整条链路的 readLoop 死亡**。任何超过一个帧的传输都会瞬间断流；此前所有测试响应均小于
16KB 故从未暴露。修复：按 `maxPayload = maxFrame - frameHeader`（16373B）拆帧，
新增 1MB 大载荷回归单测。修复后基准：P2P 下载 24.6MB/s、上传 9.7MB/s；relay 12.5/8.0 MB/s。

### UDP 转发实现要点

- **通道**：每条链路（P2P 或 relay）并行两条 DataChannel——有序可靠 mux（TCP）+
  非有序 `MaxRetransmits=0` 不可靠（UDP，label `wrtunnel-udp[:peer]`）；通道校验按 label 分支；
- **帧格式**：`1B 类型 + 4B 会话 ID + 2B 服务端口 + 载荷`，一 SCTP 消息一帧（无 mux）；
- **会话**：对称设计，两侧同构——收到 open（expose 侧）则按服务白名单 `DialUDP`；
  visitor 侧按客户端地址建绑定，回程按会话 ID 路由到共享 listener socket；
  空闲 60s 双向回收（visitor reaper + expose 读超时）；载荷上限 60KB；
- **relay 桥接**：服务端按 label 分两套配对表（bridges/bridgesUDP + parked/parkedUDP），
  handleRelayOk 成对创建，桥接仍是透明双向 io.Copy；
- **协议**：hello 控制帧新增 `servicesUdp` 字段（JSON 向后兼容，旧对端忽略）；
  服务端广播同步携带（实施中修复了首版丢字段的 bug）；
- **CLI**：`--expose-udp` / `--forward-udp`（短格式自动发现 + 完整格式），
  配置文件 `exposesUdp`/`forwardsUdp`；forward 解析抽为 parseForwardSpec 供 TCP/UDP 共用。

### 实施中修复的三个新 bug（开发过程中逐一暴露）

1. 服务端广播 hello 丢弃 `servicesUdp` 字段（clientConn 未存储）→ UDP 服务永远不可发现；
2. relay 桥 UDP key 多了前导冒号（label TrimPrefix 残留 `:peer`）→ 桥永不配对；
3. `attachUDP` 依赖链路激活状态，而 UDP DC 常先于 mux DC open → DC 被误关。

### 验证

- 单测：UDP 帧编解码、双端会话层闭环（真 UDP socket）、未暴露服务拒绝、大载荷拆帧；
- 协商测试：验证 pion 应答方看到的 UDP DC 属性（ordered=false、MaxRetransmits=0）；
- e2e：UDP 转发 P2P + relay 两种链路 roundtrip；
- 进程级冒烟 6/6：TCP 基线、TCP 16MB（拆帧修复验证）、UDP P2P、UDP relay、
  同链路 TCP+UDP 混合；
- 全量回归 5 测试包全绿，gofmt/vet 干净，11 平台重建。

## 8.6 v2.2.1 —— 第二次两遍全量审查（正确性/生命周期/泄漏专项）

**需求背景**：要求完整分析并审核源代码至少两遍，做必要优化。第一遍逐模块通读全部源码
（main/wire/mux/signal/tunnel+udp/console/panel），第二遍专项审并发、生命周期与资源释放。

### 修复清单（全部实施并验证）

| 严重度 | 问题 | 修复 |
| --- | --- | --- |
| 严重 | mux `stream.Read` 小缓冲丢尾：读取缓冲 < 帧长时尾部静默丢弃（小缓冲读者随机丢数据） | 余量缓冲续传 + 7 字节小缓冲回归测试 |
| 严重 | 对端离线（bye）资源泄漏：removeLink 只删 map，PC/DC/mux/UDP 层滞留 | 统一 shutdown() 全量拆除，noteFailure 复用 |
| 中 | 重连 writer goroutine 泄漏：每次断线重连泄漏一个阻塞在旧通道的 goroutine | writerDone 退出信号；同时消除 ctx.Done 后向已关闭通道发送的 panic 风险 |
| 中 | 服务端 janitor 期待过期后 parked 通道（TCP+UDP 两张表）永久滞留 | 过期时同步关闭删除 |
| 中 | 管理 API 重复建同名社区 → 持久化配置累积重复行 | 按 ID 替换 + 回归测试 |
| 低 | 删社区不拆 UDP 桥（只扫 TCP 桥表） | 两张表都扫 |
| 低 | 控制台看不到 UDP 桥 | Status 以 relay-udp 模式列出 |
| 死代码 | WriteFrameSafe（零调用）、stream.mu、udpSession.closed | 删除 |

### 未采纳项（评估后保留现状）

- WriteFrame 的 per-frame 堆分配可用 sync.Pool 优化：基准测试显示分配非瓶颈（24MB/s
  回环），复杂度收益比不高，列为候选；
- FrameOpen 时 opener 拨号（最长 5s）阻塞 readLoop：若改为异步需引入“连接中”状态
  并缓存后续数据帧，复杂度大且正确收益小，保留同步语义。

### v2.2.2：SCTP 发送队列流控（借鉴 whitelist-bypass DCFlowGate）

- **动机**：同类项目调研（wrtunnel-同类项目对比调研报告.html）指出 wrtunnel 唯一明确值得跟进的
  借鉴项。pion `stream.WriteSCTP` 不阻塞（packetize 后入关联发送队列），`bufferedAmount` 无上限
  增长直到对端 ACK——慢对端时内存无界积压；
- **实现**（`internal/mux/flowgate.go`，约 110 行）：接口断言 dc 是否暴露
  `BufferedAmount/SetBufferedAmountLowThreshold/OnBufferedAmountLow`（pion detached 通道三者皆有，
  测试用 net.Pipe/dcChan 无 → 优雅降级）；高水位 1 MiB / 低水位 512 KiB 滞回（wb 语义：超高位后
  排空至低位才放行）；回调唤醒 + 100ms 轮询兜底；仅数据帧路径（`writeFrameUnsafe`）过闸，
  控制帧（`writeFrameLocked`）跳闸防止读循环反压；
- **锁序修正**：等待循环不得调用 `isClosed()`（wmu→m.mu 与 handle() 的 m.mu→wmu 构成 AB-BA
  倒置），改用独立 `closedCh`（closeAll 关闭）作唤醒信号；
- **验证**：6 项新单测（降级/高水位阻塞/滞回带不放行/无回调轮询兜底/关闭立即唤醒/控制帧跳闸）
  + 全量回归 + 冒烟 6/6 + 基准两轮（P2P 上传 9.7→20.4/22.1 MB/s，relay 双向 +30%~100%，无回归）。

### v2.2.3：两遍全量审查（9 项修复，含 v2.2.2 回归）

- **回归**：v2.2.2 流控门因 `dcCounter` 包装隐藏接口而生产失效 → 包装器转发 bufferedAmount
  控制面（新增穿透回归测试）。教训：接口断言类功能必须有穿过真实包装链的测试；
- **竞态**：server 双 bye panic（sync.Once）、relay 桥双启动（started CAS）、mux.Open ID 分配、
  link.pc/mode/lastP2P 锁一致性（统一 l.mu，锁序 t.mu→l.mu）、answer 失败残留半初始化 PC
  （failAnswer 清理）、startRelay 错误路径统一 dropLink；
- **功能**：UDP 会话键加监听器维度，修复同源端口跨 listening 串服务；
- **泄漏**：removeClient 无条件拆桥（UDP 桥/parked）、janitor 回收超期未配齐桥
  （此前可耗尽 128 全局上限）、删社区连接不可复活、重复 open 拒绝、陈旧 open 通道关闭、
  nil pc 判空；
- 测试：新增 9 项回归；修正 TestEndToEndUDP 固定端口与 TestStatusAPI 注册竞态两处测试自身问题；
- 验证：gofmt/vet 干净、5 包全量回归 + `-count=2` 双跑全绿、冒烟 6/6。

### v2.2.4：relay 跨 NAT 失效修复（公网实测发现）

- **现象**：公网部署后 force-relay 必失败（30s ICE 超时），回环测试全部通过；
- **定位过程**：服务器侧 tcpdump 显示服务器持续向客户端候选发包但零回包；客户端侧
  pktmon 显示客户端既不向 `:8890` 发包也收不到包；审读信令代码发现候选信号缺
  `Peer` 字段 → 客户端 `relayLinkFor("")` 返回 nil 静默丢弃服务器候选 → 客户端
  无服务器候选可检查 → 地址受限 NAT 拒绝服务器入站检查 → 双向全断；
- **修复**：`newRelayPeerConnection(cc, peer)` 携带 peer，候选信号补 `Peer` 字段；
- **教训**：ICE 的 peer-reflexive 机制让回环/局域网测试掩盖了“一端候选从未送达”的
  缺陷，凡涉及信令寻址字段的功能必须有真实跨网拓扑的验收测试；
- **验证**：新增 `TestRelayCandidateCarriesPeer` 回归测试（真实 offer/answer 交换）。

### v2.2.5：P2P→relay 自动回退失效修复（公网实测发现）

- **现象**：无法 P2P 的两台机器之间不加 `-force-relay` 时永远连不上，加 `-force-relay`
  立即正常——回退路径形同虚设；
- **根因（两处叠加）**：① `startRelay` 判忙只看 `l.pc != nil`，relay-ok 到达时仍在
  协商的 P2P 占着位置，relay 被直接放弃；② 废弃的 P2P 连接 ICE 跑到 ~30s Failed 时
  无条件 `noteFailure()`，会拆掉已经建立的正常 relay。两处叠加的结果是不加
  force-relay 时链路状态机在 P2P 与 relay 之间空转，永远落不到 relay；
- **修复**：`claimRelay`（协商中的 P2P 让位给 relay，已激活的 P2P 优先、在途 relay
  不被抢占）+ `noteFailureIfCurrent`（只有当前连接的失败才拆链路，废弃连接只关闭
  自身）+ `activate`/`attachUDP` 连接归属校验（废弃连接的通道晚到不再激活死连接、
  新连接的 UDP 通道不再被过期层顶掉）+ relay answer/候选持锁读 `l.pc`；
- **教训**：状态机的"抢占/接管"语义必须显式建模（谁可以让位给谁、废弃方如何退出），
  靠"判忙即拒绝"会让回退路径永远走不到；废弃资源的迟到回调一律要做归属/代际校验；
- **验证**：新增 7 项回归测试（`fallback_v225_test.go`）；5 包 `-count=2` 全绿 +
  冒烟 6/6；全链路在公网双 NAT 场景实测（`-ice none` 强制 P2P 必败验证自动回退）。

### v2.2.6：多访问端连接隔离修复（公网实测发现）

- **现象**：多个访问端共享一个提供端时，任一访问端主动断开，其余访问端的连接同时中断；
  提供端状态显示 down、访问端仍显示 relay，实际链路已断；
- **根因**：服务端 relay PC 状态回调（Failed/Closed）调 `removeRelayLink(clientID)` 拆掉
  该客户端**全部** relay links——提供端服务 N 个访问端时，一个访问端离开使其一条 relay
  PC 死亡，回调把其余 N-1 个访问端的桥连带拆除；
- **修复**：回调只拆失败 PC 自己那条（`dropRelayLink(clientID, peer)`），删除过度拆除函数；
- **教训**：回调闭包的作用域必须与事件主体一致——PC 级事件只能触发 PC 级拆除；
  "按客户端批量拆除"只应在客户端整体离线（removeClient）时发生。回环单访客场景测不出
  多访客隔离，确定性回归用 PC 失败回调直接驱动；
- **验证**：`TestRelayLinkFailureIsolation`（signal 包确定性复现，修复前失败/修复后通过）+
  `multi_visitor_test.go` 多访客 e2e（断开隔离、中途加入隔离）；公网 2 访客实测。

## 9. 已知限制与未验证项（如实声明）

- **race detector 未运行**：本机（云电脑）无 C 工具链，并发正确性靠人工多遍审查 + 行为测试保障；
- **跨公网 NAT 未实机验证**：`--public-ip`/`--relay-udp-port` 做到代码级确认 + 本机固定端口链路实测，
  真实 VPS 部署后建议双端 `--force-relay` + curl 验证闭环；
- **默认 STUN 依赖公网可达性**：内置 4 个公共 STUN 均为第三方服务，受限网络可能全部不可达
  （可 `--ice none` 关闭或 `--ice` 指定自有 STUN/TURN）；
- **mux 跨流队头阻塞**：v2.1.0 以背压代替丢帧后，同一条 DataChannel 上一条慢流会阻塞其他流的
  读取（对端 TCP 写入随之反压）；v2.2.2 起发送队列受流控门限制（1 MiB 高水位），慢对端不再
  无界积压内存，但跨流串行化仍存在，彻底解决需 per-stream credit 窗口（候选方向）；
- **flag 显式覆盖边界**：`--force-relay=false` 显式传参时配置文件的 forceRelay:true 依然生效
  （"非空才生效"语义），影响极小但存在；
- **relay 模式数据在服务端可见明文**：设计使然，请部署在自有可信机器（README 安全章节已说明）；
- **UDP 为尽力而为**：不可靠通道上数据报可能丢失/乱序（UDP 语义本身如此），单数据报上限
  60KB；面板暂未区分展示 UDP 会话数（后续候选）；
- 控制台/面板 token 走明文 HTTP，公网部署请挂 TLS 反代。

## 10. 里程碑一览

| 版本 | 主题 | 关键交付 |
| --- | --- | --- |
| v1.0.0 | 初始实现 | 全部核心功能 + 15 测试 + 11 平台二进制 |
| v1.1.0 | 日志增强 | 三级日志、流生命周期统计、修复本地连接泄漏 |
| v1.1.1-2 | 错误诊断 | bad handshake 场景化提示（4 种）、指数退避重连 |
| v1.2.0 | auto-create | 社区不存在自动创建并立即重连 |
| v1.3.0 | 客户端面板 | --web-listen 只读观测面板（链路/流量/事件） |
| v1.4.0 | relay 部署 | --public-ip / --relay-udp-port、部署文档 |
| v2.0.0 | 全量审查 | 命令大幅简化、6 项并发/资源修复、配置中心化 |
| v2.0.1 | 全量测试 | 19+17 测试体系全绿、死代码清理、文案同步 |
| v2.1.0 | RustDesk 借鉴 | mux 不丢帧 + 别名 bug 修复、Disconnected 瞬态化、relay 限流、通道模式校验、内置默认 STUN |
| v2.2.0 | rtctunnel 借鉴 | UDP 转发（不可靠 DC + 会话层）、mux 大帧 bug 修复、吞吐基准脚本、3.0 独立信令密钥设计定型 |
| v2.2.1 | 全量审查 | mux 小缓冲丢尾、离线资源泄漏、重连 goroutine 泄漏、服务端 parked/重复行/UDP 桥三处 |
| v2.2.2 | wb 借鉴 | SCTP 发送队列流控门（1 MiB 高/低水位滞回，P2P 上传 9.7→20+ MB/s）+ 6 项流控单测 |
| v2.2.3 | 回归修复 | 流控门生产失效修复（dcCounter 转发）、服务端 bye/桥双启动/锁一致性/UDP 串服务等 9 项 + 9 项回归测试 |
| v2.2.4 | 生产 bug | relay 候选缺 Peer 字段致跨 NAT relay 全断（公网抓包定位），补字段 + 回归测试 |
| v2.2.5 | 回退修复 | P2P→relay 自动回退永不生效修复（claimRelay 接管 + noteFailureIfCurrent stale 守卫 + 通道归属校验），7 项回归测试 |
| v2.2.6 | 隔离修复 | 多访问端共享提供端：一个访问端断开不再连带拆除其他访问端的桥（removeRelayLink 过度拆除），确定性回归 + 多访客 e2e |

## 11. 后续候选方向

### 3.0 协议演进：每对 peer 独立信令密钥（设计定型，待实施）

**动机**：现协议中同一社区所有成员共享社区密码派生的对称密钥，任意成员可解密其他成员的
P2P 信令（暴露 SDP、内网 IP 候选；数据面 DTLS 仍端到端安全）。借鉴 rtctunnel 的密钥对模型
后确定改造方案：

- 密钥：`HKDF-SHA256(社区密码, salt="wrtunnel-v3", info=sorted(peerA, peerB))` 派生每对
  peer 的独立 256-bit 信令密钥；成员之间无法解密他人信令，服务器仍只见密文；
- 兼容性：hello 帧携带协议版本号，新旧客户端混部时回落到 v2 共享密钥（不升级则不隔离）；
- 影响面：wire.Encrypt/Decrypt、信令握手、服务端零改动；主版本号升级（不兼容旧二进制互连）。

### 其他候选

- mux credit 窗口（per-stream 接收窗口 + window_update），彻底消除跨流队头阻塞
  （v2.2.2 流控门已限制发送队列内存，credit 窗口解决的是跨流串行化本身）；
- mux 帧上限 16KB→64KB（需协议版本协商，否则炸旧接收端）；
- UDP 会话数纳入面板/控制台统计；
- 服务端 relay 也注入可选默认 STUN（当前仅客户端内置，服务端需 --ice 显式配置）；
- `--networks udp4|udp6` 参数（透传 pion SettingEngine）支持纯 v6 强制场景；
- mipsle/openwrt 目标架构补充；
- 社区级带宽配额与桥接统计落盘；
- 控制台 TLS 一体化（内嵌自签或 ACME）。

> AI生成
