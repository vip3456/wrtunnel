# wrtunnel 更新日志（CHANGELOG）

所有显著变更记录于此。格式参考 [Keep a Changelog](https://keepachangelog.com/)；
版本号语义：主版本.功能.修补。架构与完整开发历程见 [DEVELOPMENT.md](DEVELOPMENT.md)。

## [v2.2.6] — 2026-12-10

**主题：修复多访问端共享一个提供端时，一个访问端断开殃及其他连接（公网实测发现）**

### Fixed 修复（严重）

- **一个 relay 连接失败拆掉同客户端的全部 relay links**：服务端 `newRelayPeerConnection`
  的连接状态回调在 Failed/Closed 时调用 `removeRelayLink(clientID)`——该函数遍历并拆除
  该客户端的**所有** relay links 与桥。多访问端场景（一个 expose 端服务多个访问端）：
  任一访问端断开 → 服务端关闭该对的桥 → 提供端为它建的 relay PC 死亡 → 回调
  `removeRelayLink(提供端)` → **提供端名下全部 relay links（其他访问端的桥）被连带拆除**。
  表现为：一个访问端主动断开，其余访问端连接同时中断；提供端链路状态显示 down、
  访问端仍显示 relay（实际已断）。修复：回调只拆失败 PC 自己的那条链路
  （`dropRelayLink(clientID, peer)`），删除 `removeRelayLink`；
- 新增确定性回归测试 `TestRelayLinkFailureIsolation`（signal 包，直接驱动 PC 失败回调
  验证邻路隔离）；新增多访客 e2e 回归（`multi_visitor_test.go`：断开 v1 后 v2 流不受
  影响、第二个访客中途加入不打扰第一个）。

### 验证

- gofmt/vet 干净；5 包全量回归 + `-count=2` 双跑全绿；冒烟 6/6。公网多访客场景实测
  （见发布说明）。

## [v2.2.5] — 2026-12-10

**主题：修复不加 `-force-relay` 时 P2P→relay 自动回退永不生效（公网实测发现）**

### Fixed 修复（严重）

- **relay-ok 到达即被丢弃（回退失效主因）**：`startRelay` 只看 `l.pc != nil` 判忙——
  P2P 超时（默认 15s）请求 relay、relay-ok 约 3s 后到达时，仍在协商的 P2P 连接占着
  `l.pc`，relay 尝试被直接关闭放弃；随后 P2P 的 ICE 失败触发重试，而 `scheduleRetry`
  按上次 P2P 时间又先试 P2P——循环永远到不了可用的 relay。修复：提取 `claimRelay`，
  当链路仍在协商（mode "down"）且占用者是 P2P 尝试时，relay 接管并关闭被废弃的
  连接；P2P 已激活（mode "p2p"）或已有 relay 在途时保持现状（可用直连优先于 relay，
  relay 不被另一个 relay 抢占）；
- **废弃 P2P 连接的迟到失败拆掉正常 relay 链路**：被接管的 P2P 连接 ICE 继续跑到
  自己的 ~30s 超时进入 Failed，`OnConnectionStateChange` 无条件调 `noteFailure()`
  把工作正常的 relay 链路整个拆掉、重试又回到 P2P。修复：新增 `noteFailureIfCurrent(pc)`
  ——仅当该连接仍是链路当前连接时才拆链路，废弃连接只关闭自身；三处 PC 状态回调
  （startP2P / onOffer 应答方 / startRelay）及三处 `dc.OnClose` 全部接线；
- **废弃连接的通道晚开激活死连接**：`activate` 原来只检查 mode，relay 接管后被废弃
  P2P 的 mux/UDP 通道晚到 open 事件仍可能把链路激活到即将关闭的连接上。修复：
  `activate`/`attachUDP` 校验通道所属连接是否为链路当前连接，过期通道直接关闭，
  过期 UDP 层被新连接的通道替换（否则 relay UDP 转发会被静默丢弃）；
- **relay answer/候选对 `l.pc` 无锁读取**：`onRelayAnswer`/`onRelayCandidate` 读
  `l.pc` 未持锁，与 shutdown 竞态可解引用 nil。统一持 `l.mu` 读取。

### Added 测试

- 新增 7 项回归测试（`fallback_v225_test.go`）：relay 接管协商中的 P2P、不抢占
  已激活 P2P / 在途 relay、废弃 PC 迟到失败不拆 relay 链路、activate/attachUDP
  过期连接守卫、同连接 UDP 通道去重。

### 验证

- gofmt/vet 干净；5 个测试包全量回归 + `-count=2` 双跑全绿；冒烟 6/6。
  全链路跨 NAT 回退在公网部署实测验证（见发布说明）。

## [v2.2.4] — 2026-12-10

**主题：修复 relay 跨 NAT 完全不可用的生产 bug（公网实测发现）**

### Fixed 修复

- **服务器 relay ICE 候选缺少 Peer 字段**（严重，生产环境 relay 完全失效）：
  `newRelayPeerConnection` 的 `OnICECandidate` 回调向客户端发送候选时漏掉了
  `Peer` 字段，而客户端按 `sig.Peer` 定位 relay 链路——所有服务器候选被静默丢弃。
  连锁后果：客户端永远不知道服务器的 `<ip>:8890` 候选，从不向其发包；地址受限型
  客户端 NAT 同时丢弃服务器主动发起的 ICE 检查（客户端 socket 从未向该地址发包），
  双向全断，跨网 relay ICE 必然 30s 超时失败。回环测试因无 NAT 且 ICE 的
  peer-reflexive 机制兜底而全部通过，故此前未暴露——公网部署实测（tcpdump 服务器侧
  + pktmon 客户端侧双向抓包）定位。修复：候选信号补上 `Peer` 字段；
- 新增回归测试 `TestRelayCandidateCarriesPeer`（完整 offer/answer 交换后校验
  候选信号的 Peer/From/To 寻址与候选载荷）。

### 验证

- gofmt/vet 干净；5 个测试包全量回归全绿；修复后公网复测 relay 连通（见发布说明）。

## [v2.2.3] — 2026-12-10

**主题：两遍全量源码审查修复（含 v2.2.2 流控门失效回归）**

### Fixed 修复（严重）

- **v2.2.2 流控门生产路径失效（回归）**：`link.activate` 把 detached 通道包进字节计数器
  `dcCounter` 后才传给 `mux.New`，而 `dcCounter` 未实现 `BufferedAmount` 接口——流控门断言
  失败永远降级为空，v2.2.2 的 SCTP 队列流控在真实链路上实为死代码（mux 单测直连假通道，
  未覆盖包装路径）。修复：`dcCounter` 探测并转发 bufferedAmount 控制面，新增回归测试。

### Fixed 修复（正确性 / 竞态）

- **服务端 bye 双次触发 panic**：客户端连发两个 bye（或与删社区竞态）时 `close(cc.closeCh)`
  二次关闭 panic。改为 `sync.Once`；
- **relay 桥双重启动**：配对完成检查在锁外，两侧通道回调可能同时启动两份 `io.Copy`，
  数据四路复制损坏。`bridge` 增加 `started` 原子标志（CAS 单启动）；
- **`mux.Open` 流 ID 竞态**：碰撞检查与注册之间释放过锁，并发 Open 可拿到同一 ID。
  改为单次持锁完成分配与注册；
- **`link.pc`/`mode`/`lastP2P` 无锁读写**：`onOffer` 完全无锁读写 pc；`startP2P`/`startRelay`
  与 `noteFailure`/`shutdownLocked` 用了不同锁；`scheduleRetry` 与 P2P 超时回调裸读。
  统一为 `l.mu` 保护（锁序固定 t.mu→l.mu）；
- **answer 失败残留半初始化 PC**：`SetRemoteDescription`/`CreateAnswer` 等失败后 `l.pc`
  滞留，后续 offer 全被忽略、链路永久 down（无 ICE 即无失败回调）。新增 `failAnswer()`
  清理；`startRelay` 错误路径统一 `dropLink`；
- **UDP 会话串服务**：绑定键只含客户端地址，同一源端口发往不同 `--forward-udp` 监听时
  数据报被路由到错误服务。键改为 监听器+地址。

### Fixed 修复（资源泄漏 / 健壮性）

- **客户端离线漏拆 UDP 桥**：`removeClient` 仅在 TCP 桥存在时调 `closeBridgeLocked`；
  改为无条件（TCP/UDP 两张桥表与 parked 通道统一回收）；
- **半配对桥永久占用全局配额**：`relay-ok` 创建但通道始终未配齐的桥无人回收，可耗尽
  128 全局上限。janitor 新增回收超过 relayTimeout 的未配齐桥（完整桥不受影响）；
- **已删除社区可被连接复活**：注册前复查社区存在性；
- **重复 open 帧覆盖活流**：同流 ID 的第二个 open 帧改为回 close 帧拒绝，不再覆盖注册表；
- **陈旧 open 通道泄漏**：`activate` 忽略过期通道时关闭它；
- `removeClient` 对 nil pc 判空（`-count=2` 双跑实测抓到的存量 panic）；
- console.New 移除未使用参数；`isLoopback` 不再把空 host（绑定所有接口）视为 loopback。

### Tests 测试

- 新增 3 个回归测试文件（9 项）：流控门穿透包装生效/无控制面降级、重复 open 拒绝、
  双 bye 不 panic、半配对桥过期回收；
- 修正两处测试自身问题：`TestEndToEndUDP` 固定端口 + 未取消 context 导致 -count=2 必挂
  （改动态端口）；`TestStatusAPI` 注册竞态（加等待循环）。

### 验证

- gofmt/vet 干净；5 个测试包全量回归全绿（含 `-count=2` 双跑）；进程级冒烟 6/6。

## [v2.2.2] — 2026-12-10

**主题：借鉴 whitelist-bypass 的 SCTP 发送队列流控（DCFlowGate）**

### Added 新增

- **mux SCTP 发送队列流控**：pion 的 `WriteSCTP` 永不阻塞，数据在关联发送队列中无上限积压直到对端 ACK——慢对端时内存无界增长。新增流控门（改编自 whitelist-bypass 的 DCFlowGate）：`bufferedAmount` 超过高水位（1 MiB）后数据帧写入暂停，排空至低水位（512 KiB）恢复（滞回语义）；`OnBufferedAmountLow` 回调唤醒 + 100ms 轮询兜底；控制帧（open/close）跳过流控门，读循环不被反压拖住。通道不支持 bufferedAmount 控制面（如测试用 net.Pipe）时优雅降级为原有行为；
- mux 关闭时立即唤醒流控等待者（独立 `closedCh` 信号，不经 mux 锁——避免与 `handle()` 持锁写控制帧构成 AB-BA 锁序倒置）。

### Changed 变化

- 已知限制更新：mux 跨流队头阻塞缓解——慢流反压不再无界积压发送队列内存（上限 1 MiB），由上游 `io.Copy` 反压源头；彻底消除仍需 per-stream credit 窗口（候选方向保留）。

### 验证

- gofmt/vet 干净；5 个测试包全量回归全绿（mux 新增 6 项流控单测：降级/高水位阻塞/滞回带/轮询兜底/关闭唤醒/控制帧跳闸）；
- 进程级冒烟 6/6（TCP 基线、16MB 大流量、UDP P2P、UDP relay、混合链路）；
- 吞吐基准（64MB×双向×2 轮）：P2P 下载持平（23.7–26.2 vs 基线 24.6 MB/s），P2P 上传 9.7→20.4–22.1，relay 下载 12.5→14.5–20.2，relay 上传 8.0→10.7–15.8——无回归，发送路径显著改善。

## [v2.2.1] — 2026-12-10

**主题：两遍全量代码审查（正确性 / 生命周期 / 资源泄漏专项）**

### Fixed 修复

- **mux `stream.Read` 小缓冲丢尾（严重）**：读取缓冲小于帧长时（如 bufio 512B vs 最大
  ~16KB 帧），未装进 p 的尾部字节被静默丢弃——小缓冲读者会随机丢数据。修复：余量
  缓冲，后续 Read 续传；新增 7 字节小缓冲全量读取回归测试；
- **对端离线资源泄漏**：`removeLink`（收到 bye）只删 map 不拆链路——PC、DataChannel、
  mux、UDP 会话层全部滞留到 ICE 超时。修复：统一 `shutdown()` 全量拆除（新增
  `shutdownLocked`，`noteFailure` 复用）；
- **重连 writer goroutine 泄漏**：`runSession` 仅在整体退出时关 `wsOut`，断线重连
  路径上旧 writer goroutine 永久阻塞在旧通道上，每次重连泄漏一个。修复：writer
  增加 `writerDone` 退出信号；同时移除 `ctx.Done` 路径的 `close(wsOut)`（迟到的
  ICE 回调再发送会向已关闭通道发送而 panic）；
- **服务端 janitor 不清 parked 通道**：relay 期待过期后 parked 的 DataChannel
  （TCP 与 UDP 两张表）永久滞留，每个废弃桥泄漏一条通道。修复：期待过期时同步
  关闭并删除对应 parked 条目；
- **社区重复建行**：管理 API 反复 POST 同名社区会在持久化配置中累积重复行
  （upsert 了内存 map 却 append 配置数组）。修复：按 ID 替换，新增回归测试；
- **删社区不拆 UDP 桥**：`removeCommunityBridges` 只扫 TCP 桥表；UDP-only 桥不会被
  关闭。修复：两张表都扫；
- **控制台看不到 UDP 桥**：Status 只列 TCP 桥。修复：UDP 桥以 `relay-udp` 模式
  一并列出。

### Removed 清理（死代码）

- `mux.WriteFrameSafe`（零调用方）、`stream.mu`（未用字段）、`udpSession.closed`
  （未用字段）；UDP 对端解析错误信息空 peer 的小缺陷。

### 验证

- gofmt/vet 干净，5 个测试包全量回归全绿（含 2 项新增回归测试）；
- 11 平台重建；进程级冒烟 6/6（TCP 基线、16MB 大流量、UDP P2P、UDP relay、
  同链路 TCP+UDP 混合）。

## [v2.2.0] — 2026-12-10

**主题：参考 rtctunnel 的功能扩展——UDP 转发**

对照精读了 rtctunnel 源码（Ben Johnson 的 WebRTC 隧道 PoC）后采纳其精华并规避其缺陷。
对比结论与不采纳项见 DEVELOPMENT.md §8.5。

### Added 新增

- **UDP 转发**（借鉴 rtctunnel，实现更正确）：`--expose-udp` / `--forward-udp`
  （短格式自动发现对端），配置文件 `exposesUdp`/`forwardsUdp`；
  - 走独立的**非有序、`MaxRetransmits=0` 不可靠 DataChannel**，保留 UDP 低延迟语义
    （rtctunnel 把 UDP 塞进可靠有序通道，会因重传与队头阻塞破坏 UDP 语义）；
  - 每条客户端地址一个 NAT 式会话绑定，空闲 60 秒自动回收；单数据报上限 60 KB；
  - relay 模式同样支持：服务端按通道类型分两套配对表透明桥接；
  - hello 信令新增 `servicesUdp` 广告字段（JSON 向后兼容，旧对端忽略）；
- **吞吐基准脚本** `scripts/bench.ps1`（借鉴 rtctunnel 的 CI 吞吐测试）：
  自包含（HttpListener 流式端点 + curl 计速），P2P/relay 双模式上下行测速。

### Fixed 修复

- **mux 大帧 bug（严重，v1.0.0 起）**：单次写入超过 16KB 帧上限（io.Copy 默认 32KB
  缓冲必然触发）会让对端 readLoop 报 `ErrFrameTooLarge` 退出，**整条链路立即断流**；
  此前所有测试响应均小于 16KB 故从未暴露，新加的吞吐基准首跑即复现。
  修复：按帧载荷上限（16373B）拆帧，新增 1MB 大载荷回归单测；
- 实施过程中的三处缺陷（开发中自测暴露）：hello 广播丢弃 `servicesUdp` 字段、
  relay 桥 UDP 配对 key 多前导冒号、UDP 通道先于 mux 通道 open 时被误关。

### 验证

- 新增 7 项测试：UDP 帧编解码、双端会话层闭环、未暴露服务拒绝、pion 协商属性、
  UDP e2e（P2P + relay）、mux 大载荷拆帧；
- 进程级冒烟 6/6（TCP 基线、16MB 大流量、UDP P2P、UDP relay、TCP+UDP 混合）；
- 吞吐基准：P2P 下载 24.6 / 上传 9.7 MB/s，relay 12.5 / 8.0 MB/s（本机回环）；
- 全量回归 5 测试包全绿，gofmt/vet 干净，11 平台重建。

## [v2.1.0] — 2026-12-10

**主题：参考 RustDesk WebRTC 实现的可靠性加固**

对照精读了 RustDesk 的 `hbb_common/src/webrtc.rs`、`rendezvous_mediator.rs`、
`port_forward_mux.rs`，按优先级采纳五项改造：

### Added 新增

- **内置默认 STUN 列表**（客户端）：不配置 `--ice` 时自动注入 4 个公共 STUN
  （cloudflare:3478 / google:19302 / antisip:3478 / nextcloud:443），P2P 开箱即用；
  `--ice none` 可显式关闭（环回/直连场景）。此前默认零 STUN 会导致 P2P 必然失败、
  静默降级 relay。
- **`--ice` 解析告警**：malformed 条目（不支持的 `turns:` 方案、缺认证段等）不再被
  静默忽略，改为输出 warning——此前"配错一个值，P2P 神秘降级 relay"极难排查。
- **relay 资源限流**（服务端）：每客户端并发 relay 链路上限 16、全局桥接上限 128、
  parked 通道上限 128（借鉴 RustDesk AnswererSlot/PunchPool 槽位模式）；
  超限拒绝并向两端发 relay-fail。此前恶意社区成员可刷桥接耗尽服务端内存。
- **DataChannel 模式校验**（客户端应答方 + 服务端）：拒绝非有序或带
  `maxRetransmits`/`maxPacketLifeTime` 的通道——mux 依赖有序可靠传输，不合规通道
  会静默损坏被转发的 TCP 流。

### Changed 变更

- **Disconnected 不再拆链**：客户端三处与服务端 relay PC 的连接状态回调中，
  `Disconnected`（ICE consent 短暂中断、Wi-Fi 漫游等瞬态）只记 DEBUG 日志；
  仅 `Failed`/`Closed` 触发拆链重试。此前健康链路会被瞬态误杀并频繁重建。

### Fixed 修复

- **mux 慢消费者丢帧（严重）**：入站队列满时旧实现直接丢弃数据帧，上游 io.Copy
  无感知 → 被转发的 TCP 流静默数据损坏。改为阻塞投递（背压代替丢帧），并通过
  投递移出全局锁外、`done` 关闭信号、消费者死亡主动关流等设计避免死锁。
  代价：同一 DataChannel 上一条慢流会对其他流产生背压（数据完整性优先）。
- **mux 负载缓冲区别名 bug（严重，历史遗留）**：`ReadFrame` 返回的 Payload 直接
  引用 readLoop 复用缓冲区，入队后被下一帧读取覆盖。由新增的序列完整性测试暴露，
  现投递前复制。旧版本在队列积压时同样受影响。
- **流关闭时冲刷缓冲数据**：close 帧到达后，已入队的数据帧保证可读完再 EOF。

### 测试

- 新增 8 项针对性测试：mux 不丢帧/序列完整性/关闭冲刷、relay 每客户端与全局限流、
  iceServers 默认注入/`none` 关闭/malformed 告警；e2e 测试改用 `--ice none` 保持密闭。
- 全量回归（5 测试包）+ gofmt/vet 全绿；11 平台重建；
- 进程级冒烟 9/9（含默认 STUN 下真实 srflx 候选验证、`--ice none`、非法 `--ice` 告警）。

### 不采纳项（分析后放弃）

- 关闭 SCTP 拥塞控制（wrtunnel 转发通用 TCP 流、无应用层重传，保留默认 CC 正确）；
- RustDesk 完整 credit 窗口（保留阻塞背压，内存开销更低；如需消除跨流队头阻塞，
  作为后续候选方向）；
- KCP 多传输竞争、webrtc-rs 特有 bug 规避（pion 无对应问题）。

## [v2.0.1] — 2026-12-09

### Added

- 全量测试体系：19 项真实进程级 + 17 项单元/集成，覆盖参数错误路径、P2P/relay、
  配置形态（BOM/环境变量）、双端面板对账、纯 IPv6 全链路、重连与社区持久化恢复。

### Changed

- 源码整理：删除死代码（link.retried、无消费者的 failedCh/onceFailed、
  无调用方的 mux.WriteFrameSafe、第 4 处重复 ID 生成器等）；usage 文案同步 v2 语义。
- README 代码围栏损坏修复。

## [v2.0.0] — 2026-12-09

### Added

- **命令大幅简化**：`--config` JSON 配置文件、`WRTUNNEL_SERVER/COMMUNITY/PASSWORD/CONFIG`
  环境变量、`--forward 9000:8080` 短格式（自动发现对端）、配置优先级
  命令行 > 环境变量 > 配置文件（兼容 UTF-8 BOM）。

### Fixed

- 两遍全量审查驱动的 6 项并发/资源修复：服务端新成员入会消息队列满阻塞、
  握手早期失败路径不关 ws、mux 写路径队头阻塞、不可识别消息静默丢弃、
  随机 ID 生成器收敛等。

## [v1.4.0] — 2026-12-09

### Added

- relay 公网部署：`--relay-udp-port`（固定 UDP 端口简化防火墙放行）、
  `--public-ip`（NAT 1:1 映射公告）；部署文档 + systemd 单元。

## [v1.3.0] — 2026-12-09

### Added

- 客户端只读面板：`--web-listen`（仅回环），链路模式/双向字节/事件日志。

## [v1.2.0] — 2026-12-09

### Added

- `--auto-create`：社区不存在时自动创建并立即重连（v2.0 起默认开启）。

## [v1.1.x] — 2026-12-09

### Added

- 三级日志（默认 INFO / `--verbose` DEBUG / `--quiet`）、每连接流量摘要。

### Fixed

- 修复暴露端本地 TCP 连接泄漏（半开连接）；
- `websocket: bad handshake` 场景化诊断（4 种场景 4 种指引）+ 指数退避重连。

## [v1.0.0] — 2026-12-09

### Added

- 初始实现：信令服务器（社区密码保护 + AES-256-GCM 端到端加密信令）、
  P2P 优先 + 服务端内建 relay 兜底、11 字节帧头 mux 多路复用、
  服务端 Web 控制台、防 glare 确定性发起、15 项测试、11 平台二进制。

> AI生成
