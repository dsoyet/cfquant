# 君弘君智 QMT 只读桥接可行性研究

实测日期为 2026-12-09（北京时间）。当前登录会话已通过 cfquant Named Pipe 完成双向通信，成功调用原生账户、资金、持仓、委托、成交和行情快照查询。更新后的策略也将真实行情回调传回了外部探针。完整复测退出码为 `0`。

## cfquant 源码分析

通过 `gh` 核对 fork `dsoyet/cfquant` 和上游 `95ge/cfquant` 的 `main`，两者均为 `e51bb7797e6a59b6c9fea8604302278bedb08c5d`。本地克隆与该提交一致。 [固定提交](https://github.com/95ge/cfquant/commit/e51bb7797e6a59b6c9fea8604302278bedb08c5d)

| 环节 | 源码行为 |
| --- | --- |
| 策略入口 | `CFQUANT.py` 从 QMT 内部导入 cfquant 包。`CFQUANT_CTYPE_ALL_LOWLAT.py` 提供 ctypes Pipe 入口，依赖其配套包。`CFQUANT_LITE.py` 把派发、协议和 ctypes 管道代码合为单个脚本，减少对第三方包导入的依赖。入口使用 `init`、`after_init`、`handlebar`、`stop`。当前托管部署还会生成 `.rzrk` 导入包，并根据客户端状态等待退出、导入或手动运行。 |
| Named Pipe 与 ctypes | 外部 Pipe Hub 创建 Windows 管道。策略侧的 `PipeTxClient` 作为客户端连接。传输层用 `ctypes.WinDLL` 调用 `CreateNamedPipeW`、`CreateFileW`、`ReadFile` 和 `WriteFile`。字节流以 8 字节大端长度分帧，控制信封使用 `cfpipe:` 前缀和 UTF-8 JSON。 |
| 请求执行 | 外部请求携带 action、请求 ID 和回复频道。Hub 按请求频道路由到注册的策略端。接收线程解析并把请求送入派发路径。派发策略随入口及配置变化，可由策略定时器或 `handlebar` 泵送，也有工作线程路径。策略通过宿主注入的 `ContextInfo` 和策略全局函数执行原生调用，最终将结果或异常按请求 ID 发回回复频道。 |
| 交易回调 | 策略定义 `account_callback`、`order_callback`、`deal_callback`、`position_callback` 等，并尝试启用原生推送。回调数据序列化后按账户及客户端路由到事件频道。此链路依赖券商提供回调及有效策略账户绑定。 |
| 行情回调 | 策略把 Python 回调传给原生 `subscribe_quote` 或 `subscribe_whole_quote`，拿到订阅 ID，再用事件消息向订阅者发布。原生订阅、策略执行线程和外部收到事件各自需要验证。 |
| TCP | `tcp_transport.py` 和 `tcp_server.py` 提供基于 socket 的频道订阅、发布与请求应答。`tcp_wire.py` 使用 `CFQ1`、大端元数据长度和负载长度，随后是 JSON 元数据与负载。TCP 使用独立的线协议。这次只在当前会话下研究本地 Named Pipe。 |

源码入口见 [自包含策略](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/qmt_scripts/CFQUANT_LITE.py#L10070)、[策略部署](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/cfquant/qmt_strategy_deploy.py#L403)、[管道传输](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/cfquant/pipe_transport.py#L167)、[行情发布](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/cfquant/normal_bridge.py#L556)、[原生查询](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/cfquant/qmt_bridge.py#L1177)及 [TCP 帧](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/cfquant/tcp_wire.py)。

## 本机君智客户端

| 项目 | 本机证据 |
| --- | --- |
| 版本与进程 | 君弘君智交易系统 `2.1.20.2`，`C:\Users\Share\AppData\Local\Programs\Jhjzsp\bin.x64\XtItClient.exe`，检查时 PID `28264`。客户端窗口显示单账号会话、模型研究及模型交易入口。 |
| Python | 进程已加载 `python36.dll`，文件版本 `3.6.8`。安装树包含 `python36.zip`、`Dlls\_ctypes.pyd`、`Dlls\_socket.pyd` 及 `pythonw.exe`。用户随后确认模型 Python 库已下载。 |
| 策略接口 | 本机 `python/_PyContextInfo.py` 定义 `set_account`、`get_full_tick`、`get_market_data_ex`、`schedule_run`、`run_time` 和 `subscribe_quote`。文件定义只能证明包装层存在。宿主注入的交易全局函数、账户数据授权及执行模式必须由运行中的策略验证。 |
| 与普通大 QMT 的比较 | 君智保留迅投进程名、内嵌 Python 3.6、模型功能和 Context 包装。cfquant 兼容表列出的君智版本为 `1.0.0.29229`，涉及登录及设备兼容检查。该记录无法确认本机 `2.1.20.2` 的策略权限、依赖导入或托管部署。 |
| 手动启动结果 | 用户保存并运行了 `JUNZHIREADONLYPROBE`。君智日志记录 `CTradeStrategyData::doRun` 直接执行 `-u "…\JUNZHIREADONLYPROBE.py" "…\userdata" <时间戳>`，约 0.16–0.17 秒即停止。本机模型目录条目为 `simpleRun="1"`。复现该命令时解释器退出码为 `0`，耗时 0.179 秒。普通脚本执行只定义策略函数，未进入 `init()`。 |
| 模型包启动结果 | 用户导入 `CFQ_JUNZHI_RO.rzrk` 后，客户端记录 `simpleRun="0"`。在模型交易的模拟运行模式（`runMode="0"`）启动，仍可读取绑定的当前已登录账户。模型返回的是君智主进程 PID `39856`，Python `3.6.8`，策略上下文类型 `__PyContext`。 |

上游版本记录见 [券商兼容表](https://github.com/95ge/cfquant/blob/e51bb7797e6a59b6c9fea8604302278bedb08c5d/docs/qmt_broker_compatibility.md)。

## 验证结果

| 验证项 | 结果 |
| --- | --- |
| Python 3.6 加载 | 生成的自包含策略通过 Python 3.6 语法检查，并可由君智安装目录的 `pythonw.exe` 加载，退出码为 `0`。该加载检查只执行模块初始化。 |
| 本机 Named Pipe | 已验证。外部 Python 3.15.2 发随机挑战，安装目录的 `pythonw.exe`（首次 PID `28444`，复测 PID `39156`，Python `3.6.8`，64 位）通过 cfquant 的长度帧和 JSON 信封回送挑战及自身进程信息。实际加载 ctypes 并进行了两向读写。未启动策略时，外部监听按预期超时并返回退出码 `2`。 |
| 登录客户端内的 IPC | 通过。外部探针向已登录客户端内的 `__PyContext` 发出请求并收到匹配的响应。 |
| 账户与资金 | `get_trade_detail_data(..., 'account')` 成功，返回 1 行账户。原生字段包括 `m_strAccountID`、`m_dBalance`、`m_dAvailable` 和 `m_dAssetBalance`。 |
| 持仓、委托、成交 | 同一接口的 `position`、`order`、`deal` 返回 1 行持仓、1 行委托和 0 行成交。成交查询成功返回空列表，非空成交样本仍待覆盖。 |
| 证券行情 | `ContextInfo.get_full_tick(['600000.SH'])` 返回非空的 `600000.SH` 行情。 |
| 行情订阅及回调 | 首轮 `ContextInfo.subscribe_quote(..., period='tick')` 返回订阅 ID `4`，但外部回传报 `TypeError: Unsupported QMT result type: DataFrame`。更新版按 `index`、`columns`、`data` 序列化。14:06 复测收到订阅 ID `6`，外部探针成功收到 `600000.SH` 的回调负载，随后 `finish` 返回 `true`，退出码为 `0`。 |

挂单专项复核中，`get_trade_detail_data(..., 'order')` 返回 1 条委托。原生账户标识与当前绑定资金账户匹配，`m_nOrderStatus=50`（已报），`m_nVolumeTotal` 大于零，且原始委托量大于已成交量。只读桥接因此能够识别该账户尚有剩余数量的已报挂单。

## 复现原型

从本目录运行，外部 Python 使用 3.8 或更高版本。当前机器可通过 `uv run --no-project --python 3.15 python` 调用外部解释器。生成脚本包含本次会话的随机管道名和令牌，用 UTF-8 保存并排除在 Git 之外。首次执行 `prepare` 后可复用生成文件。

```powershell
uv run --no-project --python 3.15 python probe.py prepare
uv run --no-project --python 3.15 --with pycryptodome python probe.py package --name CFQ_JUNZHI_TICK
$qmtBin = Split-Path (Get-Process XtItClient).Path
uv run --no-project --python 3.15 python probe.py smoke (Join-Path $qmtBin pythonw.exe)
uv run --no-project --python 3.15 python probe.py serve --symbol 600000.SH --subscribe 20
```

1. 在外部程序提示时输入当前登录的资金账号，随后等待 `Waiting for the Junzhi strategy`。如果先验证管道与行情，使用 `serve --quote-only`。
2. 在君智「模型研究」中用模型导入功能加载 `CFQ_JUNZHI_TICK.rzrk`。它由 cfquant 的模型打包器生成，设置 `simplerun=false`。然后在「模型交易」里为新模型设置已登录账户与标的，并启动。手工在编辑器创建模型时需要确认其关闭 `simpleRun`，否则君智会直接执行 `.py` 并跳过策略回调。
3. 核对 `ping` 回传的 PID、`context` 和 Python 版本。`trade_detail: true` 表示函数可查找，仍需看后续调用结果。组合查询会逐条打印结果。默认抑制资金、证券明细等字段值，`--show-data` 只适合在私有终端人工核对。行情订阅超时可换交易时段重试。策略按单次会话运行，重试时重新启动该验证模型。

原型复用 cfquant 的 `pipe_transport.py`，按同样的帧格式传输；请求字段是本次验证专用的。Windows 管道拒绝远程客户端。策略接收线程校验会话令牌，将请求交给 `schedule_run` 或 `handlebar`，随后回送原生结果。行情回调进入有界队列，由同一管道轮询取出。策略只有读操作、单证券订阅及取消行情订阅入口。

## Trading Server 可行性

本机实测已覆盖只读账户和持仓初始化、委托查询、行情快照及单证券行情回调，具备接入 Trading Server 只读网关的基础。后续可用现有网关边界把数据映射到 vn.py 事件。本地 `trading-server` 提交 `9868164` 的状态实现区分传输连通和账户及持仓初始化。管道握手可作为传输证据，`READY` 仍应以当前策略会话真实账户和持仓初始化完成为依据。非空成交样本、交易回调和长时间运行未覆盖。本次只验证单次本地会话。

## 用户另行确认后的实盘撤单与重挂

2026-12-09，用户核对实际委托方向、价格及数量后，另行授权了单笔限价卖单的撤单与重挂。单次策略沿用本地 Pipe，在君智实盘模式运行。先根据资金账户、合同编号、标的、价格、数量、买卖方向和零成交状态核对原单，调用原生 `cancel`。查询确认原单状态为 `54`（已撤）且成交量仍为零后，才调用原生 `passorder` 提交一次同条件限价卖单。随后以新合同标识及独立投资备注核对，新委托为 `50`（已报），成交量为零，剩余量与提交量一致。单次实盘程序保存在工作区之外，现有研究探针仍是只读版本。

股票及场内基金委托应使用 `m_nOffsetFlag` 判断买卖，`m_nDirection` 在股票类委托可固定返回 `48`。本机的卖单因此曾被初版探针误判，校验触发在撤单前，未发送交易请求。券商 API 只确认信号已发出时，应继续查询实际委托状态。 [迅投委托数据结构](https://dict.thinktrader.net/innerApi/data_structure.html) · [迅投交易函数](https://knowledge.thinktrader.net/docs/python/trading_function.html)

## 单模型常驻部署与实盘只读复测

2026-12-09 在不重启君智的情况下，用上游 `managed_source` 和模型打包器把 `CFQUANT_LITE.py` 打成 `CFQ_JUNZHI_LITE.rzrk`。用户在君智导入一次并以实盘模式启动。后台复用 `CfquantPipeHub`、`BridgeCenter` 和标准 `center` SDK；它在本机 `127.0.0.1` 上提供 TCP 接口，内部使用独立命名管道，运行配置在 `.lite-local` 中并排除在 Git 外。`check` 通过上游 `PipeStrategyController` 确认该模型代次，然后调用标准 SDK。

| 本机验证 | 结果 |
| --- | --- |
| 实盘模型启动 | 君智日志确认 `start trading mode`，查询和交易请求频道均上线。 |
| 只读 SDK | 成功查询账户资金、1 条持仓、3 条委托及 0 条成交，取得 `600000.SH` 行情与 tick 回调。 |
| 外部进程重新连接 | 重开 SDK 校验进程，查询成功。 |
| 外部后台重新启动 | 后台由 PID `5952` 换为 `40280`，君智和两个频道的策略实例 ID 均保持一致。模型自动恢复管道连接，再次通过查询及行情订阅。 |

已生成的模型和 `.lite-local` 配置应一起复用。只在首次部署时，从「模型研究」导入模型，然后在「模型交易」绑定同一资金账号、以实盘模式启动一次。外部程序可从本目录执行以下命令。

```powershell
uv run --no-project --python 3.13 --with psutil --with pandas python .\lite_local.py serve
# 在另一个 PowerShell 窗口运行
uv run --no-project --python 3.13 --with psutil --with pandas python .\lite_local.py check --subscribe 20
```

如果要在同一 Windows 用户下用自己的 SDK 程序，读取本地 `launch.json` 中的端口、令牌和桥接 ID，再调用 `cfquant.configure(host='127.0.0.1', port=port, token=token, bridge_id=bridge_id, transport='center')`。这里的 `check` 只有查询和行情订阅。君智退出或重登录后的全自动恢复尚未验证。

用户随后授权通过同一个常驻模型重复一次实盘撤单与重挂。外部 SDK 使用 `cancel_order_stock_sysid` 请求撤单，等查询确认原单 `54` 且零成交，再调用 `order_stock` 提交同价同量限价卖单。首次回查出现临时委托标识和零剩余量，随后使用唯一投资备注重新关联，确认券商记录为 `50`（已报）、零成交且剩余数量等于委托量。模型的两个管道实例在这次实盘操作前后保持不变。
