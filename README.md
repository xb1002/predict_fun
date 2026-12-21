# Predict.fun BTC 定价与执行

现价使用 Binance BTCUSDT 最优买卖价的中点，开盘基准取自 Predict 的 Chainlink 数据。按单点结算，平价时双方各计一半。示例配置只采集行情、计算信号和记录日志，执行客户端和发单均关闭。

| 配置 | 宽度 | 形状 | 模型目录 |
| --- | --- | --- | --- |
| `configs/predict.json`（默认） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |
| `configs/predict-v1.json` | 原生 RV | HAR-FHS | `models/v1/` |
| `configs/predict-maker-v2.json`（多档挂单） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |

## 构建与校验

在 Linux 或 WSL 的仓库根目录执行。Rust 版本见 `rust-toolchain.toml`。模型单独分发，每个版本的 `width/` 和 `shape/` 下各放对应的 `manifest.json` 及其数据文件。使用官方 LightGBM 4.6 或更高版本的原生库，将下面的路径替换为实际位置。

```sh
cargo test --locked --workspace
cargo build --locked --release -p pm-runtime --bin pm-live
export PM_LIGHTGBM_LIBRARY=/opt/lightgbm/lib_lightgbm.so
target/release/pm-live check
target/release/pm-live check --config configs/predict-v1.json
target/release/pm-live check --config configs/predict-maker-v2.json
PM_COUNT_MARK_RV_ARTIFACT="$PWD/models/v2/width" PM_ACTIVITY_FHS_ARTIFACT="$PWD/models/v2/shape" \
  cargo test --locked -p pm-models --test count_mark_rv --test activity_fhs -- --ignored
```

`check` 离线加载所选模型。V2 会校验形状声明的 RV 版本和宽度类型。切换版本时停止当前实例，先检查新配置，再用相同的 `--config` 启动。

## 交易 REST 地址

主网执行默认使用做市商专线 `https://api.d.predict.fun/v1`。升级后，未设置 `predictExecution.apiBaseUrl` 的实例将在下次启动时使用专线。已有的显式配置优先，切换地址不会启用交易或发单。

如需切回公网，在已有的 `predictExecution` 对象中设置以下字段并重启实例，保留原有账户和执行开关。

```json
{
  "apiBaseUrl": "https://api.predict.fun/v1"
}
```

地址可带或省略末尾的 `/v1`。登录、下单、撤单、查单和账户对账共用该地址。测试网仅允许 `https://api-testnet.predict.fun`。行情发现仍使用 `configs/data.json` 中的 `predictPublic.apiBaseUrl`，行情和钱包 WebSocket 保持原地址。

## Maker 挂单

### V2 多档差额挂单

`symmetric_maker_v2` 使用 [独立配置](configs/predict-maker-v2.json)，默认只观察，日志与状态分别放在 `logs/maker-v2-ladder/` 和 `state/maker-v2-ladder/`。观察模式按空仓计算候选报价，不模拟排队、成交或持仓。启用交易时，订单状态、余额、请求限频及回报以 Predict 执行层为准。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `start_edge` | 0.03 | 对最终 Fair 要求的最小价差，可设为 0 |
| `levels` | 5 | 取 1、3 或 5，同时限定每侧目标数和距买一的最远档位 |
| `order_quantity` | 5 | 每张新单的份数上限，剩余净仓额度不足时缩量，金额低于 1 USDT 时跳过 |
| `net_cap` | 50 | 每个市场独立限制 YES 与 NO 持仓之差的绝对值 |
| `max_inflight_per_side` | 10 | 每个市场分别限制 YES、NO 在途买单笔数，必须为正整数 |

YES 和 NO 各自取该侧 Fair。将 `Fair - start_edge` 向下取整到 tick，与买一加一格、卖一减一格取最小值。从这个价格逐格向下，最多取 `levels` 个价格，最低为买一减 `levels - 1` 格。空档也计数。只发 Post-only GTC 限价买单，全程使用同一个 Edge，反向成交自然减仓，尾盘不缩档。

例如买一 0.50、卖一 0.52、tick 0.01，默认配置下 Fair 从 0.53 升至 0.54 时，保留 0.50 至 0.47 的四笔，只撤 0.46 并在额度允许时补 0.51。相同价格部分成交后保留余量，不补足。已发单但尚未取得订单号时，若目标价回归可继续排队。挂单和撤单可以并行。

每侧按净仓、回滚保护及同向在途余量计算剩余额度，从高价向低价补缺。每张新单取 `min(order_quantity, 剩余额度)`，按市场数量步长向下取整，检查最小数量、1 USDT 最低金额、可用余额和自成交风险。已挂订单部分成交后，只要价格仍在目标内且没有超限，就保留原有余量，即使余量已低于新单最低金额。

例如单笔和净仓上限均为 5 份，NO 已成交 1.818181 份。原单仍在时不重复补挂。原单撤销后，若没有其他占用，按 0.01 份步长最多再买 3.18 份 NO。报价 0.32 时可以买入，报价 0.31 时金额不足，跳过该档。反向 YES 满足报价条件时仍可挂 5 份。

下单结果未知时，即使挂单列表和按哈希查询都暂时查不到原单，仍保留资金和净仓占用。逐笔预留后若账户冻结，整批未发出的订单都按本地拒单处理。POST 返回有效订单号即可撤单，HTTP `removed` 释放余量，迟到成交继续记账。订单回报沿用最近一次有效行情的 Fair，行情满 100 ms 未更新、定价失效或市场到期时撤回报价。

在途笔数包括准备中、已发送、已挂出及待撤的本策略买单。同账户中已识别的同市场同向外部买单也占笔数，程序不撤外部订单。HTTP `removed` 立即释放未成交余量占用的净仓额度和资金。该笔订单继续计入在途笔数，收到 WS 终态就移除，最长保留 1 秒。提前到达的终态不会重复占位。按默认上限，五档全部撤换时可同时计入两轮各五笔。该上限约束新单，迟到成交仍可能使净仓短时超限。超限后停止同向挂单，并撤回该方向的已有报价。

同一市场的多笔报价准备好后，先按本轮行情、账户、参数及未决订单复核，再按报价顺序[批量挂单](https://dev.predict.fun/api/orders/create-orders-in-a-batch)。每笔挂单分别计入限频，额度不足时按原报价顺序发送能容纳的前几笔。

每个[批量撤单请求](https://dev.predict.fun/api/how-tos/remove-orders)最多提交 100 个订单 ID，只扣一次额度，逐个 ID 处理结果。`noop`、锁定、冲突或缺失结果不直接释放余量。撤单失败按各订单的尝试次数安排重试，到期的订单可以再次合批。撤单请求等待满 500 ms 时暂停该市场新增报价，1 秒未收到 HTTP 回执按结果未知处理，保留原单占用并按原订单 ID 重试。账户读请求退避不阻止符合发送条件的撤单。

按 [Predict 限频响应头](https://dev.predict.fun/resources/rate-limits)保留每秒最后 5 次写请求和每分钟最后 20 次交易请求供撤单。响应头的重置时间按整秒给出，两个回报的有效期重叠时按较少的剩余额度放行，同时扣减本地新增请求。任一保护条件触发时，暂停挂单和交易类查单。交易所返回 429 时遵循对应窗口的重置时间。

钱包 WS 建连和等待订阅确认各限时 10 秒。订阅成功后连续 30 秒收不到[服务端心跳](https://dev.predict.fun/websocket/connection/heartbeat)时按断流处理，暂停新单并撤回报价。重连后需完成账户对账才能恢复报价。

历史空撤单保留哈希索引，日常对账跳过无待核实信息的空撤单。WS 丢失时，若成交明细与订单身份、累计量相符，可按 [REST 成交记录](https://dev.predict.fun/api/orders/get-order-match-events)中的 RFC 3339 时间 `executedAt` 恢复成交时间。已经部分成交的撤单若出现新成交，按订单哈希和结算 ID 跟踪。流水与订单累计量暂时不一致时保留待核实记录，核平后只补记缺失的成交。

五天回放的基准撮合使用挂单 50 ms、撤单 30 ms、回报 5 ms 和 100% 同价前方排队量。这些时间只用于模拟，运行器按真实回报驱动。

### V1 单档挂单

`symmetric_maker_v1` 默认使用 `start_edge = 0.06`、`order_quantity = 5`、`net_cap = 5`，按市场独立计算净仓。已有显式配置优先。

- 买一为第一档。新单最多落后买一 4 个 tick，超过就跳过。价差允许且两种 Edge 都达标时，最多改善买一 1 个 tick，始终低于卖一。报价不受中间价距离限制。
- 已有深档单在第二至第六档，且定价和原始定价对应的 Edge 都在 `[start_edge, start_edge + 0.02]` 内时，可以保留排队位置。出现符合条件的买一或更优目标价时优先换价。
- 撤单中的余量仍计入敞口。额度用满时，收到 HTTP `removed` 或有效撤单终态后按最新行情重算补单。迟到成交继续入账。

## Maker 恢复日志

上线前用 `pm-live control-settings --config <实际配置文件>` 核对最终发单开关和净仓上限，控制目录中已保存的设置可能覆盖配置文件。

在 Unix 系统上，SIGTERM 和 Ctrl+C（SIGINT）进入同一停机流程。程序停止发新单，撤销本会话管理的挂单，并按哈希核查尚缺订单号的请求。迟到的下单回执仍会触发撤单。每轮清理为在途 POST 预留最多 10 秒，最后一批返回后再留最多 3 秒撤单。没有在途 POST 时直接进入 3 秒撤单期，订单处理完毕可提前退出。清理失败时会尝试再次清理，保留恢复日志并报错。进程管理器需为清理和刷盘留足时间，SIGKILL 无法触发这些步骤。

实盘 Maker 在派发下单和撤单请求前先将恢复记录追加到操作系统缓存。后台线程从首条未同步记录起计时，默认合并 50 ms 内的写入。账户快照保存前和正常停机时会等待刷盘完成。后台刷盘报错后停止新单，清理撤单时尝试同步保存。

在 `predictExecution` 中设置 `journalSyncIntervalMs`（0–1000），设为 `0` 可恢复原同步方式。显式启用 `syncOnTerminal` 时仍按原终态同步逻辑运行。上述后台模式不用于 Taker 或模拟执行。

合并间隔不含线程调度和磁盘耗时。主机断电可能丢失最近尚未刷盘的记录。重启后先核对交易所挂单和仓位，缺少本地记录的挂单按外部订单计入占用，不会自动撤销。日志尾部不完整时需人工核对后恢复。

## 行情观察

通过环境变量 `PREDICT_API_KEY` 提供行情凭据。配置文件内的相对路径以配置文件所在目录为基准。两个示例分开保存日志和状态，但共用 `configs/data.json` 的采集目录。并行运行时请分别配置不同的 `dataDir`。

```sh
target/release/pm-live run --seconds 60
```

用 `target/release/pm-live describe --json` 查看日志、评估输入和状态路径。需要离线评估时，将 `INPUT` 设为记录的评估文件路径，再执行以下命令。

```sh
cargo run --locked -p pm-live-evaluation --bin pm-live-evaluate -- replay --input "$INPUT" --state-dir state/replay
```

勿提交凭据、模型、运行数据和状态。部署时从 Git 检出代码，单独配置模型和动态库。
