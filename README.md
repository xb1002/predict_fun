# Predict.fun BTC 定价与执行

现价使用 Binance BTCUSDT 最优买卖价的中点，开盘基准取自 Predict 的 Chainlink 数据。按单点结算，平价时双方各计一半。示例配置只采集行情、计算信号和记录日志，执行客户端和发单均关闭。

| 配置 | 宽度 | 形状 | 模型目录 |
| --- | --- | --- | --- |
| `configs/predict.json`（默认） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |
| `configs/predict-v1.json` | 原生 RV | HAR-FHS | `models/v1/` |
| [`configs/predict-tail-v2.json`](configs/predict-tail-v2.json)（尾盘双重确认） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |
| `configs/predict-maker-v2.json`（多档挂单） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |
| `configs/predict-maker-v2-obi.json`（动态净仓和配平） | Count/Mark RV | Activity-FHS，周校准 | `models/v2/` |
| [`configs/predict-maker-v2-f.json`](configs/predict-maker-v2-f.json)（三档 Maker，组合 F） | Count/Mark RV，动态宽度 | Activity-FHS，周校准、线性 OBI 和历史合约偏差 | `models/v2/` |
| [`configs/predict-maker-v2-f-batch.json`](configs/predict-maker-v2-f-batch.json)（买一向上双挂或三挂，组合 F） | Count/Mark RV，动态宽度 | Activity-FHS，周校准、线性 OBI 和历史合约偏差 | `models/v2/` |

## 构建与校验

在 Linux 或 WSL 的仓库根目录执行。Rust 版本见 `rust-toolchain.toml`。模型单独分发，每个版本的 `width/` 和 `shape/` 下各放对应的 `manifest.json` 及其数据文件。使用官方 LightGBM 4.6 或更高版本的原生库，将下面的路径替换为实际位置。

```sh
cargo test --locked --workspace
cargo build --locked --release -p pm-runtime --bin pm-live
export PM_LIGHTGBM_LIBRARY=/opt/lightgbm/lib_lightgbm.so
target/release/pm-live check
target/release/pm-live check --config configs/predict-v1.json
target/release/pm-live check --config configs/predict-tail-v2.json
target/release/pm-live check --config configs/predict-maker-v2.json
target/release/pm-live check --config configs/predict-maker-v2-obi.json
PM_COUNT_MARK_RV_ARTIFACT="$PWD/models/v2/width" PM_ACTIVITY_FHS_ARTIFACT="$PWD/models/v2/shape" \
  cargo test --locked -p pm-models --test count_mark_rv --test activity_fhs -- --ignored
```

`check` 离线加载所选模型。V2 会校验形状声明的 RV 版本和宽度类型。切换版本时停止当前实例，先检查新配置，再用相同的 `--config` 启动。

## V2 报价修正

[Maker F 示例](configs/predict-maker-v2-f.json)沿用三档 Maker OBI 的交易参数，关闭执行和发单。它通过 `pricingConfig` 引用[独立定价文件](configs/pricing-v2-f.json)。Maker 和 Tail 都可以选择这一份定价。使用独立文件时，形状、周校准、RV 和修正字段一起放在该文件内，模型和参考表路径相对该文件解析。

省略 `pricingAdjustments` 或将三项 `enabled` 都设为 `false`，直接使用原始 V2，无需宽度参考表。各项可以独立启用。下面的研究编号只用于说明组合。

| 组合 | `spotObi` | `marketBias` | `dynamicWidth` |
| --- | --- | --- | --- |
| A | 关 | 关 | 关 |
| B | 线性，半衰期和容差都设为 0 | 关 | 关 |
| C | 线性，20 ms 半衰期、0.5¢ 容差 | 关 | 关 |
| D | 同 C | 关 | 开 |
| E | 同 C | 开 | 关 |
| F | 同 C | 开 | 开 |

- `spotObi` 默认系数 `coefficient = 0.70`。按现货一档买卖量持续时间计算失衡度，`depthHalfLifeMs` 控制平滑，`toleranceCents` 只限制方向修正的更新。固定容差允许目标归零后残留至多 0.5¢。现货一档年龄不超过 500 ms 时正常使用，随后按年龄线性减弱，达到 1000 ms 时归零并清除容差和旧深度记忆。恢复首帧按已衰减的修正接续。OBI 无效时立即撤掉该项，平滑模式还需要有效的一档总量。策略的 `obi_threshold` 仍独立使用不超过 500 ms 的原始 OBI，减仓不受此门槛限制。
- `marketBias` 只利用当前行情之前的方向修正价与合约中价之差，按时间衰减更新，每次参与更新的偏差限于 ±1¢。仅双边且年龄不超过 500 ms 的盘口提供新观测。失去有效盘口后暂停学习，按最后有效盘口的来源时间计算年龄。前 500 ms 保持原修正，之后以 1 秒为时间常数指数衰减，并归一化到 5 秒时恰好归零。达到 5 秒或换场时重置。断档恢复的第一帧只续接剩余修正，不补学空档。
- `dynamicWidth` 从相邻 RV 帧的修订估计宽度倍数。最近 60 个源秒至少要有 30 个有效修订。未预热、当前修订无效或参考槽为空时，宽度保持原值。用同帧同分布重算宽度差值，原周校准不变。

YES 最终价为方向修正价减历史偏差、加宽度差值，再按研究规则限幅。NO 取补数。每场独立维护状态，仅有效行情推进。Maker 回执复用缓存，定时复核和 RV 发布后的复核只做试算。日志中的 `base_up_probability` 为调整前的 V2，`raw_up_probability` 仍对应未处理 RV。运行元数据记录组合标识、修正配置和参考表摘要。

Predict Maker V2 在合约盘口缺失、单边、过期或失去同步时仍可计算概率。开盘价须已确认，市场尚未到期或结算，现货和模型输入均须有效。现货更新推进定价状态，行情安静时每 100 ms 试算。交易侧继续撤回失效报价，补算结果不会写入 Maker 报价缓存或触发委托。

查看连续定价时，合并评价流的 `decision` 和 `pricing_only`，按 `context.market.market_id` 分场并按 `context.market.timestamp_ns` 排序，读取 `context.pricing.up_probability`。两类记录按 `sampleIntervalMs` 独立采样。`pricing_only` 用 `book_reason` 标明盘口不可用原因，不含买卖价或交易意图，不计入交易决策或成交评价。

启用宽度时，`dynamicWidth.reference` 必须匹配形状、RV 版本和校准截点。示例使用 [20261122](configs/width-reference-20261122.json)，复现 342 场及新增 239 场用 [20261221](configs/width-reference-20261221.json) 及同期两份模型。离线 `check` 输出已启用的定价配置，版本错配时拒绝加载。

```sh
target/release/pm-live check --config configs/predict-maker-v2-f.json
# 使用 20261221 底模及对应参考表的完整 F 运行配置，核对 132 个冻结时点
PM_ADJUSTMENT_CONFIG=/path/to/maker-f-20261221.json \
  cargo test --locked -p pm-runtime --lib frozen_adjustment_profiles_match_each_tick -- --ignored
```

## Predict REST 地址与连接复用

主网交易、公开市场发现和结算结果查询默认使用做市商专线 `https://api.d.predict.fun/v1`。已有的显式配置优先，切换地址不会启用交易或发单。

Maker V2 实盘使用[四类执行连接池](#执行与限频)，其他策略沿用下单、撤单、查询三个池。执行请求共享本账户的鉴权和限频，不使用行情轮询的 `PREDICT_API_KEY_POOL`。公开市场发现、行情轮询、钱包 WebSocket 和链上 RPC 各自独立。行情和钱包 WebSocket 连接 `wss://ws.predict.fun/ws`。

如需切回公网，在已有的 `predictExecution` 对象中设置以下字段并重启实例，保留原有账户和执行开关。

```json
{
  "apiBaseUrl": "https://api.predict.fun/v1"
}
```

执行地址可带或省略末尾的 `/v1`。测试网仅允许 `https://api-testnet.predict.fun`。公开市场发现使用数据配置中的 `predictPublic.apiBaseUrl`，只接受上述两个主网地址，须带 `/v1`。旧实例若已显式填写公网地址，需同时调整该字段并重启。

## Tail V2 尾盘双重确认

[`tail_v2` 的独立配置](configs/predict-tail-v2.json)使用 V2 周校准概率和 Predict V1 订单协议。默认只观察，按空仓计算候选单，不模拟成交。日志和状态目录分别为 `logs/tail-v2/` 和 `state/tail-v2/`。修改 `strategy.execution_mode` 选择执行方式，切换模式不会开启发单。

| 模式 | 行为 |
| --- | --- |
| `taker` | 有卖一才吃单。按 99¢、98¢ 依次降至卖一，最低 90¢。每个价位只报新增额度，每批最多 5 笔。 |
| `maker` | 首次按外部买一挂一笔 post-only GTC，允许只有买一的同步盘口。已有挂单跟随外部买一双向改价。 |
| `mixed`（默认） | 同一 tick 可同时挂单和吃单，先给 IOC 分配资金。IOC 在途时可首挂或改价，挂单准备中、换价或待撤期间可吃单。 |

与 Maker V2 共用逐 tick 定价路径。每个有效的 Binance 现货 `bookTicker` 或 Predict 同步盘口更新都会重算概率，并检查开仓、加仓和撤单。单边簿也能触发，同一批 YES、NO 和派生报价只决策一次。没有固定决策周期。

所选方向未经舍入的概率须达到 `probability_threshold = 0.995`，且同向距离须达到 `min_distance_bps = 5`。上涨距离为 `(Binance 现货中价 − PTB) / PTB × 10000`，下跌取相反数。全场都可触发。首次双重确认且盘口可用于当前模式时锁定方向，成交后持有至结算。

三种模式都允许在同一市场重新选向。只有 YES、NO 两侧持仓均为零、所有订单均已终结、账户可开仓且无成交回滚风险时，才可在反向信号通过双重确认且盘口可用后换向。撤单等待回执期间、整批 IOC 尚未全部终结或部分成交后仍有持仓时，方向保持不变。配置了状态目录时，发单前会将最新方向写入 `tail-v2-sides.json`。重启和参数热更新均保留最新方向，后续仍按相同条件判断能否换向。

发单和留单使用不同的时效要求。`maxBookAgeMs` 可收紧新单的盘口上限，`maxSpotAgeMs` 默认 1000 ms，可收紧两类操作的现货上限。调高时只放宽已派发挂单，最多 2000 ms。新单的现货年龄始终不超过 1000 ms。

| 操作 | 距上次有效定价 | Predict 盘口年龄 | Binance 现货年龄 |
| --- | ---: | ---: | ---: |
| 新发 IOC、挂单、补量及签名后派发 | < 500 ms | ≤ 500 ms | ≤ 1000 ms |
| 保留已派发的挂单 | 每个行情 tick 和 100 ms 定时复核 | 同步且有效，没有单独的年龄限制 | 默认 ≤ 1000 ms，最多 2000 ms |

新单时限从行情时间起算。双重确认失效或新单超时会撤回尚未派发的委托，准备中的挂单若已偏离目标价也不派发。订单回报只复用仍然有效的行情信号。同价挂单等待旧单终结后才可重挂，仍须满足全部入场条件。

已有挂单在无新行情和执行事件的 100 ms 维护周期中按当前剩余时间、可用的波动率预测和最后收到的现货重算概率。定时复核只能否决原信号，不能开仓、补量、重挂或延长发单期限，现货和盘口时间均不刷新。

尾盘策略在每个新的波动率输入帧上计算当前和更短的已配置期限。行情和复核只按最新剩余时间取值。例如从剩余 60 秒以上进入 60 秒以内时，当前帧已包含 30 秒和 60 秒档，切档不用更换因子订阅。模型身份、数据代次、活动度和时效检查仍生效。

行情、100 ms 定时复核和执行前预检碰到模型刚发布时，只有新预测已经可用且输入不晚于原检查时刻，才按实际可见时间复核一次已有挂单。复核不延长原有效期，也不能开仓、补量或改价。复核失败立即撤单。

每笔委托的 `order_ticket` 和 `order_dispatch` 记录 `tail_entry_inputs`，保留该次决策使用的现货、开盘价、行情和定价时间、现货及盘口年龄。复核 5 bps 时直接使用对应订单的输入，避免定价日志采样合并相邻 tick。首次发起挂单撤回时记录 `tail_maker_withdrawal` 及原因，撤单请求和交易所终态仍单独记录。

所有价位的挂单从派发起使用同一规则，包括等待回执期间。同向概率低于 `cancel_probability_threshold = 0.99` 时撤单，恰好等于阈值仍保留。距离回落和同步盘口静默不撤单。模型不可用、现货超时、盘口失同步、风控触发、到期或暂停时仍撤回报价。单边盘口只使用实际存在的报价，断流、空簿和交叉盘口都不可用。

**双向改价**　买一与自己的挂单同价时，扣除自己的未成交量。还有外部排队量则保留原价，只有自己的量则参考买二，无法确认外部买一时保留原单。挂价落后就追到外部买一，等于或领先一档时保持，领先至少两档时降到外部买一加一档。例如自己独占 98¢、外部买一为 90¢、最小价差为 1¢ 时改挂 91¢。新价必须低于卖一且不高于 99¢。

换价仍需通过新单检查，按新价目标和可用余额重新算量。先挂新单，收到接受或成交回报后再撤旧单。新单被拒时保留旧单，确认前旧单先成交则撤回新单。同场最多同时存在两笔本策略挂单，换价未结束时不会继续叠加。

目标份额为 `base_quantity × 概率倍率 × 报价倍率`。概率从开仓阈值到 100% 时线性增加到 `max_probability_multiplier = 2` 倍，报价从 99¢ 降至 `max_multiplier_price = 0.90` 时线性增加到 `max_price_multiplier = 3` 倍，两个倍率均从 1 起算并封顶。默认基准 10 份，最高目标 60 份。

两路分别从对应报价的目标扣除同向持仓、回滚风险和可识别的外部买单。各自忽略另一路本地未成交份数，换价时也不扣旧挂单的余量。两路共享真实可用余额，准备中、已派发、待撤订单均预留资金。资金不足时向下缩量，仍需满足最小 1 USDT、数量步长和签名五位有效数字。未达到最小金额的档位不占后续档位额度。

Maker 每笔最多 `max_maker_order_quantity = 500` 份。Taker 每批最多 `max_orders_per_batch = 5` 笔，所有档位合计最多 `max_taker_batch_quantity = 1000` 份。旧配置缺省时也应用这两个份数上限。同场只允许一批 IOC 在途，全部终结后才可再发。两路分别准备和派发，达到挂单目标时请求撤回剩余挂单。**允许超额成交**，未设置比例保护。新旧挂单和 IOC 均可能成交，实际持仓可以超过目标。

例如默认混合模式下，概率 99.5%、距离 5 bps、空仓、买一 96¢、卖一 97¢、余额充足时，首批 IOC 分别按 99¢ 买 10 份、98¢ 买 2.22 份、97¢ 买 2.22 份，同时按 96¢ 挂 16.66 份。批量请求可逐笔成功或失败，HTTP 接收回执不释放额度。V1 市价单可能部分成交后进入终态，按实际成交数量记仓。

**旧版历史订单核对**　在引入双向改价和并行执行前，取 9 月及 12 月两组按 100 ms 采样的回测中已触发的 5 bps 订单，覆盖三种模式和 10、100、500 份基准。将方向统一映射为 YES，在确认条件成立、余额充足的假设下，按记录的概率、盘口、已知成交和待撤订单重建 125,558 次报单决策。137,423 笔订单的类型、限价与可签名数量均匹配，其中 723 笔大单按五位有效数字向下取整。核对范围限于这些报单时点，未验证逐 tick 的信号覆盖率、实盘时序、成交率或收益。

**执行边界**　每笔吃单使用 `MARKET IOC BUY`，将最高买价写入签名金额比和 `pricePerShare`，同时设 `isFillOrKill = false`、`isMinAmountOut = false`、`slippageBps = 0`。全局滑点不会放宽该价格。没有上限的市价单继续使用原有盘口计算。离线测试覆盖签名和本地模拟服务，真实 V1 服务端对自定义限价的接受及跨档撮合仍待验证。拒单时不会改发无保护市价单。

## Maker 挂单

### V2 多档差额挂单

`symmetric_maker_v2` 使用 [独立配置](configs/predict-maker-v2.json)，默认只观察，日志与状态分别放在 `logs/maker-v2-ladder/` 和 `state/maker-v2-ladder/`。观察模式按空仓计算候选报价，不模拟排队、成交或持仓。启用交易时，订单状态、余额、请求限频及回报以 Predict 执行层为准。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `start_edge` | 0.03 | 对最终 Fair 要求的最小价差，可设为 0 |
| `levels` | 5 | 常规梯队取 1、3 或 5，同时限定每侧目标数和距买一的最远档位 |
| `opening_batch_levels` | `null` | 设为 2 或 3 时从买一向上批量开仓。省略或设为 `null` 使用常规梯队 |
| `order_quantity` | 5 | 每张新单的份数上限。常规梯队可缩量，批量开仓只发整笔，金额低于 1 USDT 时跳过 |
| `net_cap` | 50 | 常规梯队的净仓上限。批量开仓时为撤回同向余单的净仓触发值 |
| `max_open_exposure` | `null` | 批量开仓的潜在净敞口上限，含同向在途余量。须不小于 `net_cap`，省略时沿用 `side_cap` |
| `max_inflight_per_side` | 10 | 每个市场分别限制 YES、NO 在途买单笔数，必须为正整数 |

YES 和 NO 各自取该侧 Fair。将 `Fair - start_edge` 向下取整到 tick，与买一加一格、卖一减一格取最小值。从这个价格逐格向下，最多取 `levels` 个价格，最低为买一减 `levels - 1` 格。空档也计数。只发 Post-only GTC 限价买单，默认全程使用同一个 Edge，反向成交自然减仓，尾盘不缩档。

例如买一 0.50、卖一 0.52、tick 0.01，默认配置下 Fair 从 0.53 升至 0.54 时，保留 0.50 至 0.47 的四笔，只撤 0.46 并在额度允许时补 0.51。相同价格部分成交后保留余量，不补足。已发单但尚未取得订单号时，若目标价回归可继续排队。挂单和撤单可以并行。

每侧按净仓、回滚保护及同向在途余量计算剩余额度，从高价向低价补缺。每张新单取 `min(order_quantity, 剩余额度)`，按市场数量步长向下取整，检查最小数量、1 USDT 最低金额、可用余额和自成交风险。已挂订单部分成交后，只要价格仍在目标内且没有超限，就保留原有余量，即使余量已低于新单最低金额。

可选参数 `side_cap` 限制每个市场 YES、NO 各自的开仓额度，须为不小于 `net_cap` 的有限数。省略或设为 `null` 时沿用原规则。开仓时从单边额度扣除该侧持仓、回滚风险及同向在途余量，已配平的份数仍计入两侧持仓。例如，`net_cap = 5`、`side_cap = 15` 且已各持 12 份时，两侧分别最多再买 3 份。

设置 `side_cap` 和 `reduce_edge` 后，净仓超过平仓容差时优先为减仓单分配可用资金。减仓可超过单边上限，扣除回滚风险和在途余量后最多补到净仓为零。比如 YES 已持 15.03 份、NO 已持 20.02 份，无其他预留时仍可买 4.99 份 YES。配平后两侧都超过 15 份，不能继续开仓。

例如单笔和净仓上限均为 5 份，NO 已成交 1.818181 份。原单仍在时不重复补挂。原单撤销后，若没有其他占用，按 0.01 份步长最多再买 3.18 份 NO。报价 0.32 时可以买入，报价 0.31 时金额不足，跳过该档。反向 YES 满足报价条件时仍可挂 5 份。

#### 买一向上双挂或三挂

[组合 F 批量开仓示例](configs/predict-maker-v2-f-batch.json)使用独立状态和日志目录，默认关闭执行、发单并启用 dry run。设置 `strategy.opening_batch_levels` 为 `2` 时挂买一、买一加 1 tick，设为 `3` 时再挂买一加 2 ticks。此项可通过 `strategy_patch` 修改。档数须不超过 `max_inflight_per_side`，需要设置 `side_cap` 和 `reduce_edge`，并关闭动态净仓（`full_cap_edge = null`）。

每档独立检查方向 OBI 和开仓价差。示例中买一 0.50、tick 0.01、Fair 0.54 时，0.50 和 0.51 满足 0.03 的开仓要求，0.52 不挂。允许候选价达到或越过本地卖一，只发 Post-only GTC，若到达交易所时仍会立即成交，该档会被拒绝。盘口移动时保留仍符合条件的同价单，撤掉失效单。同向仍有在途单或待撤单时不补挂，也不追着自己的报价抬价。

示例每笔开仓 5 份，潜在净敞口和单边开仓上限均为 15 份。各侧按持仓、回滚预留和在途余量扣减额度，仅发能容纳的整笔，优先买一。已各持 6 份时该侧额度剩 9 份，只能新挂一笔。净仓差不超过 1 份时按已平仓处理，实际持仓仍占用单边额度。超过容差后不再新开同向批次。反向配平沿用单档、0.02 价差、无需 OBI 的规则，每笔最多 5 份且不越过平仓点。

**净仓达到 5 份就撤回同向余单。** 分笔部分成交也累计判断，收到回报即可触发，无需等下一次行情。撤单生效前两笔或三笔可能都成交，空仓起步时净仓可能达到 10 或 15 份。按实际成交记仓并停止同向增仓。回执处理见[下单、撤单和成交确认约定](docs/predict-maker-order-receipts.md)。

#### 方向 OBI、动态净仓与配平

[三档观察配置](configs/predict-maker-v2-obi.json) 使用周校准，单档最多 5 份，净仓上限 30 份，单侧在途上限 10 笔，开仓 Edge 为 0.03。它有独立的日志和状态目录，默认关闭执行和发单。旧配置省略下表参数时，继续沿用原有报价规则。

| 参数 | 三档示例 | 作用 |
| --- | ---: | --- |
| `obi_threshold` | 0.0 | 方向 OBI 的下限，范围为 [−1, 1]。`null` 关闭过滤 |
| `full_cap_edge` | 0.08 | 从 `start_edge` 允许一单，线性增加到该 Edge 允许全部净仓。取值须大于 `start_edge` 且小于 1，`null` 使用固定上限 |
| `reduce_edge` | 0.0 | 反向买单的最低 Edge，范围为 [0, 1)。`null` 让两侧都按普通报价规则处理 |
| `reduce_levels` | 3 | 减仓档数和盘口深度，允许 1、3、5，`null` 跟随 `levels` |
| `flat_tolerance_qty` | `null` | 按平仓完成处理的净仓份数上限，取值非负且小于 `net_cap`，`null` 沿用原规则 |
| `min_pair_profit` | 0.01 | 每对要求的最低毛利，范围为 [0, 1)。0 要求至少保本，`null` 只检查减仓 Edge，不检查配对成本 |

后三项需要设置 `reduce_edge`。控制接口可同时更新这些参数，关闭独立减仓时将四项一起设为 `null`。

设置 `flat_tolerance_qty = 1` 时，YES 和 NO 的持仓差绝对值不超过 1 份，两侧均按开仓 Edge、开仓档数和 OBI 条件报价。按每份最高兑付 1 USDT 计算，不随盘口价格变化。超过 1 份时恢复独立减仓。容差内的报价仍受单边上限约束。实际持仓、回滚风险和在途委托均计入额度，最低下单金额仍为 1 USDT。

**开仓和加仓。** 使用同一条 Binance 现货 BTCUSDT `bookTicker` 的买一量 B 和卖一量 A，OBI 为 `(B - A) / (B + A)`。YES 取正号，NO 取负号，方向值大于等于门槛时允许挂单。例如门槛 −0.1 时，原始 OBI 在 [−0.1, 0.1] 内两侧都通过。启用过滤后，方向不符、挂量缺失或无效、行情年龄超过 500 ms 时撤回相应增仓报价。定价有效期仍为 100 ms。独立减仓不受 OBI 限制。

对每个有效价格，取 `E = 该侧 Fair - 价格`。低于 `start_edge` 时不增仓，其余价格的累计净仓上限为

```text
u = clamp((E - start_edge) / (full_cap_edge - start_edge), 0, 1)
cap(E) = order_quantity + (net_cap - order_quantity) * u
```

先扣净仓和更优目标价的潜在成交。保留合规的原单余量，同价不补足。发单前再扣更优价在途单（含未撤完的订单），全部同向在途还受 `net_cap` 约束。未知档位的同账户买单按优先成交处理。新单金额不足 1 USDT 时继续试下一档。开启动态净仓后，原盘口下被 Post-only 拒绝的价格不会仅因数量变化而重试。若单笔与净仓上限同为 5 份，动态上限始终是 5 份。

**独立减仓。** 两侧使用同一个市场的同一份仓位快照。例如净持有 10 份 YES 时，YES 仍可加仓，NO 各档合计最多配平这 10 份，扣除已有反向挂单及可能回滚的数量。不会借用尚未成交的 YES 挂单额度。回到零后重新按空仓报价。

配对按成交时间先进先出。开启配平毛利约束时，减仓价格还须满足 `价格 ≤ 1 - 未配对最高单位成本 - min_pair_profit`。成本从当前市场成交账本恢复，包含已知费用。无法核对持仓来源时撤回需要成本依据的减仓单。迟到成交、成交回滚和成本修正都会触发复核。该门槛约束报价时的已知库存，撤单途中成交仍可能改变最终结果。

**五日回放核对。** 采用 12 月 5–10 日的 1,370 个 BTC 五分钟市场、原始 Fair 和对应时刻的现货 OBI，按基准排队量 100%、挂单 50 ms、撤单 30 ms、回执 5 ms 撮合，不加限频、手续费或本金约束。三档示例成交 4,268 张，结算毛收益 872.92558 USDT，盘中最大回撤 72.79346 USDT，每份结算毛 EV 0.046478。回放复用历史定价与模拟成交，实盘另有真实余额、限频、结算回滚及在途笔数保护。可运行 `cargo test --locked -p pm-strategies --test symmetric_maker_v2` 检查含市场 5073286 在内的报价样例。历史数据与完整撮合器单独保存在研究目录。

#### 执行与限频

[下单、撤单和成交确认约定](docs/predict-maker-order-receipts.md)说明了何时按 HTTP 回执继续决策、如何处理迟到成交，以及哪些短时超限已被接受。

下单结果未知时，即使挂单列表和按哈希查询都暂时查不到原单，仍保留资金和净仓占用。逐笔预留时若账户冻结，停止派发并按本地拒单处理尚未发送的订单。POST 返回有效订单号即可撤单，HTTP `removed` 释放余量，迟到成交继续记账。订单回报沿用最近一次有效行情的 Fair，行情满 100 ms 未更新、定价失效或市场到期时撤回报价。

在途笔数包括准备中、已发送、已挂出及待撤的本策略买单。同账户中已识别的同市场同向外部买单也占笔数，程序不撤外部订单。Maker V2 收到明确的 `removed` 后，立即释放未成交余量占用的资金、净仓额度和在途名额。执行账本保留订单标识，迟到的 WS 消息只修正对应订单。该上限约束新单，迟到成交仍可能使净仓短时超限。超限后停止同向挂单，并撤回该方向的已有报价。

Maker V2 按市场维护目标订单簿和自有订单簿。行情变化时，策略按方向、价格和剩余量核对所有档位。仅收到成功回执且目标仍有效、风险占用未变时，策略只核对本次确认的订单。成交、拒单、撤单终态、限额或行情变化会触发完整复核。发单还未拿到交易所订单号时，策略可标记待撤。如果原价在拿到订单号前重新满足目标，可保留原单。撤单已发出后，必须等明确结果。

每笔报价独立准备，按可用发单槽位并行调用 `POST /v1/orders`，无需等待同轮其他订单。每笔请求单独扣额度。发单池繁忙时，未签名的报价仍占用准备名额、预估资金和净仓额度，行情变化可将它撤回。派发前复核最新目标、有效期、账户、在途上限和限频，再签名并登记。超时或连接中断时，按原订单哈希核对结果，不盲目重发。

四类连接由执行层自动调度。在 `predictExecution.http` 配置容量，每类允许 1–32，缺省值见下表。每个槽位有独立的 HTTP/1.1 客户端，同时只执行一个请求。优先使用可用的热连接，同类按归还顺序轮转，出错的槽位单独退避。连接数是并发上限，实际 TCP 连接能否复用也取决于服务端。

| 配置项 | 默认值 | 用途 |
|---|---:|---|
| `submitConnections` | 10 | 逐笔发单 |
| `cancelConnections` | 3 | 批量撤单，有独立任务名额 |
| `orderQueryConnections` | 3 | 按哈希查单、挂单列表、撮合记录 |
| `generalQueryConnections` | 2 | 登录、账户、持仓、市场参数等按需查询 |

默认 `warmupEnabled: true`。启动时通过前三类槽位并发执行只读 `GET /v1/account`。运行时按空闲时间分散保温，`keepWarmIdleMs` 默认 15000，范围 1000–60000。普通查询按需建连。保温消耗普通查询额度，已知余额仅剩两次时暂停。关闭预热也会关闭主动保温，仍可复用业务请求建立的连接。

每个[批量撤单请求](https://dev.predict.fun/api/how-tos/remove-orders)最多提交 100 个订单 ID，只扣一次额度，逐个 ID 处理结果。`noop`、锁定、冲突或缺失结果不直接释放余量。撤单失败按各订单的尝试次数安排重试，到期的订单可以再次合批。撤单请求等待满 500 ms 时暂停该市场新增报价，1 秒未收到 HTTP 回执按结果未知处理，保留原单占用并按原订单 ID 重试。账户读请求退避不阻止符合发送条件的撤单。

按 [Predict 限频响应头](https://dev.predict.fun/resources/rate-limits)保留每秒最后 5 次写请求和每分钟最后 20 次交易请求供撤单。程序按服务端 HTTP `Date` 分别识别自然秒和自然分钟。缺少 `Date` 时，用 `rpm` 倒计时和本地单调时钟判断是否跨窗。确认跨窗后按新余额放行，同窗回执只能收紧余额，迟到的旧窗口回执不能恢复额度。无法判断窗口时，各条余额约束独立到期。触及预留额度时暂停挂单和交易类查单，收到 429 时仍遵守相应的重置及重试等待时间。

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

Predict 有人值守时可在 `control` 设置正整数 `monitorTimeoutSeconds`。监控端须先向本机控制接口发送带鉴权的 `POST /heartbeat` 获取维护快照，再显式开启发单，值守期间定期续期。只读的 `GET /maintenance` 和 `GET /status` 不续期。发单期间心跳超时，运行时写入禁单版本并走停机撤单和订单终态核对。心跳不跨进程，重启后遇到保存的发单开启状态也会先禁单退出。省略此配置时保持原行为。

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

### Predict 混合盘口

`configs/data.json` 默认只用 WSS。多个进程共用配置时，在同目录复制一份给唯一的行情实例，用该实例的 `dataConfig` 指向副本，单独设置 `dataDir`，在副本的 `predictPublic` 中启用以下配置。

```json
{
  "restPolling": {
    "enabled": true,
    "intervalMs": 10,
    "timeoutMs": 100
  }
}
```

- 在行情实例的环境中设置 `PREDICT_API_KEY_POOL`，按账号顺序填写逗号分隔的 Key，不得重复或包含市场发现用的 `PREDICT_API_KEY`。每个 Key 预热一个独立 HTTP 连接，按列表顺序循环，跳过忙碌、暂停或认证失败的 Key。10 ms 是整池发起请求的目标间隔。
- `PREDICT_REST_SOURCE_IPS` 留空时走系统默认出口。指定时填网卡已绑定的本地 IPv4，用逗号分隔。在 AWS 上填写弹性 IP 对应的私网地址。默认每两个相邻 Key 属于同一账号，可用 `PREDICT_API_KEYS_PER_ACCOUNT` 修改。配置三个地址时，第 1、2 个 Key 走第一个地址，第 3、4 个走第二个，第 5、6 个走第三个，第 7、8 个回到第一个。指定出口绑定或传输失败时整池暂停，2 秒后重试原出口，禁止回退到默认出口。
- 按响应头里的剩余额度和重置时间调度，余额用尽或收到 429 时暂停对应 Key。全部不可用时等最早可用的额度恢复后探测。仅在确认多个 Key 共用额度时，在 `restPolling` 内加 `"sharedQuotaGroups": [[1, 2], [3, 4]]`，序号从 1 开始。同出口的 Key 默认各自计量。
- 同一主机、同一临时目录下用文件锁保证独占。后启动的实例显示 `pool_in_use`，仅运行 WSS，需重启才能重新争用。跨主机或隔离临时目录时，须确保只有一个实例启用该池。

当前市场的 WSS 盘口同步后才启动轮询。两个来源先到的有效新盘口只发布一次，重复、冲突和旧帧不再次触发策略。采集和归档继续使用 `ts_event_ns` 记录交易所更新时间，`ts_init_ns` 记录首次接收时间。运行时通过 `predict_rest` 查看各 Key 的 `last_response_ns` 和余额，以及轮询状态、延迟统计。WSS 的最近收包时间仍在 `tracks[].last_received_ns`，通信时间不写入盘口事件。

离线回放时将 `PM_PREDICT_BOOK_REPLAY` 指向含 `round*.json.gz` 的双源采样目录，再运行 `cargo test --locked -p pm-market-data replay_hybrid_books -- --ignored --nocapture`。
