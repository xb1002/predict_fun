use anyhow::{Result, ensure};
use pm_contracts::{DecisionContext, ManagedStrategy, Strategy, TradeIntent};
use pm_strategies::SelectedStrategy;

pub(crate) fn validate_state(config: &crate::config::RuntimeConfig) -> Result<()> {
    let Some(root) = &config.state_dir else {
        return Ok(());
    };
    if !root.exists() {
        return Ok(());
    }
    let marker = root.join("predict-observation.json");
    ensure!(
        std::fs::read_dir(root)?.all(|e| e.is_ok_and(|e| e.file_name() == ".runtime.lock"))
            || marker.is_file(),
        "Predict stateDir must be empty or belong to this Predict observation instance"
    );
    if marker.is_file() {
        let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(marker)?)?;
        ensure!(
            saved["venue"] == "predict"
                && saved["traderId"] == config.trader_id
                && saved.get("network").is_none_or(
                    |n| n == &serde_json::json!(config.predict_execution.network.chain_id())
                )
                && saved.get("symbol").is_none_or(|s| s == &config.symbol),
            "Predict state instance mismatch"
        );
        for entry in std::fs::read_dir(root)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            ensure!(
                !name.starts_with("checkpoint")
                    && !matches!(name.as_ref(), "current.json" | "predict-execution.json"),
                "Predict runtime contains foreign execution state"
            );
        }
    }
    Ok(())
}

/// 预热与运行共用初始化；只读检查从不调用此入口。
pub fn initialize_state(config: &crate::config::RuntimeConfig) -> Result<Option<std::fs::File>> {
    validate_state(config)?;
    let Some(root) = &config.state_dir else {
        return Ok(None);
    };
    let lock = crate::state::lock(root)?;
    let marker = root.join("predict-observation.json");
    if marker.exists() {
        validate_state(config)?;
    } else {
        ensure!(
            std::fs::read_dir(root)?.all(|e| e.is_ok_and(|e| e.file_name() == ".runtime.lock")),
            "Predict initialization raced with foreign state"
        );
        pm_archive::files::atomic_write(
            &marker,
            &serde_json::to_vec(
                &serde_json::json!({"schema_version":1,"venue":"predict","traderId":config.trader_id,"network":config.predict_execution.network.chain_id(),"symbol":config.symbol}),
            )?,
            true,
        )?;
    }
    Ok(Some(lock))
}

/// 无执行能力的观察接缝；每次只评估零仓位假设，不累计候选成交。
pub fn decide(
    strategy: &mut SelectedStrategy,
    context: &DecisionContext,
) -> Result<(Vec<TradeIntent>, Option<&'static str>)> {
    if context.market.timestamp_ns >= context.market.expiry_ns {
        return Ok((vec![], Some("market_expired")));
    }
    let tail = matches!(strategy, SelectedStrategy::TailV2(_));
    if !tail
        && (context.market.yes_bid <= 0.
            || context.market.yes_ask <= 0.
            || context.market.no_bid <= 0.
            || context.market.no_ask <= 0.)
    {
        return Ok((vec![], Some("market_quote_missing")));
    }
    if context.market.spot_timestamp_ns > context.market.timestamp_ns
        || context.market.book_timestamp_ns > context.market.timestamp_ns
    {
        return Ok((vec![], Some("input_not_visible")));
    }
    ensure!(
        context.execution.yes_position_qty == 0.
            && context.execution.no_position_qty == 0.
            && context.execution.pending_yes_qty == 0.
            && context.execution.pending_no_qty == 0.,
        "observation assumes zero positions and no live orders"
    );
    // Tail V2 在观察模式也锁定首个可交易方向，不登记虚拟订单。
    if tail {
        let intents = strategy.decide(context)?;
        return Ok((intents, strategy.no_trade_reason()));
    }
    let before = strategy.snapshot_state();
    let result = strategy.decide(context);
    let reason = strategy.no_trade_reason();
    strategy.restore_state(before)?;
    Ok((result?, reason))
}

/// 暂停时停止新单并撤回 Maker 报价，未终结的订单仍占用额度。
pub fn decide_for_mode(
    strategy: &mut SelectedStrategy,
    context: &DecisionContext,
    execution_available: bool,
    submission_enabled: bool,
) -> Result<(Vec<TradeIntent>, Option<&'static str>)> {
    if !execution_available {
        return decide(strategy, context);
    }
    if !submission_enabled {
        strategy.retire_quotes();
        return Ok((vec![], Some("submission_disabled")));
    }
    let intents = strategy.decide(context)?;
    Ok((intents, strategy.no_trade_reason()))
}
