use anyhow::Result;
use clap::{Parser, Subcommand};
use pm_runtime::{config::RuntimeConfig, live::RuntimeInputs, warmup};
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "原生 Rust Predict 实时策略运行时")]
struct Args {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// 只读输出最近控制版本（策略已停止时也可读取）。
    ControlSettings {
        #[arg(long)]
        config: PathBuf,
    },
    /// 正常停止后精简并准备下一次启动，默认保持禁止发单。
    PrepareStart {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        request: PathBuf,
        #[arg(long)]
        check_only: bool,
        #[arg(long, default_value_t = 3600)]
        retain_history_seconds: u64,
        #[arg(long)]
        settlements: Option<PathBuf>,
        #[arg(long)]
        backup_root: PathBuf,
    },
    /// 只读输出实例路径与辅助能力，不加载模型或执行凭据。
    Describe {
        #[arg(long, default_value = "configs/predict.json")]
        config: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// 实时订阅并生成策略信号，默认关闭发单。
    Run {
        #[arg(long, default_value = "configs/predict.json")]
        config: PathBuf,
        #[arg(long)]
        seconds: Option<u64>,
    },
    /// 校验配置并加载模型，不订阅或下单。
    Check {
        #[arg(long, default_value = "configs/predict.json")]
        config: PathBuf,
    },
    /// 使用公开 REST 预热模型，不订阅或下单。
    Warmup {
        #[arg(long, default_value = "configs/predict.json")]
        config: PathBuf,
    },
    /// 停止实例后预演热恢复精简；显式 --publish 才备份并发布。
    CompactState {
        #[arg(long)]
        config: PathBuf,
        #[arg(long, default_value_t = 3600)]
        retain_history_seconds: u64,
        #[arg(long)]
        settlements: Option<PathBuf>,
        #[arg(long, requires_all = ["source_run_id", "backup_root"])]
        publish: bool,
        #[arg(long, requires = "publish")]
        source_run_id: Option<String>,
        #[arg(long, requires = "publish")]
        backup_root: Option<PathBuf>,
    },
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    #[cfg(feature = "perf-hotpath")]
    let _profile = hotpath::HotpathGuardBuilder::new("pm-live")
        .percentiles(&[50.0, 95.0, 99.0])
        .format(hotpath::Format::Json)
        .build();
    pm_runtime::initialize_tls();
    let args = Args::parse();
    if let Command::Describe { config, .. } = &args.command {
        let config = RuntimeConfig::load_readonly(config)?;
        println!(
            "{}",
            serde_json::to_string(&pm_runtime::auxiliary::describe(&config)?)?
        );
        return Ok(());
    }
    let path = match &args.command {
        Command::Describe { config, .. }
        | Command::Run { config, .. }
        | Command::Check { config }
        | Command::Warmup { config }
        | Command::CompactState { config, .. } => config,
        Command::ControlSettings { config } | Command::PrepareStart { config, .. } => config,
    };
    let config = RuntimeConfig::load(path)?;
    if matches!(args.command, Command::ControlSettings { .. }) {
        println!(
            "{}",
            serde_json::to_string(&pm_runtime::lifecycle::settings(&mut config.clone())?)?
        );
        return Ok(());
    }
    if let Command::PrepareStart {
        request,
        check_only,
        retain_history_seconds,
        settlements,
        backup_root,
        ..
    } = &args.command
    {
        let request = serde_json::from_slice(&std::fs::read(request)?)?;
        let mut config = config;
        config.execution_client_enabled = config.execution_available();
        println!(
            "{}",
            serde_json::to_string(&pm_runtime::lifecycle::prepare(
                &mut config,
                &request,
                *check_only,
                *retain_history_seconds,
                settlements.as_deref(),
                backup_root
            )?)?
        );
        return Ok(());
    }
    if let Command::CompactState {
        retain_history_seconds,
        settlements,
        publish,
        source_run_id,
        backup_root,
        ..
    } = &args.command
    {
        let mut config = config;
        config.execution_client_enabled = config.execution_available();
        pm_runtime::control::restore(&mut config)?;
        let result = if *publish {
            pm_runtime::venue::predict::compaction::publish(
                &config,
                *retain_history_seconds,
                settlements.as_deref(),
                source_run_id
                    .as_deref()
                    .expect("CLI requires source_run_id"),
                backup_root.as_deref().expect("CLI requires backup_root"),
            )?
        } else {
            serde_json::to_value(pm_runtime::venue::predict::compaction::preview(
                &config,
                *retain_history_seconds,
                settlements.as_deref(),
            )?)?
        };
        println!("{}", serde_json::to_string(&result)?);
        return Ok(());
    }
    let level = match config.log_level.as_str() {
        "WARNING" => "warn",
        "CRITICAL" => "error",
        value => value,
    };
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| level.to_ascii_lowercase().into()),
        )
        .finish();
    // Nautilus 自己安装 log logger，不能通过 tracing 的 LogTracer 抢先占用。
    tracing::subscriber::set_global_default(subscriber)?;
    if let Command::Run { seconds, .. } = &args.command {
        return pm_runtime::live::run(config, *seconds).await;
    }
    let prewarm = match args.command {
        Command::Check { .. } => false,
        Command::Warmup { .. } => true,
        Command::Run { .. } => unreachable!(),
        Command::CompactState { .. } => unreachable!(),
        Command::Describe { .. } => unreachable!(),
        Command::ControlSettings { .. } | Command::PrepareStart { .. } => unreachable!(),
    };
    let _state_lock = if prewarm {
        pm_runtime::venue::predict::observation::initialize_state(&config)?
    } else {
        None
    };
    let RuntimeInputs {
        mut pricing,
        sources,
        ..
    } = RuntimeInputs::load(&config)?;
    if !config.factor_models.runs.is_empty() {
        // 空行情源只建立因子缓存。与实盘使用同一组列绑定和原生模型校验。
        let host = pm_runtime::factors::FactorHost::new(&config.factors, &Default::default())?;
        drop(pm_runtime::factor_models::ModelService::start_for_runtime(
            &config,
            host.handle().cache,
        )?);
    }
    let rows = if prewarm {
        warmup::prepare(&mut pricing, &config, pm_market_data::time::now_ns()).await?
    } else {
        0
    };
    let mut report = serde_json::json!({
        "symbol": config.symbol,
        "venue": config.venue,
        "strategy": config.strategy_name,
        "model_kind": config.model_kind,
        "shape_version": pricing.pricing_artifact.model_version(),
        "settlement_samples": sources.settlement_samples(),
        "rv_version": pricing.rv_runtime.metadata().model_version,
        "rv_run": config.factor_models.rv_run,
        "required_history_rows": pricing.required_history_rows(),
        "warmup_rows": rows,
        "latest_bar_ns": pricing.latest_bar_timestamp_ns(),
        "submission_enabled": false,
    });
    if !config.pricing_adjustments.disabled() {
        report["pricing_adjustments"] = serde_json::to_value(&config.pricing_adjustments)?;
    }
    println!("{report}");
    Ok(())
}
