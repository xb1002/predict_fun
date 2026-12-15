use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use pm_runtime::notifications::{FeishuClient, NotificationState};
use std::{
    fs::{self, OpenOptions},
    path::PathBuf,
    time::Duration,
};

#[derive(Parser)]
#[command(about = "独立飞书交易通知，不参与策略回调")]
struct Args {
    #[arg(long, global = true, default_value = "FEISHU_WEBHOOK_URL")]
    webhook_env: String,
    /// 每次请求完成后的最小发送间隔（毫秒）；失败重试另有退避。
    #[arg(long, global = true, default_value_t = 200, value_parser = clap::value_parser!(u64).range(1..))]
    min_interval_ms: u64,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Test,
    Run {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        state: PathBuf,
        /// 每次启动清空待发通知并跳过已有日志；不补发停机期间的消息。
        #[arg(long)]
        from_now: bool,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    pm_runtime::initialize_tls();
    let args = Args::parse();
    let url =
        std::env::var(&args.webhook_env).with_context(|| format!("缺少{}", args.webhook_env))?;
    let interval = Duration::from_millis(args.min_interval_ms);
    let client = FeishuClient::with_send_interval(url.trim(), interval)?;
    let Command::Run {
        input,
        state,
        from_now,
    } = args.command
    else {
        client
            .send("[BTC Taker 交易通知]\n飞书通知连接测试成功；此消息不代表订单已发出。")
            .await?;
        println!("飞书已确认测试消息，code=0");
        return Ok(());
    };
    fs::create_dir_all(state.parent().context("通知状态路径缺少目录")?)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(state.with_extension("lock"))?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("已有通知进程使用该状态文件"))?;
    let mut saved: NotificationState = if state.exists() {
        serde_json::from_slice(&fs::read(&state)?)?
    } else {
        NotificationState::default()
    };
    let mut tail = if from_now {
        let tail = saved.start_from_now(&input)?;
        pm_archive::files::atomic_write(&state, &serde_json::to_vec(&saved)?, true)?;
        tail
    } else {
        pm_archive::input::Tail::new(saved.cursor.clone())
    };
    let mut backoff = 5u64;
    let mut checkpointed = std::time::Instant::now();
    loop {
        if saved.pending.len() < 1024 && pm_archive::input::exists(&input) {
            let rows = tail.poll(&input, 256 * 1024, |line| saved.ingest_line(line))?;
            saved.cursor = tail.cursor.clone();
            if rows > 0
                && (!saved.pending.is_empty() || checkpointed.elapsed() >= Duration::from_secs(30))
            {
                pm_archive::files::atomic_write(&state, &serde_json::to_vec(&saved)?, true)?;
                checkpointed = std::time::Instant::now();
            }
        }
        if saved.front_ready(pm_market_data::time::now_ns()) {
            let message = saved.pending.front().expect("队首通知存在");
            let delay = match client.send(message).await {
                Ok(()) => {
                    saved.acknowledge_front();
                    saved.last_error = None;
                    backoff = 5;
                    Duration::ZERO
                }
                Err(error) => {
                    saved.failures += 1;
                    saved.last_error = Some(error.to_string());
                    eprintln!("飞书发送失败，保留消息并重试：{error}");
                    let delay = Duration::from_secs(backoff);
                    backoff = (backoff * 2).min(60);
                    delay
                }
            };
            pm_archive::files::atomic_write(&state, &serde_json::to_vec(&saved)?, true)?;
            checkpointed = std::time::Instant::now();
            tokio::time::sleep(delay).await;
        } else {
            tokio::time::sleep(interval).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_interval_is_configurable_and_rejects_zero() {
        assert_eq!(
            Args::try_parse_from(["pm-notify", "test"])
                .unwrap()
                .min_interval_ms,
            200
        );
        assert_eq!(
            Args::try_parse_from(["pm-notify", "test", "--min-interval-ms", "300"])
                .unwrap()
                .min_interval_ms,
            300
        );
        assert!(Args::try_parse_from(["pm-notify", "test", "--min-interval-ms", "0"]).is_err());
    }
}
