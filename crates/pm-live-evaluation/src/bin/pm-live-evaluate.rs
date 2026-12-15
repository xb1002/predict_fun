use clap::{Parser, Subcommand};
use pm_evaluation::{reports::EvaluationConfig, storage};
use pm_live_evaluation::{Result, ingest::Store, service, settlement::Resolver};
use std::{
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Parser)]
#[command(about = "实盘评价后台：只读交易记录，不发单、不发送通知")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Details {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        market_key: String,
        #[arg(long)]
        generation: Option<u64>,
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    Query {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        days: Option<u64>,
        #[arg(long)]
        as_of_ns: Option<i64>,
    },
    Replay {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    Follow {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value_t = 1000)]
        refresh_ms: u64,
        #[arg(long)]
        seconds: Option<u64>,
        #[arg(long)]
        resolve: bool,
    },
    Show {
        #[arg(long)]
        state_dir: PathBuf,
    },
}
fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Details {
            state_dir,
            market_key,
            generation,
            offset,
            limit,
        } => {
            let store = match generation {
                Some(g) => Store::read_generation(&state_dir, g)?,
                None => Store::read(&state_dir)?,
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&service::record_page(
                    &store,
                    &market_key,
                    offset,
                    limit
                )?)?
            );
        }
        Command::Query {
            state_dir,
            config,
            days,
            as_of_ns,
        } => {
            let as_of_ns = as_of_ns.unwrap_or(i64::try_from(
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
            )?);
            let config = config
                .map(|p| storage::read_json(&p))
                .transpose()?
                .unwrap_or_else(EvaluationConfig::default);
            let config = match days {
                Some(d) => service::window_config(&config, d, as_of_ns)?,
                None => config,
            };
            let store = Store::read(&state_dir)?;
            let report = service::snapshot(&store, &config, as_of_ns)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Replay {
            input,
            state_dir,
            config,
        } => {
            let config = config
                .map(|p| storage::read_json(&p))
                .transpose()?
                .unwrap_or_else(EvaluationConfig::default);
            let report = service::replay(&state_dir, &input, &config)?;
            service::publish_snapshot(
                &Store::read(&state_dir)?,
                &config,
                i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?,
            )?;
            println!("{} groups，{}", report.groups.len(), state_dir.display());
        }
        Command::Follow {
            input,
            state_dir,
            config,
            refresh_ms,
            seconds,
            resolve,
        } => {
            anyhow::ensure!(refresh_ms > 0, "refresh_ms 必须大于零");
            let config = config
                .map(|p| storage::read_json(&p))
                .transpose()?
                .unwrap_or_else(EvaluationConfig::default);
            let mut store = Store::open(&state_dir)?;
            let mut resolver = resolve.then(Resolver::new).transpose()?;
            let started = std::time::Instant::now();
            loop {
                let mut count = 0;
                loop {
                    let n = store.poll(&input, 65536)?;
                    count += n;
                    if n < 65536 {
                        break;
                    }
                    if seconds.is_some_and(|s| started.elapsed().as_secs() >= s) {
                        break;
                    }
                }
                if let Some(resolver) = &mut resolver {
                    let now =
                        i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
                    for e in resolver.refresh(&mut store, now)? {
                        eprintln!("settlement: {e}");
                    }
                }
                if count > 0 || resolver.is_some() {
                    service::publish_snapshot(
                        &store,
                        &config,
                        i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?,
                    )?;
                    println!(
                        "generation={} records={}",
                        store.state.generation, store.state.records
                    );
                }
                if seconds.is_some_and(|s| started.elapsed().as_secs() >= s) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(refresh_ms));
            }
        }
        Command::Show { state_dir } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&service::latest_snapshot(&state_dir)?)?
            );
        }
    }
    Ok(())
}
