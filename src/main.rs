mod archive;
mod blizzard;
mod config;

use std::process::ExitCode;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Utc};
use clap::Parser;
use futures::stream::{self, StreamExt};

use crate::archive::{build_record_batch, latest_local_snapshot_ts, write_snapshot_parquet};
use crate::blizzard::{BlizzardClient, FetchOutcome, current_unix_ts};
use crate::config::{Cli, HouseTarget, load_credentials};

struct HouseStats {
    fetch_s: f64,
    build_s: f64,
    write_s: f64,
    listings: usize,
    updated: bool,
}

async fn sync_house(
    client: &BlizzardClient,
    out_dir: &std::path::Path,
    target: &HouseTarget,
    max_age: i64,
    zstd_level: i32,
    force: bool,
) -> Result<HouseStats> {
    let house_root = out_dir.join(target.rel_dir());
    let last_ts = latest_local_snapshot_ts(&house_root);
    let now_ts = current_unix_ts();

    if !force
        && let Some(ts) = last_ts
        && now_ts - ts < max_age
    {
        let age_min = (now_ts - ts).max(0) / 60;
        println!(
            "[SKIP] {}: cached ({}, {}m ago)",
            target.tag(),
            fmt_utc(ts),
            age_min
        );
        return Ok(HouseStats {
            fetch_s: 0.0,
            build_s: 0.0,
            write_s: 0.0,
            listings: 0,
            updated: false,
        });
    }

    let t0 = Instant::now();
    let outcome = client
        .fetch_house(target, if force { None } else { last_ts })
        .await?;
    let fetch_s = t0.elapsed().as_secs_f64();

    let snapshot = match outcome {
        FetchOutcome::NotModified => {
            let prev = last_ts.map(fmt_utc).unwrap_or_else(|| "unknown".into());
            println!(
                "[SKIP] {}: unchanged since {} (HTTP 304, {:.2}s)",
                target.tag(),
                prev,
                fetch_s
            );
            return Ok(HouseStats {
                fetch_s,
                build_s: 0.0,
                write_s: 0.0,
                listings: 0,
                updated: false,
            });
        }
        FetchOutcome::Snapshot(s) => s,
    };

    if snapshot.auctions.is_empty() && snapshot.commodities.is_empty() {
        println!(
            "[SKIP] {}: 0 auctions & 0 commodities ({:.2}s)",
            target.tag(),
            fetch_s
        );
        return Ok(HouseStats {
            fetch_s,
            build_s: 0.0,
            write_s: 0.0,
            listings: 0,
            updated: false,
        });
    }

    let t1 = Instant::now();
    let snapshot_ts = snapshot.snapshot_ts;
    let house_id = target.house_id;
    let auctions = snapshot.auctions;
    let commodities = snapshot.commodities;

    let (batch, build_s, out_path, write_s) = tokio::task::spawn_blocking(move || -> Result<_> {
        let batch = build_record_batch(snapshot_ts, house_id, &auctions, &commodities)?;
        let build_s = t1.elapsed().as_secs_f64();

        let t2 = Instant::now();
        let out_path = write_snapshot_parquet(&house_root, snapshot_ts, &batch, zstd_level)?;
        let write_s = t2.elapsed().as_secs_f64();

        Ok((batch, build_s, out_path, write_s))
    })
    .await??;

    let listings = batch.num_rows();
    let filename = out_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("snapshot.parquet");

    println!(
        "[OK] {}: {} listings ({}) [fetch={:.2}s build={:.2}s write={:.2}s] -> {}",
        target.tag(),
        listings,
        fmt_utc(snapshot_ts),
        fetch_s,
        build_s,
        write_s,
        filename
    );

    Ok(HouseStats {
        fetch_s,
        build_s,
        write_s,
        listings,
        updated: true,
    })
}

async fn run_once(client: &BlizzardClient, cli: &Cli, targets: &[HouseTarget]) -> usize {
    let t_wall = Instant::now();
    let workers = cli.workers.max(1);
    let out_dir = cli.out_dir.clone();
    let max_age = cli.max_age;
    let zstd_level = cli.zstd_level;
    let force = cli.force;

    let results: Vec<Result<HouseStats>> = stream::iter(targets.iter().cloned())
        .map(|target| {
            let client = client.clone();
            let out_dir = out_dir.clone();
            async move { sync_house(&client, &out_dir, &target, max_age, zstd_level, force).await }
        })
        .buffer_unordered(workers)
        .collect()
        .await;

    let mut errors = 0usize;
    let mut updated = 0usize;
    let mut tot_fetch = 0.0;
    let mut tot_build = 0.0;
    let mut tot_write = 0.0;
    let mut tot_listings = 0usize;

    for res in results {
        match res {
            Ok(s) => {
                if s.updated {
                    updated += 1;
                }
                tot_fetch += s.fetch_s;
                tot_build += s.build_s;
                tot_write += s.write_s;
                tot_listings += s.listings;
            }
            Err(err) => {
                errors += 1;
                eprintln!("[ERR] House sync failed: {err:#}");
            }
        }
    }

    let tot_time = tot_fetch + tot_build + tot_write;
    if tot_time > 0.0 {
        println!(
            "[SUMMARY] {}/{} updated, {} listings in {:.2}s wall (cumulative: fetch={:.1}s [{:.0}%], build={:.1}s [{:.0}%], write={:.1}s [{:.0}%])",
            updated,
            targets.len(),
            tot_listings,
            t_wall.elapsed().as_secs_f64(),
            tot_fetch,
            tot_fetch / tot_time * 100.0,
            tot_build,
            tot_build / tot_time * 100.0,
            tot_write,
            tot_write / tot_time * 100.0,
        );
    }

    errors
}

fn fmt_utc(ts: i64) -> String {
    DateTime::<Utc>::from_timestamp(ts, 0)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%SZ").to_string())
        .unwrap_or_else(|| ts.to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let creds = match load_credentials(cli.env_file.as_deref()) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("[ERR] {err:#}");
            return ExitCode::FAILURE;
        }
    };

    let client = match BlizzardClient::new(creds) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("[ERR] {err:#}");
            return ExitCode::FAILURE;
        }
    };

    let targets = cli.targets();
    println!(
        "[INFO] wow-ah-archiver: {} house(s), workers={}, out_dir={}",
        targets.len(),
        cli.workers.max(1),
        cli.out_dir.display()
    );

    if let Some(interval_secs) = cli.interval {
        let interval = Duration::from_secs(interval_secs.max(10));
        println!(
            "[INFO] Running in daemon mode every {}s",
            interval.as_secs()
        );
        loop {
            let _ = run_once(&client, &cli, &targets).await;
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown_signal() => {
                    println!("[INFO] Shutdown signal received, exiting cleanly.");
                    return ExitCode::SUCCESS;
                }
            }
        }
    } else {
        let errors = run_once(&client, &cli, &targets).await;
        if errors > 0 {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
