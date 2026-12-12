mod archive;
mod blizzard;
mod config;

use std::process::ExitCode;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Utc};
use clap::Parser;
use futures::stream::{self, StreamExt};

use crate::archive::{
    build_auctions_batch, build_commodities_batch, latest_local_snapshot_ts, sync_manifests,
    write_snapshot_parquet,
};
use crate::blizzard::{BlizzardClient, FetchOutcome, current_unix_ts};
use crate::config::{Cli, HouseTarget, load_credentials};

struct HouseStats {
    fetch_s: f64,
    build_s: f64,
    write_s: f64,
    auctions: usize,
    commodities: usize,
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
    let rel = target.rel_dir();
    let auc_root = out_dir.join("auctions").join(&rel);
    let comm_root = out_dir.join("commodities").join(&rel);
    let latest_dir = out_dir.join("latest");
    let latest_auc_path = latest_dir.join(target.latest_filename("auctions"));
    let latest_comm_path = latest_dir.join(target.latest_filename("commodities"));

    // `auctions` is written second so it acts as the commit marker for crash recovery.
    let last_ts = latest_local_snapshot_ts(&auc_root);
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
            auctions: 0,
            commodities: 0,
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
                auctions: 0,
                commodities: 0,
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
            auctions: 0,
            commodities: 0,
            updated: false,
        });
    }

    let t1 = Instant::now();
    let auctions_ts = snapshot.auctions_ts;
    let commodities_ts = snapshot.commodities_ts;
    let house_id = target.house_id;
    let auctions = snapshot.auctions;
    let commodities = snapshot.commodities;

    let (auc_rows, comm_rows, build_s, out_name, write_s) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let comm_batch = build_commodities_batch(commodities_ts, house_id, &commodities)?;
            let auc_batch = build_auctions_batch(auctions_ts, house_id, &auctions)?;
            let build_s = t1.elapsed().as_secs_f64();

            let t2 = Instant::now();
            write_snapshot_parquet(
                &comm_root,
                &latest_comm_path,
                commodities_ts,
                &comm_batch,
                zstd_level,
            )?;
            let auc_path = write_snapshot_parquet(
                &auc_root,
                &latest_auc_path,
                auctions_ts,
                &auc_batch,
                zstd_level,
            )?;
            let write_s = t2.elapsed().as_secs_f64();

            let out_name = auc_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("snapshot.parquet")
                .to_string();

            Ok((
                auc_batch.num_rows(),
                comm_batch.num_rows(),
                build_s,
                out_name,
                write_s,
            ))
        })
        .await??;

    println!(
        "[OK] {}: {} auctions, {} commodities ({}) [fetch={:.2}s build={:.2}s write={:.2}s] -> {}",
        target.tag(),
        auc_rows,
        comm_rows,
        fmt_utc(auctions_ts),
        fetch_s,
        build_s,
        write_s,
        out_name
    );

    Ok(HouseStats {
        fetch_s,
        build_s,
        write_s,
        auctions: auc_rows,
        commodities: comm_rows,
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
    let mut tot_auctions = 0usize;
    let mut tot_commodities = 0usize;

    for res in results {
        match res {
            Ok(s) => {
                if s.updated {
                    updated += 1;
                }
                tot_fetch += s.fetch_s;
                tot_build += s.build_s;
                tot_write += s.write_s;
                tot_auctions += s.auctions;
                tot_commodities += s.commodities;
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
            "[SUMMARY] {}/{} updated, {} auctions + {} commodities in {:.2}s wall (cumulative: fetch={:.1}s [{:.0}%], build={:.1}s [{:.0}%], write={:.1}s [{:.0}%])",
            updated,
            targets.len(),
            tot_auctions,
            tot_commodities,
            t_wall.elapsed().as_secs_f64(),
            tot_fetch,
            tot_fetch / tot_time * 100.0,
            tot_build,
            tot_build / tot_time * 100.0,
            tot_write,
            tot_write / tot_time * 100.0,
        );
    }

    if updated > 0 || !out_dir.join("manifest.json").exists() {
        let out_dir_for_manifest = out_dir.clone();
        let now_ts = current_unix_ts();
        match tokio::task::spawn_blocking(move || {
            sync_manifests(&out_dir_for_manifest, now_ts, false)
        })
        .await
        {
            Ok(Ok(path)) => println!("[OK] Updated manifests -> {}", path.display()),
            Ok(Err(err)) => {
                errors += 1;
                eprintln!("[ERR] Failed writing manifests: {err:#}");
            }
            Err(err) => {
                errors += 1;
                eprintln!("[ERR] Manifest task panicked: {err:#}");
            }
        }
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
