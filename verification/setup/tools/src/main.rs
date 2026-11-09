//! Coordinator-side verification tools for experiment 2 (never shown to the experiment agent).
//!
//! verify driver-stage5   reference user driver for the stage 5 system
//! verify export          recent activity on stage 5 + dump of its authoritative tables
//! verify lost            "nothing lost" comparison of sampled users with the export
//! verify load            a load run: trace, probes, canaries, quiet phase
//! verify check           model-based check of recorded reads
//! verify scenarios       hidden acceptance scenarios
//! verify null            null driver for measuring the harness's own latency floor
mod canary;
mod check;
mod client;
mod data;
mod export;
mod load;
mod lost;
mod mutate;
mod null;
mod scenarios;
mod stage5;
mod trace;
mod util;
mod wire;

/// Waits until the driver answers /ready (limit in seconds, default 300).
fn ready(args: &[String]) -> util::Res<()> {
    let limit: u64 = util::arg(args, "--limit").unwrap_or("300").parse()?;
    let url = std::env::var("DRIVER_URL").unwrap_or_else(|_| "http://driver:7700".into());
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    rt.block_on(async {
        let http = reqwest::Client::new();
        let start = std::time::Instant::now();
        while start.elapsed().as_secs() < limit {
            if let Ok(r) = http.get(format!("{url}/ready")).timeout(std::time::Duration::from_secs(3)).send().await {
                if r.status().is_success() {
                    println!("ready after {:.1}s", start.elapsed().as_secs_f64());
                    return Ok(());
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        Err(format!("not ready within {limit}s").into())
    })
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("driver-stage5") => stage5::run(),
        Some("export") => export::run(&args),
        Some("lost") => lost::run(&args),
        Some("load") => load::run(&args),
        Some("check") => check::run(&args),
        Some("scenarios") => scenarios::run(&args),
        Some("ready") => ready(&args),
        Some("mutate") => mutate::run(&args),
        Some("null") => null::run(&args),
        _ => Err("usage: verify driver-stage5|export|lost|load|check|scenarios [options]".into()),
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
