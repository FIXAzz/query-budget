use std::{env, io, process::ExitCode};

use query_budget::demo::{Policy, Report, compare};

const HELP: &str = "Usage: query-budget demo [--rows N] [--trials N] [--json]\n\
    Defaults: 300000 generated Parquet rows, 5 measured trials per policy.";

#[derive(Debug, PartialEq)]
struct Args {
    rows: usize,
    trials: usize,
    json: bool,
}

fn parse(args: impl IntoIterator<Item = String>) -> Result<Option<Args>, String> {
    let mut args = args.into_iter();
    match args.next().as_deref() {
        None | Some("-h" | "--help") => return Ok(None),
        Some("demo") => {}
        Some(command) => return Err(format!("unknown command {command:?}")),
    }
    let mut settings = Args {
        rows: 300_000,
        trials: 5,
        json: false,
    };
    while let Some(arg) = args.next() {
        if arg == "--json" {
            settings.json = true;
            continue;
        }
        let target = match arg.as_str() {
            "--rows" => &mut settings.rows,
            "--trials" => &mut settings.trials,
            _ => return Err(format!("unknown flag {arg:?}")),
        };
        *target = args
            .next()
            .ok_or_else(|| format!("{arg} expects a number"))?
            .parse()
            .map_err(|_| format!("{arg} expects a positive integer"))?;
    }
    Ok(Some(settings))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 3)]
async fn main() -> ExitCode {
    let args = match parse(env::args().skip(1)) {
        Ok(Some(args)) => args,
        Ok(None) => {
            println!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("{error}\n{HELP}");
            return ExitCode::FAILURE;
        }
    };
    match compare(args.rows, args.trials).await {
        Ok(report) => {
            if args.json {
                if let Err(error) = serde_json::to_writer_pretty(io::stdout().lock(), &report) {
                    eprintln!("{error}");
                    return ExitCode::FAILURE;
                }
                println!();
            } else {
                print_report(&report);
            }
            if report.identical_results {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("Demo failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn print_report(report: &Report) {
    println!("Query Budget • DataFusion 56.0.0");
    println!(
        "{} synthetic Parquet rows ({} bytes)",
        report.fixture_rows, report.fixture_bytes
    );
    println!(
        "Result fingerprints matched in all trials: {}\n",
        report.identical_results
    );
    println!("Global limit 64 MiB. Grouped limits 16 MiB batch and 6 MiB interactive.");
    println!(
        "{:8} {:>9} {:>9} {:>10} {:>11} {:>13} {:>10}",
        "Policy", "Sort ms", "Short ms", "Overlap ms", "Peak MiB", "Spilled bytes", "Over cap"
    );
    for trial in &report.trials {
        let batch = &trial.memory.groups["batch"];
        let policy = match trial.policy {
            Policy::Shared => "Shared",
            Policy::Grouped => "Grouped",
        };
        println!(
            "{:8} {:>9.2} {:>9.2} {:>10.2} {:>11.2} {:>13} {:>10}",
            policy,
            trial.sort.wall_ms,
            trial.interactive.wall_ms,
            trial.overlap_ms,
            batch.peak as f64 / (1024. * 1024.),
            trial.sort.spill.bytes_written,
            batch.infallible_over_limit
        );
    }
    println!("\nUse --json for counters, limits and per-query fingerprints.");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_demo_flags() {
        let args = ["demo", "--rows", "64000", "--trials", "3", "--json"].map(str::to_owned);
        assert_eq!(
            parse(args).unwrap(),
            Some(Args {
                rows: 64_000,
                trials: 3,
                json: true,
            })
        );
        assert!(parse(["demo", "--rows"].map(str::to_owned)).is_err());
    }
}
