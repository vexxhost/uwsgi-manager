// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::parser::ValueSource;
use clap::{ArgMatches, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use tracing::error;
use tracing_subscriber::EnvFilter;
use uwsgi_drain::{drain, DrainConfig};
use uwsgi_stats_client::{Client, Endpoint};
use uwsgi_supervisor::{run, Config as SupervisorConfig};

const ENV_LOG_LEVEL: (&str, &str) = ("UWSGI_MANAGER_LOG_LEVEL", "UWSGI_SHUTDOWN_LOG_LEVEL");
const ENV_METRICS_ADDR: (&str, &str) = (
    "UWSGI_MANAGER_METRICS_ADDR",
    "UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR",
);
const ENV_STATS: (&str, &str) = ("UWSGI_MANAGER_STATS", "UWSGI_SHUTDOWN_STATS");
const ENV_QUIET: (&str, &str) = ("UWSGI_MANAGER_QUIET", "UWSGI_SHUTDOWN_QUIET");
const ENV_MAX_DRAIN: (&str, &str) = ("UWSGI_MANAGER_MAX_DRAIN", "UWSGI_SHUTDOWN_MAX_DRAIN");
const ENV_POLL_INTERVAL: (&str, &str) = (
    "UWSGI_MANAGER_POLL_INTERVAL",
    "UWSGI_SHUTDOWN_POLL_INTERVAL",
);
const ENV_STATS_TIMEOUT: (&str, &str) = (
    "UWSGI_MANAGER_STATS_TIMEOUT",
    "UWSGI_SHUTDOWN_STATS_TIMEOUT",
);
const ENV_READINESS_DISABLE_FILE: (&str, &str) = (
    "UWSGI_MANAGER_READINESS_DISABLE_FILE",
    "UWSGI_SHUTDOWN_READINESS_DISABLE_FILE",
);

/// Closed-loop Kubernetes graceful shutdown manager, PID-1 supervisor, and Prometheus exporter for uWSGI.
#[derive(Debug, Parser)]
#[command(name = "uwsgi-manager", version, about)]
struct Cli {
    /// Log level filter (e.g. error, warn, info, debug). Legacy alias: `UWSGI_SHUTDOWN_LOG_LEVEL`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_LOG_LEVEL",
        default_value = "info",
        global = true
    )]
    log_level: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Supervise uWSGI as PID 1: intercept SIGTERM, drain via the uWSGI stats server,
    /// then deliver a single clean SIGTERM to uWSGI.
    Run {
        #[command(flatten)]
        common: DrainArgs,

        /// Optional address to expose a Prometheus / `OpenMetrics` `/metrics` endpoint
        /// (e.g. `0.0.0.0:9102`). Disabled by default when unset.
        /// Legacy alias: `UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR`.
        #[arg(long, env = "UWSGI_MANAGER_METRICS_ADDR")]
        metrics_addr: Option<SocketAddr>,

        /// uWSGI command and arguments to run (pass after `--`).
        #[arg(required = true, last = true)]
        child_command: Vec<OsString>,
    },

    /// Drain an already-running uWSGI instance (for Kubernetes `preStop` hooks).
    Drain {
        #[command(flatten)]
        common: DrainArgs,
    },
}

#[derive(Debug, Args)]
struct DrainArgs {
    /// uWSGI stats endpoint (e.g. `http://127.0.0.1:1717`, `tcp://127.0.0.1:1717`, `unix:///run/uwsgi/stats.sock`).
    /// Legacy alias: `UWSGI_SHUTDOWN_STATS`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_STATS",
        default_value = "http://127.0.0.1:1717"
    )]
    stats: Endpoint,

    /// Continuous idle window (zero new requests, zero busy workers, zero queued connections)
    /// required before shutdown proceeds. Legacy alias: `UWSGI_SHUTDOWN_QUIET`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_QUIET",
        default_value = "3s",
        value_parser = humantime::parse_duration
    )]
    quiet: Duration,

    /// Hard upper bound on total drain time before proceeding with graceful shutdown.
    /// Legacy alias: `UWSGI_SHUTDOWN_MAX_DRAIN`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_MAX_DRAIN",
        default_value = "20s",
        value_parser = humantime::parse_duration
    )]
    max_drain: Duration,

    /// Interval between consecutive uWSGI stats polls.
    /// Legacy alias: `UWSGI_SHUTDOWN_POLL_INTERVAL`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_POLL_INTERVAL",
        default_value = "250ms",
        value_parser = humantime::parse_duration
    )]
    poll_interval: Duration,

    /// Per-poll connect/read timeout for the uWSGI stats endpoint.
    /// Legacy alias: `UWSGI_SHUTDOWN_STATS_TIMEOUT`.
    #[arg(
        long,
        env = "UWSGI_MANAGER_STATS_TIMEOUT",
        default_value = "1s",
        value_parser = humantime::parse_duration
    )]
    stats_timeout: Duration,

    /// Optional file path to create when draining begins (e.g. `/tmp/healthcheck_disable`).
    /// Legacy alias: `UWSGI_SHUTDOWN_READINESS_DISABLE_FILE`.
    #[arg(long, env = "UWSGI_MANAGER_READINESS_DISABLE_FILE")]
    readiness_disable_file: Option<PathBuf>,
}

impl DrainArgs {
    fn to_drain_config(&self) -> DrainConfig {
        DrainConfig {
            quiet_period: self.quiet,
            max_drain: self.max_drain,
            poll_interval: self.poll_interval,
            readiness_disable_file: self.readiness_disable_file.clone(),
        }
    }
}

fn parse_cli() -> Cli {
    parse_cli_with_env(std::env::args_os(), |name| std::env::var(name).ok())
        .unwrap_or_else(|err| err.exit())
}

fn parse_cli_with_env<I, T, F>(args: I, get_env: F) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
    F: Fn(&str) -> Option<String>,
{
    let mut cmd = Cli::command();
    let matches = cmd.try_get_matches_from_mut(args)?;
    let mut cli = Cli::from_arg_matches(&matches)?;

    if let Some(value) = lookup_env_override(&matches, "log_level", ENV_LOG_LEVEL, &get_env) {
        cli.log_level = value;
    }

    let (sub_matches, common, metrics_addr) = match &mut cli.command {
        Commands::Run {
            common,
            metrics_addr,
            ..
        } => (
            matches.subcommand_matches("run"),
            common,
            Some(metrics_addr),
        ),
        Commands::Drain { common } => (matches.subcommand_matches("drain"), common, None),
    };

    if let Some(sub) = sub_matches {
        apply_drain_env_overrides(&mut cmd, sub, common, &get_env)?;
        if let Some(target) = metrics_addr {
            if let Some(raw) = lookup_env_override(sub, "metrics_addr", ENV_METRICS_ADDR, &get_env)
            {
                *target = Some(parse_env_value(
                    &mut cmd,
                    ENV_METRICS_ADDR,
                    &raw,
                    SocketAddr::from_str,
                )?);
            }
        }
    }

    Ok(cli)
}

fn apply_drain_env_overrides(
    cmd: &mut clap::Command,
    sub: &ArgMatches,
    common: &mut DrainArgs,
    get_env: &impl Fn(&str) -> Option<String>,
) -> Result<(), clap::Error> {
    if let Some(raw) = lookup_env_override(sub, "stats", ENV_STATS, get_env) {
        common.stats = parse_env_value(cmd, ENV_STATS, &raw, Endpoint::from_str)?;
    }
    if let Some(raw) = lookup_env_override(sub, "quiet", ENV_QUIET, get_env) {
        common.quiet = parse_env_value(cmd, ENV_QUIET, &raw, humantime::parse_duration)?;
    }
    if let Some(raw) = lookup_env_override(sub, "max_drain", ENV_MAX_DRAIN, get_env) {
        common.max_drain = parse_env_value(cmd, ENV_MAX_DRAIN, &raw, humantime::parse_duration)?;
    }
    if let Some(raw) = lookup_env_override(sub, "poll_interval", ENV_POLL_INTERVAL, get_env) {
        common.poll_interval =
            parse_env_value(cmd, ENV_POLL_INTERVAL, &raw, humantime::parse_duration)?;
    }
    if let Some(raw) = lookup_env_override(sub, "stats_timeout", ENV_STATS_TIMEOUT, get_env) {
        common.stats_timeout =
            parse_env_value(cmd, ENV_STATS_TIMEOUT, &raw, humantime::parse_duration)?;
    }
    if let Some(raw) = lookup_env_override(
        sub,
        "readiness_disable_file",
        ENV_READINESS_DISABLE_FILE,
        get_env,
    ) {
        common.readiness_disable_file = Some(PathBuf::from(raw));
    }
    Ok(())
}

/// Resolve env var precedence: `CLI flag > UWSGI_MANAGER_* > legacy UWSGI_SHUTDOWN_*`.
fn lookup_env_override(
    matches: &ArgMatches,
    arg_id: &str,
    (primary_env, legacy_env): (&str, &str),
    get_env: &impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if matches.value_source(arg_id) == Some(ValueSource::CommandLine) {
        return None;
    }
    if let Some(primary) = get_env(primary_env) {
        return Some(primary);
    }
    if matches.value_source(arg_id) == Some(ValueSource::EnvVariable) {
        return None;
    }
    get_env(legacy_env)
}

fn parse_env_value<T, E: std::fmt::Display>(
    cmd: &mut clap::Command,
    (primary_env, legacy_env): (&str, &str),
    raw: &str,
    parser: impl FnOnce(&str) -> Result<T, E>,
) -> Result<T, clap::Error> {
    parser(raw).map_err(|err| {
        cmd.error(
            ErrorKind::InvalidValue,
            format!("invalid value {raw:?} for {primary_env} / {legacy_env}: {err}"),
        )
    })
}

fn init_logging(level: &str) {
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .try_init();
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = parse_cli();
    init_logging(&cli.log_level);

    match cli.command {
        Commands::Run {
            common,
            metrics_addr,
            child_command,
        } => {
            let mut cfg = SupervisorConfig::new(
                child_command,
                common.stats.clone(),
                common.stats_timeout,
                common.to_drain_config(),
            );
            cfg.metrics_addr = metrics_addr;
            match run(&cfg).await {
                Ok(outcome) => exit_code_from_i32(outcome.exit_code),
                Err(err) => {
                    error!(error = %err, "uwsgi-manager failed");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Drain { common } => {
            let mut client = match Client::new(common.stats.clone(), common.stats_timeout) {
                Ok(client) => client,
                Err(err) => {
                    error!(error = %err, "failed to initialize stats client");
                    return ExitCode::FAILURE;
                }
            };
            match drain(&mut client, &common.to_drain_config()).await {
                Ok(_) => ExitCode::SUCCESS,
                Err(err) => {
                    error!(error = %err, "uwsgi-manager drain failed");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

fn exit_code_from_i32(code: i32) -> ExitCode {
    u8::try_from(code).map_or(ExitCode::FAILURE, ExitCode::from)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn env_map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn accepts_legacy_env_vars_for_all_flags() {
        let env = env_map(&[
            ("UWSGI_SHUTDOWN_LOG_LEVEL", "debug"),
            ("UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR", "127.0.0.1:9102"),
            ("UWSGI_SHUTDOWN_STATS", "tcp://127.0.0.1:1818"),
            ("UWSGI_SHUTDOWN_QUIET", "4s"),
            ("UWSGI_SHUTDOWN_MAX_DRAIN", "30s"),
            ("UWSGI_SHUTDOWN_POLL_INTERVAL", "500ms"),
            ("UWSGI_SHUTDOWN_STATS_TIMEOUT", "2s"),
            (
                "UWSGI_SHUTDOWN_READINESS_DISABLE_FILE",
                "/tmp/legacy_disable",
            ),
        ]);

        let cli = parse_cli_with_env(["uwsgi-manager", "run", "--", "uwsgi"], |k| {
            env.get(k).cloned()
        })
        .unwrap();

        assert_eq!(cli.log_level, "debug");
        match cli.command {
            Commands::Run {
                common,
                metrics_addr,
                ..
            } => {
                assert_eq!(metrics_addr, Some("127.0.0.1:9102".parse().unwrap()));
                assert_eq!(common.stats, "tcp://127.0.0.1:1818".parse().unwrap());
                assert_eq!(common.quiet, Duration::from_secs(4));
                assert_eq!(common.max_drain, Duration::from_secs(30));
                assert_eq!(common.poll_interval, Duration::from_millis(500));
                assert_eq!(common.stats_timeout, Duration::from_secs(2));
                assert_eq!(
                    common.readiness_disable_file,
                    Some(PathBuf::from("/tmp/legacy_disable"))
                );
            }
            Commands::Drain { .. } => panic!("expected Run subcommand"),
        }
    }

    #[test]
    fn primary_env_vars_override_legacy_env_vars() {
        let env = env_map(&[
            ("UWSGI_MANAGER_LOG_LEVEL", "warn"),
            ("UWSGI_SHUTDOWN_LOG_LEVEL", "debug"),
            ("UWSGI_MANAGER_METRICS_ADDR", "127.0.0.1:9200"),
            ("UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR", "127.0.0.1:9102"),
            ("UWSGI_MANAGER_STATS", "http://127.0.0.1:1919"),
            ("UWSGI_SHUTDOWN_STATS", "tcp://127.0.0.1:1818"),
            ("UWSGI_MANAGER_QUIET", "7s"),
            ("UWSGI_SHUTDOWN_QUIET", "4s"),
            ("UWSGI_MANAGER_MAX_DRAIN", "45s"),
            ("UWSGI_SHUTDOWN_MAX_DRAIN", "30s"),
            ("UWSGI_MANAGER_POLL_INTERVAL", "100ms"),
            ("UWSGI_SHUTDOWN_POLL_INTERVAL", "500ms"),
            ("UWSGI_MANAGER_STATS_TIMEOUT", "3s"),
            ("UWSGI_SHUTDOWN_STATS_TIMEOUT", "2s"),
            ("UWSGI_MANAGER_READINESS_DISABLE_FILE", "/tmp/new_disable"),
            (
                "UWSGI_SHUTDOWN_READINESS_DISABLE_FILE",
                "/tmp/legacy_disable",
            ),
        ]);

        let cli = parse_cli_with_env(["uwsgi-manager", "run", "--", "uwsgi"], |k| {
            env.get(k).cloned()
        })
        .unwrap();

        assert_eq!(cli.log_level, "warn");
        match cli.command {
            Commands::Run {
                common,
                metrics_addr,
                ..
            } => {
                assert_eq!(metrics_addr, Some("127.0.0.1:9200".parse().unwrap()));
                assert_eq!(common.stats, "http://127.0.0.1:1919".parse().unwrap());
                assert_eq!(common.quiet, Duration::from_secs(7));
                assert_eq!(common.max_drain, Duration::from_secs(45));
                assert_eq!(common.poll_interval, Duration::from_millis(100));
                assert_eq!(common.stats_timeout, Duration::from_secs(3));
                assert_eq!(
                    common.readiness_disable_file,
                    Some(PathBuf::from("/tmp/new_disable"))
                );
            }
            Commands::Drain { .. } => panic!("expected Run subcommand"),
        }
    }

    #[test]
    fn cli_flags_override_both_primary_and_legacy_env_vars() {
        let env = env_map(&[
            ("UWSGI_MANAGER_LOG_LEVEL", "warn"),
            ("UWSGI_SHUTDOWN_LOG_LEVEL", "debug"),
            ("UWSGI_MANAGER_METRICS_ADDR", "127.0.0.1:9200"),
            ("UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR", "127.0.0.1:9102"),
            ("UWSGI_MANAGER_QUIET", "7s"),
            ("UWSGI_SHUTDOWN_QUIET", "4s"),
        ]);

        let cli = parse_cli_with_env(
            [
                "uwsgi-manager",
                "--log-level",
                "error",
                "run",
                "--metrics-addr",
                "127.0.0.1:9300",
                "--quiet",
                "1s",
                "--",
                "uwsgi",
            ],
            |k| env.get(k).cloned(),
        )
        .unwrap();

        assert_eq!(cli.log_level, "error");
        match cli.command {
            Commands::Run {
                common,
                metrics_addr,
                ..
            } => {
                assert_eq!(metrics_addr, Some("127.0.0.1:9300".parse().unwrap()));
                assert_eq!(common.quiet, Duration::from_secs(1));
            }
            Commands::Drain { .. } => panic!("expected Run subcommand"),
        }
    }

    #[test]
    fn rejects_invalid_legacy_env_var_value() {
        let env = env_map(&[("UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR", "not-an-addr")]);
        let err = parse_cli_with_env(["uwsgi-manager", "run", "--", "uwsgi"], |k| {
            env.get(k).cloned()
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidValue);
    }

    #[test]
    fn accepts_legacy_env_vars_in_drain_subcommand() {
        let env = env_map(&[
            ("UWSGI_SHUTDOWN_STATS", "unix:///tmp/stats.sock"),
            ("UWSGI_SHUTDOWN_QUIET", "2s"),
        ]);
        let cli = parse_cli_with_env(["uwsgi-manager", "drain"], |k| env.get(k).cloned()).unwrap();
        match cli.command {
            Commands::Drain { common } => {
                assert_eq!(common.stats, "unix:///tmp/stats.sock".parse().unwrap());
                assert_eq!(common.quiet, Duration::from_secs(2));
            }
            Commands::Run { .. } => panic!("expected Drain subcommand"),
        }
    }
}
