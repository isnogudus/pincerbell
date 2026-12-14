//! pincerbell -- an independent Matrix Push Gateway.
//!
//! Implements `POST /_matrix/push/v1/notify` per
//! <https://spec.matrix.org/latest/push-gateway-api/>.

mod api;
mod apns;
mod config;
mod dedup;
mod fcm;
mod gateway;
mod poller;
mod provider;
mod queue;
mod webpush;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use config::Config;
use gateway::AppState;
use tracing_subscriber::EnvFilter;

/// Command-line usage, printed by `--help` and appended to argument errors.
const USAGE: &str = "\
usage: pincerbell [-c CONFIG] [-h|--help] [-V|--version]

An independent Matrix push gateway.

  -c, --config <path>   config file to load; a path given here (or via
                        $PINCERBELL_CONF) must exist. The implicit default
                        ./pincerbell.toml may be absent, which runs with
                        built-in defaults.
  -h, --help            print this help and exit
  -V, --version         print the version and exit
";

/// Resolves the config path. The second element is whether it was given
/// explicitly (`-c`/`--config` or `$PINCERBELL_CONF`): an explicit path must
/// exist, while the implicit default `pincerbell.toml` may be absent (run
/// with built-in defaults).
fn config_path() -> Result<(PathBuf, bool), String> {
    let mut path: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-c" | "--config" => match args.next() {
                Some(p) => path = Some(p.into()),
                None => return Err(format!("{arg} requires a path argument")),
            },
            "-V" | "--version" => {
                println!("pincerbell {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "-h" | "--help" => {
                print!("{USAGE}");
                std::process::exit(0);
            }
            other => {
                return Err(format!("unknown argument: {other}\n{USAGE}"));
            }
        }
    }
    if let Some(p) = path {
        return Ok((p, true));
    }
    if let Ok(p) = std::env::var("PINCERBELL_CONF") {
        return Ok((PathBuf::from(p), true));
    }
    Ok(("pincerbell.toml".into(), false))
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let (path, explicit) = match config_path() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(2);
        }
    };
    // An explicitly requested config must exist. Silently running with the
    // built-in defaults (no apps) after a typo in the path would look like
    // a healthy gateway that delivers nothing at all.
    if explicit && !path.exists() {
        tracing::error!("config file not found: {}", path.display());
        return ExitCode::FAILURE;
    }
    let config = match Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("config: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = config.validate() {
        tracing::error!("config: {e}");
        return ExitCode::FAILURE;
    }

    tracing::info!(
        listen = %config.listen,
        apps = config.apps.len(),
        reject_unknown_apps = config.reject_unknown_apps,
        queue = config.queue.is_some(),
        poll_upstreams = config.poll.len(),
        "starting pincerbell {}",
        env!("CARGO_PKG_VERSION"),
    );

    let poll_defaults = config.poll_defaults();
    // A [[poll]] name shared by several tables would make them
    // indistinguishable in the log. Not worth refusing to start over:
    // say so, drop the name, and label those upstreams by URL instead.
    let duplicate_names = config.duplicate_poll_names();
    for name in &duplicate_names {
        let urls: Vec<&str> = config
            .poll
            .iter()
            .filter(|p| p.name() == Some(name))
            .map(|p| p.url.as_str())
            .collect();
        tracing::warn!(
            name,
            ?urls,
            "[[poll]] name is used more than once, ignoring it -- \
             these upstreams are labelled by their URL in the log"
        );
    }
    let upstreams: Vec<poller::Upstream> = match config
        .poll
        .iter()
        .map(|p| {
            let name = p.name().filter(|n| !duplicate_names.contains(n));
            poller::Upstream::load(p, &poll_defaults, name)
        })
        .collect()
    {
        Ok(u) => u,
        Err(e) => {
            tracing::error!("config: {e}");
            return ExitCode::FAILURE;
        }
    };

    let listen = config.listen.clone();
    let state = match AppState::new(config) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!("config: {e}");
            return ExitCode::FAILURE;
        }
    };
    let state = Arc::new(state);
    for up in upstreams {
        tokio::spawn(poller::run(state.clone(), up));
    }
    let app = gateway::router(state);
    let listener = match tokio::net::TcpListener::bind(&listen).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!("bind {listen}: {e}");
            return ExitCode::FAILURE;
        }
    };

    let shutdown = async {
        let ctrl_c = tokio::signal::ctrl_c();
        // Docker and systemd stop services with SIGTERM, not Ctrl-C; without
        // this the process would be killed after the grace period instead of
        // finishing in-flight work.
        #[cfg(unix)]
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    sigterm.recv().await;
                }
                Err(e) => {
                    tracing::error!("SIGTERM handler unavailable: {e}");
                    std::future::pending::<()>().await;
                }
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();
        tokio::select! {
            _ = ctrl_c => {}
            _ = terminate => {}
        }
        tracing::info!("shutting down");
    };
    if let Err(e) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
    {
        tracing::error!("server: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
