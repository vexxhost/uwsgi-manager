// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bollard::container::KillContainerOptions;
use bollard::Docker;
use serde_json::json;
use testcontainers::core::{AccessMode, ContainerPort, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use crate::parse_prometheus_samples;

const KEYSTONE_IMAGE: &str = "ghcr.io/vexxhost/keystone";
const KEYSTONE_TAG: &str = "2025.2";
const API_PORT: u16 = 5000;
const STATS_PORT: u16 = 1717;
const METRICS_PORT: u16 = 9102;

const BOOTSTRAP_SCRIPT: &str = r#"
set -euo pipefail
ln -sf /usr/local/bin/uwsgi-manager /usr/local/bin/uwsgi-shutdown-manager
echo "uwsgi version: $(uwsgi --version)"
echo "keystone-manage: $(command -v keystone-manage)"

mkdir -p /etc/keystone /tmp/fernet-keys /tmp/credential-keys
cat > /etc/keystone/keystone.conf <<CONF
[DEFAULT]
log_file = /tmp/keystone.log

[database]
connection = sqlite:////tmp/keystone.db

[token]
provider = fernet

[fernet_tokens]
key_repository = /tmp/fernet-keys

[credential]
key_repository = /tmp/credential-keys
CONF

keystone-manage --config-file /etc/keystone/keystone.conf db_sync
keystone-manage --config-file /etc/keystone/keystone.conf fernet_setup \
  --keystone-user "$(id -un)" --keystone-group "$(id -gn)"
keystone-manage --config-file /etc/keystone/keystone.conf credential_setup \
  --keystone-user "$(id -un)" --keystone-group "$(id -gn)"
keystone-manage --config-file /etc/keystone/keystone.conf bootstrap \
  --bootstrap-password testpass \
  --bootstrap-admin-url "http://127.0.0.1:5000/v3" \
  --bootstrap-internal-url "http://127.0.0.1:5000/v3" \
  --bootstrap-public-url "http://127.0.0.1:5000/v3" \
  --bootstrap-region-id RegionOne

WSGI_TARGET="$(command -v keystone-wsgi-public || true)"
if [[ -n "$WSGI_TARGET" ]]; then
  WSGI_LINE="wsgi-file = ${WSGI_TARGET}"
else
  WSGI_LINE="module = keystone.server.wsgi:initialize_public_application"
fi

cat > /tmp/keystone-uwsgi.ini <<INI
[uwsgi]
http = 0.0.0.0:5000
${WSGI_LINE}
master = true
processes = 2
enable-threads = true
threads = 1
thunder-lock = true
single-interpreter = true
buffer-size = 65535
stats = 127.0.0.1:1717
stats-http = true
die-on-term = true
vacuum = true
need-app = true
lazy-apps = false
INI

exec "$1" run -- uwsgi --ini /tmp/keystone-uwsgi.ini
"#;

#[derive(Clone, Copy)]
enum Mode {
    Primary,
    LegacySymlink,
}

impl Mode {
    fn label(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::LegacySymlink => "legacy-symlink",
        }
    }

    fn container_bin(self) -> &'static str {
        match self {
            Self::Primary => "/usr/local/bin/uwsgi-manager",
            Self::LegacySymlink => "/usr/local/bin/uwsgi-shutdown-manager",
        }
    }

    fn env_vars(self) -> [(&'static str, String); 5] {
        let stats = format!("http://127.0.0.1:{STATS_PORT}");
        let metrics = format!("0.0.0.0:{METRICS_PORT}");
        match self {
            Self::Primary => [
                ("UWSGI_MANAGER_STATS", stats),
                ("UWSGI_MANAGER_METRICS_ADDR", metrics),
                ("UWSGI_MANAGER_QUIET", "1s".into()),
                ("UWSGI_MANAGER_MAX_DRAIN", "10s".into()),
                ("UWSGI_MANAGER_POLL_INTERVAL", "100ms".into()),
            ],
            Self::LegacySymlink => [
                ("UWSGI_SHUTDOWN_STATS", stats),
                ("UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR", metrics),
                ("UWSGI_SHUTDOWN_QUIET", "1s".into()),
                ("UWSGI_SHUTDOWN_MAX_DRAIN", "10s".into()),
                ("UWSGI_SHUTDOWN_POLL_INTERVAL", "100ms".into()),
            ],
        }
    }
}

struct SymlinkGuard {
    dir: PathBuf,
    link: PathBuf,
}

impl SymlinkGuard {
    fn create(target: &Path) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("uwsgi-mgr-symlink-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let link = dir.join("uwsgi-shutdown-manager");
        std::os::unix::fs::symlink(target, &link).unwrap();
        Self { dir, link }
    }
}

impl Drop for SymlinkGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn resolve_manager_binary() -> PathBuf {
    let raw = std::env::var_os("UWSGI_MANAGER_BIN")
        .map_or_else(|| PathBuf::from(crate::BIN), PathBuf::from);
    let canonical = std::fs::canonicalize(&raw)
        .unwrap_or_else(|e| panic!("failed to locate uwsgi-manager binary at {raw:?}: {e}"));
    let mut perms = std::fs::metadata(&canonical).unwrap().permissions();
    perms.set_mode(perms.mode() | 0o111);
    let _ = std::fs::set_permissions(&canonical, perms);
    canonical
}

fn verify_binary_and_symlink_version(bin: &Path) {
    let compat = SymlinkGuard::create(bin);
    let main_out = Command::new(bin).arg("--version").output().unwrap();
    assert!(main_out.status.success(), "uwsgi-manager --version failed");
    let compat_out = Command::new(&compat.link)
        .arg("--version")
        .output()
        .unwrap();
    assert!(
        compat_out.status.success(),
        "uwsgi-shutdown-manager --version failed"
    );
    let main_ver = String::from_utf8_lossy(&main_out.stdout).trim().to_owned();
    let compat_ver = String::from_utf8_lossy(&compat_out.stdout)
        .trim()
        .to_owned();
    assert!(
        main_ver.starts_with("uwsgi-manager "),
        "unexpected version output: {main_ver:?}"
    );
    assert_eq!(main_ver, compat_ver);
}

async fn container_logs(container: &ContainerAsync<GenericImage>) -> String {
    let stdout = container.stdout_to_vec().await.unwrap_or_default();
    let stderr = container.stderr_to_vec().await.unwrap_or_default();
    format!(
        "{}{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr)
    )
}

async fn wait_for_keystone_and_metrics(
    docker: &Docker,
    container: &ContainerAsync<GenericImage>,
    http: &reqwest::Client,
    api_base: &str,
    metrics_url: &str,
    mode: Mode,
) -> (String, String) {
    let deadline = Instant::now() + Duration::from_secs(90);
    while Instant::now() < deadline {
        if let (Ok(api_resp), Ok(metrics_resp)) = (
            http.get(format!("{api_base}/v3")).send().await,
            http.get(metrics_url).send().await,
        ) {
            if api_resp.status().is_success() && metrics_resp.status().is_success() {
                let ct = metrics_resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                if let Ok(body) = metrics_resp.text().await {
                    if body.ends_with("# EOF\n")
                        && parse_prometheus_samples(&body).get("uwsgi_stats_scrape_success")
                            == Some(&1.0)
                    {
                        return (ct, body);
                    }
                }
            }
        }
        if let Ok(info) = docker.inspect_container(container.id(), None).await {
            if info.state.and_then(|s| s.running) == Some(false) {
                let logs = container_logs(container).await;
                panic!(
                    "container exited prematurely during startup ({}):\n{logs}",
                    mode.label()
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let logs = container_logs(container).await;
    panic!(
        "timed out waiting for Keystone + /metrics ({}):\n{logs}",
        mode.label()
    );
}

async fn exercise_keystone_api(http: &reqwest::Client, api_base: &str) {
    let v3 = http.get(format!("{api_base}/v3")).send().await.unwrap();
    assert_eq!(v3.status(), reqwest::StatusCode::OK);
    assert!(v3.text().await.unwrap().contains("version"));

    let auth_body = json!({
        "auth": {
            "identity": {
                "methods": ["password"],
                "password": {
                    "user": {"name": "admin", "domain": {"id": "default"}, "password": "testpass"}
                }
            },
            "scope": {
                "project": {"name": "admin", "domain": {"id": "default"}}
            }
        }
    });
    let auth_resp = http
        .post(format!("{api_base}/v3/auth/tokens"))
        .json(&auth_body)
        .send()
        .await
        .unwrap();
    assert_eq!(auth_resp.status(), reqwest::StatusCode::CREATED);
    let token = auth_resp
        .headers()
        .get("x-subject-token")
        .and_then(|v| v.to_str().ok())
        .expect("missing X-Subject-Token header")
        .to_owned();

    let projects = http
        .get(format!("{api_base}/v3/projects"))
        .header("X-Auth-Token", token)
        .send()
        .await
        .unwrap();
    assert_eq!(projects.status(), reqwest::StatusCode::OK);
    assert!(projects.text().await.unwrap().contains("admin"));
}

async fn drain_on_sigterm(
    docker: &Docker,
    container: &ContainerAsync<GenericImage>,
    http: &reqwest::Client,
    api_base: &str,
    metrics_url: &str,
    mode: Mode,
) -> (u64, usize, bool, i64, Duration) {
    let stop = Arc::new(AtomicBool::new(false));
    let tail_ok = Arc::new(AtomicU64::new(0));
    let tail_err = Arc::new(Mutex::new(Vec::<String>::new()));

    let task_stop = Arc::clone(&stop);
    let task_ok = Arc::clone(&tail_ok);
    let task_err = Arc::clone(&tail_err);
    let task_http = http.clone();
    let v3_url = format!("{api_base}/v3");
    let traffic = tokio::spawn(async move {
        while !task_stop.load(Ordering::Relaxed) {
            match task_http.get(&v3_url).send().await {
                Ok(resp) if resp.status() == reqwest::StatusCode::OK => {
                    task_ok.fetch_add(1, Ordering::Relaxed);
                }
                Ok(resp) => task_err
                    .lock()
                    .unwrap()
                    .push(format!("HTTP {}", resp.status())),
                Err(err) => task_err.lock().unwrap().push(err.to_string()),
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
    });

    tokio::time::sleep(Duration::from_millis(200)).await;
    let term_sent = Instant::now();
    docker
        .kill_container(
            container.id(),
            Some(KillContainerOptions { signal: "SIGTERM" }),
        )
        .await
        .unwrap();

    let mut saw_draining = false;
    for _ in 0..25 {
        match http.get(metrics_url).send().await {
            Ok(resp) => {
                if let Ok(body) = resp.text().await {
                    if body.ends_with("# EOF\n")
                        && parse_prometheus_samples(&body).get("uwsgi_draining") == Some(&1.0)
                    {
                        saw_draining = true;
                        break;
                    }
                }
            }
            Err(_) => break,
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Relaxed);
    traffic.await.unwrap();

    let wait_deadline = Instant::now() + Duration::from_secs(20);
    let exit_code = loop {
        let info = docker
            .inspect_container(container.id(), None)
            .await
            .unwrap();
        if let Some(state) = info.state {
            if state.running == Some(false) {
                break state.exit_code.unwrap_or(-1);
            }
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for container exit after SIGTERM ({})",
            mode.label()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let errs = tail_err.lock().unwrap().clone();
    assert!(
        errs.is_empty(),
        "dropped tail requests during SIGTERM drain ({}): {errs:?}",
        mode.label()
    );
    (
        tail_ok.load(Ordering::Relaxed),
        errs.len(),
        saw_draining,
        exit_code,
        term_sent.elapsed(),
    )
}

async fn run_keystone_e2e(mode: Mode) {
    let bin = resolve_manager_binary();
    verify_binary_and_symlink_version(&bin);

    let docker = Docker::connect_with_local_defaults().unwrap();
    let mount = Mount::bind_mount(
        bin.to_str().expect("binary path must be UTF-8"),
        "/usr/local/bin/uwsgi-manager",
    )
    .with_access_mode(AccessMode::ReadOnly);

    let mut req = GenericImage::new(KEYSTONE_IMAGE, KEYSTONE_TAG)
        .with_exposed_port(ContainerPort::Tcp(API_PORT))
        .with_exposed_port(ContainerPort::Tcp(METRICS_PORT))
        .with_wait_for(WaitFor::Nothing)
        .with_entrypoint("/bin/bash")
        .with_mount(mount)
        .with_cmd(["-c", BOOTSTRAP_SCRIPT, "--", mode.container_bin()]);
    for (k, v) in mode.env_vars() {
        req = req.with_env_var(k, v);
    }
    let container = req.start().await.unwrap();

    let api_port = container.get_host_port_ipv4(API_PORT).await.unwrap();
    let metrics_port = container.get_host_port_ipv4(METRICS_PORT).await.unwrap();
    let api_base = format!("http://127.0.0.1:{api_port}");
    let metrics_url = format!("http://127.0.0.1:{metrics_port}/metrics");
    let http = reqwest::Client::builder()
        .no_proxy()
        // uWSGI closes connections without keep-alive; avoid reusing stale pooled sockets.
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    let (ct, before_body) =
        wait_for_keystone_and_metrics(&docker, &container, &http, &api_base, &metrics_url, mode)
            .await;
    assert!(
        ct.to_ascii_lowercase()
            .starts_with("application/openmetrics-text; version=1.0.0"),
        "unexpected Content-Type: {ct:?}"
    );
    assert!(!before_body.contains("_total_total"));
    let before = parse_prometheus_samples(&before_body);
    assert_eq!(before.get("uwsgi_stats_scrape_success"), Some(&1.0));
    assert!(before.get("uwsgi_workers_total").is_some_and(|&v| v >= 2.0));
    assert_eq!(before.get("uwsgi_draining"), Some(&0.0));
    let req_before = *before.get("uwsgi_requests_total").unwrap();

    exercise_keystone_api(&http, &api_base).await;

    let after_body = http
        .get(&metrics_url)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!after_body.contains("_total_total"));
    let after = parse_prometheus_samples(&after_body);
    let req_after = *after.get("uwsgi_requests_total").unwrap();
    assert!(
        req_after >= req_before + 3.0,
        "expected uwsgi_requests_total to increase by >=3 ({req_before} -> {req_after})"
    );
    assert_eq!(after.get("uwsgi_draining"), Some(&0.0));

    if matches!(mode, Mode::Primary) {
        println!(
            "\n=== Real Keystone 2025.2 /metrics sample ({}) ===",
            mode.label()
        );
        print!("{after_body}");
    }

    let (tail_ok, tail_err, saw_draining, exit_code, elapsed) =
        drain_on_sigterm(&docker, &container, &http, &api_base, &metrics_url, mode).await;
    let logs = container_logs(&container).await;
    println!(
        "[{}] requests_total: {req_before:.0} -> {req_after:.0}, tail_ok={tail_ok}, tail_err={tail_err}, saw_draining={saw_draining}, elapsed={elapsed:.2?}, exit_code={exit_code}",
        mode.label()
    );

    assert!(
        saw_draining,
        "did not observe uwsgi_draining == 1 during drain"
    );
    assert!(tail_ok >= 3, "expected >=3 tail requests, got {tail_ok}");
    assert_eq!(exit_code, 0, "expected exit 0, got {exit_code}\n{logs}");
    assert!(
        logs.contains("uWSGI traffic drained cleanly"),
        "missing clean drain log:\n{logs}"
    );
    assert!(
        logs.contains("forwarding clean shutdown signal to uWSGI"),
        "missing signal forward log:\n{logs}"
    );
}

#[tokio::test]
#[ignore = "requires Docker and ghcr.io/vexxhost/keystone:2025.2"]
async fn keystone_primary_uwsgi_manager() {
    run_keystone_e2e(Mode::Primary).await;
}

#[tokio::test]
#[ignore = "requires Docker and ghcr.io/vexxhost/keystone:2025.2"]
async fn keystone_legacy_symlink_and_env_vars() {
    run_keystone_e2e(Mode::LegacySymlink).await;
}
