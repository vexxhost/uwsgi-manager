#!/usr/bin/env bash
# Copyright (c) 2026 VEXXHOST, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# End-to-end integration test running the static uwsgi-manager binary (and its
# uwsgi-shutdown-manager compatibility symlink) as PID 1 supervising a real
# OpenStack Keystone 2025.2 API under uWSGI with SQLite + Fernet tokens.

set -euo pipefail

BIN_PATH="${1:?usage: $0 /path/to/uwsgi-manager}"
KEYSTONE_IMAGE="${KEYSTONE_IMAGE:-ghcr.io/vexxhost/keystone:2025.2}"
API_PORT="${API_PORT:-5000}"
STATS_PORT="${STATS_PORT:-1717}"
METRICS_PORT="${METRICS_PORT:-9102}"

BIN_DIR="$(cd "$(dirname "$BIN_PATH")" && pwd)"
BIN_NAME="$(basename "$BIN_PATH")"
REAL_BIN="${BIN_DIR}/${BIN_NAME}"
SYMLINK_DIR="$(mktemp -d)"
ln -sf "$REAL_BIN" "${SYMLINK_DIR}/uwsgi-shutdown-manager"
COMPAT_BIN="${SYMLINK_DIR}/uwsgi-shutdown-manager"

CONTAINER_NAME=""
cleanup() {
  if [[ -n "$CONTAINER_NAME" ]]; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  fi
  rm -rf "$SYMLINK_DIR"
}
trap cleanup EXIT

echo "=== Verifying binary & compatibility symlink ==="
chmod +x "$REAL_BIN"
MAIN_VER="$("$REAL_BIN" --version)"
COMPAT_VER="$("$COMPAT_BIN" --version)"
echo "uwsgi-manager --version:          $MAIN_VER"
echo "uwsgi-shutdown-manager --version: $COMPAT_VER"
[[ "$MAIN_VER" == "$COMPAT_VER" ]]

run_keystone_case() {
  local mode="$1" # "primary" or "legacy-symlink"
  CONTAINER_NAME="uwsgi-manager-e2e-${mode}-$$"
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true

  local mount_bin="$REAL_BIN"
  local container_bin="/usr/local/bin/uwsgi-manager"
  local -a env_args=()
  local -a manager_args=()

  if [[ "$mode" == "primary" ]]; then
    manager_args=(
      "$container_bin" run
      --stats "http://127.0.0.1:${STATS_PORT}"
      --metrics-addr "127.0.0.1:${METRICS_PORT}"
      --quiet 1s
      --max-drain 10s
      --poll-interval 100ms
    )
  else
    mount_bin="$COMPAT_BIN"
    container_bin="/usr/local/bin/uwsgi-shutdown-manager"
    env_args=(
      -e "UWSGI_SHUTDOWN_STATS=http://127.0.0.1:${STATS_PORT}"
      -e "UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR=127.0.0.1:${METRICS_PORT}"
      -e "UWSGI_SHUTDOWN_QUIET=1s"
      -e "UWSGI_SHUTDOWN_MAX_DRAIN=10s"
      -e "UWSGI_SHUTDOWN_POLL_INTERVAL=100ms"
    )
    manager_args=("$container_bin" run)
  fi

  local bootstrap_script
  bootstrap_script="$(cat <<'EOF'
set -euo pipefail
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
  --bootstrap-admin-url "http://127.0.0.1:__API_PORT__/v3" \
  --bootstrap-internal-url "http://127.0.0.1:__API_PORT__/v3" \
  --bootstrap-public-url "http://127.0.0.1:__API_PORT__/v3" \
  --bootstrap-region-id RegionOne

WSGI_TARGET="$(command -v keystone-wsgi-public || true)"
if [[ -n "$WSGI_TARGET" ]]; then
  WSGI_LINE="wsgi-file = ${WSGI_TARGET}"
else
  WSGI_LINE="module = keystone.server.wsgi:initialize_public_application"
fi

cat > /tmp/keystone-uwsgi.ini <<INI
[uwsgi]
http = 127.0.0.1:__API_PORT__
${WSGI_LINE}
master = true
processes = 2
enable-threads = true
threads = 1
thunder-lock = true
single-interpreter = true
buffer-size = 65535
stats = 127.0.0.1:__STATS_PORT__
stats-http = true
die-on-term = true
vacuum = true
need-app = true
lazy-apps = false
INI

exec "$@" -- uwsgi --ini /tmp/keystone-uwsgi.ini
EOF
)"
  bootstrap_script="${bootstrap_script//__API_PORT__/$API_PORT}"
  bootstrap_script="${bootstrap_script//__STATS_PORT__/$STATS_PORT}"

  echo "=== Starting Keystone 2025.2 under uWSGI (${mode}) ==="
  docker run -d \
    --name "$CONTAINER_NAME" \
    --network host \
    -v "${REAL_BIN}:/usr/local/bin/uwsgi-manager:ro" \
    "${env_args[@]}" \
    --entrypoint /bin/bash \
    "$KEYSTONE_IMAGE" \
    -c "ln -sf /usr/local/bin/uwsgi-manager /usr/local/bin/uwsgi-shutdown-manager && ${bootstrap_script}" \
    -- "${manager_args[@]}" >/dev/null

  python3 - "$mode" "$CONTAINER_NAME" "$API_PORT" "$METRICS_PORT" <<'PY'
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

mode, container, api_port, metrics_port = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
api_base = f"http://127.0.0.1:{api_port}"
metrics_url = f"http://127.0.0.1:{metrics_port}/metrics"

def fetch(url, method="GET", headers=None, data=None, timeout=5):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read().decode()

def parse_openmetrics(body):
    assert body.endswith("# EOF\n"), f"missing # EOF terminator:\n{body}"
    assert "_total_total" not in body, f"duplicate _total suffix:\n{body}"
    samples = {}
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        name, val = line.split(None, 1)
        samples[name] = float(val)
    return samples

def dump_logs():
    out = subprocess.run(["docker", "logs", container], capture_output=True, text=True)
    print("--- container logs ---")
    print(out.stdout)
    print(out.stderr)

# 1. Wait for Keystone /v3 and /metrics to be ready.
deadline = time.monotonic() + 90
while True:
    try:
        st, _, _ = fetch(f"{api_base}/v3", timeout=2)
        mst, mheaders, mbody = fetch(metrics_url, timeout=2)
        if st == 200 and mst == 200 and parse_openmetrics(mbody).get("uwsgi_stats_scrape_success") == 1.0:
            break
    except Exception:
        pass
    if time.monotonic() >= deadline:
        dump_logs()
        raise SystemExit(f"timed out waiting for Keystone + /metrics ({mode})")
    running = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", container],
        capture_output=True, text=True,
    ).stdout.strip()
    if running != "true":
        dump_logs()
        raise SystemExit(f"container exited prematurely while starting ({mode})")
    time.sleep(0.5)

ct = mheaders.get("content-type", "")
assert ct.startswith("application/openmetrics-text; version=1.0.0"), f"unexpected Content-Type: {ct!r}"

before_samples = parse_openmetrics(mbody)
assert before_samples["uwsgi_stats_scrape_success"] == 1.0, before_samples
assert before_samples["uwsgi_workers_total"] >= 2.0, before_samples
assert before_samples["uwsgi_draining"] == 0.0, before_samples
req_before = before_samples["uwsgi_requests_total"]

# 2. Exercise real Keystone API calls: version discovery, Fernet token issue, authenticated project list.
st, _, body_v3 = fetch(f"{api_base}/v3")
assert st == 200 and "version" in body_v3

auth_payload = json.dumps({
    "auth": {
        "identity": {
            "methods": ["password"],
            "password": {
                "user": {"name": "admin", "domain": {"id": "default"}, "password": "testpass"}
            },
        },
        "scope": {
            "project": {"name": "admin", "domain": {"id": "default"}}
        },
    }
}).encode()
st, auth_headers, _ = fetch(
    f"{api_base}/v3/auth/tokens",
    method="POST",
    headers={"Content-Type": "application/json"},
    data=auth_payload,
)
assert st == 201, f"expected 201 from token issue, got {st}"
token = auth_headers.get("X-Subject-Token") or auth_headers.get("x-subject-token")
assert token, f"missing X-Subject-Token in headers: {auth_headers}"

st, _, proj_body = fetch(f"{api_base}/v3/projects", headers={"X-Auth-Token": token})
assert st == 200 and "admin" in proj_body

# 3. Verify /metrics reflects the completed requests.
_, _, after_body = fetch(metrics_url)
after_samples = parse_openmetrics(after_body)
req_after = after_samples["uwsgi_requests_total"]
assert req_after >= req_before + 3, f"expected requests to increase by >=3 ({req_before} -> {req_after})"
assert after_samples["uwsgi_draining"] == 0.0

if mode == "primary":
    print(f"\n=== Real Keystone 2025.2 /metrics sample ({mode}) ===")
    print(after_body, end="")

# 4. Exercise graceful SIGTERM draining while tail requests continue arriving.
stop_traffic = threading.Event()
tail_ok = 0
tail_err = []
lock = threading.Lock()

def traffic_loop():
    global tail_ok
    while not stop_traffic.is_set():
        try:
            st, _, _ = fetch(f"{api_base}/v3", timeout=3)
            if st == 200:
                with lock:
                    tail_ok += 1
            else:
                with lock:
                    tail_err.append(f"HTTP {st}")
        except Exception as exc:
            with lock:
                tail_err.append(repr(exc))
        time.sleep(0.08)

worker = threading.Thread(target=traffic_loop, daemon=True)
worker.start()
time.sleep(0.2)

t_term = time.monotonic()
subprocess.run(["docker", "kill", "--signal=TERM", container], check=True, stdout=subprocess.DEVNULL)

saw_draining = False
for _ in range(25):
    try:
        _, _, dbody = fetch(metrics_url, timeout=1)
        if parse_openmetrics(dbody).get("uwsgi_draining") == 1.0:
            saw_draining = True
            break
    except Exception:
        break
    time.sleep(0.05)

# Keep sending tail traffic for 500ms after SIGTERM.
time.sleep(0.5)
stop_traffic.set()
worker.join(timeout=5)

exit_code = int(subprocess.run(["docker", "wait", container], capture_output=True, text=True, check=True).stdout.strip())
drain_elapsed = time.monotonic() - t_term
logs = subprocess.run(["docker", "logs", container], capture_output=True, text=True)
combined_logs = logs.stdout + logs.stderr

print(f"[{mode}] requests_total: {req_before:.0f} -> {req_after:.0f}, tail_ok={tail_ok}, tail_err={len(tail_err)}, saw_draining={saw_draining}, elapsed={drain_elapsed:.2f}s, exit_code={exit_code}")

assert saw_draining, f"did not observe uwsgi_draining == 1 during SIGTERM drain ({mode})"
assert not tail_err, f"dropped tail requests during SIGTERM drain ({mode}): {tail_err}"
assert tail_ok >= 3, f"expected >=3 tail requests during drain ({mode}), got {tail_ok}"
assert exit_code == 0, f"expected clean exit 0 ({mode}), got {exit_code}\n{combined_logs}"
assert "uWSGI traffic drained cleanly" in combined_logs, f"missing clean drain log:\n{combined_logs}"
assert "forwarding clean shutdown signal to uWSGI" in combined_logs, f"missing signal forward log:\n{combined_logs}"
print(f"[{mode}] PASSED")
PY

  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  CONTAINER_NAME=""
}

run_keystone_case "primary"
run_keystone_case "legacy-symlink"

echo "=== All Keystone E2E checks passed ==="
