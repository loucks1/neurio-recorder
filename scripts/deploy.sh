#!/usr/bin/env bash
# Deploy one git commit of neurio-recorder on CT105 after the Dockhand cutover.
#
# Run as root on CT105 (docker.lan, 192.168.86.5). The script fetches that
# commit, keeps a rollback image and a consistent SQLite backup, builds
# neurio-lan-collector:<sha> (and :local), then recreates the Dockhand git
# stack via the Dockhand API. If health checks fail, it points :local back
# at :rollback and redeploys. It does not restore the database.
#
# Volume removal, backup deletion, unused-image deletion, and
# `compose down` / `compose down -v` are intentionally absent.
#
# Usage: scripts/deploy.sh [--dry-run] <sha>
set +x -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/deploy.sh [--dry-run] <sha>

Deploy neurio-recorder at the given git commit on this host (CT105).

  --dry-run   Print the actions without fetching, backing up, building,
              tagging, or redeploying the container.

Environment (defaults shown):
  APP_DIR=/opt/neurio-recorder
  DATA_DIR=$APP_DIR/data
  DB_PATH=$DATA_DIR/neurio.sqlite
  LOCK_PATH=$DATA_DIR/collector.lock
  BACKUP_DIR=$APP_DIR/backups
  SERVICE=neurio-recorder
  CONTAINER_NAME=neurio-lan-collector-neurio-recorder-1
  CONTAINER_USER=10001:10001
  IMAGE_NAME=neurio-lan-collector
  HEALTH_BASE=http://192.168.86.5:8095
  HEALTH_WAIT_SECONDS=90
  EXPECTED_SCHEMA=4          minimum schema; also compared to the live value
  EXPECTED_SOURCE_MODE=mqtt
  GITHUB_REPO=loucks1/neurio-recorder
  GITHUB_TOKEN / GH_TOKEN    optional; sent only as a curl Authorization header
  GIT_CLONE                  optional existing checkout used to archive <sha>
  SOURCE_TARBALL             optional pre-downloaded archive of <sha>
  CURRENT_SOURCE             optional; otherwise the newest $APP_DIR/source-*
  DOCKHAND_URL=http://127.0.0.1:36474
  DOCKHAND_TOKEN_FILE=/root/.dockhand-token
  DOCKHAND_ENV_ID=1
  DOCKHAND_STACK_NAME=neurio-lan-collector

The live compose files were renamed *.pre-dockhand. This script does not
run docker compose from /opt. Redeploy is Dockhand API only.
EOF
}

log() { printf '%s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; ERROR="$*"; exit 1; }

DRY_RUN=0
SHA_ARG=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    --) shift; break ;;
    -*) die "unknown option: $1 (see --help)" ;;
    *) SHA_ARG="$1"; shift; break ;;
  esac
done
[[ $# -eq 0 ]] || die "unexpected extra arguments: $*"
[[ -n "$SHA_ARG" ]] || { usage >&2; exit 2; }

APP_DIR="${APP_DIR:-/opt/neurio-recorder}"
DATA_DIR="${DATA_DIR:-$APP_DIR/data}"
DB_PATH="${DB_PATH:-$DATA_DIR/neurio.sqlite}"
LOCK_PATH="${LOCK_PATH:-$DATA_DIR/collector.lock}"
BACKUP_DIR="${BACKUP_DIR:-$APP_DIR/backups}"
SERVICE="${SERVICE:-neurio-recorder}"
IMAGE_NAME="${IMAGE_NAME:-neurio-lan-collector}"
HEALTH_BASE="${HEALTH_BASE:-http://192.168.86.5:8095}"
HEALTH_WAIT_SECONDS="${HEALTH_WAIT_SECONDS:-90}"
HEALTH_INTERVAL_SECONDS="${HEALTH_INTERVAL_SECONDS:-5}"
HEALTH_CURL_MAX_TIME="${HEALTH_CURL_MAX_TIME:-10}"
EXPECTED_SCHEMA="${EXPECTED_SCHEMA:-4}"
EXPECTED_SOURCE_MODE="${EXPECTED_SOURCE_MODE:-mqtt}"
PREVIOUS_SCHEMA="${PREVIOUS_SCHEMA:-}"
GITHUB_REPO="${GITHUB_REPO:-loucks1/neurio-recorder}"
CONTAINER_NAME="${CONTAINER_NAME:-neurio-lan-collector-neurio-recorder-1}"
CONTAINER_USER="${CONTAINER_USER:-10001:10001}"
TMPDIR="${TMPDIR:-/tmp}"
export TMPDIR

DOCKHAND_URL="${DOCKHAND_URL:-http://127.0.0.1:36474}"
DOCKHAND_TOKEN_FILE="${DOCKHAND_TOKEN_FILE:-/root/.dockhand-token}"
DOCKHAND_ENV_ID="${DOCKHAND_ENV_ID:-1}"
DOCKHAND_STACK_NAME="${DOCKHAND_STACK_NAME:-neurio-lan-collector}"
DOCKHAND_TIMEOUT_SECONDS="${DOCKHAND_TIMEOUT_SECONDS:-180}"

case "$APP_DIR" in /*) ;; *) die "APP_DIR must be an absolute path" ;; esac
case "$DATA_DIR" in /*) ;; *) die "DATA_DIR must be an absolute path" ;; esac
case "$DB_PATH" in /*) ;; *) die "DB_PATH must be an absolute path" ;; esac
case "$LOCK_PATH" in /*) ;; *) die "LOCK_PATH must be an absolute path" ;; esac
case "$BACKUP_DIR" in /*) ;; *) die "BACKUP_DIR must be an absolute path" ;; esac
case "$DOCKHAND_TOKEN_FILE" in /*) ;; *) die "DOCKHAND_TOKEN_FILE must be an absolute path" ;; esac
[[ "$HEALTH_WAIT_SECONDS" =~ ^[0-9]+$ ]] || die "HEALTH_WAIT_SECONDS must be a non-negative integer"
[[ "$HEALTH_INTERVAL_SECONDS" =~ ^[0-9]+$ ]] || die "HEALTH_INTERVAL_SECONDS must be a non-negative integer"
[[ "$HEALTH_CURL_MAX_TIME" =~ ^[0-9]+$ && "$HEALTH_CURL_MAX_TIME" -ge 1 ]] || die "HEALTH_CURL_MAX_TIME must be a positive integer"
[[ "$DOCKHAND_TIMEOUT_SECONDS" =~ ^[0-9]+$ ]] || die "DOCKHAND_TIMEOUT_SECONDS must be an integer"
[[ "$DOCKHAND_ENV_ID" =~ ^[0-9]+$ ]] || die "DOCKHAND_ENV_ID must be an integer"
[[ "$CONTAINER_USER" =~ ^[0-9]+:[0-9]+$ ]] || die "CONTAINER_USER must be numeric uid:gid"
[[ "$IMAGE_NAME" =~ ^[A-Za-z0-9_.-]+$ ]] || die "IMAGE_NAME must be a single docker image name"
[[ "$GITHUB_REPO" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || die "GITHUB_REPO must look like owner/name"
[[ "$DOCKHAND_STACK_NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || die "DOCKHAND_STACK_NAME has unexpected characters"
[[ "$EXPECTED_SCHEMA" =~ ^[0-9]+$ ]] || die "EXPECTED_SCHEMA must be an integer"
case "$HEALTH_BASE" in
  http://127.0.0.1:8095|http://127.0.0.1:8095/)
    die "HEALTH_BASE http://127.0.0.1:8095 is not reachable on CT105; the stack publishes 192.168.86.5:8095 only. Use http://192.168.86.5:8095"
    ;;
  http://192.168.86.20:*|http://192.168.86.20)
    die "HEALTH_BASE uses 192.168.86.20, which is only the old compose example. CT105 is 192.168.86.5"
    ;;
  http://*|https://*) ;;
  *) die "HEALTH_BASE must be http(s)" ;;
esac
case "$DOCKHAND_URL" in
  http://127.0.0.1:*|http://localhost:*|https://*) ;;
  *) die "DOCKHAND_URL must be local http or https" ;;
esac
if [[ "$(dirname "$DB_PATH")" != "$DATA_DIR" ]]; then
  die "DB_PATH must be a file inside DATA_DIR so it can be mounted at /data"
fi
if [[ "$(dirname "$LOCK_PATH")" != "$DATA_DIR" ]]; then
  die "LOCK_PATH must be a file inside DATA_DIR so it can be mounted at /data"
fi

SHA=""
NEW_SOURCE=""
CURRENT_SOURCE=""
DB_BACKUP_PATH=""
DB_BACKUP_SHA256=""
SRC_TAR_PATH=""
IMAGE_LOCAL_ID=""
IMAGE_NEW_ID=""
IMAGE_ROLLBACK_ID=""
HEALTH_URL=""
HEALTH_RESULT="not run"
ROLLED_BACK="no"
OBSERVED_SCHEMA=""
OBSERVED_MODE=""
RECREATED=0
SUMMARY_PRINTED=0
TMP_FETCH=""
LAST_HEALTH_ERROR=""
DEPLOY_RESULT="(not run)"
ERROR=""
CLEANUP_PATHS=()
PHASE="prepare"

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

redact_text() {
  printf '%s\n' "$1" | sed -E \
    -e 's#(https?://)[^[:space:]/@]+:[^[:space:]/@]+@#\1[redacted]@#g' \
    -e 's/(Authorization:[[:space:]]*(Bearer|bearer|Basic|basic)[[:space:]]+)[^[:space:]]+/\1[redacted]/g' \
    -e 's/(ghp_|github_pat_|dh_)[A-Za-z0-9_-]+/[redacted]/g'
}

redact_file() {
  local line
  while IFS= read -r line; do
    redact_text "$line"
  done <"$1"
}

register_cleanup() {
  local path="$1"
  case "$path" in
    "$TMPDIR"/*) CLEANUP_PATHS+=("$path") ;;
    *) die "refusing to schedule cleanup outside TMPDIR: $path" ;;
  esac
}

assert_docker_args_safe() {
  local sub="${1:-}"
  shift || true
  local arg
  case "$sub" in
    volume)
      [[ "${1:-}" != "rm" ]] || die "refusing docker volume rm"
      ;;
    system|image|container|builder|network)
      for arg in "$@"; do
        [[ "$arg" != "prune" ]] || die "refusing docker prune"
      done
      ;;
    compose)
      die "refusing docker compose; this stack is managed by Dockhand"
      ;;
  esac
}

run_stderr() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf 'DRY-RUN:' >&2
    printf ' %q' "$@" >&2
    printf '\n' >&2
    return 0
  fi
  "$@" >&2
}

docker_do() {
  assert_docker_args_safe "$@"
  run_stderr docker "$@"
}

unique_path() {
  local path="$1"
  local i=2
  if [[ ! -e "$path" ]]; then
    printf '%s\n' "$path"
    return 0
  fi
  while [[ -e "${path}.${i}" ]]; do
    i=$((i + 1))
  done
  printf '%s\n' "${path}.${i}"
}

image_id() {
  local id=""
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '%s\n' "(dry-run)"
    return 0
  fi
  if ! id="$(docker image inspect --format '{{.Id}}' "$1" 2>/dev/null)"; then
    printf '%s\n' "(none)"
    return 0
  fi
  id="${id#sha256:}"
  printf '%s\n' "${id:0:12}"
}

resolve_sha() {
  local ref="${1,,}"
  local url json token
  local -a curl_args
  if [[ "$ref" =~ ^[0-9a-f]{40}$ ]]; then
    printf '%s\n' "$ref"
    return 0
  fi
  if [[ ! "$ref" =~ ^[0-9a-f]{7,39}$ ]]; then
    die "sha must be a git commit id (7-40 hex characters), got: $1"
  fi
  if [[ -n "${GIT_CLONE:-}" && -d "${GIT_CLONE}/.git" ]]; then
    git -C "$GIT_CLONE" rev-parse --verify "${ref}^{commit}"
    return 0
  fi
  need_cmd curl
  url="https://api.github.com/repos/${GITHUB_REPO}/commits/${ref}"
  curl_args=(-fsS --max-time 30 -H "Accept: application/vnd.github+json" "$url")
  token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"
  if [[ -n "$token" ]]; then
    curl_args=(-fsS --max-time 30 -H "Accept: application/vnd.github+json" -H "Authorization: Bearer ${token}" "$url")
  fi
  log "resolving ${ref} via ${url}"
  if ! json="$(curl "${curl_args[@]}")"; then
    die "could not resolve ${ref} via the GitHub API"
  fi
  STATUS_JSON="$json" python3 - <<'PY'
import json, os, sys
data = json.loads(os.environ["STATUS_JSON"])
sha = data.get("sha") or ""
if len(sha) != 40:
    sys.exit("GitHub API did not return a full commit id")
print(sha)
PY
}

find_current_source() {
  local dir="" latest="" candidate
  if [[ -n "${CURRENT_SOURCE:-}" ]]; then
    printf '%s\n' "$CURRENT_SOURCE"
    return 0
  fi
  latest=""
  shopt -s nullglob
  for candidate in "$APP_DIR"/source-*; do
    [[ -d "$candidate" ]] || continue
    [[ -f "$candidate/Dockerfile" ]] || continue
    if [[ -z "$latest" || "$candidate" -nt "$latest" ]]; then
      latest="$candidate"
    fi
  done
  shopt -u nullglob
  dir="$latest"
  [[ -n "$dir" && -d "$dir" ]] || die "cannot locate a source directory under ${APP_DIR}/source-* (set CURRENT_SOURCE)"
  log "using newest source directory ${dir}; set CURRENT_SOURCE to override"
  printf '%s\n' "$dir"
}

capture_previous_schema() {
  local body="" parsed=""
  if [[ -n "$PREVIOUS_SCHEMA" ]]; then
    [[ "$PREVIOUS_SCHEMA" =~ ^[0-9]+$ ]] || die "PREVIOUS_SCHEMA must be an integer"
    log "previous schema (from PREVIOUS_SCHEMA): ${PREVIOUS_SCHEMA}"
    return 0
  fi
  if body="$(curl -fsS --connect-timeout "$HEALTH_CURL_MAX_TIME" --max-time "$HEALTH_CURL_MAX_TIME" "${HEALTH_URL}/api/v1/status" 2>/dev/null)"; then
    if parsed="$(STATUS_JSON="$body" python3 - <<'PY'
import json, os, sys
body = json.loads(os.environ["STATUS_JSON"])
schema = body.get("schema_version")
if isinstance(schema, bool) or not (
    isinstance(schema, int) or (isinstance(schema, str) and str(schema).isdigit())
):
    sys.exit(1)
print(int(schema))
PY
    )"; then
      PREVIOUS_SCHEMA="$parsed"
      log "previous schema from ${HEALTH_URL}/api/v1/status: ${PREVIOUS_SCHEMA}"
      return 0
    fi
  fi
  if [[ -f "$DB_PATH" ]]; then
    if parsed="$(python3 - "$DB_PATH" <<'PY'
import sqlite3, sys
from urllib.parse import quote
path = sys.argv[1]
conn = sqlite3.connect("file:" + quote(path, safe="/") + "?mode=ro", uri=True)
try:
    row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
finally:
    conn.close()
if row is None or not str(row[0]).isdigit():
    sys.exit(1)
print(int(row[0]))
PY
    )"; then
      PREVIOUS_SCHEMA="$parsed"
      log "previous schema from read-only ${DB_PATH}: ${PREVIOUS_SCHEMA}"
      return 0
    fi
    if [[ "$DRY_RUN" -eq 1 ]]; then
      log "warning: database exists at ${DB_PATH} but its schema could not be read"
      return 0
    fi
    die "database exists at ${DB_PATH} but its schema could not be read; refusing to deploy without a baseline"
  fi
  log "warning: no previous schema (status endpoint unreachable and no database file)"
}

check_ready_json() {
  local out=""
  if ! out="$(STATUS_JSON="$1" python3 - <<'PY'
import json, os, sys
try:
    body = json.loads(os.environ["STATUS_JSON"])
except json.JSONDecodeError as exc:
    print("readyz is not json: %s" % exc)
    sys.exit(1)
if body.get("ready") is not True:
    print("readyz ready is not true")
    sys.exit(1)
if body.get("db_ok") is not True:
    print("readyz db_ok is not true")
    sys.exit(1)
PY
  )"; then
    LAST_HEALTH_ERROR="${out:-readyz rejected}"
    return 1
  fi
}

check_status_json() {
  local out=""
  if ! out="$(STATUS_JSON="$1" PREVIOUS_SCHEMA="$PREVIOUS_SCHEMA" EXPECTED_SCHEMA="$EXPECTED_SCHEMA" EXPECTED_SOURCE_MODE="$EXPECTED_SOURCE_MODE" python3 - <<'PY'
import json, os, sys
try:
    body = json.loads(os.environ["STATUS_JSON"])
except json.JSONDecodeError as exc:
    print("status is not json: %s" % exc)
    sys.exit(1)
if body.get("db_ok") is not True:
    print("status db_ok is not true")
    sys.exit(1)
mode = body.get("source_mode")
expected_mode = os.environ.get("EXPECTED_SOURCE_MODE", "mqtt")
if mode != expected_mode:
    print("status source_mode is %r, expected %r" % (mode, expected_mode))
    sys.exit(1)
schema = body.get("schema_version")
if isinstance(schema, bool) or not (
    isinstance(schema, int) or (isinstance(schema, str) and str(schema).isdigit())
):
    print("status schema_version is not an integer: %r" % (schema,))
    sys.exit(1)
schema_n = int(schema)
minimum = int(os.environ.get("EXPECTED_SCHEMA") or "4")
if schema_n < minimum:
    print("schema %s is older than EXPECTED_SCHEMA %s" % (schema_n, minimum))
    sys.exit(1)
previous = os.environ.get("PREVIOUS_SCHEMA", "").strip()
if previous:
    if not previous.isdigit():
        print("PREVIOUS_SCHEMA is not an integer")
        sys.exit(1)
    prev_n = int(previous)
    if schema_n < prev_n:
        print("schema %s is older than the previous schema %s" % (schema_n, prev_n))
        sys.exit(1)
print("%s %s" % (schema_n, mode))
PY
  )"; then
    LAST_HEALTH_ERROR="${out:-status rejected}"
    return 1
  fi
  OBSERVED_SCHEMA="${out%% *}"
  OBSERVED_MODE="${out#* }"
}

health_once() {
  local base="$1"
  local body="" err=""
  if ! err="$(curl -fsS --connect-timeout "$HEALTH_CURL_MAX_TIME" --max-time "$HEALTH_CURL_MAX_TIME" -o /dev/null "${base}/healthz" 2>&1)"; then
    LAST_HEALTH_ERROR="healthz: ${err:-request failed}"
    return 1
  fi
  if ! body="$(curl -fsS --connect-timeout "$HEALTH_CURL_MAX_TIME" --max-time "$HEALTH_CURL_MAX_TIME" "${base}/readyz" 2>/dev/null)"; then
    LAST_HEALTH_ERROR="readyz: request failed"
    return 1
  fi
  check_ready_json "$body" || return 1
  if ! body="$(curl -fsS --connect-timeout "$HEALTH_CURL_MAX_TIME" --max-time "$HEALTH_CURL_MAX_TIME" "${base}/api/v1/status" 2>/dev/null)"; then
    LAST_HEALTH_ERROR="status: request failed"
    return 1
  fi
  check_status_json "$body"
}

wait_healthy() {
  local base="$1"
  local deadline=$((SECONDS + HEALTH_WAIT_SECONDS))
  local attempt=0
  while (( SECONDS <= deadline )); do
    attempt=$((attempt + 1))
    if health_once "$base"; then
      LAST_HEALTH_ERROR=""
      log "health ok at ${base} (healthz, readyz, status db_ok, source_mode=${OBSERVED_MODE}, schema ${OBSERVED_SCHEMA} >= ${PREVIOUS_SCHEMA:-$EXPECTED_SCHEMA})"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      break
    fi
    sleep "$HEALTH_INTERVAL_SECONDS"
  done
  log "health failed at ${base} after ${attempt} attempt(s): ${LAST_HEALTH_ERROR:-unknown}"
  return 1
}

# Recreate the Dockhand git stack so it picks up a new :local tag.
# Do not use POST /api/git/stacks/{id}/deploy: that endpoint has no body,
# and neurio-lan-collector has forceRedeploy=false, so an unchanged compose
# file may not recreate the container.
dockhand_redeploy() {
  local url="$DOCKHAND_URL/api/stacks/${DOCKHAND_STACK_NAME}/deploy?env=${DOCKHAND_ENV_ID}"
  local body='{"pull":false,"build":false,"forceRecreate":true}'
  local token="" hdr tmp parsed
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: would POST ${url} with ${body} (Authorization: Bearer from ${DOCKHAND_TOKEN_FILE})"
    DEPLOY_RESULT="skipped (dry-run)"
    return 0
  fi
  [[ -r "$DOCKHAND_TOKEN_FILE" ]] || die "Dockhand token file not readable: $DOCKHAND_TOKEN_FILE"
  token="$(tr -d '\n' <"$DOCKHAND_TOKEN_FILE")"
  [[ -n "$token" ]] || die "Dockhand token file is empty"
  hdr="$(mktemp "$TMPDIR/neurio-dh-hdr.XXXXXX")"
  tmp="$(mktemp "$TMPDIR/neurio-dh-out.XXXXXX")"
  register_cleanup "$hdr"
  register_cleanup "$tmp"
  printf 'Authorization: Bearer %s\n' "$token" >"$hdr"
  chmod 600 "$hdr"
  token=""
  log "Dockhand redeploy POST ${url} (forceRecreate, no pull, no build)"
  if ! curl --silent --show-error --fail-with-body \
    --connect-timeout 10 --max-time "$DOCKHAND_TIMEOUT_SECONDS" \
    -H @"$hdr" \
    -H 'Content-Type: application/json' \
    -H 'Accept: text/event-stream, application/json' \
    --data "$body" \
    -o "$tmp" \
    -X POST "$url"; then
    : >"$hdr"
    log "Dockhand API request failed (HTTP body redacted below if present)"
    if [[ -s "$tmp" ]]; then
      redact_file "$tmp" >&2 || true
    fi
    DEPLOY_RESULT="request failed"
    return 1
  fi
  : >"$hdr"
  parsed="$(python3 - "$tmp" <<'PY'
import json, sys
from pathlib import Path
text = Path(sys.argv[1]).read_text(errors="replace")
payloads = []
for raw in text.splitlines():
    line = raw.strip()
    if line.startswith("data:"):
        line = line[5:].strip()
    if not line or line.startswith(":") or line.startswith("event:") or line.startswith("id:"):
        continue
    if line.startswith("{") or line.startswith("["):
        try:
            payloads.append(json.loads(line))
        except json.JSONDecodeError:
            continue
if not payloads and text.strip().startswith("{"):
    try:
        payloads.append(json.loads(text))
    except json.JSONDecodeError:
        pass
success = None
error = ""
for obj in payloads:
    if not isinstance(obj, dict):
        continue
    if "success" in obj:
        success = bool(obj.get("success"))
        error = str(obj.get("error") or obj.get("output") or "")
    elif obj.get("jobId") and success is None:
        print("job %s (no terminal result in this response)" % obj.get("jobId"))
        sys.exit(2)
if success is True:
    print("ok")
    sys.exit(0)
if success is False:
    print((error or "dockhand reported success=false")[:500])
    sys.exit(1)
print("no terminal result; will rely on health checks")
sys.exit(0)
PY
  )" || {
    DEPLOY_RESULT="rejected: ${parsed:-parse failed}"
    log "Dockhand deploy rejected: ${parsed:-parse failed}"
    return 1
  }
  DEPLOY_RESULT="$parsed"
  log "Dockhand deploy: $parsed"
  return 0
}

set_image_python() {
  local image="$1"
  local backup_mode="$2"
  shift 2
  # Used for backup/verify when we cannot exec the running container.
  DOCKER_PY_ARGV=(
    docker run --rm
    --user "$CONTAINER_USER"
    --read-only
    --network none
    --cap-drop ALL
    --security-opt no-new-privileges:true
    --tmpfs "/tmp:rw,nosuid,size=16m,mode=1777"
    -e PYTHONDONTWRITEBYTECODE=1
    -e HOME=/tmp
    -v "${DATA_DIR}:/data"
    -v "${BACKUP_DIR}:/backups:${backup_mode}"
    --entrypoint python
    "$image"
    -m neurio_collector
    "$@"
  )
}

backup_sqlite() {
  local dest_host="$1"
  local dest_name db_name image
  dest_name="$(basename "$dest_host")"
  db_name="$(basename "$DB_PATH")"
  image="${IMAGE_NAME}:rollback"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: would run python -m neurio_collector backup and verify-backup to ${dest_host}"
    return 0
  fi
  if docker inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
    run_stderr docker exec --user "$CONTAINER_USER" "$CONTAINER_NAME" \
      python -m neurio_collector backup --db "/data/${db_name}" --dest "/backups/${dest_name}"
    run_stderr docker exec --user "$CONTAINER_USER" "$CONTAINER_NAME" \
      python -m neurio_collector verify-backup --src "/backups/${dest_name}"
    return 0
  fi
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    image="${IMAGE_NAME}:local"
  fi
  docker image inspect "$image" >/dev/null 2>&1 || die "no ${IMAGE_NAME}:rollback or :local image to run the backup"
  set_image_python "$image" rw backup --db "/data/${db_name}" --dest "/backups/${dest_name}"
  run_stderr "${DOCKER_PY_ARGV[@]}"
  set_image_python "$image" ro verify-backup --src "/backups/${dest_name}"
  run_stderr "${DOCKER_PY_ARGV[@]}"
}

fetch_github_tarball() {
  local extract="$1"
  local sha="$2"
  local url="https://github.com/${GITHUB_REPO}/archive/${sha}.tar.gz"
  local archive="${TMP_FETCH}/archive.tar.gz"
  local token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"
  local -a curl_args
  curl_args=(-fsSL --retry 3 --retry-delay 2 --output "$archive" "$url")
  if [[ -n "$token" ]]; then
    curl_args=(-fsSL --retry 3 --retry-delay 2 -H "Authorization: Bearer ${token}" --output "$archive" "$url")
  fi
  log "fetching ${url}"
  if ! curl "${curl_args[@]}"; then
    return 1
  fi
  if ! tar -C "$extract" -xzf "$archive"; then
    return 1
  fi
}

fetch_github_git() {
  local extract="$1"
  local sha="$2"
  local checkout="${TMP_FETCH}/checkout"
  need_cmd git
  log "fetching ${GITHUB_REPO}@${sha} with git"
  git init --quiet "$checkout"
  git -C "$checkout" remote add origin "https://github.com/${GITHUB_REPO}.git"
  GIT_TERMINAL_PROMPT=0 git -C "$checkout" fetch --quiet --depth 1 origin "$sha"
  git -C "$checkout" archive --format=tar FETCH_HEAD | tar -C "$extract" -xf -
}

move_extracted() {
  local extract="$1"
  local dest="$2"
  local -a entries=()
  local item
  shopt -s nullglob dotglob
  for item in "$extract"/*; do
    entries+=("$item")
  done
  shopt -u nullglob dotglob
  [[ ${#entries[@]} -gt 0 ]] || die "source archive was empty"
  if [[ ${#entries[@]} -eq 1 && -d "${entries[0]}" ]]; then
    mv "${entries[0]}" "$dest"
    return 0
  fi
  mkdir -p "$dest"
  for item in "${entries[@]}"; do
    mv "$item" "$dest/"
  done
}

fetch_source() {
  local dest="$1"
  local sha="$2"
  local extract=""
  if [[ -d "$dest" && -f "$dest/Dockerfile" ]]; then
    log "reusing existing source directory ${dest}"
    return 0
  fi
  if [[ -e "$dest" ]]; then
    die "${dest} exists but is not a complete source tree; move it aside. This script does not delete it."
  fi
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: would fetch ${GITHUB_REPO}@${sha} into ${dest}"
    return 0
  fi
  mkdir -p "$(dirname "$dest")"
  TMP_FETCH="$(mktemp -d "${TMPDIR}/neurio-src.XXXXXX")"
  extract="${TMP_FETCH}/extract"
  mkdir -p "$extract"
  if [[ -n "${SOURCE_TARBALL:-}" ]]; then
    [[ -f "$SOURCE_TARBALL" ]] || die "SOURCE_TARBALL is not a file: ${SOURCE_TARBALL}"
    tar -C "$extract" -xf "$SOURCE_TARBALL"
  elif [[ -n "${GIT_CLONE:-}" ]]; then
    [[ -d "${GIT_CLONE}/.git" ]] || die "GIT_CLONE is not a git checkout: ${GIT_CLONE}"
    git -C "$GIT_CLONE" archive --format=tar "$sha" | tar -C "$extract" -xf -
  elif ! fetch_github_tarball "$extract" "$sha"; then
    log "GitHub tarball fetch failed; trying a git fetch of ${sha}"
    rm -rf -- "$extract"
    mkdir -p "$extract"
    fetch_github_git "$extract" "$sha"
  fi
  move_extracted "$extract" "$dest"
  [[ -f "$dest/Dockerfile" ]] || die "extracted tree is missing Dockerfile"
}

tag_rollback_image() {
  local rollback="${IMAGE_NAME}:rollback"
  local pre="${IMAGE_NAME}:pre-${SHA}"
  if docker image inspect "${IMAGE_NAME}:local" >/dev/null 2>&1; then
    docker_do tag "${IMAGE_NAME}:local" "$rollback"
    docker_do tag "${IMAGE_NAME}:local" "$pre"
  elif [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: would tag ${IMAGE_NAME}:local as ${rollback} and ${pre}"
  else
    die "no ${IMAGE_NAME}:local image to keep as ${rollback}; refusing to deploy without a rollback image"
  fi
  IMAGE_ROLLBACK_ID="$(image_id "$rollback")"
}

archive_source() {
  SRC_TAR_PATH="$(unique_path "${BACKUP_DIR}/src.pre-${SHA}.tgz")"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: would archive ${CURRENT_SOURCE} to ${SRC_TAR_PATH}"
    return 0
  fi
  (umask 077; tar -C "$CURRENT_SOURCE" \
    --exclude=.git --exclude=.env \
    --exclude='*.sqlite' --exclude='*.sqlite-*' \
    --exclude='*secret*' --exclude='*password*' --exclude='*token*' \
    -czf "$SRC_TAR_PATH" .)
  chmod 0600 "$SRC_TAR_PATH"
}

finish_database_backup() {
  local stamp
  stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  DB_BACKUP_PATH="$(unique_path "${BACKUP_DIR}/neurio-pre-${SHA}-${stamp}.sqlite")"
  if [[ ! -f "$DB_PATH" && "$DRY_RUN" -eq 0 ]]; then
    die "database not found: ${DB_PATH}"
  fi
  if [[ ! -f "$DB_PATH" ]]; then
    log "warning: database not found: ${DB_PATH}"
  fi
  backup_sqlite "$DB_BACKUP_PATH"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    DB_BACKUP_SHA256="(dry-run)"
    return 0
  fi
  [[ -f "$DB_BACKUP_PATH" ]] || die "backup command returned but ${DB_BACKUP_PATH} is missing"
  chmod 0600 "$DB_BACKUP_PATH"
  DB_BACKUP_SHA256="$(sha256sum -- "$DB_BACKUP_PATH" | awk '{print $1}')"
  log "db backup sha256: ${DB_BACKUP_SHA256}"
}

build_image() {
  docker_do build \
    -t "${IMAGE_NAME}:${SHA}" \
    -t "${IMAGE_NAME}:local" \
    "$NEW_SOURCE"
  IMAGE_NEW_ID="$(image_id "${IMAGE_NAME}:${SHA}")"
  IMAGE_LOCAL_ID="$(image_id "${IMAGE_NAME}:local")"
}

rollback() {
  local rollback="${IMAGE_NAME}:rollback"
  if ! docker image inspect "$rollback" >/dev/null 2>&1; then
    ROLLED_BACK="no (rollback image missing)"
    log "error: ${rollback} is missing; cannot roll the image back"
    return 1
  fi
  docker tag "$rollback" "${IMAGE_NAME}:local" || return 1
  if ! dockhand_redeploy; then
    ROLLED_BACK="tag restored; dockhand redeploy failed"
    return 1
  fi
  ROLLED_BACK="yes"
  IMAGE_LOCAL_ID="$(image_id "${IMAGE_NAME}:local")"
}

# shellcheck disable=SC2317
print_summary() {
  cat <<EOF

======== neurio-recorder deploy ========
sha:             ${SHA:-unknown}
dry-run:         ${DRY_RUN}
result:          ${HEALTH_RESULT}
rolled back:     ${ROLLED_BACK}
error:           ${ERROR:-none}
new source:      ${NEW_SOURCE:-not created}
previous source: ${CURRENT_SOURCE:-unknown}
image local:     ${IMAGE_LOCAL_ID:-none}
image sha:       ${IMAGE_NEW_ID:-none}
image rollback:  ${IMAGE_ROLLBACK_ID:-none}
db backup:       ${DB_BACKUP_PATH:-none}
db sha256:       ${DB_BACKUP_SHA256:-none}
source tarball:  ${SRC_TAR_PATH:-none}
schema:          ${PREVIOUS_SCHEMA:-unknown} -> ${OBSERVED_SCHEMA:-unknown}
source_mode:     ${OBSERVED_MODE:-unknown}
health url:      ${HEALTH_URL:-unresolved}
health detail:   ${LAST_HEALTH_ERROR:-none}
dockhand:        POST ${DOCKHAND_URL}/api/stacks/${DOCKHAND_STACK_NAME}/deploy?env=${DOCKHAND_ENV_ID}
dockhand result: ${DEPLOY_RESULT}

Image rollback (does not restore the database):
  docker tag ${IMAGE_NAME}:rollback ${IMAGE_NAME}:local
  POST ${DOCKHAND_URL}/api/stacks/${DOCKHAND_STACK_NAME}/deploy?env=${DOCKHAND_ENV_ID} {"pull":false,"build":false,"forceRecreate":true}

Database restore is not applied. Never compose down -v. Never delete backups.
========================================
EOF
}

# shellcheck disable=SC2317
on_exit() {
  local code=$?
  trap - EXIT
  if [[ "$DRY_RUN" -eq 0 && "$RECREATED" -eq 1 && "$ROLLED_BACK" == "no" && "$code" -ne 0 ]]; then
    log "recreate did not finish cleanly; rolling the image back"
    rollback || log "error: automatic rollback failed"
    if [[ "$ROLLED_BACK" == "yes" ]]; then
      HEALTH_RESULT="${HEALTH_RESULT}; rolled back after error"
    fi
  fi
  if [[ -n "$TMP_FETCH" && -d "$TMP_FETCH" && "$TMP_FETCH" == "${TMPDIR}/neurio-src."?* ]]; then
    rm -rf -- "$TMP_FETCH"
    TMP_FETCH=""
  fi
  local path
  for path in "${CLEANUP_PATHS[@]+"${CLEANUP_PATHS[@]}"}"; do
    case "$path" in
      "$TMPDIR"/*) rm -rf -- "$path" 2>/dev/null || true ;;
    esac
  done
  if [[ "$SUMMARY_PRINTED" -eq 0 ]]; then
    print_summary || true
    SUMMARY_PRINTED=1
  fi
  exit "$code"
}

SHA="$(resolve_sha "$SHA_ARG")"
[[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || die "resolved sha is not 40 hex characters"
NEW_SOURCE="${APP_DIR}/source-${SHA}"
HEALTH_URL="${HEALTH_BASE%/}"
trap 'on_exit' EXIT

need_cmd docker
need_cmd curl
need_cmd python3
need_cmd tar
need_cmd sha256sum

if [[ "$DRY_RUN" -eq 0 && "${EUID:-$(id -u)}" -ne 0 ]]; then
  die "run as root inside CT105 (or pass --dry-run)"
fi
if [[ "$DRY_RUN" -eq 0 && ! -r "$DOCKHAND_TOKEN_FILE" ]]; then
  die "Dockhand token file not readable: $DOCKHAND_TOKEN_FILE"
fi

CURRENT_SOURCE="$(find_current_source)"
[[ -d "$CURRENT_SOURCE" ]] || die "current source directory does not exist: ${CURRENT_SOURCE}"
log "current source: ${CURRENT_SOURCE}"
log "target sha:     ${SHA}"
log "new source:     ${NEW_SOURCE}"
log "health url:     ${HEALTH_URL}"
log "dockhand:       ${DOCKHAND_STACK_NAME} env=${DOCKHAND_ENV_ID}"

capture_previous_schema

if [[ "$DRY_RUN" -eq 0 ]]; then
  mkdir -p "$BACKUP_DIR"
  if [[ "${EUID:-$(id -u)}" -eq 0 ]]; then
    chown "$CONTAINER_USER" "$BACKUP_DIR"
    chmod 0750 "$BACKUP_DIR"
  fi
  if command -v flock >/dev/null 2>&1; then
    exec 9>"${APP_DIR}/deploy.lock"
    flock -n 9 || die "another deploy holds ${APP_DIR}/deploy.lock"
  else
    log "warning: flock not found; continuing without a deploy lock"
  fi
fi

fetch_source "$NEW_SOURCE" "$SHA"
tag_rollback_image
archive_source
finish_database_backup
build_image

if [[ "$DRY_RUN" -eq 1 ]]; then
  log "DRY-RUN: would Dockhand-redeploy ${DOCKHAND_STACK_NAME} and check ${HEALTH_URL}"
  dockhand_redeploy
  HEALTH_RESULT="skipped (dry-run)"
  exit 0
fi

# From here a failure leaves the new image tagged :local, so roll it back.
PHASE="live"
RECREATED=1
dockhand_redeploy || die "Dockhand redeploy failed"

if wait_healthy "$HEALTH_URL"; then
  HEALTH_RESULT="ok"
  exit 0
fi

HEALTH_RESULT="failed"
failed_detail="${LAST_HEALTH_ERROR:-unknown}"
log "health checks failed; retagging ${IMAGE_NAME}:rollback as :local and redeploying via Dockhand"
if rollback; then
  if wait_healthy "$HEALTH_URL"; then
    HEALTH_RESULT="failed on new sha; rollback health ok"
    LAST_HEALTH_ERROR="new sha failed (${failed_detail}); rollback is healthy"
  else
    HEALTH_RESULT="failed on new sha; rollback health failed"
    LAST_HEALTH_ERROR="new sha failed (${failed_detail}); rollback also failed (${LAST_HEALTH_ERROR:-unknown})"
  fi
else
  HEALTH_RESULT="failed on new sha; rollback failed"
  LAST_HEALTH_ERROR="new sha failed (${failed_detail}); rollback did not finish"
fi
exit 1
