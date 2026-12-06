"""Hermetic checks for scripts/deploy.sh.

Docker, Dockhand, the health endpoints, and the source tarball are local
fakes. Nothing here contacts CT105, Dockhand, or GitHub.

A live run of the script requires root, matching CT105. When the test
process is not root, those cases re-exec the script with passwordless sudo.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import socket
import stat
import sqlite3
import subprocess
import tarfile
import tempfile
import textwrap
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "deploy.sh"
SHA = "0123456789abcdef0123456789abcdef01234567"
CANARY_SECRET = "canary-secret-value"
CANARY_OVERRIDE = "canary-override-secret"
CANARY_TOKEN = "canary-token-value"

_ENV_KEYS = {
    "PATH",
    "HOME",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "APP_DIR",
    "DATA_DIR",
    "DB_PATH",
    "LOCK_PATH",
    "BACKUP_DIR",
    "CURRENT_SOURCE",
    "SOURCE_TARBALL",
    "HEALTH_BASE",
    "HEALTH_WAIT_SECONDS",
    "HEALTH_INTERVAL_SECONDS",
    "HEALTH_CURL_MAX_TIME",
    "GITHUB_TOKEN",
    "DOCKHAND_URL",
    "DOCKHAND_TOKEN_FILE",
    "DOCKHAND_ENV_ID",
    "DOCKHAND_STACK_NAME",
    "DOCKHAND_TIMEOUT_SECONDS",
    "PREVIOUS_SCHEMA",
    "EXPECTED_SCHEMA",
    "EXPECTED_SOURCE_MODE",
    "CONTAINER_NAME",
    "IMAGE_NAME",
}

FAKE_DOCKER = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import json, os, sys
    from pathlib import Path

    argv = sys.argv[1:]
    log_path = Path(os.environ["FAKE_DOCKER_LOG"])
    tags_path = Path(os.environ["FAKE_TAGS_FILE"])
    with log_path.open("a") as fh:
        fh.write(json.dumps(argv) + "\\n")

    def tags():
        return set(json.loads(tags_path.read_text() or "[]"))

    def save(values):
        tags_path.write_text(json.dumps(sorted(values)))

    if not argv:
        sys.exit(2)

    if argv[0] == "compose":
        sys.exit("compose must not be called")

    if argv[0] == "inspect":
        if os.environ.get("FAKE_CONTAINER_EXISTS", "1") == "0":
            sys.exit(1)
        sys.exit(0)

    if argv[0] == "image" and len(argv) > 1 and argv[1] == "inspect":
        ref = argv[-1]
        if ref not in tags():
            sys.exit(1)
        if "--format" in argv:
            print("sha256:" + ("ab" * 32))
        sys.exit(0)

    if argv[0] == "tag":
        src, dst = argv[1], argv[2]
        have = tags()
        if src not in have:
            sys.exit(1)
        have.add(dst)
        save(have)
        sys.exit(0)

    if argv[0] == "build":
        have = tags()
        index = 1
        while index < len(argv):
            if argv[index] == "-t" and index + 1 < len(argv):
                have.add(argv[index + 1])
                index += 2
                continue
            index += 1
        save(have)
        sys.exit(0)

    if argv[0] == "exec":
        if "10001:10001" not in argv:
            sys.exit("docker exec is missing --user 10001:10001")
        if "restore" in argv:
            sys.exit("restore must not be executed")
        if "verify-backup" in argv:
            print("ok")
            sys.exit(0)
        if "backup" in argv:
            dest = argv[argv.index("--dest") + 1]
            name = dest.rsplit("/", 1)[-1]
            path = Path(os.environ["FAKE_BACKUP_DIR"]) / name
            path.write_bytes(b"neurio-backup-bytes\\n")
            print(dest)
            sys.exit(0)
        sys.exit("unexpected docker exec")

    if argv[0] == "run":
        sys.exit("docker run is unexpected when the container exists")

    sys.exit("unexpected docker command")
    """
)


def _sudo_available():
    if os.geteuid() == 0:
        return True
    sudo = shutil.which("sudo")
    if not sudo:
        return False
    probe = subprocess.run([sudo, "-n", "true"], check=False, capture_output=True)
    return probe.returncode == 0


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path = urlparse(self.path).path
        mode = self.server.mode
        state_path = Path(self.server.state_file)
        fresh = state_path.is_file() and state_path.read_text(encoding="utf-8").strip() == "new"
        if path == "/healthz":
            self._json({"status": "ok"})
            return
        if path == "/readyz":
            ready = not (fresh and mode == "not-ready")
            self._json({"ready": ready, "db_ok": True, "device_fresh": False})
            return
        if path == "/api/v1/status":
            schema = 4 if mode == "numeric" else "4"
            db_ok = True
            source_mode = "mqtt"
            if fresh and mode == "upgrade":
                schema = "5"
            elif fresh and mode == "regress":
                schema = "3"
            elif fresh and mode == "db-down":
                db_ok = False
            elif fresh and mode == "bad-mode":
                source_mode = "poll"
            self._json({
                "db_ok": db_ok,
                "schema_version": schema,
                "source_mode": source_mode,
                "device_fresh": False,
            })
            return
        self._json({"error": "not found"}, 404)

    def _json(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        return


class DockhandHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path != f"/api/stacks/{self.server.stack_name}/deploy":
            self._json({"success": False, "error": "unexpected path"}, 404)
            return
        if parse_qs(parsed.query).get("env") != [str(self.server.env_id)]:
            self._json({"success": False, "error": "unexpected env"}, 400)
            return
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length)
        if self.headers.get("Authorization", "") != f"Bearer {self.server.token}":
            self._json({"success": False, "error": "unauthorized"}, 401)
            return
        try:
            payload = json.loads(raw.decode())
        except json.JSONDecodeError:
            self._json({"success": False, "error": "bad json"}, 400)
            return
        if payload != {"pull": False, "build": False, "forceRecreate": True}:
            self._json({"success": False, "error": "unexpected body"}, 400)
            return
        self.server.posts.append(payload)
        state = Path(self.server.state_file)
        state.write_text("new" if len(self.server.posts) == 1 else "old", encoding="utf-8")
        self._json({"success": True})

    def _json(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        return


class DeployScriptTests(unittest.TestCase):
    def test_help_and_argument_errors(self):
        env = {"PATH": "/usr/bin:/bin"}
        help_run = subprocess.run(
            ["bash", str(SCRIPT), "--help"],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertEqual(help_run.returncode, 0)
        self.assertIn("--dry-run", help_run.stdout)
        self.assertIn("Dockhand", help_run.stdout)
        self.assertIn("docker compose from /opt", help_run.stdout)

        missing = subprocess.run(
            ["bash", str(SCRIPT)],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertEqual(missing.returncode, 2)

        unknown = subprocess.run(
            ["bash", str(SCRIPT), "--apply", SHA],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertNotEqual(unknown.returncode, 0)
        self.assertIn("unknown option", unknown.stderr)

        bad = subprocess.run(
            ["bash", str(SCRIPT), "not-a-sha"],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("hex", bad.stderr)

    def test_script_refuses_compose_volume_removal_and_prune(self):
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertIn('die "refusing docker compose; this stack is managed by Dockhand"', text)
        self.assertIn('die "refusing docker volume rm"', text)
        self.assertIn('die "refusing docker prune"', text)
        # Help text and those refusals name the operations. Nothing invokes them.
        for line in text.splitlines():
            code = line.split("#", 1)[0].strip()
            self.assertFalse(code.startswith("docker compose"))
            self.assertFalse(code.startswith("docker volume"))
            self.assertNotRegex(code, r"^docker\s+\S+\s+prune\b")

    def test_loopback_health_base_is_rejected(self):
        env = os.environ.copy()
        env["HEALTH_BASE"] = "http://127.0.0.1:8095"
        run = subprocess.run(
            ["bash", str(SCRIPT), SHA],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("not reachable on CT105", run.stderr)
        self.assertIn("http://192.168.86.5:8095", run.stderr)

    def test_example_publish_address_is_rejected(self):
        env = os.environ.copy()
        env["HEALTH_BASE"] = "http://192.168.86.20:8095"
        run = subprocess.run(
            ["bash", str(SCRIPT), SHA],
            check=False, capture_output=True, text=True, env=env,
        )
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("192.168.86.20", run.stderr)
        self.assertIn("CT105 is 192.168.86.5", run.stderr)

    def test_same_schema_deploys(self):
        result = self._deploy("same")
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("schema 4 >= 4", result.output)
        self.assertIn("4 -> 4", result.output)
        self.assertIn("source_mode=mqtt", result.output)
        self.assertIn("Dockhand deploy: ok", result.output)
        self.assertEqual(result.posts, 1)
        self._assert_backup_artifacts(result)
        self._assert_safe_docker(result)
        self._assert_image_tags(result, rolled_back=False)
        self.assertIn(f"current source: {result.paths['old']}", result.output)
        self.assertNotIn("using newest source directory", result.output)

    def test_current_source_wins_over_a_newer_tree(self):
        result = self._deploy("same", decoy_newer=True)
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn(f"current source: {result.paths['old']}", result.output)
        self.assertNotIn("using newest source directory", result.output)
        self._assert_backup_artifacts(result)
        archive = result.paths["backups"] / f"src.pre-{SHA}.tgz"
        with tarfile.open(fileobj=io.BytesIO(self._read_bytes(archive)), mode="r:gz") as tar:
            names = tar.getnames()
        self.assertTrue(any(name.endswith("readme.txt") for name in names))
        self.assertFalse(any(name.endswith("newer-only.txt") for name in names))

    def test_newer_schema_deploys(self):
        result = self._deploy("upgrade", wrapped=False)
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("schema 5 >= 4", result.output)
        self.assertIn("4 -> 5", result.output)
        self.assertEqual(result.posts, 1)
        self._assert_safe_docker(result)

    def test_numeric_schema_deploys(self):
        result = self._deploy("numeric")
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("4 -> 4", result.output)
        self.assertEqual(result.posts, 1)

    def test_older_schema_rolls_the_image_back_without_restoring_the_database(self):
        result = self._deploy("regress")
        self.assertEqual(result.returncode, 1, result.output)
        self.assertIn("schema 3 is older than EXPECTED_SCHEMA 4", result.output)
        self.assertIn("rollback health ok", result.output)
        self.assertIn("Database restore is not applied", result.output)
        self.assertEqual(result.posts, 2)
        self._assert_image_tags(result, rolled_back=True)
        self._assert_safe_docker(result)
        self._assert_backup_artifacts(result)

    def test_schema_older_than_previous_rolls_back(self):
        result = self._deploy("same", previous_schema="5")
        self.assertEqual(result.returncode, 1, result.output)
        self.assertIn("schema 4 is older than the previous schema 5", result.output)
        # The rolled-back process still reports schema 4, which is below the
        # baseline this test forced, so the second health check fails too.
        self.assertIn("rollback health failed", result.output)
        self.assertEqual(result.posts, 2)
        self._assert_safe_docker(result)

    def test_db_ok_false_rolls_back(self):
        result = self._deploy("db-down")
        self.assertEqual(result.returncode, 1, result.output)
        self.assertIn("status db_ok is not true", result.output)
        self.assertIn("rollback health ok", result.output)
        self.assertEqual(result.posts, 2)
        self._assert_safe_docker(result)

    def test_ready_false_rolls_back(self):
        result = self._deploy("not-ready")
        self.assertEqual(result.returncode, 1, result.output)
        self.assertIn("readyz ready is not true", result.output)
        self.assertEqual(result.posts, 2)
        self._assert_safe_docker(result)

    def test_bad_source_mode_rolls_back(self):
        result = self._deploy("bad-mode")
        self.assertEqual(result.returncode, 1, result.output)
        self.assertIn("status source_mode is 'poll', expected 'mqtt'", result.output)
        self.assertIn("rollback health ok", result.output)
        self.assertEqual(result.posts, 2)
        self._assert_safe_docker(result)

    def test_existing_pre_tag_is_still_refreshed_from_local(self):
        pre = f"neurio-lan-collector:pre-{SHA}"
        result = self._deploy("same", extra_tags=[pre, "neurio-lan-collector:rollback"])
        self.assertEqual(result.returncode, 0, result.output)
        tags = [argv for argv in result.invocations if argv and argv[0] == "tag"]
        self.assertEqual(tags[0][1:], ["neurio-lan-collector:local", "neurio-lan-collector:rollback"])
        self.assertEqual(tags[1][1:], ["neurio-lan-collector:local", pre])
        self.assertNotIn("keeping existing rollback tag", result.output)

    def test_dry_run_writes_nothing(self):
        result = self._deploy("same", dry_run=True)
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("DRY-RUN:", result.output)
        self.assertIn("forceRecreate", result.output)
        self.assertIn("skipped (dry-run)", result.output)
        self.assertNotIn("docker compose", result.output)
        self.assertFalse(result.paths["new"].exists())
        self.assertEqual(self._names(result.paths["backups"]), [])
        self.assertFalse(any(
            argv and argv[0] in {"tag", "build", "run", "exec", "compose"}
            for argv in result.invocations
        ))
        self.assertEqual(result.posts, 0)
        self._assert_safe_docker(result)

    def _deploy(
        self,
        mode,
        wrapped=True,
        dry_run=False,
        extra_tags=(),
        previous_schema=None,
        decoy_newer=False,
    ):
        tmp = Path(tempfile.mkdtemp(prefix="neurio-deploy-"))
        self.addCleanup(lambda: subprocess.run(
            ["sudo", "-n", "rm", "-rf", str(tmp)] if os.geteuid() != 0 else ["rm", "-rf", str(tmp)],
            check=False,
        ))
        app = tmp / "opt"
        old = app / "source-old"
        data = app / "data"
        backups = app / "backups"
        new = app / f"source-{SHA}"
        old.mkdir(parents=True)
        data.mkdir()
        backups.mkdir()
        self._sqlite(data / "neurio.sqlite", "4")
        (old / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
        (old / "compose.mqtt.yml").write_text("name: neurio-lan-collector\n", encoding="utf-8")
        (old / "readme.txt").write_text("keep\n", encoding="utf-8")
        (old / "mqtt_password").write_text("do-not-archive\n", encoding="utf-8")
        override = (
            "services:\n"
            "  neurio-recorder:\n"
            "    environment:\n"
            "      NEURIO_CLIENT_SECRET_FILE: /run/secrets/neurio_client_secret\n"
            "    volumes:\n"
            f"      - /opt/neurio-recorder/secrets/{CANARY_OVERRIDE}:/run/secrets/neurio_client_secret:ro\n"
        )
        (old / "compose.cloud.override.yml").write_text(override, encoding="utf-8")
        (old / ".env").write_text(
            "\n".join([
                "PUBLISH_ADDRESS=192.168.86.5",
                f"DATA_HOST_PATH={data}",
                f"BACKUP_HOST_PATH={backups}",
                "MQTT_USERNAME=neurio",
                f"NEURIO_CLIENT_SECRET={CANARY_SECRET}",
            ]) + "\n",
            encoding="utf-8",
        )
        if decoy_newer:
            newer = app / "source-newer"
            newer.mkdir()
            (newer / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
            (newer / "newer-only.txt").write_text("do-not-archive-this-tree\n", encoding="utf-8")
            now = time.time()
            os.utime(old, (now - 100, now - 100))
            os.utime(newer, (now + 100, now + 100))
        tarball = tmp / "src.tgz"
        self._tarball(tarball, wrapped)

        bin_dir = tmp / "bin"
        bin_dir.mkdir()
        docker = bin_dir / "docker"
        docker.write_text(FAKE_DOCKER, encoding="utf-8")
        docker.chmod(0o755)
        log_path = tmp / "docker.log"
        tags_path = tmp / "tags.json"
        state_path = tmp / "state"
        state_path.write_text("old", encoding="utf-8")
        tags_path.write_text(json.dumps(["neurio-lan-collector:local", *extra_tags]))
        token_file = tmp / "dockhand-token"
        token_file.write_text(CANARY_TOKEN + "\n", encoding="utf-8")
        token_file.chmod(0o600)

        server = None
        dockhand = None
        if mode is not None:
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.mode = mode
            server.state_file = str(state_path)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(server.shutdown)
            self.addCleanup(server.server_close)
            port = server.server_address[1]
            self._wait_port(port)
            base = f"http://127.0.0.1:{port}"
        else:
            base = None

        if not dry_run:
            dockhand = ThreadingHTTPServer(("127.0.0.1", 0), DockhandHandler)
            dockhand.stack_name = "neurio-lan-collector"
            dockhand.env_id = 1
            dockhand.token = CANARY_TOKEN
            dockhand.state_file = str(state_path)
            dockhand.posts = []
            thread = threading.Thread(target=dockhand.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(dockhand.shutdown)
            self.addCleanup(dockhand.server_close)
            dport = dockhand.server_address[1]
            self._wait_port(dport)
            dockhand_url = f"http://127.0.0.1:{dport}"
        else:
            dockhand_url = None

        env = os.environ.copy()
        env["PATH"] = str(bin_dir) + os.pathsep + env.get("PATH", "")
        env["APP_DIR"] = str(app)
        env["DATA_DIR"] = str(data)
        env["DB_PATH"] = str(data / "neurio.sqlite")
        env["LOCK_PATH"] = str(data / "collector.lock")
        env["BACKUP_DIR"] = str(backups)
        env["CURRENT_SOURCE"] = str(old)
        env["SOURCE_TARBALL"] = str(tarball)
        env["HEALTH_WAIT_SECONDS"] = "0"
        env["HEALTH_INTERVAL_SECONDS"] = "0"
        env["HEALTH_CURL_MAX_TIME"] = "2"
        env["GITHUB_TOKEN"] = CANARY_TOKEN
        env["FAKE_DOCKER_LOG"] = str(log_path)
        env["FAKE_TAGS_FILE"] = str(tags_path)
        env["FAKE_STATE_FILE"] = str(state_path)
        env["FAKE_OLD_DIR"] = str(old)
        env["FAKE_NEW_DIR"] = str(new)
        env["FAKE_BACKUP_DIR"] = str(backups)
        env["DOCKHAND_TOKEN_FILE"] = str(token_file)
        env["TMPDIR"] = str(tmp)
        if previous_schema is not None:
            env["PREVIOUS_SCHEMA"] = previous_schema
        else:
            env.pop("PREVIOUS_SCHEMA", None)
        if base:
            env["HEALTH_BASE"] = base
        else:
            env.pop("HEALTH_BASE", None)
        if dockhand_url:
            env["DOCKHAND_URL"] = dockhand_url
        else:
            env.pop("DOCKHAND_URL", None)
        env.pop("PUBLISH_ADDRESS", None)
        env.pop("GH_TOKEN", None)

        args = ["bash", str(SCRIPT)]
        if dry_run:
            args.append("--dry-run")
        args.append(SHA)
        completed = subprocess.run(
            self._command(args, env, as_root=not dry_run),
            check=False, capture_output=True, text=True,
            env=None if (not dry_run and os.geteuid() != 0) else env,
        )
        output = completed.stdout + completed.stderr
        invocations = []
        if log_path.is_file() or self._exists(log_path):
            text = self._read_text(log_path)
            invocations = [json.loads(line) for line in text.splitlines() if line]
        completed.output = output
        completed.invocations = invocations
        completed.posts = len(dockhand.posts) if dockhand is not None else 0
        completed.paths = {"app": app, "old": old, "new": new, "data": data, "backups": backups}
        for canary in (CANARY_SECRET, CANARY_OVERRIDE, CANARY_TOKEN):
            self.assertNotIn(canary, output)
        return completed

    def _command(self, args, env, as_root):
        if not as_root or os.geteuid() == 0:
            return args
        if not _sudo_available():
            self.skipTest("live deploy.sh requires root or passwordless sudo")
        cmd = ["sudo", "-n", "env"]
        for key, value in env.items():
            if key in _ENV_KEYS or key.startswith("FAKE_"):
                cmd.append(f"{key}={value}")
        cmd.extend(args)
        return cmd

    def _assert_safe_docker(self, result):
        for argv in result.invocations:
            self.assertNotEqual(argv[:1], ["compose"])
            self.assertNotIn("down", argv)
            self.assertNotIn("prune", argv)
            self.assertNotIn("restore", argv)
            self.assertNotIn("rm", argv)
        self.assertNotIn("docker compose", result.output)

    def _assert_image_tags(self, result, rolled_back):
        tags = [argv for argv in result.invocations if argv and argv[0] == "tag"]
        self.assertGreaterEqual(len(tags), 2)
        self.assertEqual(tags[0][1:], [
            "neurio-lan-collector:local",
            "neurio-lan-collector:rollback",
        ])
        self.assertEqual(tags[1][1:], [
            "neurio-lan-collector:local",
            f"neurio-lan-collector:pre-{SHA}",
        ])
        builds = [argv for argv in result.invocations if argv and argv[0] == "build"]
        self.assertEqual(len(builds), 1)
        self.assertIn(f"neurio-lan-collector:{SHA}", builds[0])
        self.assertIn("neurio-lan-collector:local", builds[0])
        if rolled_back:
            self.assertEqual(tags[-1][1:], [
                "neurio-lan-collector:rollback",
                "neurio-lan-collector:local",
            ])

    def _assert_backup_artifacts(self, result):
        backups = result.paths["backups"]
        names = self._names(backups)
        sqlite_files = [
            name for name in names
            if name.startswith(f"neurio-pre-{SHA}-") and name.endswith(".sqlite")
        ]
        self.assertEqual(sqlite_files, [sqlite_files[0]] if sqlite_files else [])
        self.assertEqual(len(sqlite_files), 1)
        backup_name = sqlite_files[0]
        self.assertRegex(backup_name, rf"^neurio-pre-{SHA}-\d{{8}}T\d{{6}}Z\.sqlite$")
        backup = backups / backup_name
        self.assertEqual(self._mode(backup), 0o600)
        digest = hashlib.sha256(self._read_bytes(backup)).hexdigest()
        self.assertIn(digest, result.output)
        archives = [name for name in names if name == f"src.pre-{SHA}.tgz"]
        self.assertEqual(archives, [f"src.pre-{SHA}.tgz"])
        archive = backups / archives[0]
        self.assertEqual(self._mode(archive), 0o600)
        with tarfile.open(fileobj=io.BytesIO(self._read_bytes(archive)), mode="r:gz") as tar:
            tar_names = tar.getnames()
        self.assertTrue(any(name.endswith("readme.txt") for name in tar_names))
        self.assertFalse(any(name == ".env" or name.endswith("/.env") for name in tar_names))
        self.assertFalse(any("password" in name or "token" in name or "secret" in name for name in tar_names))
        self.assertFalse(any(name.startswith(".env.pre-") for name in names))
        self.assertTrue((result.paths["new"] / "Dockerfile").is_file())
        self.assertFalse((result.paths["new"] / ".env").exists())
        self.assertFalse((result.paths["new"] / "compose.cloud.override.yml").exists())
        execs = [argv for argv in result.invocations if argv and argv[0] == "exec"]
        joined = [" ".join(argv) for argv in execs]
        self.assertTrue(any("10001:10001" in text and " backup " in f" {text} " for text in joined))
        self.assertTrue(any("verify-backup" in text for text in joined))
        self.assertFalse(any(argv and argv[0] == "run" for argv in result.invocations))

    def _names(self, directory):
        try:
            return sorted(path.name for path in directory.iterdir())
        except PermissionError:
            out = subprocess.check_output(
                ["sudo", "-n", "find", str(directory), "-mindepth", "1", "-maxdepth", "1", "-printf", "%f\\n"],
                text=True,
            )
            return sorted(line for line in out.splitlines() if line)

    def _mode(self, path):
        try:
            return stat.S_IMODE(path.stat().st_mode)
        except PermissionError:
            out = subprocess.check_output(
                ["sudo", "-n", "stat", "-c", "%a", str(path)],
                text=True,
            )
            return int(out.strip(), 8)

    def _read_bytes(self, path):
        try:
            return path.read_bytes()
        except PermissionError:
            return subprocess.check_output(["sudo", "-n", "cat", str(path)])

    def _read_text(self, path):
        try:
            return path.read_text(encoding="utf-8")
        except PermissionError:
            return subprocess.check_output(["sudo", "-n", "cat", str(path)], text=True)

    def _exists(self, path):
        if path.exists():
            return True
        if os.geteuid() == 0 or not _sudo_available():
            return False
        probe = subprocess.run(
            ["sudo", "-n", "test", "-e", str(path)],
            check=False,
        )
        return probe.returncode == 0

    def _sqlite(self, path, version):
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute(
            "INSERT INTO meta(key, value) VALUES('schema_version', ?)",
            (version,),
        )
        conn.commit()
        conn.close()

    def _tarball(self, path, wrapped):
        prefix = f"neurio-recorder-{SHA}/" if wrapped else ""
        files = {
            prefix + "Dockerfile": "FROM scratch\n",
            prefix + "compose.mqtt.yml": "name: neurio-lan-collector\n",
            prefix + "src/neurio_collector/__init__.py": "",
        }
        with tarfile.open(path, "w:gz") as tar:
            for name, text in files.items():
                data = text.encode()
                info = tarfile.TarInfo(name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))

    def _wait_port(self, port):
        deadline = time.time() + 2
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    return
            except OSError:
                time.sleep(0.02)
        self.fail(f"server did not listen on {port}")


if __name__ == "__main__":
    unittest.main()
