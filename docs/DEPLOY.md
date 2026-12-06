# Deploy neurio-recorder on CT105

`scripts/deploy.sh <sha>` runs as root on the CT105 Docker host (`docker.lan`, `192.168.86.5`). On 2026-12-06 the service moved to a Dockhand git stack. The compose file for that stack lives in `loucks1/DockhandStacks`. It runs `neurio-lan-collector:local` and does not build.

The script fetches that commit, keeps a rollback image and a consistent SQLite backup, builds `neurio-lan-collector:<sha>` and `:local`, then recreates the stack through the Dockhand API. If health checks fail, it points `:local` back at `:rollback` and redeploys. It does not restore the database.

The live compose files on the host were renamed `*.pre-dockhand`. The script does not run `docker compose` from `/opt`.

CI does not deploy to CT105. `tests/test_deploy_script.py` runs the script against local fakes. Review a change, then run it on the host, or pass `--dry-run` first.

## Usage

```sh
scripts/deploy.sh --help
scripts/deploy.sh --dry-run <sha>
scripts/deploy.sh <sha>
```

`<sha>` is a 7–40 character git commit id. A full id is used as-is. A short id is resolved through the GitHub API, or through `GIT_CLONE` when that is set. The repository is `loucks1/neurio-recorder`.

The script does not depend on the current working directory. A later run can use `/opt/neurio-recorder/source-<sha>/scripts/deploy.sh`.

`--dry-run` resolves the commit and prints the actions. It does not fetch, back up, build, tag, or redeploy, and it does not need root.

## What it does

1. Uses the newest `/opt/neurio-recorder/source-*` directory that contains a `Dockerfile`. `--help` lists `CURRENT_SOURCE`, but the script sets `CURRENT_SOURCE=""` before that lookup, so a value in the environment is not used.
2. Reads the live schema from `GET /api/v1/status`. If that request fails and the database file exists, it reads `schema_version` in read-only mode and does not migrate it. If the database exists and neither read works, the script stops.
3. Fetches the commit into `/opt/neurio-recorder/source-<sha>` from a GitHub tarball, with a shallow `git fetch` of that commit if the tarball fails. `SOURCE_TARBALL` or `GIT_CLONE` replaces that download. An existing complete tree for the same commit is reused and is not deleted.
4. Tags `neurio-lan-collector:local` as `neurio-lan-collector:rollback` and `neurio-lan-collector:pre-<sha>`. There is no deploy without a `:local` image to roll back to.
5. Archives the current source tree to `/opt/neurio-recorder/backups/src.pre-<sha>.tgz` (mode `0600`). The archive leaves out `.git`, `.env`, SQLite files, and filenames containing `secret`, `password`, or `token`.
6. Runs `python -m neurio_collector backup` and then `verify-backup` as uid/gid `10001:10001`. When the recorder container is running, that is `docker exec` into `neurio-lan-collector-neurio-recorder-1`. Otherwise it runs the `:rollback` image (or `:local` if `:rollback` is not present yet) with the data and backup directories mounted. The copy is `/opt/neurio-recorder/backups/neurio-pre-<sha>-<UTCts>.sqlite`. The script prints its sha256 and does not overwrite an existing backup name.
7. Builds `neurio-lan-collector:<sha>` and tags it `neurio-lan-collector:local`. The build context is the new source directory.
8. Recreates the Dockhand stack with `POST /api/stacks/neurio-lan-collector/deploy?env=1` and body `{"pull":false,"build":false,"forceRecreate":true}`. The token is read from `/root/.dockhand-token`. `POST /api/git/stacks/{id}/deploy` is not used: that endpoint has no body, and this stack has `forceRedeploy=false`, so an unchanged compose file may not recreate the container.
9. For up to 90 seconds, checks `GET /healthz`, `GET /readyz` (`ready` and `db_ok`), and `GET /api/v1/status` (`db_ok`, `source_mode=mqtt`, and `schema_version` an integer at least `EXPECTED_SCHEMA` and at least the schema from step 2). A stale hourly feed does not fail the deploy.
10. On a failed check, tags `:rollback` back to `:local`, redeploys through Dockhand, and checks health again. It does not restore the database.

The script never removes volumes, never runs `docker compose`, never deletes backups, and never deletes unused images. A backup name that already exists gets a numeric suffix. Temp files used for the source download are removed. Backup files are not.

## Health URL

The default `HEALTH_BASE` is `http://192.168.86.5:8095`. The stack publishes `192.168.86.5:8095` only. `http://127.0.0.1:8095` is rejected because that address is not reachable on the CT105 host. `192.168.86.20` is rejected because it is only the old compose example.

The process inside the container binds `0.0.0.0:8095`, so the image healthcheck can use `http://127.0.0.1:8095` from inside the container network namespace. That is not the URL this script uses from the host.

## Rollback

Image rollback is automatic after a failed health check. The summary prints the same steps:

```sh
docker tag neurio-lan-collector:rollback neurio-lan-collector:local
```

Then `POST` `{DOCKHAND_URL}/api/stacks/neurio-lan-collector/deploy?env=1` with `{"pull":false,"build":false,"forceRecreate":true}`.

Database restore is not applied. Never `compose down -v`. Never delete backups.

## Environment

| Variable | Default |
|---|---|
| `APP_DIR` | `/opt/neurio-recorder` |
| `DATA_DIR` | `$APP_DIR/data` |
| `DB_PATH` | `$DATA_DIR/neurio.sqlite` |
| `LOCK_PATH` | `$DATA_DIR/collector.lock` |
| `BACKUP_DIR` | `$APP_DIR/backups` |
| `SERVICE` | `neurio-recorder` |
| `CONTAINER_NAME` | `neurio-lan-collector-neurio-recorder-1` |
| `CONTAINER_USER` | `10001:10001` |
| `IMAGE_NAME` | `neurio-lan-collector` |
| `HEALTH_BASE` | `http://192.168.86.5:8095` |
| `HEALTH_WAIT_SECONDS` | `90` |
| `HEALTH_INTERVAL_SECONDS` | `5` |
| `HEALTH_CURL_MAX_TIME` | `10` |
| `EXPECTED_SCHEMA` | `4` (minimum; also compared with the live schema) |
| `EXPECTED_SOURCE_MODE` | `mqtt` |
| `PREVIOUS_SCHEMA` | empty; read from the live service or the database |
| `GITHUB_REPO` | `loucks1/neurio-recorder` |
| `GITHUB_TOKEN` or `GH_TOKEN` | optional; sent only as a curl `Authorization` header |
| `GIT_CLONE` | optional existing git checkout |
| `SOURCE_TARBALL` | optional archive of the commit |
| `CURRENT_SOURCE` | listed in `--help`; cleared before the lookup, so the newest `$APP_DIR/source-*` is used |
| `DOCKHAND_URL` | `http://127.0.0.1:36474` |
| `DOCKHAND_TOKEN_FILE` | `/root/.dockhand-token` |
| `DOCKHAND_ENV_ID` | `1` |
| `DOCKHAND_STACK_NAME` | `neurio-lan-collector` |
| `DOCKHAND_TIMEOUT_SECONDS` | `180` |

`DB_PATH` and `LOCK_PATH` have to live directly in `DATA_DIR`. When the script runs as root it sets `BACKUP_DIR` to owner `10001:10001` and mode `0750`. It does not change ownership of the data directory.

## CI

`.github/workflows/ci.yml` runs `python -m unittest discover -s tests` with Python 3.12, the version in the `Dockerfile` and in `requires-python`, on pull requests and on pushes to `main`. That includes `tests/test_deploy_script.py`. A second job runs shellcheck 0.10.0 on `scripts/`.
