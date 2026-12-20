# Kloud Kart live scoreboard (Lab 5B)

A streaming job reads the shop's event files as they land, sets bad lines aside with a reason, stores each event once in PostgreSQL, and keeps a per-minute scoreboard of views, cart adds, checkouts and purchases by category. A freshness alert emails when the scoreboard falls behind.

## Prerequisites and checks

Use Bash on Ubuntu with Git, Python 3 and Docker Compose. Install the host checker in a virtual environment: `python3 -m venv .venv && . .venv/bin/activate && python3 -m pip install -r requirements-dev.txt`. Ubuntu refuses a system-wide pip install, so the environment is needed, and `.venv/` is ignored by Git. `bash run_all.sh check` needs it: `ruff: command not found` means the environment is not active. The [Spark image](spark/Dockerfile) provides Spark 4.1.3 and psycopg 3.3.6 for the job. The CSV path needs no host Spark installation. The versions the image provides are recorded in `requirements-image.txt`; that file is a record, not something to install on the host.

Run `bash run_all.sh check` for project lint, shell syntax, fixture integrity, alert rules and benchmark guards. With the services ready and the writer stopped, `bash run_all.sh integration` runs those checks and then the pipeline tests. The supplied event generator is unchanged and can be checked separately with `ruff check event_generator.py` and `ruff format --check event_generator.py`.

For shutdown, follow A5 in the [runbook](runbook.md), stop the separate alert monitor if running, then use `docker compose stop` to retain the data. After step 6, `docker compose stop` can show the Spark container exiting with code 137: Docker ends it after a 10-second wait. The data is kept.

Read the [findings](data_findings.md), [client memo](client_memo.md), [improvement](improvement.md), [latency report](latency_report.md) and [runbook](runbook.md).

## Tested on

Ubuntu on WSL, Python 3.14.4 on the host, Python 3.10.12 in the job container and Ruff 0.17.8. Only Python 3.14.4 was tested on the host and no minimum version has been established; `.python-version` records the tested one, and plain `python3` ignores it. The Dockerfile installs psycopg with the binary package pinned to 3.3.6. The folder generator uses the standard library. The supplied generator remains unchanged.

On 18 December, [12 scenarios and 96 assertions passed](evidence/pipeline/tests_20261218T131816Z.txt). Separately, [17 benchmark checks passed](evidence/benchmark/guards_20261218T111711Z.txt). These are local results. The earlier simulated clean checkout covered 69 assertions.

Setup timings from one clean-clone run on this machine, with the Spark image already built, so not a cold-build time: step 4 about 3 minutes (the feed), step 7 about 6.5 minutes, `bash run_all.sh integration` about 5.5 minutes.

Clean-clone runs on 20 December, each in a new folder cloned from `main`. Commit `e2640e1` ran steps 1 to 7 and both `run_all.sh` modes and passed, after two workarounds for the `landing/` and `checkpoints/` folders that the README now removes ([record](evidence/pipeline/clean_clone_e2640e1_20261220.md)). Commit `ec67017` ran steps 1 to 6 and `run_all.sh check` and passed with no workaround except the folder name in the `cd` line ([record](evidence/pipeline/clean_clone_ec67017_20261220.md)). Neither run covered step 8, the alert profile or a cold image build, and the second did not repeat step 7. Commits after `ec67017` change documentation and evidence only, except for hygiene fixes in three test scripts: a timestamped test database name and named mail settings in `tests/check_completed_alert.sh`, a rate variable in `tests/check_runbook_pair.sh`, and a comment in `tests/check_benchmark_guards.sh`. I re-ran those three tests in the original checkout and all passed, including the alert test with the alerts profile ([result](evidence/pipeline/hygiene_rerun_20261220.txt)). That re-run was not a clean clone.

The queue-swap stretch (section "Stretch: queue swap") ran on 20 December in the original checkout, not in a clean clone, with the broker started for those runs only and stopped afterwards ([evidence index](evidence/kafka/README.md)).

To check the monitor, run `python3 evidence/alert/rule_check.py` offline. With db, spark and Mailpit running, use `bash tests/check_completed_alert.sh`. The [completed-file test](evidence/alert/completed_alert_20261218T105455Z.txt) used synthetic timestamps. A 35 s ledger delay triggered an email with zero files waiting. Two healthy checks cleared it. The [offline test](evidence/alert/rule_regression_20261218T105455Z.txt) covers retries and read failures. A ledger timestamp is recorded just before commit, so it can underestimate time to visibility.

## Versions and limits

| Part | Version | Limit |
|---|---|---|
| Spark (`spark/Dockerfile`, image `apache/spark:4.1.3-scala2.13-java17-python3-ubuntu`) | 4.1.3, Scala 2.13, Java 17 | container 2 CPU / 4 GB, driver 2 GB (`SPARK_CPUS`, `SPARK_MEM_LIMIT`, `SPARK_DRIVER_MEMORY`) |
| PostgreSQL JDBC driver | 42.7.13 | |
| PostgreSQL (`postgres:16`) | 16 (the server measured here was 16.16) | none set by the supplied compose |
| Mail catcher (alerts profile, `axllent/mailpit:v1.31.3`) | 1.31.3 | 0.5 CPU / 256 MB |

The supplied compose also defines a Redpanda service (`redpandadata/redpanda:v26.2.3`, 1 CPU / 1.5 GB) under the `kafka` profile, for the stretch task. Only the queue-swap stretch uses it (section "Stretch: queue swap"); the folder path and every measurement ran with it stopped.

**Supplied compose file, unchanged.** The supplied `docker-compose.yml` uses the floating tag `postgres:16` and publishes the PostgreSQL, Spark UI and Mailpit ports on all network interfaces. I left both as supplied. It is meant for a single local machine, so do not run it on a shared or public network: the database password is the only protection. For any other deployment, pin the full image tag and publish the ports on `127.0.0.1` only. On 20 Dec 2026 the local `postgres:16` image was PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1), created 2026-12-16, digest `sha256:a58e0deb74f7f4e9241cabc21dc18b9ba9d1e6d311fe099edbfd52fc8692c811`, read with `docker image inspect`. I did not record the digest during earlier runs, so I cannot show that every run used this exact image. To pin it in your own copy of the compose file, use `postgres:16.16` or that digest.

**Known gate differences.** The supplied `event_generator.py` and `docker-compose.yml` are unchanged on purpose, and evidence scripts and files are kept as they ran. The submission checker reports the following, and I accepted each:

- **Supplied files.** The checker's findings on the generator (ruff) and on the compose file (ports, bind mounts, the `$` in the healthcheck, limits) are not fixed.
- **Measurement files.** Two 1.1 MB files are raw evidence and stay in the repository.
- **File names.** The brief names `runbook.md`, `postmortem.md` and `latency_report.md`, so the checker's `runbooks/recovery.md`, `postmortems/` and measurement-file names do not apply.
- **Hash digests.** Digests in old test logs match the checker's key pattern but are content fingerprints, not secrets.
- **Commit `44fa0de`.** It shows the one-line command that sets both passwords from a variable. It contains no password value, and a scan of the tree and of all history for the value in `.env` found nothing.
- **Kafka client.** The supplied generator imports a Kafka client only for its stretch option. The folder path uses the standard library, and both clean-clone runs ran it without that client.
- **Full-history path.** The checker's question about a full-history path does not apply: the README's only feed is the 3-minute `cohort_1` run, and the clean-clone records state which steps were run.

The limits are the supplied ones. Changing one needs an ADR and a note in `latency_report.md`.

Documentation is pinned to these versions:

- [Spark 4.1.3 Structured Streaming](https://spark.apache.org/docs/4.1.3/structured-streaming-programming-guide.html)
- [PostgreSQL 16](https://www.postgresql.org/docs/16/index.html)
- [Spark 4.1.3 Kafka integration](https://spark.apache.org/docs/4.1.3/streaming/structured-streaming-kafka-integration.html) and [Redpanda 26.2 topic properties](https://docs.redpanda.com/streaming/26.2/reference/properties/topic-properties/), for the stretch only

## What you need

- Linux or WSL, with the repository on the Linux filesystem (not `/mnt/c`).
- Docker with Compose.
- `python3` on the host, for the feed generator and the checking tools. Host tools use the standard library only.
- Ports 5432 (database) and 4040 (Spark UI) free for steps 1 to 7, and 8025 and 1025 for the alert inbox. Stop any other stack that uses them first.
- Only one copy of this project can run at a time: the supplied compose gives the database a fixed container name.

## Reproduce from a fresh clone

### 1. Settings

```bash
cd kloudkart-live-05b          # or the folder you cloned into, if you gave it another name
cp .env.example .env
mkdir -p landing checkpoints
chmod a+rwx checkpoints
```

Create both folders now, before the first `docker compose up`. If Docker creates them it makes them owned by root: the generator then cannot write to `landing/` and the job cannot write to `checkpoints/`. The job runs as a non-root user inside the container and writes to `checkpoints/`, which is why that folder must be writable. Both folders are ignored by Git.

If you already ran `docker compose up` without these folders, they belong to root. Fix them from inside the container (the same fix as in the clean-clone run):

```bash
docker compose exec -T -u root spark chown "$(id -u):$(id -g)" /opt/kloudkart/landing
docker compose exec -T -u root spark chown 185:185 /opt/kloudkart/checkpoints
```

Open `.env` in an editor and set `POSTGRES_PASSWORD` and `PGPASSWORD` to the same value of your choice. `.env` is ignored by Git (`git check-ignore -v .env` shows the rule). Never commit it, paste it, or put the value in code. The code reads credentials from the `PG*` environment variables only.

To set both without opening an editor or printing the value:

```bash
pw=$(openssl rand -hex 16); sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$pw/; s/^PGPASSWORD=.*/PGPASSWORD=$pw/" .env; unset pw
```

### 2. Start the stack

```bash
docker compose up -d --build
docker compose ps            # db and spark running
```

### 3. Create the tables, in order

`sql/001` to `sql/006` are re-runnable:

| File | Creates |
|---|---|
| `sql/001_schema.sql` | Events, quarantine, batch ledger, scoreboard, late-arrival log |
| `sql/002_product_category.sql` | The product list |
| `sql/003_staging.sql` | The staging table |
| `sql/004_extra_column.sql` | The 13th-column field |
| `sql/005_ingested_files.sql` | The file ledger that the alert reads |
| `sql/006_missing_event_id.sql` | Missing-ID counter and reconciliation view |

```bash
for f in sql/0*.sql; do docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -q -f - < "$f"; done
```

**Upgrading a database that already holds data.** Stop writers before applying 006. Check existing raw IDs first with the read-only query in the migration. If it returns rows, preserve the old database and replay retained inputs into a fresh pair for comparison before cutover. The migration leaves history untouched. Empty IDs and IDs made entirely of ASCII whitespace go to quarantine before they can claim a content signature. The existing policy still holds a second ID with the same session, product, event type and second for review, even when quantities differ. Confirm genuine repeat purchases with Finance.

### 4. Start the job, then the feed

```bash
LOG=evidence/job_logs/job_$(date -u +%Y%m%dT%H%M%SZ).log; mkdir -p evidence/job_logs
nohup docker compose exec -T spark bash -c 'spark-submit /opt/kloudkart/jobs/stream_events.py; echo "exit=$?"' > "$LOG" 2>&1 < /dev/null &
python3 event_generator.py --cohort cohort_1 --out ./landing --minutes 3
grep -E '^(started|batch)' "$LOG" | tail -3
```

This is the same as runbook blocks A1 to A4. The job reads `./landing` every 5 s. Landed files are read-only evidence: never edit, rename or delete them.

The feed takes 3 minutes. A working job prints `started:` and `batch N:` lines. If the last command prints nothing, the job did not start: run `tail -5 "$LOG"`. An `exit=1` with a permission error means the folders in step 1 were not created first.

### 5. Prove the numbers

Wait about 15 seconds after the feed stops, so the job has read the last files. Run this with the job idle (no file landing). It compares every stored row with an independent reading of the files and exits 1 on any difference:

```bash
python3 -I tools/oracle.py ./landing --lines | docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py
```

Success is `RESULT: PASS` and exit code 0. In the clean-clone run the 3-minute feed gave 4632 raw events, 60 quarantine rows and 157 late arrivals. Another run may differ.

### 6. Stop the job

```bash
docker compose exec -T spark pkill -TERM -f '^python3 .*stream_events.py'
```

### 7. Tests

```bash
bash tests/run_pipeline_tests.sh
```

The suite takes about 6.5 minutes. Its output contains three `RESULT: FAIL` lines, all in test 4: it changes stored rows on purpose to show that reconcile notices. The run passed if the last line is `RESULT: PASS`.

The suite runs 12 tests on a throwaway database and copies of the files, then removes them:

1. one batch against the oracle;
2. batches of 7 files;
3. a failure after staging;
4. reconcile catching wrong rows;
5. a clean stop;
6. a hard kill and restart;
7. the first file to land winning a reused ID;
8. the column-width rule;
9. the single-process engine against Spark;
10. an unknown event type;
11. blank purchase IDs, valid same-second purchases and replay under a new filename;
12. price precision and conversion in both engines.

Test 12 checks the same 12 synthetic purchases in both engines. Prices are parsed at four decimal places, converted from pesewas when applicable, then rounded half up to two places. A price outside the positive numeric(12,2) range or an unsupported currency leaves the original text and a flagged NULL. The purchase still counts. Report the missing price count before using a sales total.

Output: `evidence/pipeline/tests_<UTC>.txt`. Exit code 1 if any check fails.

**Input:** the 60 sample files ship with the repository in `tests/fixtures/landing_60/`, with their checksums in `tests/fixtures/landing_60.sha256`. They are the same files as the diagnosis sample (`evidence/findings/landing_manifest_20261216T153053Z.sha256`).

The suite checks them against the manifest and copies them to a temporary folder. It then sets each copy's modification time from the clock in its file name (`events_<seq>_<yyyymmddThhmmss>.csv`, UTC), so landing order and lateness are the same on every machine. It never reads `landing/`.

Figures that depend on arrival times are compared job against oracle under those same times, not against a fixed count. With file-name times the oracle expects 151 late rows; the original arrival times gave 157 (`data_findings.md` F-05).

Earlier 17 December simulated clean checkout, before Tests 11 and 12: the tracked and new files only, `.env` made from `.env.example`, no `landing/`. Result: `evidence/pipeline/tests_clean_checkout_20261217T075521Z.txt`: RESULT PASS, 69 checks, 0 failures.

[postmortem.md](postmortem.md) records the recovery rehearsals of 16 to 18 and 20 December. They were rehearsals, not instructor drills. Preserve each instructor drill separately and add it there after it occurs.

### 8. Measurements (optional, a few minutes each)

Run `bash tests/check_benchmark_guards.sh` for offline checks. Benchmarks need Bash, flock, an idle Spark service and a running database. Run one at a time. The latency and load scripts switch the Spark service to a fresh folder and database, then restore Compose defaults. Stop writers first. Keep the baseline configuration in `.env`. Set `KK_COHORT` to override `cohort_1` and `KK_DB_ROLE` or `KK_ADMIN_DB` to override the default `kloudkart` admin connection. The writer still uses the configured PG variables.

A load probe that times out waiting for visibility is evidence of a breached target. Inspect the probe log and the reported lower bound. An unexpected probe failure, writer exit, drain timeout or reconciliation failure invalidates a run. Check the command exit status before using any summary.

| Command | What it measures | Evidence |
|---|---|---|
| `bash tools/run_latency.sh <name>` | Landed-to-queryable time, cold and warm, in a fresh pair `landing_<name>` / `kloudkart_<name>` | `evidence/latency/` |
| `bash tools/run_load.sh spark\|single <rows per second>` | One 3-minute load step | `evidence/load/` |
| `python3 tools/load_summary.py --brief evidence/load` | The load table | |
| `bash tests/check_completed_alert.sh` | Synthetic completed-file breach and recovery | `evidence/alert/` |

## Where things are

| What | Where |
|---|---|
| Streaming job | `jobs/stream_events.py` |
| Routing rules, one transaction per batch | `jobs/routing.py` |
| Shared line-width rule | `jobs/feed_format.py` |
| Reconcile | `jobs/reconcile.py` |
| Status checks used by the runbook | `sql/verify_status.sql` |
| Independent oracle | `tools/oracle.py` |
| Freshness alert | `tools/freshness_check.py`; start it with runbook block H1 |
| Single-process engine (comparison only) | `tools/single_process_ingest.py` |
| On-call guide: start, stop, check, alert, both drills, when a checkpoint may be deleted | `runbook.md` |
| Recovery rehearsals, 16 to 18 and 20 December | `postmortem.md` |
| Cold-reader rehearsal of the runbook, 20 December | `evidence/runbook/cold_reader_20261220/` |
| Clean-clone runs, 20 December | `evidence/pipeline/clean_clone_*_20261220.md` |
| Drill 2 rehearsal only | `evidence/runbook/drill2_example/`. Use the runbook to prepare the assigned change separately. |
| Data diagnosis | `data_findings.md` |
| Latency report | `latency_report.md` |
| Decisions | [Writes](decisions/ADR-001-postgresql-writes.md), [duplicates](decisions/ADR-002-duplicate-safety.md), [late data](decisions/ADR-003-late-data.md), [sizing](decisions/ADR-004-is-spark-justified.md), [queue swap](decisions/ADR-005-queue-swap.md) |
| Queue-swap stretch: entry point, proof runner, evidence | `jobs/stream_events_kafka.py`, `tools/kafka_proofs.sh`, `evidence/kafka/` |
| Improvement beyond the brief | `improvement.md` |
| Memo to the client | `client_memo.md` |
| Raw evidence, UTC-stamped | `evidence/<topic>/` |

## Stretch: queue swap

Optional, not needed for anything above. `jobs/stream_events_kafka.py` reads the `shopper-events` topic and passes each message to the same parsing, routing and transactional write as `jobs/stream_events.py`, which it imports unchanged. The decision and the results are in [ADR-005](decisions/ADR-005-queue-swap.md); every proof is listed in the [evidence index](evidence/kafka/README.md).

The generator needs a Kafka client on the host for `--sink kafka`. It is kept out of `requirements-dev.txt`: `python3 -m pip install -r requirements-kafka.txt` inside `.venv`.

Stop every Spark job first (runbook A5): the proofs never run two jobs at once.

```bash
docker compose --profile kafka up -d --no-deps redpanda
docker compose --profile kafka exec redpanda rpk topic create shopper-events -p 3
python3 event_generator.py --cohort cohort_1 --out ./landing_kafka_src --minutes 3
bash tools/kafka_proofs.sh k1-publish     # then: k0, k2, kdiff, k2-live, k3, k4-topic, stop, k4-folder, k5a, k5b, k6, k7, k2-truth
docker compose --profile kafka stop redpanda
```

`k2-truth` reconciles a live run with the generator's truth manifest (`--emit-truth PATH`, an option the generator's `--help` does not list); the manifest is written outside the repository. Each step refuses to reuse a database or folder that already exists, and writes `evidence/kafka/<step>_<UTC>.txt`. The job alone, once the broker and a database with the tables (step 3) exist: `docker compose exec -e PGDATABASE=<database> spark spark-submit /opt/kloudkart/jobs/stream_events_kafka.py`. Its checkpoint is `stream_events_kafka_<database>`, separate from the folder job's. A new checkpoint starts from the earliest message still on the topic.

## Fresh pairs

Every measurement runs in its own pair: a landing folder and a database of the same name (`landing_<name>` and `kloudkart_<name>`), with a checkpoint per database. Runbook block A1 sets the pair. Always change both together. The default pair is `./landing` with `kloudkart`.
