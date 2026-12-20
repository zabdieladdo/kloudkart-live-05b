# Claims in ADR-005 against their sources

Every figure and factual claim in `decisions/ADR-005-queue-swap.md`, with the file that shows it. File names are in this folder unless a path is given. A claim with no source here is labelled Assumption or Open question in the ADR.

| # | Claim in ADR-005 | Label | Source |
|---|---|---|---|
| 1 | Stretch task wording, not required to pass | Brief fact | Lab 5B brief |
| 2 | Broker Redpanda v26.2.3, 1 CPU / 1.5 GB, `kafka` profile; topic created with 3 partitions | Brief fact, Observed | `docker-compose.yml` (redpanda service); `setup_20261220T135034Z.txt` (`rpk version`, `rpk topic describe`) |
| 3 | 3-minute `cohort_1` feed: 60 files, 4,776 lines | Observed | `k1_source_generation.log` (60 files, 4,718 rows by the generator's count); `k1_publish_20261220T135427Z.txt` line "source folder ... 60 files, 4776 lines" |
| 4 | Last 30 files published, 2,291 messages, byte-identical without header lines | Observed | `k1_byte_check_20261220T135453Z.txt` (30 files, 28 first-line headers dropped, 0 unmatched, same `cksum` 412714336 250658) |
| 5 | Messages per partition at first publish 782 / 756 / 753 | Observed | `k1_publish_20261220T135427Z.txt` |
| 6 | Folder reference PASS: 2,319 lines, 2,263 stored, 24 set aside, 28 headers, 4 `dup_id` | Observed | `k0_folder_reference_20261220T135501Z.txt` (reconcile, both modes, RESULT: PASS) |
| 7 | One new file of 140 lines; no existing file changed | Observed | `wc -l jobs/stream_events_kafka.py`; `regression_20261220T140738Z.txt` (`git diff --name-only` empty, `run_all.sh check` PASS) |
| 8 | Shared parsing keeps only the text after the last `/` as the source name | Observed (code) | `jobs/stream_events.py:190` |
| 9 | K-diff table: 2,263 / 100 / 24 identical; `id_reused` 2 / 2; headers 28 / 0; late 74 / 76, 74 IDs shared, every delay differs | Observed | `kdiff_20261220T135612Z.txt` |
| 10 | Topic arrival time 39 to 114 s after the folder's for all 2,263 events | Observed | `kdiff_20261220T135612Z.txt`, last section (min 38.965, max 114.238) |
| 11 | No 13-field lines in the window (`unexpected_columns` 0) | Observed | `k0_folder_reference_20261220T135501Z.txt`, `kdiff_20261220T135612Z.txt` |
| 12 | A 13-field line under a 13-name header would be set aside on the topic path | Assumption, Open question | `jobs/feed_format.py:39-51`, `jobs/stream_events.py:125-131`; not tested |
| 13 | The file ledger gets one row per message; source line always 1 | Observed | `ledger_check_*.txt` (9,423 ledger rows for 9,423 messages, 0 rows with source_line other than 1); `jobs/routing.py:166-170` |
| 14 | "Kafka source doesn't commit any offset"; `startingOffsets` applies only to a new query, default `latest` for streaming; `failOnDataLoss` default true | Brief fact (pinned doc) | https://spark.apache.org/docs/4.1.3/streaming/structured-streaming-kafka-integration.html, read 20 Dec 2026 |
| 15 | The entry point sets `earliest` explicitly | Observed (code) | `jobs/stream_events_kafka.py`, `--starting-offsets` default |
| 16 | No consumer group visible on the broker | Observed | `k5a_lost_checkpoint_earliest_20261220T140438Z.txt` (`rpk group list` empty) |
| 17 | Checkpoint holds each batch's end offsets; restart kept the same query id and re-read the in-flight batch with the same offset range | Observed | `k3_kill_mid_batch_20261220T135844Z.txt` (4 starts, one query id; "offsets of batch" lines); `ledger_check_*.txt` (arithmetic: 201, 436, 443 lines) |
| 18 | Earliest re-read: 9,423 messages, 0 inserted, 6,941 `dup_id`, 2,467 already in quarantine; tables unchanged; sentinel did not recognise | Observed | `k5a_lost_checkpoint_earliest_20261220T140438Z.txt` (fingerprints before and after; "already processed" count 0) |
| 19 | 15 lines moved from `suspected_content_duplicate` to `id_reused` on the re-read | Observed | `k5a_lost_checkpoint_earliest_20261220T140438Z.txt`, explanation section |
| 20 | Latest: 0 lines read, 1,622 skipped, 38 written as `purchase` | Observed | `k5b_lost_checkpoint_latest_20261220T140513Z.txt` |
| 21 | Partition counts 3,284 / 3,112 / 3,027 of 9,423; 1,818 session keys, none in two partitions; 62 unkeyed (16, 25, 21); 4,680 event IDs, 12 under more than one session, 10 of them in more than one partition | Observed | `k7_partitions_20261220T140719Z.txt` |
| 22 | Partitions beyond 2 cores buy no parallelism in local mode | Assumption | not measured |
| 23 | Retention inherited: `retention.ms` 604,800,000 from `log_retention_ms`; `retention.bytes` -1 (cluster null); `cleanup.policy` delete; tiered storage off; log start offsets 0 | Observed | `k6_retention_20261220T140715Z.txt` |
| 24 | `retention.local.target.ms` does not apply with tiered storage off | Assumption | setting name and `cloud_storage_enabled` false in `k6_retention_*`; the doc's text for this setting was not read verbatim |
| 25 | "the earliest occurring limit applies" | Brief fact (pinned doc) | https://docs.redpanda.com/streaming/26.2/reference/properties/topic-properties/, section retention.ms, read 20 Dec 2026 |
| 26 | Build and proofs about half an hour, 13:43 to 14:08 UTC | Observed | `KAFKA_PROGRESS.md` (untracked); first and last evidence stamps `setup_20261220T135034Z.txt` to `regression_20261220T140738Z.txt` |
| 27 | Three kills, each on a started, uncommitted, unstored batch (14, 15, 16); 7,132 messages = 7,132 lines; stored events = scoreboard | Observed | `k3_kill_mid_batch_20261220T135844Z.txt` |
| 28 | Live run: 1,622 published, 1,622 accounted, 0 unaccounted | Observed | `k2_live_run_20261220T135638Z.txt` |
| 29 | Live run reconciled with the generator's truth manifest: rows 1,622 = published 1,622 = accounted 1,622; 20 of 20 files match | Observed | `k2_live_truth_20261220T143510Z.txt`, see the note at the end of this file |
| 30 | Second publish: 2,291 new offsets; tables unchanged; 2,267 `dup_id`, 22 already quarantined, 2 newly set aside | Observed | `k4_reupload_topic_20261220T140144Z.txt`; `k4_explain_two_lines_20261220T140309Z.txt` |
| 31 | Folder re-upload of the same files: 28 headers, 2,267 `dup_id`, 24 already quarantined, 0 new | Observed | `k4_reupload_folder_20261220T140228Z.txt` |
| 32 | Folder path's latency and load figures | Observed elsewhere | ADR-004, `latency_report.md`, `evidence/load/`; not restated |
| 33 | Commit without a checkpoint record was not produced on the topic path | Open question | `k3_kill_mid_batch_*` (all three "stored: no"); folder path TEST 6 in ADR-002 |

## Notes

Row 29: the option is `--emit-truth PATH`, with its help suppressed, so `--help` does not list it. An earlier version of this row said it did not exist; that was wrong.

Added after review: K3 set-aside lines in the window of 3,219 messages were 2,387 id_reused, 2 suspected_content_duplicate and 11 malformed, with 8 already in quarantine (Observed, `k3_set_aside_reasons_20261220T201600Z.md`).

`requirements-kafka.txt` was folded into `requirements-dev.txt` after these runs. The regression log still names the old file because it records what ran.
