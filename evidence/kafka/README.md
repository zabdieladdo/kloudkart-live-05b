# Queue-swap evidence (stretch), 20 December 2026

For `decisions/ADR-005-queue-swap.md`. Every claim in the ADR against its file: `claims.md`. Produced by `tools/kafka_proofs.sh` (one step per file) in the original checkout, not a clean clone. Times in file names are UTC. No timing is reported for the queue path; the `seconds=` fields in job logs are raw log lines, not measurements.

Databases created: `kloudkart_kafka_ref` (folder reference), `kloudkart_kafka` (topic path), `kloudkart_kafka_k5` (throwaway, K5b), `kloudkart_kafka_d7` (truth-manifest run). Topics: `shopper-events`, `shopper-events-k5`, `shopper-events-d7`. The manifest was written to the scratch folder; the evidence file keeps its `cksum` and counts. Folders (git-ignored): `landing_kafka_src`, `landing_kafka_ref`, `landing_kafka_ref_replay`. Consumed messages were written to a scratch folder outside the repository and are not kept.

| Step | Result | File |
|---|---|---|
| Setup: broker version, topic, connector jars | 3 partitions; spark-sql-kafka 4.1.3, kafka-clients 3.9.1 | `setup_20261220T135034Z.txt` |
| Source feed (generator, folder mode, 3 min, cohort_1) | 60 files | `k1_source_generation.log` |
| K1 publish (re-upload option onto the topic) | 2,291 messages. The first byte check in this file failed in the script, not the data; annotated at the top | `k1_publish_20261220T135427Z.txt` |
| K1 byte check, re-run on the same messages | PASS | `k1_byte_check_20261220T135453Z.txt` |
| K0 folder reference | PASS | `k0_folder_reference_20261220T135501Z.txt`, `k0_job_20261220T135503Z.log` |
| K2 job reads the topic | 2,291 lines, same outcomes as K0 apart from headers | `k2_job_reads_topic_20261220T135527Z.txt` |
| K-diff | identical stored events, scoreboard, quarantine; headers and lateness differ | `kdiff_20261220T135612Z.txt` |
| K2 live run beside the running job | 1,622 / 1,622 by offsets | `k2_live_run_20261220T135638Z.txt` |
| D7 live run with the generator's truth manifest (`--emit-truth`, hidden from `--help`), fresh pair | PASS: manifest rows 1,622 = published = accounted; 20 of 20 files match | `k2_live_truth_20261220T143510Z.txt`, `kafka_job_kloudkart_kafka_d7_20261220T143512Z.log` |
| K3 kill mid-batch, three tries | PASS | `k3_kill_mid_batch_20261220T135844Z.txt`, `kafka_job_kloudkart_kafka_*.log` |
| K4 re-upload onto the topic | PASS; 2 lines explained | `k4_reupload_topic_20261220T140144Z.txt`, `k4_explain_two_lines_20261220T140309Z.txt` |
| K4 re-upload on the folder path, for comparison | 0 new rows | `k4_reupload_folder_20261220T140228Z.txt`, `k4_folder_job_20261220T140241Z.log` |
| K5a lost checkpoint, earliest | PASS; uniqueness, not the sentinel | `k5a_lost_checkpoint_earliest_20261220T140438Z.txt`, `kafka_job_kloudkart_kafka_20261220T140439Z_once.log` |
| K5b lost checkpoint, latest (throwaway) | 1,622 messages never read | `k5b_lost_checkpoint_latest_20261220T140513Z.txt`, `kafka_job_kloudkart_kafka_k5_*_once.log` |
| K6 retention | inherited defaults recorded | `k6_retention_20261220T140715Z.txt` |
| K7 partitions | no session key in two partitions | `k7_partitions_20261220T140719Z.txt` |
| File ledger, source line, K3 offset arithmetic | one ledger row per message | `ledger_check_20261220T140921Z.txt` |
| K3 set-aside lines by reason | 2,387 of 2,400 are id_reused | `k3_set_aside_reasons_20261220T201600Z.md` |
| Regression | no tracked file changed; `run_all.sh check` PASS | `regression_20261220T140738Z.txt` |

The lost checkpoint was simulated by starting the job under a new, empty checkpoint name (`--checkpoint-name`); no checkpoint was deleted.
