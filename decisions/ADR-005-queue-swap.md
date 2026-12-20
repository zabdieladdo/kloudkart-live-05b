# ADR-005: Keep the folder feed for the promotion; a queue is feasible as a separate entry point

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Zabdiel Addo

## Context

**Brief fact.** The brief lists a stretch task: swap the folder for a queue ("not required to pass"). It asks for the same job reading the topic with minimal change, a re-upload shown to be duplicate-safe, and a decision on offsets, consumer groups, partitions and retention that ends with a dated recommendation. Kloud Kart needs to know whether the website could publish shopper events to a queue without changing which purchases count.

**Observed.** On 20 December 2026, I compared the two inputs in the original checkout. The Kafka profile ran one Redpanda v26.2.3 broker with 1 CPU and 1.5 GB of memory. The topic, shopper-events, had three partitions. The generator sent one CSV record per message, keyed by session ID when present. It included the original batch filename in a message header and omitted CSV column headings.

I used the same records for both paths. A three-minute cohort_1 run produced 60 files containing 4,776 physical lines. The generator republished the last 30 files to the topic. A byte comparison confirmed that all 2,291 data lines arrived unchanged. I processed those 30 files with the folder job, checked the result against the independent oracle and compared it with the queue job's output in a separate database.

The [evidence index](../evidence/kafka/README.md) and [claim-by-claim record](../evidence/kafka/claims.md) identify the logs behind the observations below. The experiment measured correctness and recovery. It produced no queue latency or capacity benchmark.

## Decision

Keep the folder feed for the current promotion. The queue job produced the same accepted events and scoreboard on the shared sample. Before recommending a switch, I need evidence that operators can detect delays, recover from broker failures and handle conflicting events consistently. Review this decision when the first trigger in part 5 occurs or on 20 March 2027, whichever comes first. Switch only if a business need justifies the additional operations work and a readiness trial shows that the team can detect delays, recover the feed and reconcile purchases. This is the dated recommendation of 20 December 2026.

### 1. Change how events enter the job and keep one set of counting rules

**Decision.** Keep the Kafka reader in [stream_events_kafka.py](../jobs/stream_events_kafka.py). The 140-line entry point imports the existing parser, batch writer and shutdown handling. The build also added tools/kafka_proofs.sh and one dependency line in requirements-dev.txt. It required no changes to the existing processing modules, database schema, container image or Compose configuration.

The reader records each message as shopper-events:\<partition\>:\<offset\>. Colons preserve the full reference because the shared parser strips everything before the last slash. Each message occupies line 1 of its own ledger entry. Its message timestamp supplies the arrival time. Coverage must therefore be checked against offset ranges for each partition. The existing alert compares landed files with the file ledger. It was not run on this path, and as written it would need replacing.

**Cost if wrong.** The shared rules may depend on file names, landing order or file metadata more than this sample showed. That would give wrong duplicate decisions, misleading lateness or incomplete reconciliation on the queue path.

**What would change this decision.** Differences in a repeat comparison beyond the ones explained here. I would then separate the shared rules from the source-specific code before any migration.

**Observed, same input, two paths.** The comparison in kdiff_* matched every business column of all 2,263 accepted events and all 100 scoreboard rows.

| Measure | Folder | Topic |
|---|---|---|
| Physical lines or messages | 2,319 | 2,291 |
| CSV header lines | 28 | 0 |
| Accepted events | 2,263 | 2,263 |
| Repeated IDs | 4 | 4 |
| Set aside | 24 | 24 |
| Reused IDs within the set-aside total | 2 | 2 |
| Scoreboard rows | 100 | 100 |
| Late-arrival records | 74 | 76 |

Both paths account for 2,291 data records. The folder also accounts for 28 headers. The topic publication happened later, so its recorded arrival times were 39 to 114 seconds later for the same accepted events. All 74 events flagged as late by the folder job were also flagged by the queue job. Two more crossed the 300-second threshold. The difference reflects the two arrival clocks and cannot be used to estimate queue latency.

**Open question.** Neither path saw a 13-field record in this sample. The folder parser can recognise a thirteenth column from a matching header. Without that header, the queue parser may classify the same row as unexpected_columns. This follows from the code and was not tested. Test this case before migration. If it changes which purchases count, make the schema version explicit at ingestion and rerun the comparison.

### 2. Recover progress from the Spark checkpoint

**Decision.** Give the queue query its own durable checkpoint. Restart from that checkpoint whenever it is intact. If it is lost, first compare the offsets required for recovery with the earliest offsets still available. Restore any missing history from an independent archive. Start the replacement query at earliest and reconcile each partition and the resulting tables before releasing the scoreboard.

**Cost if wrong.** Starting at earliest costs reprocessing time. Starting at latest can permanently drop purchases from Nana's scoreboard (K5b: 1,622 messages skipped, 38 labelled as purchases). Reprocessing is the safer failure because duplicate protection exists.

**Documented.** The [Spark 4.1.3 Kafka integration guide](https://spark.apache.org/docs/4.1.3/streaming/structured-streaming-kafka-integration.html) says the Kafka source does not commit offsets to the broker. A consumer group normally lets consumers share work and can hold committed positions. Here Spark resumes from its checkpoint. The startingOffsets option applies to a new query. The entry point explicitly selects earliest because the streaming default is latest. It retains failOnDataLoss=true, which defaults to true.

**Observed.** After the runs, rpk group list showed no group. That observation alone cannot establish how offsets were managed. The checkpoint's offsets/ files recorded partition boundaries, and K3 resumed the same query ID and retried the interrupted ranges.

K5 used empty checkpoint locations to simulate loss without deleting the originals.

| New query | Observed result | Recovery implication |
|---|---|---|
| K5a, earliest | Re-read all 9,423 messages in one batch. No new raw events were inserted. Scoreboard and late-arrival rows stayed unchanged. | Reprocessing cost work but preserved business totals. |
| K5b, latest | Read zero of the 1,622 messages already on a separate test topic. Those messages included 38 labelled as purchases. | A replacement query started at latest silently omits the backlog. A separate replay is needed to recover it. |

The new query ID meant that the previous query's batch records could not suppress the replay. Event-ID uniqueness prevented another insert. Of the 9,423 messages, 6,941 were repeated IDs, 2,467 had already been set aside and 15 received a different rejection reason. Those 15 moved from suspected_content_duplicate to id_reused because later accepted events had claimed their IDs. Quarantining a row does not reserve its ID.

**What would change this decision.** A different consumer could store its progress in PostgreSQL in the same transaction as its business writes. I would reconsider the recovery design after seeing that consumer survive failures on either side of a commit.

### 3. Keep three partitions and make ordering limits explicit

**Decision.** Keep the generator's session key and the three existing partitions. Offsets order messages within one partition. They do not establish which of two messages in different partitions arrived first.

**Cost if wrong.** A few very active sessions could unbalance the partitions. A conflicting event ID could resolve differently depending on the order in which partitions are read.

**Observed.** K7 counted 3,284, 3,112 and 3,027 messages across the partitions. Each of the 1,818 nonblank session keys stayed in one partition. The 62 unkeyed messages split 16, 25 and 21. Of 4,680 event IDs, 12 appeared under multiple sessions and 10 of those spanned partitions.

**Open question.** The two paths agreed on the reused-ID outcomes in the sample. For a conflicting ID across partitions, a different processing order could change which version wins. Replay those conflicts in different orders and compare accepted values before relying on the result.

**Assumption.** Three partitions allow concurrent reads, but the two-core Spark setup limits concurrent processing. We did not benchmark other partition counts.

**What would change this decision.** Revisit partitioning if one partition persistently falls behind. If event-ID conflicts matter more than session order, consider keying by event ID and document the loss of session grouping.

### 4. Make the recovery window explicit

**Observed.** K6 found that shopper-events inherited retention.ms=604800000 (seven days), retention.bytes=-1 (no configured size cap) and cleanup.policy=delete. Tiered storage was off. All three start offsets were zero. The test did not exercise expiry.

**Decision.** For a deployment, set seven days explicitly on the topic to allow time for a weekend outage and investigation. Measure peak daily volume and partition imbalance before setting a per-partition byte limit. Keep an independent archive for older data and rehearse restoring it.

**Cost if wrong.** Too short, and a long outage or a lost checkpoint cannot be rebuilt. Too long, and disk use and operations grow beyond a single machine.

**Documented.** Under the [Redpanda 26.2 topic properties](https://docs.redpanda.com/streaming/26.2/reference/properties/topic-properties/), either the time or size limit can trigger cleanup. A small byte cap could therefore shorten the intended recovery window. A checkpoint cannot restore deleted messages, and a new query starting at earliest cannot tell us by itself whether earlier records expired.

**What would change this decision.** Extend the window if investigations or Finance checks need older records. Shorten it only after a restore test shows the archive can provide the missing history within the agreed recovery time.

### 5. Budget for the work that remains before a switch

**Decision.** Keep the tested folder pipeline for the promotion. [ADR-004](ADR-004-is-spark-justified.md) and the [latency report](../latency_report.md) document its measured performance. The single-broker experiment gives us no basis for claiming that a queue would improve freshness.

**Cost if wrong.** Later retrofit work if several teams need the stream, against adding another failure point during a promotion with no measured gain for Nana.

**Observed.** After three mid-batch interruptions, the recovered scoreboard agreed with the stored events. Most lines in those batches were set aside. Before switching, repeat K3 on a fresh topic and database, or with a new cohort name, to test recovery when most events are new.

**Assumption, effort estimate.** Allow eight person-days for a production-readiness trial, assuming a replicated test environment and archive storage are already available. This is a planning estimate for the remaining work. It excludes infrastructure procurement, production rollout and ongoing support.

| Work | Evidence needed | Owner | Person-days |
|---|---|---|---|
| Build and exercise a queue freshness alert | A delayed message triggers an alert and recovery clears it. | Data engineer | 2 |
| Test schema changes, conflicting IDs and transaction recovery | Compare 13-field rows, reordered conflicts, mostly new batches and a crash after database commit. | Data engineer | 2 |
| Configure retention and test archive recovery | Restore an offset range that has expired from the broker and reconcile it. | Data engineer | 1 |
| Test access controls, broker failure and promotion load | Verify permissions, failover, freshness and counts on the replicated setup. | Data engineer | 2 |
| Write and rehearse the recovery procedure | A second operator recovers the query and verifies the scoreboard without coaching. | Data engineer and a second operator | 1 |
| Total | | | 8 |

If the environment must be built first or the comparison exposes a change to the business rules, re-estimate the work before scheduling a rollout.

**What would change this decision.** Reopen it if several teams need independent consumers, the website must keep publishing during downstream outages, file delivery causes measured freshness failures, or operators need replay without handling files. Require a successful readiness trial before switching.

### 6. Keep duplicate protection in PostgreSQL

**Decision.** An offset identifies a published message. The event ID and the rules in [ADR-002](ADR-002-duplicate-safety.md) decide whether that message represents a purchase we have already counted. Keep accepted events and scoreboard updates in the same [database transaction](ADR-001-postgresql-writes.md). Only newly inserted events can increase the scoreboard.

**Cost if wrong.** A write path that trusted offsets would count a re-upload as new messages and inflate purchases (K4 below).

**Observed.** K4 gave the same 2,291 data lines new offsets. Neither the accepted events nor the scoreboard changed. The queue classified 2,267 as repeated IDs, 22 as previously set aside and two as newly set aside. The folder replay classified 2,267 as repeated IDs and all 24 remaining lines as previously set aside. The audit outcomes differed even though the business totals agreed. See k4_explain_two_lines_*.

**What would change this decision.** I would consider a simpler write path if it preserved the same business counts and explained every rejection across re-uploads, retries and checkpoint replacement.

## Alternatives considered

| Alternative | Why it was attractive | Why I rejected it, and the effect of choosing it |
|---|---|---|
| Rewrite the parser and routing for Kafka | The code could work directly with messages. | Two implementations could classify the same purchase differently, and a difference could not be traced to the transport or the rules. Effect not measured. |
| Resume from broker group offsets or start at latest | Avoid reading old messages. | This Spark source does not commit those offsets. Starting at latest skipped the whole backlog in K5b: 1,622 messages, 38 labelled as purchases. |
| Put every message in one partition | One log would simplify ordering. | It would limit parallel reads and leave business decisions dependent on arrival order. Effect not measured; 10 conflicting IDs crossed partitions in K7. |
| Retain everything indefinitely or keep only a short buffer | One favours replay, the other saves disk. | The first leaves storage growth unbounded. The second can discard evidence before an investigation begins. Effect not measured. |
| Switch before the promotion | Multiple consumers could replay independently. | The queue still lacks a tested freshness alert and a broker-failure rehearsal. About 8 person-days of untested work remain (part 5, my estimate). |
| Deduplicate by offset or trust delivery alone | Fewer database checks. | Re-uploads get new offsets (K4: 2,291 for lines already stored), so up to 2,263 duplicate events would have been counted (Assumption, calculated from K4). A crash after a database commit can also retry a batch before Spark records completion. |

## Consequences

Nana keeps the existing scoreboard and alert for the promotion. The team has a working queue entry point to build on if independent consumers or replay become necessary. Keeping it means testing both readers whenever the shared rules change. Deferring adoption could mean a later retrofit.

The main business risk is a silent change in which purchases count. The sample matched, but a new column or a different order of conflicting records could alter the outcome. An unexplained mismatch or a failed recovery rerun should stop migration until it is understood.

## What this survives

| Check | Observed outcome | Evidence under evidence/kafka/ |
|---|---|---|
| K0, folder reference | The independent oracle reconciled the selected files. | k0_folder_reference_* |
| K1, publication | All 2,291 messages matched the source bytes. | k1_publish_*, k1_byte_check_* |
| K2, ingestion | All 2,291 messages were accounted for. The folder and topic produced identical accepted business values and scoreboard rows. | k2_job_reads_topic_*, kdiff_*, ledger_check_* |
| K2, live publication | A one-minute run accounted for 1,622 messages. A separate fresh run matched 1,622 manifest rows and all 20 per-file counts. | k2_live_run_*, k2_live_truth_* |
| K3, three interruptions | Batches 14, 15 and 16 stopped before commit. The restarted query retried the same ranges of 201, 436 and 443 messages. Most retried lines were set aside. Across the run, all 7,132 messages were accounted for and the scoreboard agreed with stored events. | k3_kill_mid_batch_*, k3_set_aside_reasons_* |
| K4, re-upload | Both paths preserved business counts. Two rejection outcomes differed. | k4_reupload_topic_*, k4_reupload_folder_*, k4_explain_two_lines_* |
| K5, empty checkpoint | Earliest preserved business totals on replay. Latest skipped the existing backlog in the separate test. | k5a_lost_checkpoint_earliest_*, k5b_lost_checkpoint_latest_* |
| K6, retention | The broker inherited seven days with no byte cap. Expiry was not tested. | k6_retention_* |
| K7, distribution | Each nonblank session key stayed in one partition. Ten event IDs crossed partitions. | k7_partitions_* |

### What K3 established and what to repeat

**Observed.** The restarted query read the same offset ranges again. Across the three interrupted batches, it inserted 12 new events and set aside 1,068 lines.

| Batch | Messages retried | New events stored | Lines set aside |
|---|---|---|---|
| 14 | 201 | 1 | 200 |
| 15 | 436 | 6 | 430 |
| 16 | 443 | 5 | 438 |
| Total | 1,080 | 12 | 1,068 |

**Observed** (k3_set_aside_reasons_*). Every proof run in [the proof script](../tools/kafka_proofs.sh) used --cohort cohort_1. The generator takes every field except the clock from a seed built from the cohort name, so K3's live feed regenerated earlier runs with the same event IDs, sessions, products and quantities and a later event time. The job routes an event ID that is already stored, with a different raw event time, as id_reused (`jobs/routing.py:51-61`). In the K3 window of 3,219 messages, 2,400 lines went to quarantine: 2,387 id_reused, 2 suspected_content_duplicate and 11 malformed. Another 8 were already in quarantine. In batches 14 to 16, 1,059 of the 1,068 set-aside lines were id_reused. The 12 new events stored in those batches had been set aside as content duplicates in an earlier run, so their IDs were still free. This comes from regenerated test feeds: a byte-identical re-send is caught as a repeated ID, as K4 showed.

**Open question.** Would a large batch of mostly new events still be counted exactly once after a kill? Repeat K3 on a fresh topic, database and checkpoint (or with a new cohort name), kill only a batch of at least 300 lines, verify that most of its lines are new, and compare the recovered raw events, scoreboard and quarantine with a run that was not killed.

All three interruptions occurred before the database commit. The queue test also needs to cover a crash after PostgreSQL commits but before Spark records completion. Folder Test 6 covers that window only on the folder path.

**Still untested on the queue path.** Broker restart or loss, replication, access control, a replacement freshness alert, 13-field records, forced reordering of conflicting IDs, expiry and archive restore, and flash-sale load.