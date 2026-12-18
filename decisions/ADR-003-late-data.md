# ADR-003: Every valid event counts in the minute it happened, however late; a minute is settled 1,800 s after it ends

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Zabdiel Addo

## Context

Events arrive late and out of order (Observed, `data_findings.md` F-05; `evidence/findings/probe_20261216T153448Z.txt` §8). In the 60-file sample, of the 4,696 rows with a readable time:

- half arrive within 13 s, and 95% within 28 s;
- 230 arrive more than 30 s late, and 23 more than 2 hours late (the longest 30 hours);
- the latest purchase arrived 1,020 s after it happened;
- 22 stored events arrived more than 1,800 s late (the 23 above count every readable row), and 11 belong to the previous day.

The scoreboard counts events per minute. The brief asks for a stated threshold and what happens beyond it (Brief fact). I decided it on 16 December.

## Decision

I adopt these rules, as implemented in `jobs/routing.py`:

- **Every valid event counts in the minute it happened.** A late row still updates its minute's scoreboard row: an upsert with `n = n + excluded.n`, by inserted rows only (ADR-002).
- **Lateness = file landing time minus event time.** Landing time is the file's modification time.
- **More than 300 s late:** the event is written to `late_arrivals` (`LATE_LOG_SECONDS = 300`).
- **More than 1,800 s late:** it is also marked `beyond_threshold` (`SETTLED_SECONDS = 1800`). A minute is "settled" 1,800 s after it ends. A change after that is visible in the log.

Four-part note:

- **Decision:** count late events; log and mark them so a changed settled figure can be traced.
- **Rejected alternative:** drop events later than 1,800 s (a Spark watermark, below). That leaves 22 counted events off the scoreboard in the sample.
- **Cost if wrong:** a figure someone has already quoted can change afterwards. The log says which minutes changed and by how many events.
- **What would change it:** purchases arriving after 1,800 s, or a client need for figures that never change once published.

## Alternatives considered

### Alternative A: Spark watermark with a windowed aggregation

- **How it would work:** `withWatermark("event_time", "30 minutes")` and a 1-minute window in Spark. Rows past the watermark can be dropped from the aggregation ([Spark 4.1.3, Handling late data and watermarking](https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html#handling-late-data-and-watermarking)).
- **Why it is attractive:** standard; Spark's state stays bounded; a settled minute never changes.
- **Why rejected:**
  - Arrival delays above the chosen threshold affected 22 sample rows and 84 of 21,517 in the 17-minute alert2 run. These counts describe exposure. Actual watermark drops depend on event-time progress (`evidence/alert/demo2_20261217T070642Z.txt`).
  - It also needs the scoreboard state in Spark, which ADR-001 rejects.

### Alternative B: a short threshold, 300 s

- **How it would work:** the same as A, with 5 minutes.
- **Why it is attractive:** figures settle sooner.
- **Why rejected:** By file-name time, 151 stored rows in the sample are later than 300 s (157 by modification time), and 3 of the late rows in F-05 are purchases. The data has a gap between 1,800 s and 7,200 s, so 1,800 s splits the delays more cleanly.

### Alternative C: lateness from the time in the file name

- **How it would work:** read the timestamp in `events_<seq>_<time>.csv`.
- **Why it is attractive:** the same clock as the producer.
- **Why rejected:** a re-uploaded file keeps its old name. Modification time is the landing time used everywhere else in the project: ordering (ADR-002), latency and the freshness alert. The two give 157 and 151 logged rows, with 22 beyond 1,800 s either way (`evidence/pipeline/oracle_live_20261216T183941Z.txt`).

## Consequences

- **What this buys:**
  - No valid event is lost for being late.
  - Every late arrival is traceable: reconcile checks that `late_arrivals` equals the stored events more than 300 s late (`jobs/reconcile.py` section 3). It passed in every test and load step (`evidence/pipeline/tests_20261217T074249Z.txt`, `evidence/load/`).
- **What this costs:**
  - A settled minute can still change.
  - `late_arrivals` grows with the feed: 676 rows for 21,517 events in the alert2 run (`evidence/alert/demo2_20261217T070642Z.txt`).
  - Lateness depends on the file's modification time, so a copy without `cp -p` changes it.
- **What it costs the client if I am wrong:** if late events should not count, the scoreboard overstates the minutes they land in, by about 0.4% of events beyond 1,800 s in the alert2 run (84 of 21,517). If they should, the rejected alternative would have understated them by the same amount.
- **What would make me revisit this:** the client's rule for settled figures; a longer capture showing delays beyond 1,800 s for purchases; the 1,800 s to 7,200 s gap closing.

## What this survives

| Event | Outcome | Evidence |
|---|---|---|
| A row 30 hours late | Counted in its own minute, logged and marked | `data_findings.md` F-05, `evidence/findings/oracle_20261216T160945Z.txt` |
| A row from the previous day | Counted in that day's minute (11 rows) | same |
| The job down 11 minutes, then catching up | Events counted in their own minutes; late log matches reconcile | `evidence/alert/demo2_20261217T070642Z.txt` |
| A replay of 30 files | Late log unchanged (same hash) | `evidence/pipeline/live_replay_20261216T183941Z.txt` |
