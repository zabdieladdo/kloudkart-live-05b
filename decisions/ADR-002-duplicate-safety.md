# ADR-002: An event is its event_id, claimed by the first accepted line; the scoreboard moves only by rows actually inserted

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Zabdiel Addo

## Context

The feed delivers repeated or potentially repeated events in three ways (Observed, `data_findings.md` F-02, F-04):

- **Same id, same content:** 26 extra rows in the 60-file sample, all within one file.
- **Same id, different content:** 12 ids, each appearing in two files. Eleven are routed as reused ids; the twelfth has an unreadable time and is quarantined by an earlier rule.
- **Matching content, new id:** 26 suspected duplicate rows. They match on session, product, event type and event time to the second.

Files are also re-uploaded under new names. In a replay, the generator re-sent 30 of the original 60 files (`evidence/pipeline/live_replay_20261216T183941Z.txt`). File names are therefore not a reliable event identity.

Spark can also deliver a micro-batch again after a crash (ADR-001).

The scoreboard must not increase because of confirmed repeated events. Conflicting identifiers and suspected content duplicates require explicit handling rules because their business meaning cannot always be established from the feed alone.

## Decision

I adopt the following identity, ordering and scoreboard rules.

1. **The identity of an event is its `event_id`.** The first accepted line claims it. `raw_events.event_id` is the primary key, written with `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING` ([PostgreSQL 16, ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html#SQL-ON-CONFLICT)).

   "First" means landing order: file modification time, then the sequence number in the file name, then line number.

2. **A later line with a known id:**
   - With the same 12 fields, it is a `dup_id`: not stored again, but recorded in the processing counts.
   - With any field different, it is an `id_reused`: quarantined with the reason.

3. **A new id whose signature matches an accepted event** is classified as a `suspected_content_duplicate` and quarantined. The signature consists of session, product, normalised event type and event time to the second. Rows with a blank session or a time without seconds have no signature.

4. **The scoreboard moves only by the RETURNING set.** These are the rows that the transaction actually inserted, not every row it received or attempted to insert.

5. **Quarantine stores each original line once per reason.** It has a unique key on `(reason, md5(raw_line))`, so a repeated quarantined line is counted as `dup_quarantined` rather than stored again.

### Rule ordering

Each incoming line receives one outcome according to the first applicable rule:

| Order | Rule | Outcome |
|---|---|---|
| 1 | Recognised header | Excluded from event counts |
| 2 | Invalid column width | `truncated_row` or `unexpected_columns` |
| 2b | Empty ID or ASCII whitespace only | `missing_event_id` |
| 3 | Unreadable event time | `bad_event_time` |
| 4 | Unmapped event type or category | `unmapped_value` |
| 5 | Invalid purchase quantity | `invalid_purchase_quantity` |
| 6 | Identical content under an existing id | `dup_id` |
| 7 | Different content under an existing id | `id_reused` |
| 8 | Matching content signature under a different id | `suspected_content_duplicate` |
| 9 | Valid event that passes the preceding rules | Accepted |

A repeat of an already quarantined line is recorded as `dup_quarantined` rather than creating another quarantine record.

Test 11 in `evidence/pipeline/tests_20261218T131816Z.txt` exercises a case outside the original sample. Three blank identifiers are quarantined before claiming a signature. The valid purchases p1 and p3 count once each after replay. The second valid ID p2 shares p1’s signature but differs in quantity. It stays available for review. A genuine second purchase could therefore be missed. Finance should resolve these candidates against order records before sign-off.

The order matters. For example, one of the 12 reused identifiers in the original sample has an unreadable timestamp. It is quarantined as `bad_event_time`, not `id_reused`, because timestamp validation occurs first.

Code: `jobs/routing.py` (ROUTE_KNOWN_IDS, ROUTE_KNOWN_CONTENT, STORE_NEW, MOVE_SCOREBOARD, QUARANTINE_AND_COUNT), `sql/001_schema.sql`.

- **Rejected alternative:** Identify an event by its id plus content.
- **Cost if wrong:** A genuine event that reuses an id, or a genuine second action by the same customer on the same product in the same second, could be set aside and excluded from the count. In the original sample, the content of each of the 11 rows quarantined for reused ids also appears under another id (F-02). This supports the chosen rule for the observed arrival order but does not establish that it is correct for every future conflict.
- **What would change it:** A reused id whose second version does not exist under another id, evidence of genuine corrections using existing ids, or a client statement that event ids are not unique.

## Alternatives considered

### Alternative A: Identity = event_id plus all content

- **How it would work:** A unique key based on the hash of the 12 fields.
- **Why it is attractive:** Different versions of an event identifier could be retained rather than quarantined solely because the identifier was reused.
- **Why rejected:** Both versions of every reused id could become eligible for counting. In the sample, one second version represents a purchase worth GHS 2,702.68 that also exists under another id. Identity based only on id plus content would not recognise that purchase as the same underlying event (F-02).

An additional content-duplicate rule would still be required.

### Alternative B: Identity = file name plus line

- **How it would work:** Skip files already seen by name and identify records by their position within each file.
- **Why it is attractive:** Simple and inexpensive. Spark's file source already tracks processed files.
- **Why rejected:** A re-upload can contain the same events under a new file name. In the replay, 2,267 of the 2,319 re-sent lines represented previously accepted events (`evidence/pipeline/live_replay_20261216T183941Z.txt`).

File-level processing progress does not establish event-level uniqueness.

### Alternative C: Rebuild the scoreboard from raw_events after each batch

- **How it would work:** `TRUNCATE scoreboard; INSERT ... SELECT ... GROUP BY` over all accepted events.
- **Why it is attractive:** The scoreboard would be recalculated directly from the accepted events after every batch.
- **Why rejected:** The processing cost would grow with the entire stored history rather than with the size of the incoming batch. Rebuilding the complete scoreboard every five seconds would introduce unnecessary database work.

Updating the scoreboard using only the RETURNING set produces the same result for the current additive counting rules. Reconcile checks this using a separate aggregation of `raw_events` (section 3 of `jobs/reconcile.py`).

## Consequences

- **What this buys:**

  - A tested replay does not change the accepted events or reporting results. When 30 of the original 60 files were re-sent, the hashes of `raw_events`, scoreboard, quarantine and late-arrival records were identical before and after (`evidence/pipeline/live_replay_20261216T183941Z.txt`).

  - Re-sending the same cohort with conflicting event content results in reused identifiers being quarantined. In the alert1 demonstration, 3,182 lines were set aside as `id_reused`, processing continued, the freshness alert remained off and the full proof passed (`evidence/alert/demo_20261217T035408Z.txt`).

  - The first valid file to land wins a conflicting identifier even when it has the higher sequence number (TEST 7, `evidence/pipeline/tests_20261217T074249Z.txt`).

  - The scoreboard increases only when new events are successfully inserted. Repeated or quarantined events do not contribute additional counts.

  - Quarantine records remain available for investigation without accumulating identical copies during a replay.

- **What this costs:**

  - The handling of conflicting identifiers depends on file modification times. Restoring files without preserving their modification times can change the order in which identifiers are claimed (F-02 residual risk).

  - The first accepted version is not necessarily the genuine or most accurate version. A later legitimate correction using the same identifier would be quarantined rather than applied.

  - A quarantined row does not reserve its identifier. A later valid event using that identifier may therefore be accepted (F-04).

  - The content signature cannot assess rows with a blank session identifier or timestamps without seconds. This affected 107 rows in the original sample (F-04).

  - Two genuine shopper actions on the same product within the same second could match the suspected-duplicate rule. The 26 rows quarantined under this rule in the sample are suspected duplicates, not independently confirmed repeated actions.

  - The oracle is implemented separately from the ingestion pipeline (`tools/oracle.py`). However, both implementations were written by the same author and apply the same documented handling rules. A shared misunderstanding or incorrect business assumption could therefore exist in both implementations and remain undetected by reconciliation.

- **What it costs the client if I am wrong:** Purchases could be overstated if repeated events are accepted, or understated if genuine events are quarantined. Reconciliation can detect differences between the pipeline's results and the separately implemented oracle, but it cannot establish that a shared business rule is correct. Agreement with Finance and confirmation of the source's event identity contract remain necessary.

- **What would make me revisit this:** A purchase caught by the suspected-content-duplicate rule, a reused identifier whose second version has no matching copy elsewhere, evidence of genuine corrections using existing identifiers, or an authoritative definition of event identity from the source owner.

## What this survives

| Event | Outcome | Evidence |
|---|---|---|
| 30 of 60 files re-uploaded under new names | Stored event, scoreboard, quarantine and late-arrival hashes unchanged | `evidence/pipeline/live_replay_20261216T183941Z.txt` |
| The same committed batch delivered twice | Skipped by the batch claim (ADR-001) | TEST 6, `evidence/pipeline/tests_20261217T074249Z.txt` |
| Same cohort generated again | Conflicting identifiers quarantined as `id_reused`; full proof (P2) passed | `evidence/alert/demo_20261217T035408Z.txt` |
| Files read in batches of seven instead of one | Same stored contents, confirmed by matching hashes | TEST 2, same tests file |
| Every file read again from an empty file list | Same stored contents under the established identity and duplicate-handling rules | TEST 9, same tests file |

These results demonstrate replay safety and consistent application of the chosen handling rules under the tested conditions.

They do not establish that every conflicting identifier or suspected content duplicate represents a repeated business event. The remaining uncertainty is documented in `data_findings.md` and must be resolved with the source owner and Finance before the purchase counts are treated as financially verified figures.
