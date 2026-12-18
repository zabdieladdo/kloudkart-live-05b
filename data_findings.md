# Data findings — Kloud Kart

## Summary

I examined 60 landed files from one run of approximately three minutes on 16 December 2026 to identify data quality issues that could affect Kloud Kart's live shopper scoreboard and purchase reconciliation.

The files contained 4,776 lines, all accounted for: 4,632 accepted events, 58 headers, 26 identical duplicates and 60 quarantined records.

**The reconciled purchase count for this sample is 104.** The main risks to that number are:

- **Spelling.** Counting only `purchase` identifies 64 of 107 purchase records before validation and deduplication (F-01).
- **Reused ids.** A purchase appears twice under two ids, one of which already belongs to another event (F-02).
- **An undefined event.** The 21 `checkout` events remain separate because their business meaning is not confirmed (F-03).

My approach prioritises accuracy over maximising accepted records. Where evidence supports a correction, I apply it; where meaning remains uncertain, I preserve the original information and document the limitation. A later 10-minute run showed one defect the three-minute sample did not (F-14, a 13th column), so this sample is not a complete list of the feed's defects.

Numbers are Observed unless labelled otherwise. Evidence is in `evidence/findings/`, cited by section:

| Short name | File |
|---|---|
| profile | `profile_20261216T153053Z.txt` |
| probe | `probe_20261216T153448Z.txt` |
| probe3c | `probe3c_20261216T153929Z.txt` |
| probe3e | `probe3e_category_20261216T160008Z.txt` |
| probe3f | `probe3f_20261216T160531Z.txt` |
| oracle | `oracle_20261216T160945Z.txt` (replaces the first oracle run, `oracle_20261216T160008Z.txt`) |
| manifest | `landing_manifest_20261216T153053Z.sha256` (checksums of the 60 files) |
| live run and replay | `evidence/pipeline/oracle_live_20261216T183941Z.txt`, `evidence/pipeline/live_replay_20261216T183941Z.txt` (the job on a second 60-file run, then a replay) |
| tests | `evidence/pipeline/tests_20261217T074249Z.txt` (latest full suite) |
| restart | `evidence/pipeline/restart_simulation_20261216T184345Z.txt` |
| extra column | `evidence/runbook/extra_column_20261216T191629Z.txt`, `evidence/findings/width_rule_20261217T073812Z.txt`, `evidence/findings/width_rule_20261217T075418Z.txt` |

The handling decisions and severity ratings reflect the review on 17 December 2026. Severity prioritises purchase counts and scoreboard correctness; monetary risks may rank higher if Finance requires value reconciliation.

## Reconciliation

Each line gets one outcome: the first rule that applies, in this order (oracle §1).

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Lines in the 60 files | 4,776 | | |
| After header lines | 4,718 | -58 | 58 files have a header, 2 do not |
| After short rows | 4,708 | -10 | Fewer than 12 fields; quarantined |
| After unreadable times | 4,696 | -12 | No usable event time; quarantined |
| After unmapped values | 4,696 | 0 | Event type or category not on the list; none in this sample |
| After invalid purchases | 4,695 | -1 | Purchase with quantity -1; quarantined |
| After identical repeats | 4,669 | -26 | Same event id, same content; dropped |
| After reused ids | 4,658 | -11 | Event id already used by a different event; quarantined |
| After suspected content duplicates | 4,632 | -26 | Same session, product, event type and second under another id; quarantined |
| **Counted** | **4,632** | | |

60 lines are held in quarantine. No quarantined line repeats another in this sample. During replay, previously quarantined records are classified only as `dup_quarantined`. Individual fault totals therefore exclude repeated occurrences of previously quarantined records, while overall reconciliation accounts for every input line. Reconciliation establishes accounting completeness, not that every accepted event is a genuine business transaction.

The same stages by event type (oracle §2):

| Outcome | view | add to cart | checkout | purchase | Total |
|---|---|---|---|---|---|
| Rows with 12 fields | 3,993 | 587 | 21 | 107 | 4,708 |
| Unreadable time | -11 | 0 | 0 | -1 | -12 |
| Invalid purchase quantity | 0 | 0 | 0 | -1 | -1 |
| Identical repeat | -21 | -5 | 0 | 0 | -26 |
| Reused id | -10 | 0 | 0 | -1 | -11 |
| Suspected content duplicate | -26 | 0 | 0 | 0 | -26 |
| **Counted** | **3,925** | **582** | **21** | **104** | **4,632** |

Counted events by category. The category comes from the product when the product is known (oracle §3; see F-06):

| Category | view | add to cart | checkout | purchase | Total |
|---|---|---|---|---|---|
| Phones and Accessories | 1,262 | 182 | 6 | 33 | 1,483 |
| Appliances | 904 | 138 | 7 | 33 | 1,082 |
| Fashion | 890 | 127 | 2 | 17 | 1,036 |
| Groceries | 869 | 135 | 6 | 21 | 1,031 |
| **Total** | **3,925** | **582** | **21** | **104** | **4,632** |

## Findings, ranked by risk

### F-01: Event types and categories arrive under several spellings — Severity: High

- **What it is:** `event_type` has 11 spellings. Ten reduce to view, add to cart and purchase. The eleventh is `checkout` (F-03). `category` has 9 spellings for four categories.
- **How I detected it:** Distinct values in profile §5, then mapped counts in probe §0.
- **Scale:**

| Action | Rows | Spellings |
|---|---|---|
| view | 3,993 | `view` 2,010; `product_view` 684; `View` 662; `PAGE_VIEW` 637 |
| add to cart | 587 | `add_to_cart` 354; `cart_add` 126; `AddToCart` 107 |
| purchase | 107 | `purchase` 64; `PURCHASE` 23; `Purchase` 20 |

  26 rows use a non-standard category spelling, such as `phones & accessories` (probe3e §0).
- **Effect on the client's number:** An exact match on `purchase` misses 43 of 107 purchase rows (40%). The same approach misses 1,983 views and 233 cart adds. Unmapped category spellings would show as extra categories.
- **What I did about it:** map spellings before counting, and quarantine any value not on the list as `unmapped_value`.
  - Decision: count under the mapped name and keep the original value.
  - Rejected alternative: lower-casing only, which leaves `product_view`, `PAGE_VIEW`, `cart_add` and `AddToCart` unmatched.
  - Cost if wrong: an action is counted under the wrong heading.
  - What would change it: a client definition that separates, say, `product_view` from `PAGE_VIEW`.
- **Residual risk:** Events with a new spelling are missing from the scoreboard until someone adds it to the list. There is also a poison-batch risk. The events table refuses an event type it does not know, and one refused row fails its whole batch. If the job let such a row through, it would fail on the same batch at every restart and the scoreboard would stop. Unmapped values must therefore be quarantined before the write. This is tested end to end (TEST 10, `evidence/pipeline/tests_20261217T074249Z.txt`). A file with an unknown event type and a line with an unknown product and category goes through the job: both lines are quarantined as `unmapped_value`, nothing is stored for them, the batch completes, the scoreboard moves by the one valid line, and reconcile passes. The single process gives the same result.

### F-02: One event id is used for two different events — Severity: High

- **What it is:** 12 event ids each appear twice with different content, in two different files.
- **How I detected it:** Compared all columns for repeated ids (probe §1a), then searched for each version's content under other ids (probe3c §1).
- **Scale:** Session, product, time and price differ in all 12. In all 12, the second row's content also exists under another id in the same file. The oracle routes 11 as reused ids. The twelfth (`e-acb3cde9d7d40`) has an unreadable time and is stopped by that earlier rule (oracle §6).
- **Effect on the client's number:** One second row is a purchase worth GHS 2,702.68 (`e-a86171160dac1`). The same purchase is also present as `e-0e51fc503585f`, so counting every row counts it twice. If the later row overwrote the earlier one, the earlier event would be lost.
- **What I did about it:** the first accepted row keeps the id. "First" means the file that landed first (file modification time), then file sequence, then line.
  - Decision: do not count the second row, and quarantine it as a reused id.
  - Rejected alternative: identify events by id plus content, which keeps both rows and counts the repeated content twice.
  - Cost if wrong: a genuine event is left out of the count. None is in this sample, because each of the 11 also exists under another id.
  - What would change it: a reused id whose second row exists under no other id.
- **Residual risk:** The rule depends on order. First arrival is not necessarily the genuine event. The job orders by landing time, then sequence, then line. A test lands two files with a reused id in reverse sequence order, and the first to land wins, in the job and in the oracle (TEST 7, `evidence/pipeline/tests_20261217T074249Z.txt`). The test shows that the ordering policy is applied, not that the first arrival is correct under every arrival order. If files lose their modification times (a restore without `cp -p`), the order may fall back to sequence. Two files with the same modification time are also ordered by sequence.

### F-03: `checkout` may or may not mean a purchase — Severity: High

- **What it is:** 21 rows say `checkout`, which nothing supplied with the feed defines.
- **How I detected it:** Grouped rows by session (probe §2).
- **Scale:** Of 1,818 sessions, 21 have a checkout and no purchase, 106 have a purchase and no checkout, and **none has both**.
- **Effect on the client's number:** Counted purchases are 104. Including checkouts would make them 125, or 20.2% more than the reported count (the 21 checkouts would be 16.8% of 125).
- **What I did about it:** keep `checkout` as its own type and exclude it from purchases.
  - Decision: show checkouts separately, so nothing is hidden and no undefined event is reported as a sale.
  - Rejected alternative: count them as purchases. No session has both, which is consistent with two names for one action, but it does not prove it.
  - Cost if wrong: purchases are understated by 21 in this sample.
  - What would change it: the client's definition, or a longer capture showing how checkouts and purchases relate.
- **Residual risk:** The purchase count may be low until the client answers. This is a question for the client.

### F-04: Confirmed and suspected duplicate events — Severity: High

- **What it is:** Two kinds of repeat. Some rows repeat with the same event id. Others match selected event attributes under a new id and are suspected duplicates.
- **How I detected it:** Compared repeated ids (probe §1b), then compared rows with different ids on session, product, event type and time to the second (probe3f §b, oracle §6).
- **Scale:**

| Kind | Extra rows | view | add to cart | purchase or checkout | Where |
|---|---|---|---|---|---|
| Identical, same id | 26 | 21 | 5 | 0 | All within one file |
| Suspected duplicate, different id | 26 | 26 | 0 | 0 | 3 in the same file, 23 in another file |

  Of the second kind, 6 match exactly as written, 18 differ only in spelling or time format, and 2 also differ in another column. One of those 2 has quantity -1 and then 1. The other has its price in cedis and then in pesewas.
- **Effect on the client's number:** Views would be overstated by 47 and cart adds by 5. No purchase is affected in this sample, though a repeated purchase would count as an extra sale.
- **What I did about it:** drop identical repeats. Treat a row as a suspected duplicate if its session, product, event type and second match a counted row, and its session id is not blank.
  - Decision: I exclude identical repeats and quarantine subsequent suspected duplicates. I do not apply the content rule to minute-precision timestamps.
  - Rejected alternative: require every column to match, which misses the 2 pairs whose quantity or currency unit changed (probe3f §b).
  - Cost if wrong: a customer's genuine second action on the same product in the same second may be excluded, understating engagement and distorting conversion rates.
  - What would change it: purchases being caught by the rule. None is in this sample.
- **Residual risk:**
  - The rule cannot judge 107 rows: 31 have a blank session id and 76 have times without seconds (oracle §7).
  - The first row is kept even when the second looks better. In one pair the kept view has quantity -1.
  - A quarantined row does not reserve its event id, so a later, different event with that id would be accepted. None of the 26 ids repeats in this sample.
  - A re-sent file must not fill the quarantine with copies. Each line is stored there once per reason, and repeats are only counted. In a simulated replay of all 60 files, nothing new was stored: 4,658 lines were repeats of counted events and 60 were already in quarantine (oracle §9). No file was re-sent in the sample itself. In a replay run against the job (30 of 60 files re-uploaded, 2,319 lines), 28 lines were headers, 2,267 repeated counted events and 24 were already in quarantine. The counted events, scoreboard, quarantine and late-arrival tables were identical before and after (`live_replay_20261216T183941Z.txt`).

### F-05: Some events arrive late — Severity: Medium

- **What it is:** Some rows land well after the event happened.
- **How I detected it:** Compared the time in each file name with the event time (profile §9, probe §8). This assumes both use the same clock.
- **Scale:** Of 4,696 rows with a readable time, half arrive within 13 s and 95% within 28 s.

| Delay | Rows | Purchases |
|---|---|---|
| Over 30 s to 60 s | 43 | 1 |
| Over 60 s to 300 s | 32 | 1 |
| Over 300 s to 600 s | 29 | 0 |
| Over 600 s to 1,800 s | 103 | 3 |
| Over 1,800 s to 7,200 s | 0 | 0 |
| Over 7,200 s (longest 108,000 s, 30 hours) | 23 | 0 |

  All 43 rows in the first band have times without seconds, which can overstate the delay by up to 59 s. The table covers every row with a readable time; the figures of 151 and 157 below count only the events that were stored.
- **Effect on the client's number:** The latest purchase arrived 1,020 s (17 minutes) after the event (probe3c §3). 22 counted rows arrived after 1,800 s: 20 views and 2 cart adds. 11 counted rows belong to the previous day, so they change that day's figures (oracle §8).
- **What I did about it:** a minute is provisionally settled 1,800 s after it ends. A later row still updates its minute. Rows more than 300 s late are logged, and those beyond 1,800 s are marked. The job measures lateness from the file's modification time: it logs 157 rows in the sample (151 by file-name time), and 22 are beyond 1,800 s either way (`oracle_live_20261216T183941Z.txt`, `live_replay_20261216T183941Z.txt`).
  - Decision: count every valid event in the minute it happened, however late.
  - Rejected alternative: leave events later than 1,800 s off the scoreboard, which undercounts 22 events here.
  - Cost if wrong: a provisionally settled figure can still change after someone has quoted it. The log shows which ones did.
  - What would change it: purchases arriving after 1,800 s, or a client need for figures that never change.
- **Residual risk:** The gap between 1,800 s and 7,200 s rests on one short sample. Event lateness is distinct from pipeline freshness: an event that arrives 17 minutes after it happened can still be queryable within 30 seconds of landing.

### F-06: The category can contradict the product — Severity: Medium

- **What it is:** Most rows with a non-standard category spelling also name the wrong category for their product.
- **How I detected it:** Compared each row's category with its product's usual category, after correcting spelling (probe3e §1 and §2). Then checked whether the price fits the product (probe3f §a).
- **Scale:**

| Category spelling | Rows | Agree with the product | Disagree |
|---|---|---|---|
| Standard | 4,648 | 4,648 | 0 |
| Non-standard | 26 | 4 | **22** |

  The 22 are 20 views and 2 cart adds. They affect 14 of the 26 four-digit products. In **22 of 22** the price equals the product's own price, and no product in the written category has that price. The evidence supports the product id, not the written category.
- **Effect on the client's number:** Correcting only the spelling would put 22 events under the wrong category. Totals do not change, and no purchase or checkout is affected.
- **What I did about it:** take the category from the product when the product is known, otherwise correct the spelling. Resolved in the category table above.
  - Decision: 4,598 counted rows take their category from the product and 34 from the feed. The written value and the source are kept (oracle §4).
  - Rejected alternative: correct the spelling only.
  - Cost if wrong: if a product id is wrong and the category is right, the event moves to the wrong category.
  - What would change it: a product catalogue from the client.
- **Residual risk:** The product list is derived from this sample (`sql/002_product_category.sql`), because no catalogue was supplied. This is a working reference, not an authoritative catalogue. A new product falls back to its written category. A product that really moves category stays under the old one until the list is updated.

### F-07: Event times arrive in four formats, and some are unreadable — Severity: Medium

- **What it is:** `event_time` mixes four formats, and 12 rows have no usable time.
- **How I detected it:** Grouped values by pattern (profile §6), then parsed them (probe §6).
- **Scale:**

| Form | Rows |
|---|---|
| `2026-12-16 15:19:53` | 3,747 |
| `2026-12-16T15:19:50+00:00` | 617 |
| Milliseconds since 1970 | 253 |
| `16/12/2026 15:19` (no seconds) | 79 |
| Unreadable: impossible date 6, text 4, blank 2 | 12 |
| **Total** | **4,708** |

  The profile shows 3,753 for the first format because it counts by pattern, which includes the 6 impossible dates.
- **Effect on the client's number:** A reader that accepts only the first format loses 949 rows (20%). Of the 12 unreadable rows, 11 are views and one is a purchase of GHS 2,435.47, which is missing from the 104 (oracle §5).
- **What I did about it:** quarantine the 12 unreadable rows.
  - Decision: parse the four recognised formats. Assumption: interpret timestamps without an explicit offset as UTC, supported by the observed `+00:00` offsets and a median file-time delay of about 13 seconds. Interpret slash dates as day-first.
  - Rejected alternative: use the file's time for unreadable rows, which invents a time for a sale.
  - Cost if wrong: timezone or date assumptions could move events into the wrong reporting period. Quarantine excludes one known purchase from the current count.
  - What would change it: a client rule for dating such rows.
- **Residual risk:** Day-first dates are only certain here because the day is 16 (see Could not verify).

### F-08: Some quantities are zero or negative — Severity: Medium

- **What it is:** 31 rows have a quantity of 0, -1 or -2.
- **How I detected it:** Tested every quantity (profile §10), then split by event type (probe §4).
- **Scale:** -1: 11; -2: 11; 0: 9. By type: 25 views, 5 cart adds, 1 purchase.
- **Effect on the client's number:** The purchase is -1 unit at GHS 680.72 (`e-cb74503bb9f01`). Included as it stands, it adds one to the purchase count and takes 680.72 off sales value.
- **What I did about it:** quarantine purchases with an invalid quantity. Views and cart adds still count.
  - Decision: quarantine the 1 purchase. 29 views and cart adds stay in the count (oracle §8), because counting them does not use the quantity. Their stored quantity is empty (NULL), with the value as sent in `quantity_raw` and `is_quantity_invalid` set, so no total of units can include a negative quantity (TEST 1, `evidence/pipeline/tests_20261217T074249Z.txt`).
  - Rejected alternative: treat the purchase as a return. Views and cart adds also carry negative quantities, and those cannot be returned.
  - Cost if wrong: a genuine return is missing, and sales are overstated by its value.
  - What would change it: confirmation from the client that returns are sent this way.
- **Residual risk:** The purchase could be a genuine return. The feed has no field that says so.

### F-09: Two files have no header line — Severity: Medium

- **What it is:** Files 000033 and 000034 start directly with data.
- **How I detected it:** Checked the first line of every file (profile §2, probe §10).
- **Scale:** 2 of 60 files.
- **Effect on the client's number:** Skipping the first line of every file loses two real events, a view and a cart add. Rejecting the two files loses all their rows, including 8 purchases and 1 checkout (probe3c §3).
- **What I did about it:** a line is removed only if it is the header text.
  - Decision: read every line and test it. Accept the documented 12-field structure without a header. Accept a supported 13-name header with matching 13-field rows and preserve the extra field. A 12-field row under that header is `truncated_row`. Headers with 14 or more names declare an unsupported schema; their data rows are quarantined and the header is accounted for separately (F-14). Structural compatibility does not establish the meaning of the extra field.
  - Rejected alternative: skip the first line of every file.
  - Cost if wrong: a header with different wording would be read as data and then quarantined for its unreadable time.
  - What would change it: a guarantee from the source that every file has a header.
- **Residual risk:** A headerless file with its columns in another order would be misread. The first line of both files follows the documented order.

### F-10: Some prices are in pesewas, not cedis — Severity: Medium

- **What it is:** 51 rows carry currency `GHp`, with prices 100 times the cedi price.
- **How I detected it:** Divided each GHp price by 100 and compared it with the GHS price of the same product (probe §3).
- **Scale:** 48 of 51 match exactly and none disagrees. The other 3 have no known product to compare with, but their converted prices each equal a known product's price (probe3e §3). By type: 44 views, 6 cart adds, 1 purchase. 50 of the 51 are counted; one view is a suspected duplicate (F-04).
- **Effect on the client's number:** Counts are not affected. The one purchase is 2 units at 19345 GHp (probe3c §3), worth GHS 386.90. Read as cedis it would be 38,690.00, an overstatement of 38,303.10.
- **What I did about it:**
  - Decision: count the rows, convert GHp to GHS by dividing by 100 and keep the original price and currency. All 48 comparable records matched exactly; the other three rely on the supplied currency label.
  - Rejected alternative: quarantine them, which discards a valid sale.
  - Cost if wrong: a converted sale is understated 100 times.
  - What would change it: a GHp price that is not 100 times the product's GHS price.
- **Residual risk:** The rule trusts the currency label. A pesewa price labelled `GHS` would not be caught.

### F-11: Ten rows are cut short — Severity: Medium

- **What it is:** 10 rows have between 4 and 11 fields instead of 12.
- **How I detected it:** Counted fields per row (profile §3), then printed each one (probe §5).
- **Scale:** 10 rows in 9 files. None of their event ids appears on a complete row.
- **Effect on the client's number:** Six are views. Four are cut before the event type, so a lost purchase cannot be ruled out.
- **What I did about it:** quarantine them.
  - Decision: keep the original line with the reason, once per distinct line.
  - Rejected alternative: fill in the missing fields, which means guessing.
  - Cost if wrong: up to 10 events are missing from the counts.
  - What would change it: the source re-sending complete versions.
- **Residual risk:** The four rows of unknown type stay unknown.

### Follow-up validation outside the original sample

On 18 December, Test 11 verified that empty and whitespace-only IDs go to quarantine before duplicate checks. Test 12 verified that all 12 synthetic purchases count, including eight with unusable prices. Both engines preserved overflow text and converted two valid pesewa amounts. These are synthetic cases and add no rows to the original 4,776-line diagnosis. Evidence is in `evidence/pipeline/tests_20261218T110535Z.txt`.

### F-12: Some prices are formatted text or missing — Severity: Low

- **What it is:** 34 rows have a price that is blank, text or not a plain number.
- **How I detected it:** Tested every price as a number (profile §10).
- **Scale:** `null` 9; `1,240.00` 8; `GHS 240.00` 6; blank 6; `N/A` 5. 33 of the 34 are counted: 28 views, 4 cart adds and 1 checkout (oracle §8).
- **Effect on the client's number:** Counts are not affected. No purchase has an unusable price. One checkout has price `null` (`e-81fd003386e75`), so its value is unknown.
- **What I did about it:** The job reads the price as a number (`try_cast(unit_price AS DECIMAL)` in `jobs/stream_events.py`; GHp divided by 100). When that fails, or the result is 0 or less, the event is still counted:
  - `unit_price_ghs` is stored empty (NULL);
  - `is_price_unusable` is set;
  - the text as sent is kept in `unit_price_raw`.

  In `kloudkart` this applies to 33 stored rows: `null` 9, `1,240.00` 7, `GHS 240.00` 6, blank 6, `N/A` 5. The eighth `1,240.00` line repeats event `e-633d06a96b253` exactly, so it is dropped as a repeat. The oracle expects the same empty price, and reconcile compares it row by row (`jobs/reconcile.py`, section 2).
  - Decision: count the event, leave the price empty, flag it and keep the original text. This includes the 14 that look like formatted numbers. Neither 1,240.00 nor 240.00 matches the price of any four-digit product (profile §10, probe §9), so cleaning the text could store a false price.
  - Rejected alternative: fill in the product's usual price, which reports a price the feed did not send.
  - Cost if wrong: sales value is incomplete if a purchase arrives this way.
  - What would change it: a purchase with an unusable price.
- **Residual risk:** Any total of sales value must state how many rows have no price. The events table refuses an empty price that has no flag, so a missed flag would fail the whole batch (the poison-batch risk in F-01).

### F-13: Some product ids are blank or unfamiliar — Severity: Low

- **What it is:** Some rows have no product id, and others have a five-digit id where the rest have four digits.
- **How I detected it:** Listed every product id (probe §9), then compared price and category with the known products (probe3e §3).
- **Scale:** 24 blank rows (19 views, 4 cart adds, 1 purchase) and 10 five-digit rows (9 views, 1 cart add), each with a different id. One short row also has a five-digit id (probe §5). All 34 complete rows carry the price and usual category of a known four-digit product.
- **Effect on the client's number:** Counts are not affected, because every row has a category. These 34 rows use the written category, since their product is not on the list. Sales by product would miss one purchase, priced at GHS 299.11.
- **What I did about it:**
  - Decision: count the rows and store the product id as sent, or empty if blank.
  - Rejected alternative: infer the product from its price. It fits all 34 rows here, but two products could share a price.
  - Cost if wrong: product-level figures miss up to 34 events.
  - What would change it: a product catalogue from the client.
- **Residual risk:** The five-digit ids could be real products or errors. The files cannot settle it.

### F-14: Some files carry a 13th column, `ab_variant` — Severity: Medium

- **What it is:** In the 10-minute rehearsal run (`landing_rb1`, 200 files), 2 files have a header of 13 names: the 12 documented ones and then `ab_variant`. Their data lines have 13 fields. None of the other folders checked has such a file: `landing/` 0 of 60, `landing_live/` 0 of 90, `landing_lat1/` 0 of 74.
- **How I detected it:** The final full proof (P2) of the rehearsal failed. I then counted fields per line and header width per file (`evidence/runbook/extra_column_20261216T191629Z.txt`).
- **Scale:**
  - 148 lines with 13 fields, all in the 2 files: 136 views, 10 cart adds and 2 purchases worth GHS 2,011.06.
  - 145 distinct ids, none of which appears on a 12-field line elsewhere.
  - Under the current rule, 144 of the 148 are counted: 3 are repeats of the same id and 1 is a suspected content duplicate. Of the 144 counted, 94 have a non-empty `ab_variant` (A 56, B 38), kept in `extra_value`. The other 50 have an empty 13th field (`evidence/findings/width_rule_20261217T075418Z.txt`).
- **Effect on the client's number:** Rejecting the lines would lose 2 purchases and 146 other events. Reading the 13 fields into 12 columns would shift nothing, because the extra value is last, but the value itself would be lost.
- **What I did about it:** the width rule (adopted 17 December), in `jobs/feed_format.py`, used by the job, the single process and the oracle.
  - A line is a header if its first 12 fields are the documented names; more may follow. The file's width is the number of names on its header, or 12 when it has none.
  - A line is used only if it has exactly the file's width, and at most 13 fields. The 13th value is kept in `raw_events.extra_value`.
  - Fewer fields than that is `truncated_row`. More than the width, or more than 13, is `unexpected_columns`. Both are quarantined.
  - **A header of 14 or more names is never counted.** Data lines of 14 or more fields are `unexpected_columns`, and lines of 12 or 13 are `truncated_row`. Shown on a made-up file in `evidence/findings/width_rule_20261217T073812Z.txt` §2.
  - Tested with the job in TEST 8 (`evidence/pipeline/tests_20261217T074249Z.txt`): 13 names with 13 fields used; 12 names with 13 fields, and no header with 13 fields, quarantined.
  - Decision: accept one extra trailing column and keep its value.
  - Rejected alternative: accept any number of extra columns, which would count lines whose layout nobody has seen.
  - Cost if wrong: a file with a second new column is set aside whole, and its events are missing until someone widens the rule. They are in quarantine with their reason, not lost.
  - What would change it: the source documenting the new columns, or a file with 14 names.
- **Residual risk:** What `ab_variant` means is unknown. The value is kept but not used in any count.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Blank customer ids | 2,005 of 4,708 rows (43%) have none (profile §4) | Of 1,262 sessions with more than one row, 542 are blank throughout, 720 are filled throughout and **none mixes the two** (probe §7). Ids are not being lost row by row. This fits customers who are not signed in (inference). The rows are kept. |
| Windows line endings | All 60 files use them (profile §2) | Every line still parses, and the outcomes add up to all 4,776 lines (oracle §1). |

## Could not verify

- **Product categories.** No product catalogue was supplied. The product list is derived from 4,648 clean rows (F-06).
- **Agreement with Finance.** No Finance reference data was supplied, so no total here has been checked against Finance.
- **What `checkout` means.** The sessions do not settle it (F-03).
- **Five-digit product ids.** Without a product catalogue, I cannot say whether they are real products (F-13).
- **Day-first dates.** All 79 slash dates are 16/12/2026, which can only be day-first (probe §6). On days 1 to 12 of a month the order would be ambiguous, and this sample cannot test that.
- **Missing file 000001.** File numbers run from 2 to 61 with no gaps (profile §1). I cannot tell from the files whether a file 000001 ever existed.
- **Whether matching rows under different ids are duplicates.** The 26 rows in F-04 could be repeats or genuine second views.
- **Whether three minutes is representative.** It was not: a later 10-minute run showed a defect absent from this sample (F-14). Rare cases here also rest on very few rows: one negative purchase, one pesewa purchase and one purchase with no readable time. Rates from this sample should not be projected to a full day.

## Overall assessment

The investigation accounts for all 4,776 input lines using explicit handling rules. The accepted dataset contains 4,632 events, including 104 purchases and 21 separately classified checkout events.

The replay evidence supports duplicate-safe processing under the tested conditions. However, internal reconciliation and replay do not establish that every business definition is correct or that the feed agrees with Finance. The main unresolved risks are the meaning of checkout, order-dependent reused ids, potentially genuine repeated views and the absence of authoritative product and Finance reference data.

I consider the accepted dataset suitable for the tested shopper activity scoreboard, subject to these limitations. I would not describe it as independently verified financial reporting data. The objective is to produce a number Nana can understand, challenge and use with knowledge of its limitations.
