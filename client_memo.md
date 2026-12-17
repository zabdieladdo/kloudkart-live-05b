# Memo to Nana

**From:** Zabdiel Addo  
**Date:** 17 December 2026  
**Subject:** Live shopper activity: can you trust it, is it the right size, and what I could not verify

## Short answer

You can use the live scoreboard for operational decisions under the conditions I tested. At today's traffic, new events appeared within 10 seconds in every test run, against your 30-second target. Treat purchase counts as unverified financial figures until the meaning of "checkout" is confirmed and the figures are compared with Finance's.

## What I found

The feed has quality problems, but every one of the 4,776 lines in a three-minute sample was accounted for. Purchases arrive under three spellings, some events are sent more than once, and 21 events are labelled "checkout", which nobody has defined. Counting only the plain word "purchase" would miss about 40% of purchases.

**Can re-sent files inflate the numbers? No, under the tested conditions.** When 30 of 60 files were sent a second time, the scoreboard and stored events were identical afterwards. One limit: if the same event number returns with different content, the first version is kept, so a genuine correction would not be applied.

**Is the system the right size? It is larger than today's traffic needs.** New events normally appear in about four seconds. The slowest result, a cold start, was 9.25 seconds. The system stayed within 30 seconds up to 64 times today's traffic, was at the limit at 128 times (30.6 seconds) and fell behind at 256 times. A smaller program did the same tested work with far less memory and held to 128 times, but it has not been through the recovery drills.

**One improvement:** after a 10-minute outage, the scoreboard now catches up in about 9 seconds instead of 38. It is back inside your 30-second target soon after the system restarts.

## What I recommend

1. **Confirm what "checkout" means.** The sample has 104 purchases and 21 checkouts. If checkout is a completed purchase, the total is 125.
2. **Provide an authoritative product list.** Categories now come from products seen in the feed.
3. **Keep the current system for now.** Revisit its size if sustained traffic approaches 64 times today's, or once the smaller program has passed the recovery drills.
4. **Name who responds to freshness alerts** and connect them to an operational mailbox. They currently go to a test inbox on this machine.

## What I could not verify

- **Agreement with Finance.** No Finance figures were supplied.
- **The meaning of checkout.**
- **Product categories.** No authoritative list was supplied.
- **Day-first dates.** All slash dates in the sample were from 16 December, so a date like 05/06 could be misread.
- **A full trading day.** The tests ran for minutes, not hours.
- **A busy shared machine.** The database had no resource limit in testing.
- **Every duplicate scenario.** Conflicting event numbers and genuine repeated actions remain uncertain.
- **A frozen scoreboard from rejected records.** The alert detects delays, not a feed where every record is set aside.
- **The surprise failure drills.** Recovery is rehearsed, not yet drilled, and the smaller program has not been through them.

Evidence: `data_findings.md`, `latency_report.md` and ADR-004.