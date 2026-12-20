# Memo to Nana

**From:** Zabdiel Addo  
**Date:** 20 December 2026  
**Subject:** Can we use the live scoreboard for the fashion sale?

**Use the scoreboard for the trial, with a freshness check before each decision.** I am fairly confident in the live figures. One thing would change that: Finance's total disagreeing with our purchase count. Have the analyst compare views, cart additions and purchases by category each minute. If cart additions rise while purchases stay flat, check whether shoppers can complete payment before changing the discount. The counts alone cannot tell us why shoppers stopped.

## What I found

**Can resending the same files inflate the numbers? No, in the replay we tested.** Resending 30 of 60 files left both the stored events and the scoreboard unchanged. The first accepted version of an event wins. A correction using the same number needs review. Two genuine actions in the same second can also look identical.

**Can Finance sign off? Not yet.** We accounted for all 4,776 lines in the sample and counted 104 purchases. Another 21 events were labelled “checkout”. If each represents an additional completed order, the count would rise to 125.

**Are we paying for the right size?** The current system has more capacity than today’s traffic requires. At today’s traffic, new events normally appear in about four seconds, and the slowest test, a cold start, took 9.25 seconds. At three times normal traffic, the slowest of ten checks took 6.25 seconds on the current system and 4.75 seconds on a smaller alternative. Both beat the 30-second target. Each test ran for three minutes with two processor cores and 4 GB of memory for processing. The database had no resource limit.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Figures under 30 seconds old | Met in every test, including three times normal traffic | `latency_report.md` |
| Safe when files are sent again | Yes, in the replay tested | `data_findings.md` |
| Every line accounted for | All 4,776 lines in the sample | `data_findings.md` |
| A warning when the scoreboard falls behind | Works; emails a local test inbox only | `runbook.md` |
| An improvement beyond the brief | A backlog of 200 files clears in about 9 seconds instead of 38, once processing is under way. Restart time is additional | `improvement.md` |
| Recovery from a failure | Rehearsed, not yet tested in an unannounced drill | `runbook.md`, `postmortem.md` |

## What I recommend

1. **Keep the current system for the trial.** Consider the smaller option only after it passes interruption and recovery tests.
2. **Assign an on-call engineer and connect alerts to a monitored inbox.** If an alert arrives, pause decisions until it clears and the engineer verifies the counts.
3. **If files keep arriving but the scoreboard stops moving, contact the engineer even without an alert.** A feed full of rejected records can appear fresh.
4. **Ask Finance** to define checkout, supply a daily comparison total and review disputed purchases. We also need an authoritative product list to confirm category assignments.

## What I could not stand behind

- **Agreement with Finance.** No Finance total was available to compare with our purchase count.
- **What “checkout” means.** The 21 checkout events are counted separately until it is defined.
- **Product categories.** No authoritative product list was supplied.
- **A full sale or trading day.** Every test ran for minutes.
- **Recovery from a surprise failure.** Recovery has been rehearsed, but not yet tested in an unannounced drill.
- **A different feed arrangement.** In a short test, sending events through a message queue instead of files stored the same events and totals, and events sent twice were not counted twice. It ran for minutes on one test machine, so I would not switch before the sale.