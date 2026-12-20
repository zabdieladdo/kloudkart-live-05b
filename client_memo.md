# Can we use the live scoreboard for the fashion sale?

**To Nana Adjei, Head of Operations**  
**From Zabdiel Addo · 18 December 2026**

**Use the scoreboard for the trial, with a freshness check before each decision.** Have the analyst compare views, cart additions and purchases by category each minute. If cart additions rise while purchases stay flat, check whether shoppers can complete payment before changing the discount. The counts alone cannot tell us why shoppers stopped.

## Can we trust the numbers?

**Can resending the same files inflate the numbers? No, in the replay we tested.** Resending 30 of 60 files left both the stored events and the scoreboard unchanged. The first accepted version of an event wins. A correction using the same number needs review. Two genuine actions in the same second can also look identical.

**Can Finance sign off? Not yet.** We accounted for all 4,776 lines in the sample and counted 104 purchases. Another 21 events were labelled “checkout”. If each represents an additional completed order, the count would rise to 125. Please ask Finance to define checkout, supply the daily comparison total and review disputed purchases. We also need an authoritative product list to confirm category assignments.

## Are we paying for the right size?

The current system has more capacity than today’s traffic requires. At today’s traffic, new events normally appear in about four seconds, and the slowest test, a cold start, took 9.25 seconds. At three times normal traffic, the slowest of ten checks took 6.25 seconds on the current system and 4.75 seconds on a smaller alternative. Both beat the 30-second target. Each test ran for three minutes with two processor cores and 4 GB of memory for processing. The database had no resource limit.

Keep the current system for the trial. Consider switching after the smaller option passes interruption and recovery tests. We also reduced processing time for a backlog of 200 files from about 38 seconds to 9 seconds once processing was underway. Restart time is additional.

## What I could not verify

- **Agreement with Finance.** No Finance total was available to compare with our purchase count.
- **What “checkout” means.** The 21 checkout events are counted separately until it is defined.
- **Product categories.** No authoritative product list was supplied.
- **A full sale or trading day.** Every test ran for minutes.
- **Recovery from a surprise failure.** Recovery has been rehearsed, but not yet tested in an unannounced drill.
- **A different feed arrangement.** I did not test replacing the current file feed with a message queue.

## Before the sale

Assign an on-call engineer and connect alerts to a monitored inbox. Today they reach a local test inbox. If an alert arrives, pause decisions until it clears and the engineer verifies the counts. If files keep arriving but the scoreboard stops moving, contact the engineer even without an alert. A feed full of rejected records can appear fresh.