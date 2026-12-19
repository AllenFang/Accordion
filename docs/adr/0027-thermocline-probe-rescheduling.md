# ADR 0027 — Re-score folded Thermocline units when the work tail changes

**Status:** Proposed.

**Extends:** [ADR 0015](0015-thermocline-conductor.md) (probe scheduling) and [ADR 0026](0026-thermocline-probe-observations.md) (how probe observations count). This decision does not change the evidence rules in ADR 0026.

## Context

A probe score describes the relevance of a historical unit to the work tail it was scored against, not an intrinsic property of the unit. The old scheduler excluded candidates sent in the previous batch. That avoided some repeat work, but the same history could stay ineligible for another score even as the work changed. Counting distinct observations prevents stale evidence from advancing graduation; it does not decide when to seek a fresh observation.

## Decision

**Re-score at the individually folded stage.** This is where a new observation can still change whether a unit graduates into a stratum. Exclude protected, held, and grouped units from either kind of scoring. Eligible units with no successful score enter the initial-score pool. Units with a successful score enter the rescore pool only if they are individually folded and the current tail differs from the one used for their last successful score. The previous temperature does not determine rescore priority: an old cold score could hide newly relevant work, and an old warm score could outlast a change in focus.

**Use one probe request for both pools.** Select separately so follow-up work cannot crowd out first scores, then send the selected units together against the same tail. Prefer the least recently attempted units in each pool, with time of last success and conversation order as tie-breakers. Using attempt time keeps an error or missing result from giving the same unit priority on every retry. A unit is usually one block; a matched tool call and result are one unit and receive one score. The limits therefore count scoring units, not blocks or model inference windows.

**Compare the tail the probe is actually sent.** The tail is the scoring reference, not a scoring target. Fingerprint the capped protected-tail text sent to Python and compare it with the one last scored successfully for each unit. Python can truncate further by tokens, so a change is a cheap signal that the work may have changed, not a guarantee that the model saw new material. The probe uses excerpts of the original candidate text, not its summary; this does not reopen any fold on the agent's wire.

**Schedule under pressure, never wait for a score.** Check on conductor ticks at or above `warmWater` (80% by default), even with an existing plan below `highWater` (90% by default). Keep at most one request in flight per active conductor generation. The initial request limits are 32 units total, no more than 8 rescores, and at least 4 seconds between dispatches, including failed attempts. These are tuning defaults, not part of the evidence contract. A failed or missing result does not replace the previous score. A valid result can inform the current decision only if it arrives by the existing cutoff; the normal and emergency compression paths do not wait.

## Consequences

The same unit can earn a fresh observation without changes to the candidate set. Work is bounded, but an eligible unit may not be selected before the next decision, and a sudden increase in context pressure can still beat the probe. A warm result can prevent ordinary graduation without reopening the unit; age-based and emergency fallbacks still apply. The controlled regression covers that change in graduation; the fixed-history replay did not exercise ordinary graduation and does not establish how often real probe results arrive in time.

We chose not to rescore all history whenever the tail changes: it spends probe capacity on units where the result cannot affect the next graduation decision. We also chose not to wait for a result at compaction time: probe latency or failure should not delay the budget path.
