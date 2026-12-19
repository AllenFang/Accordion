# ADR 0026 — Count each Thermocline probe observation once

**Status:** Proposed; implemented in `3e77ba2`, pending merge.

**Updates:** [ADR 0015](0015-thermocline-conductor.md), the graduation rules in §5 and the persistence of graduation progress in §7. The rest of that ADR still applies.

## Context

Thermocline can promote an individually folded unit into a deeper summary (a *stratum*) after repeated cold evidence, provided the agent has not recalled or unfolded it. The probe runs asynchronously. The old implementation could count the same cached cold score at several compaction epochs, treating “not scored again” as “confirmed cold again.” It also updated the counter during PREPARE, even though PREPARE could be abandoned.

## Decision

Count distinct probe observations, not epochs that happen to have a cold score. A successful probe run gives each returned score a version. Two observations with the same numeric score can both count; reusing the same version cannot. Each committed epoch can add at most one new cold observation per eligible unit. If no new observation is available, the streak and any existing graduation eligibility stay unchanged. The thresholds remain three cold observations, or six for a unit that was previously warm.

PREPARE computes a draft without spending evidence. The final plan and the graduation decision use the same evidence available at the decision cutoff. An abandoned draft does not advance the counter. An observation that arrives after the cutoff is available for the next decision; compaction never waits for it.

A hot observation, an agent recall or unfold, or loss of eligibility resets the cold streak. A probe request sent before a recall or unfold cannot start a new streak for that unit, even if it returns afterward. A loss of cold evidence alone does not undo an existing fold or stratum.

Keep observations and cold streaks in memory. On restart or resync, start them fresh rather than importing legacy counters that cannot prove which observations were counted. Preserve valid applied strata and the `everWarm` flag.

## Consequences

Ordinary graduation can take longer when probe results are sparse. Cached scores can still inform ordering, but cannot advance a cold streak. Age-based and emergency compaction can still act without graduation when the budget requires it; absence of new evidence is not a promise to keep a unit at its current depth.

We rejected requiring a fresh probe result before compaction: it would couple the budget path to probe latency or availability. Scheduling deliberate rescores, automatically restoring original text, and adding user controls for deep folding are separate decisions.
