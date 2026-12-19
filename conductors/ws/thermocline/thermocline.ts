// thermocline.ts — the Thermocline epoch machine as a conductor-v2 `Conductor`.
//
// Ported from the pre-excision WebSocket server `thermocline.mjs` (commit dc037bc) and rewritten
// against the RAW evented `ConductorHost` contract (core/conductor/contract.ts) instead of the old
// `context/update` / `conductor/commands` / `cap/request` WebSocket protocol. The whole point of
// the owner's "out of process" decision is that the conductor class is written ONLY against
// `ConductorHost`: in Phase C a remote SDK will mirror truth into a local `ConductorHost` inside a
// separate Node process (see runner.mjs), and the SAME class runs there unchanged. Because it is
// written against `ConductorHost`, it is ALSO fully unit-testable in-process against TestHost today.
//
// The double-buffered epoch lifecycle (ADR 0015 §3), mapped onto the new contract:
//
//   HOLD      — leave live overlays unchanged; only restore validated strata not yet applied. No LLM.
//   PREPARE   — crossing warmWater: `prepareEpoch` plans the next target and fires every L2/L3
//               `host.complete` in PARALLEL off to the side. A `prepareToken` generation guard
//               discards a superseded prepare (a newer prepare, an emergency, an agent unfold).
//   COMMIT    — re-draft from the latest evidence, reconcile touches, substitute real summary costs
//               and top up to cap. Propose the delta and record evidence only when it is accepted.
//   EMERGENCY — over the hard cap → a DETERMINISTIC plan (no LLM), proposed immediately.
//
// locks: ["human-steering"] ONLY. `agent-unfold` stays UNLOCKED on purpose — the agent's unfold IS
// graduation gate ②. `recall` is never lockable (ADR 0011 floor).
//
// wire-departing: we declare a SMALL `holdWireUpToMs` and use the pre-model-call `wire-departing`
// event as the last-line HARD-CAP guarantee, running the SAME deterministic emergency (no LLM, no
// inline disk I/O — persistence is deferred off every hook path). The emergency's ops are INVOKED
// synchronously (so the fold rides the departing wire), and the only `await` is the async-by-contract
// (v2) `propose` itself, which settles on a microtask inside the hold window. The expensive
// PREPARE/LLM machinery runs on `turn-committed`, never inside the hold window.
import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync, renameSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type {
	Conductor,
	ConductorHost,
	HostEvent,
	StateChange,
	ViewBlock,
	LockName,
	Op,
} from "../../../core/conductor/contract";
import type { ConductorView } from "../../../core/conductor/view";
import type { Config, Plan, ThermoState, Applied, Unit, Graduation, TemperatureObservation } from "./policy";
import {
	DEFAULT_CFG,
	buildUnits,
	project,
	updateGraduation,
	planEpoch,
	capOf,
	foldBody,
	foldableMemberIds,
	stratumSummary,
	stratumDigestKey,
	buildDigestPrompt,
	buildStratumPrompt,
} from "./policy";
import { scoreCandidates, tailTextFromView, type Scorer } from "./scorer";
import { ProbeSchedule } from "./probeSchedule";

const ID = "thermocline";
const LABEL = "Thermocline";

/** A stratum the conductor has actually committed to the engine (tracks its live group id). */
interface AppliedStratum {
	firstId: string;
	lastId: string;
	unitIds: string[];
	memberIds: string[];
	/** The full tagged summary string on the wire (or null for a drop). */
	summary: string | null;
	summaryTokens: number;
	/** The engine group id (`g:<firstMember>`); needed to `ungroup` it later. */
	groupId: string | null;
}

/** The desired next state a plan renders — the diff target for `applyDesired`. */
interface Desired {
	/** id → bare (untagged) fold body. */
	folds: Map<string, string>;
	strata: {
		firstId: string;
		lastId: string;
		unitIds: string[];
		memberIds: string[];
		summary: string | null;
		summaryTokens: number;
	}[];
}

/** Dwell and observation versions don't survive a restart; only strata and everWarm do. */
interface PersistedState {
	strata: AppliedStratum[];
	everWarm: string[];
}

function emptyGraduation(): Graduation {
	return { dwell: new Map(), consumed: new Map(), eligible: new Set(), graduated: new Set() };
}

export interface ThermoclineOptions {
	/** Override any policy tuning constant. */
	cfg?: Partial<Config>;
	/** Injected temperature scorer. Default: the real Python attention probe. Tests pass a fake. */
	scorer?: Scorer;
	/** Monotonic milliseconds, injectable so replay and tests can control the probe cooldown. */
	probeNow?: () => number;
	/** Directory for `thermocline-state-<sessionKey>.json`. Default `~/.accordion/conductors`. Tests
	 *  pass a temp dir so the real `~/.accordion` is never touched. */
	persistDir?: string;
	/** Session identity for the persist filename. `null`/undefined ⇒ persistence disabled. In Phase C
	 *  the runner supplies this from the session; the class never derives it from the host. */
	sessionKey?: string | null;
}

/** Persist filename for a session key. */
function persistPath(dir: string, key: string): string {
	return join(dir, `thermocline-state-${key}.json`);
}

export class ThermoclineConductor implements Conductor {
	readonly id = ID;
	readonly label = LABEL;
	readonly description =
		"Attention-gated LLM compression in deliberate epochs; live tokens stay at or under budget whenever " +
		"protected/held content leaves room to compress, else the shortfall is surfaced as OVERFLOW — never silent.";
	// human-steering ONLY — agent-unfold stays open (the agent's unfold is graduation gate ②).
	readonly locks: readonly LockName[] = ["human-steering"];
	// Small hold: the pre-model-call wire-departing hook runs a strictly deterministic emergency.
	readonly holdWireUpToMs = 200;

	private readonly cfg: Config;
	private readonly scorer: Scorer;
	private readonly probeNow: () => number;
	private readonly persistDir: string;
	private readonly sessionKey: string | null;

	private host!: ConductorHost;
	private off: (() => void) | null = null;
	private attached = false;

	// ── applied state (the FRONT buffer — what we have committed to the engine) ──
	private appliedFolds = new Map<string, string>(); // id → bare fold body
	private appliedStrata: AppliedStratum[] = [];
	private appliedPlan: Plan | null = null;

	// ── graduation: committed evidence only; PREPARE works on a draft ──
	private grad = emptyGraduation();
	private everWarm = new Set<string>();
	private invalidatedThrough = new Map<string, number>();

	// ── scoring (from the attention probe) ──
	private observations = new Map<string, TemperatureObservation>();
	private probeRunId = 0;
	private scoringInFlight = false;
	private probeSchedule = new ProbeSchedule();

	// ── agent/human touch tracking (resets dwell, vetoes graduation) ──
	private agentTouched = new Map<string, number>();
	private touchSequence = 0;

	// ── digest cache: key → LLM summary text (survives across epochs) ──
	private digestCache = new Map<string, string>();

	// ── PREPARE state ──
	private preparing = false;
	private prepareToken = 0;

	// ── tick serialization ──
	// Ticks (`blocks-appended` / `turn-committed`) are async — each awaits its proposes (and, on the
	// remote host, those cross a socket). Two closely-spaced events could otherwise interleave two
	// runTick bodies that share appliedFolds/appliedStrata/appliedPlan/preparing. Chain them so a tick
	// never starts until the previous one has fully settled; a rejected tick is swallowed so it never
	// poisons the chain. `null` means idle (no tick in flight or queued) — the next tick then runs its
	// SYNCHRONOUS prefix during dispatch, preserving the pre-serialization timing (e.g. a tick firing
	// PREPARE's `host.complete` before the dispatching event returns). The wire-departing EMERGENCY
	// deliberately does NOT ride this chain (it must ride the departing wire promptly) — see
	// `onWireDeparting`.
	private tickChain: Promise<void> | null = null;

	// ── per-tick / bookkeeping ──
	private restoredPendingValidation = false;
	private lastAction: "hold" | "epoch" | "emergency" = "hold";
	private lastFill = 0;
	private lastStatusText = "";
	private abort = new AbortController();

	// ── IRREDUCIBLE OVERFLOW (P1-4) ── re-derived fresh every epoch from `Plan.irreducible` (never
	// cached across a config change) by `commit()`, the ONE place both the deterministic emergency
	// path and the LLM-prepared path converge. Gates PREPARE in `runTick` so an un-winnable plan
	// doesn't burn a `host.complete` call every event; cleared the instant `commit()` (or a
	// still-under-cap tick) observes the projection fits again. See `setOverflowState`/`sendStatus`.
	private irreducibleOverflow = false;
	private overflowTokens = 0;
	private overflowCapTokens = 0;
	private overflowProtectedTokens = 0;
	private overflowHeldTokens = 0;

	constructor(opts: ThermoclineOptions = {}) {
		this.cfg = { ...DEFAULT_CFG, ...(opts.cfg ?? {}) };
		this.scorer = opts.scorer ?? scoreCandidates;
		this.probeNow = opts.probeNow ?? (() => performance.now());
		this.persistDir = opts.persistDir ?? join(process.env.ACCORDION_HOME || homedir(), ".accordion", "conductors");
		this.sessionKey = opts.sessionKey ?? null;
	}

	// ── Conductor lifecycle ─────────────────────────────────────────────────────
	attach(host: ConductorHost): void {
		this.host = host;
		this.attached = true;
		this.resetEvidence();
		this.tickChain = null;
		this.restore();
		this.off = host.on((e) => this.onEvent(e));
	}

	detach(): void {
		this.attached = false;
		this.off?.();
		this.off = null;
		// Cancel any in-flight completions + probe; discard a pending prepare.
		this.abort.abort();
		++this.prepareToken;
		this.preparing = false;
	}

	// ── event routing ───────────────────────────────────────────────────────────
	private onEvent(e: HostEvent): void | Promise<void> {
		if (!this.attached) return;
		switch (e.type) {
			case "blocks-appended":
			case "turn-committed":
				// Serialize onto the tick chain so two closely-spaced events never interleave two tick
				// bodies. Return the queued promise so the host can still await this tick settling (its
				// proposes are async by contract v2) — e.g. a test driver, or an awaiting host.
				return this.enqueueTick();
			case "state-changed":
				return this.onStateChanged(e.changes);
			case "wire-departing":
				return this.onWireDeparting();
			case "resync":
				this.onResync();
				return;
		}
	}

	/**
	 * Agent recall/unfold is graduation gate ②; a human edit resets graduation via `held` next tick.
	 *
	 * P2 FIX — a human raising `setProtect` (a `what:"protect"` change) can HEAL an already-applied
	 * fold, or PRUNE an already-applied stratum's group, UNDERNEATH the conductor: Truth's
	 * `healProtected`/`pruneProtectedGroups` run synchronously inside `setProtect`, BEFORE this
	 * event even fires — and the event itself carries NO block ids (see `StateChange`), so nothing
	 * else would ever surface which id(s) healed. Because thermocline locks `human-steering` (the
	 * ONLY other channel through which a human could directly fold/unfold/pin a block), a `protect`
	 * heal is the ONE remaining way `appliedFolds`/`appliedStrata` can silently drift from reality.
	 * React to it the same tick: reconcile our applied-state bookkeeping against the live view (see
	 * `reconcileAppliedAgainstView`) and kick a tick so `project()`/fill catches up PROMPTLY, rather
	 * than sitting stale until the next natural blocks-appended/turn-committed event.
	 */
	private onStateChanged(changes: readonly StateChange[]): void | Promise<void> {
		let sawAgentTouch = false;
		let sawProtectChange = false;
		for (const c of changes) {
			// gate ②: consume by:"agent" edits — the "recall" what-variant AND agent "unfold".
			if (c.by === "agent" && (c.what === "recall" || c.what === "unfold") && c.id) {
				this.noteTouch(c.id);
				sawAgentTouch = true;
				// An agent UNFOLD (not a read-only recall) forced the block standing-open.
				if (c.what === "unfold") this.appliedFolds.delete(c.id);
			}
			// humanOverride ids are NOT added here: the view's per-block `held` flag already reflects
			// them next tick and policy's graduation resets on `held`. Adding them would permanently
			// poison an id a human merely folded-then-unfolded.
			if (c.what === "protect") sawProtectChange = true;
			if (c.by === "agent" && c.what === "ungroup" && c.groupId) {
				const prior = this.appliedStrata.find((s) => s.groupId === c.groupId);
				if (!prior) continue;
				for (const id of prior.memberIds) this.noteTouch(id);
				sawAgentTouch = true;
				this.appliedStrata = this.appliedStrata.filter((s) => s !== prior);
			}
		}
		// On ANY agent touch, UNCONDITIONALLY discard an in-flight prepare so the veto can't be missed:
		// the in-flight prepare's plan is local and may fold the touched unit. Agent unfolds are rare;
		// the next tick re-prepares if still needed.
		if (sawAgentTouch && this.preparing) {
			++this.prepareToken;
			this.preparing = false;
		}
		if (sawProtectChange && this.reconcileAppliedAgainstView()) {
			// Something was ACTUALLY healed/pruned underneath us — re-evaluate promptly instead of
			// waiting for the next natural blocks-appended/turn-committed event.
			return this.enqueueTick();
		}
	}

	private noteTouch(id: string): void {
		this.agentTouched.set(id, ++this.touchSequence);
		this.invalidatedThrough.set(id, this.probeRunId);
	}

	private resetEvidence(): void {
		this.abort.abort();
		this.abort = new AbortController();
		++this.prepareToken;
		this.preparing = false;
		this.grad = emptyGraduation();
		this.invalidatedThrough.clear();
		this.agentTouched.clear();
		this.observations.clear();
		this.probeSchedule = new ProbeSchedule();
		this.scoringInFlight = false;
	}

	/** Keep only overlays the rebuilt Truth still has; never replay a stale pending plan. */
	private onResync(): void {
		this.resetEvidence();
		this.reconcileAppliedAgainstView();
		this.appliedPlan = null;
		this.digestCache.clear();
		if (!this.appliedStrata.length) this.restore();
	}

	/** LAST-LINE HARD-CAP guarantee, right before the wire departs to the model. Strictly
	 *  deterministic (no LLM, no inline disk I/O); the only `await` is the async-by-contract (v2)
	 *  `propose` inside `runEmergency`, whose ops are INVOKED synchronously so the emergency fold
	 *  rides this wire — the awaited tail settles on a microtask, inside the declared hold window.
	 *
	 *  Deliberately does NOT ride the tick chain: the emergency must run the instant the wire departs,
	 *  never queued behind a slow in-flight tick. When it DOES overlap an in-flight tick (that tick is
	 *  suspended at its own `await host.propose`), the two are backstopped by the engine, not by luck —
	 *  every mutation funnels through `applyDesired`, which reconciles `appliedFolds`/`appliedStrata`
	 *  from the propose's REAL per-op results (a duplicate/stale op clamps to a no-op, never
	 *  double-recorded), and `runEmergency` bumps `prepareToken` + clears `preparing` synchronously so
	 *  a concurrent prepare is discarded. Any residual bookkeeping drift is reconciled against
	 *  the live view before the next decision. */
	private async onWireDeparting(): Promise<void> {
		const view = this.materialize();
		// Defense in depth — see `reconcileAppliedAgainstView`: this is another project()-computing
		// site, and the wire may depart before a protect-triggered tick has had a chance to settle.
		this.reconcileAppliedAgainstView();
		if (project(view, this.appliedForProject()) > capOf(view)) {
			await this.runEmergency(view);
		}
	}

	// ── view + state adapters ─────────────────────────────────────────────────────
	private materialize(): ConductorView {
		const stats = this.host.stats();
		return {
			blocks: this.host.blocks().slice() as ViewBlock[],
			budget: stats.budget,
			contextWindow: stats.contextWindow,
			// RAW baseline, NOT stats.liveTokens. The policy's `project()` re-derives OUR savings from a
			// baseline where none of our folds/strata are applied. In the new engine our folds PERSIST,
			// so stats.liveTokens ALREADY reflects them — feeding that in would double-count our own
			// folding (fill/projection would read far too low). Because we hold `human-steering`, the
			// ONLY foldable overlay is ours, so the "none-of-mine-folded" baseline is exactly
			// stats.fullTokens (both calibrated aggregates, ADR 0025). CORRECTED (issue #11 F1):
			// `project(view, appliedForProject())` only APPROXIMATES stats.liveTokens with our folds
			// applied, not reproduces it exactly — every per-fold/per-stratum term it subtracts
			// (`ViewBlock.tokens`/`foldedTokens`, and `summaryTokens`, which MUST come from the host's
			// calibrated `countTokens` — see `planWithRealStratumTokens`) is itself calibrated, but
			// `project()` sums PER-BLOCK calibrated terms while `stats.liveTokens` calibrates the raw
			// sum ONCE, so the two can drift by a few tokens of rounding smear once `calibration !== 1`
			// (the same per-block-vs-aggregate smearing ADR 0025's Consequences section already names),
			// never by an order of magnitude — an uncalibrated `summaryTokens` was the order-of-
			// magnitude bug (F1), not this rounding smear.
			liveTokens: stats.fullTokens,
			protectedFromIndex: stats.protectedFromIndex,
			protectTokens: stats.protectTokens,
		};
	}

	private gradState(): ThermoState {
		return {
			...this.grad,
			everWarm: this.everWarm,
			agentTouched: new Set(this.agentTouched.keys()),
		};
	}

	private appliedForProject(): Applied {
		return {
			foldedIds: new Set(this.appliedFolds.keys()),
			// Applied strata can outlive a calibration observation. Recount the exact wire summary
			// so project() compares values measured under the host's current calibration.
			strata: this.appliedStrata.map((s) => ({
				memberIds: s.memberIds,
				summaryTokens: s.summary == null ? 0 : this.host.countTokens(s.summary),
			})),
		};
	}

	/**
	 * VIEW-DERIVED RECONCILIATION (P2 fix) — a human raising `setProtect` mid-session can HEAL an
	 * already-applied fold (Truth's `healProtected`) or PRUNE an already-applied stratum's group
	 * (`pruneProtectedGroups`) UNDERNEATH the conductor: both run synchronously inside `setProtect`,
	 * BEFORE the `state-changed{what:"protect"}` event even fires, and that event carries NO block
	 * ids — so nothing tells us WHICH id(s) healed. `project()` doesn't re-derive its own savings
	 * from live fold state either: for a fold it subtracts `tokens − foldedTokens` for every id in
	 * `appliedFolds` unconditionally, and for a stratum it subtracts `Σ member tokens − summaryTokens`
	 * for every entry in `appliedStrata` unconditionally — so a STALE entry keeps crediting a saving
	 * that no longer exists on the wire, fill under-reports, and the hard-budget invariant is
	 * defeated with NO overflow status. Because thermocline locks `human-steering` (a human can't
	 * directly fold/unfold/pin while it's held), a `protect` heal is the ONE remaining channel this
	 * can happen through.
	 *
	 * The fix: re-derive both applied sets from the ACTUAL current view/groups rather than trusting
	 * our own memory of what we last applied.
	 *   - an `appliedFolds` entry whose block no longer renders `folded` (healed, or vanished) is
	 *     dropped;
	 *   - an `appliedStrata` entry whose engine group id no longer exists is dropped (a restored-but-
	 *     not-yet-grouped entry — `groupId == null` — is left alone; there is nothing in the engine
	 *     to check yet).
	 *
	 * Dropping an entry never re-folds it here: the freed block/members simply fall OUT of our
	 * bookkeeping and become visible to `project()`/`planEpoch` again through the NORMAL epoch
	 * machinery (HOLD/PREPARE/EMERGENCY) on its own schedule, which already refuses to fold/group
	 * inside the (now possibly larger) protected tail via the engine's own protected clamp — forcing
	 * an immediate re-fold here would just be clamped right back. Cheap (two small-map scans + one
	 * `host.groups()` read) and self-contained: no new host event, no disk I/O, safe on every tick.
	 *
	 * Returns whether anything was actually dropped, so `onStateChanged` can kick a tick ONLY when
	 * there was real drift to react to — a `protect` change that heals/prunes nothing (e.g. the
	 * routine `setProtect` call during initial setup, before any epoch has ever applied anything) must
	 * stay a complete no-op, exactly as before this fix, rather than spuriously firing a tick against
	 * an empty/pre-epoch view (which could, for one, trip `validateRestoredStrata` before the first
	 * real blocks have even landed).
	 */
	private reconcileAppliedAgainstView(): boolean {
		let changed = false;
		for (const [id] of this.appliedFolds) {
			const b = this.host.get(id);
			if (!b || !b.folded) {
				this.appliedFolds.delete(id);
				this.invalidatedThrough.set(id, this.probeRunId);
				changed = true;
			}
		}
		if (this.appliedStrata.length) {
			const liveGroups = new Map(this.host.groups().map((g) => [g.id, g]));
			const kept = this.appliedStrata.filter((s) => {
				if (s.groupId == null) return true; // pending restore
				const live = liveGroups.get(s.groupId);
				return live?.folded && sameIdSet(live.memberIds, s.memberIds);
			});
			if (kept.length !== this.appliedStrata.length) {
				this.appliedStrata = kept;
				changed = true;
			}
		}
		return changed;
	}

	// ── the main steady-state tick ─────────────────────────────────────────────────
	/** Run a tick, serialized: if one is already in flight/queued, chain behind it (deferred — it must
	 *  wait); if the chain is idle, START NOW so the tick's synchronous prefix executes during this
	 *  dispatch (the pre-serialization timing). Either way the returned promise resolves when THIS tick
	 *  has settled, and a rejection is swallowed on the stored chain so one failed tick never poisons
	 *  the chain for later ticks. */
	private enqueueTick(): Promise<void> {
		const start = (): Promise<void> => (this.attached ? this.runTick() : Promise.resolve());
		const prev = this.tickChain;
		const settled = (prev ? prev.then(start) : start()).catch(() => {});
		this.tickChain = settled;
		// When the tail settles with nothing queued after it, return to idle so the next tick runs its
		// synchronous prefix again. If another tick was chained on, it now owns the tail and clears it.
		void settled.then(() => {
			if (this.tickChain === settled) this.tickChain = null;
		});
		return settled;
	}

	private async runTick(): Promise<void> {
		const view = this.materialize();
		const signal = this.abort.signal;

		this.validateRestoredStrata(view);
		// See `reconcileAppliedAgainstView` — before every project()/fill read, drop any appliedFolds/
		// appliedStrata entry the engine already healed/pruned out from under us (a protect-raise).
		this.reconcileAppliedAgainstView();

		const cap = capOf(view);
		let fill = cap > 0 ? project(view, this.appliedForProject()) / cap : 0;

		this.pruneMaps(view, buildUnits(view.blocks));

		// EMERGENCY: already over budget — deterministic, immediate, no LLM. Awaited so the
		// re-measure below reads the reconciled applied-state (the async-by-contract propose has
		// settled), exactly as the pre-migration synchronous propose gave it same-tick.
		if (fill > 1.0) {
			await this.runEmergency(view);
			if (signal.aborted) return;
			// Re-measure AFTER the emergency compressed. (Refinement over the .mjs port, which used the
			// stale pre-emergency fill and thus kicked a redundant LLM epoch after every emergency — the
			// "two cache misses in quick succession" the ADR flagged.) A PREPARE fires below only if the
			// deterministic emergency could NOT bring us under warmWater (e.g. an oversized protected tail).
			fill = cap > 0 ? project(view, this.appliedForProject()) / cap : fill;
		} else {
			// Under cap on the RAW baseline — a stale irreducible-overflow flag from an earlier tick no
			// longer applies. Clear it here too (not just in commit()) so a config change that drops fill
			// straight under 1.0 self-heals without waiting for another emergency to re-check.
			this.irreducibleOverflow = false;
			this.overflowTokens = 0;
		}
		this.lastFill = fill;

		// ANTICIPATE: approaching warmWater and no prepare in flight → start one. Gated on
		// `!irreducibleOverflow`: PREPARE fires real `host.complete` (LLM) calls, and once the ladder has
		// told us THIS configuration cannot reach cap no matter what we compress (the protected tail
		// alone exceeds it — see Plan.irreducible), re-running PREPARE every tick would burn an LLM call
		// on an UN-WINNABLE plan for nothing. Park like HOLD instead; `runEmergency`/`commit` re-check
		// fresh every tick (deterministic, no LLM) and clear the flag the instant it becomes winnable.
		if (fill >= this.cfg.warmWater && !this.preparing && !this.irreducibleOverflow && this.needNewEpoch(fill)) {
			this.preparing = true;
			const token = ++this.prepareToken;
			void this.prepareEpoch(view, token).catch(() => {
				if (this.prepareToken === token) this.preparing = false;
			});
		}

		// HOLD may materialize a saved stratum, but must not replay a superseded epoch's plan.
		await this.holdOrRestore();
		if (signal.aborted) return;

		// Background scoring: schedule even in HOLD, but never wait for a result.
		this.maybeScore();

		this.sendStatus();
	}

	/** A new epoch is warranted when there is no plan, OR the projected fill is already ≥ highWater. */
	private needNewEpoch(fill: number): boolean {
		if (!this.appliedPlan) return true;
		if (fill >= this.cfg.highWater) return true;
		return false;
	}

	private retainedPlan(view: ConductorView): Pick<Plan, "folds" | "strata"> {
		const folds: Plan["folds"] = [];
		for (const u of buildUnits(view.blocks)) {
			const ids = u.blocks.filter((b) => b.folded && !b.grouped && this.appliedFolds.has(b.id)).map((b) => b.id);
			if (ids.length) folds.push({ unitId: u.id, ids, tier: "trim", kept: true });
		}
		const byId = new Map(view.blocks.map((b) => [b.id, b]));
		const strata = this.appliedStrata.filter((s) => s.memberIds.every((id) => byId.has(id))).map((s): Plan["strata"][number] => ({
			ids: [s.firstId, s.lastId], unitIds: s.unitIds, memberIds: s.memberIds,
			digestKind: s.summary == null ? "drop" : "summary",
			keptSummary: s.summary,
			summaryTokens: s.summary == null ? 0 : this.host.countTokens(s.summary),
		}));
		return { folds, strata };
	}

	private draftEpoch(view: ConductorView, deterministic = false) {
		const state = this.gradState();
		const grad = updateGraduation(state, view, this.observations, this.cfg, this.probeRunId, this.invalidatedThrough);
		const scores = new Map([...this.observations].map(([id, obs]) => [id, obs.score]));
		const retained = this.retainedPlan(view);
		const plan = planEpoch(view, scores, state, this.cfg, { deterministic, graduated: grad.graduated, retained });
		return { plan, grad, state, scores, retained };
	}

	// ── EMERGENCY: deterministic plan, no LLM, immediate ─────────────────────────────
	private async runEmergency(view: ConductorView): Promise<void> {
		const token = ++this.prepareToken;
		this.preparing = false;
		const applied = await this.commit(view, this.draftEpoch(view, true), undefined, token);
		if (applied) this.lastAction = "emergency";
	}

	// ── PREPARE: score + LLM summaries + commit (async, off every hook path) ─────────
	private async prepareEpoch(view: ConductorView, token: number): Promise<void> {
		// Speculate only. A superseded PREPARE must not spend a probe observation.
		const { plan } = this.draftEpoch(view);

		// 2. Fire host.complete for every digest/stratum not cached.
		const units = buildUnits(view.blocks);
		const byUnit = new Map(units.map((u) => [u.id, u]));
		const jobs: Promise<{ key: string; text: string } | null>[] = [];

		for (const f of plan.folds) {
			if (f.kept || f.tier !== "digest") continue;
			if (this.digestCache.has(f.unitId)) continue;
			const u = byUnit.get(f.unitId);
			if (!u) continue;
			const { system, prompt } = buildDigestPrompt(u);
			jobs.push(
				this.host
					.complete({ system, prompt, maxOutputTokens: 120, signal: this.abort.signal })
					.then((r) => ({ key: f.unitId, text: r.text }))
					.catch(() => null), // rejection → null → emitOps falls back to deterministicDigest
			);
		}
		for (const s of plan.strata) {
			if (s.digestKind !== "summary" || s.keptSummary !== undefined) continue;
			const key = stratumDigestKey(s.ids);
			if (this.digestCache.has(key)) continue;
			const stratumUnits = s.unitIds.map((id) => byUnit.get(id)).filter(Boolean) as Unit[];
			if (!stratumUnits.length) continue;
			const { system, prompt } = buildStratumPrompt(stratumUnits);
			jobs.push(
				this.host
					.complete({ system, prompt, maxOutputTokens: 600, signal: this.abort.signal })
					.then((r) => ({ key, text: r.text }))
					.catch(() => null),
			);
		}

		const results = await Promise.allSettled(jobs);

		// A newer prepare or an emergency may have superseded this one. Discard cleanly — do NOT clear
		// `preparing` from a stale branch (the live owner manages that flag).
		if (this.prepareToken !== token) return;

		// Cache only real, non-empty text — an empty response must fall back to the deterministic tier,
		// not surface as a bare `{#code FOLDED}` tag with no body.
		for (const r of results) {
			if (r.status === "fulfilled" && r.value && r.value.text && r.value.text.trim()) {
				this.digestCache.set(r.value.key, r.value.text);
			}
		}

		// Decision cutoff: take a fresh view and re-draft from the SAME committed evidence,
		// using all observations available now. Don't wait for a probe or for any new digest jobs.
		const live = this.materialize();
		await this.commit(live, this.draftEpoch(live), this.digestCache, token);
		if (this.prepareToken === token) {
			this.preparing = false;
			this.sendStatus();
		}
	}

	// ── COMMIT: reconcile + real tokens + top-up, then propose ONE transaction ─────────
	private async commit(
		view: ConductorView,
		draft: ReturnType<ThermoclineConductor["draftEpoch"]>,
		digests: Map<string, string> | undefined,
		token: number,
	): Promise<boolean> {
		const touchSequence = this.touchSequence;
		// Drop new moves involving touched blocks, but keep their current representation.
		const touched = draft.state.agentTouched!;
		let working = reconcilePlan(draft.plan, touched);
		const members = new Set(working.strata.flatMap((s) => s.memberIds));
		const folded = new Set(working.folds.map((f) => f.unitId));
		working = { ...working, folds: [...working.folds, ...draft.retained.folds.filter(
			(f) => !folded.has(f.unitId) && !f.ids.some((id) => members.has(id)),
		)] };
		// (2) substitute REAL summary tokens so the projection reflects the actual wire, then
		// (3) top up deterministically until projected ≤ cap with those real tokens.
		working = planWithRealStratumTokens(working, digests, (t) => this.host.countTokens(t));
		working = this.topUpToCap(working, view, working.cap || capOf(view), draft);

		const finalProjected = project(view, appliedShapeOf(working));
		const finalCap = working.cap || capOf(view);
		working = { ...working, projected: finalProjected };

		// IRREDUCIBLE OVERFLOW (P1-4) — the ONE place both the deterministic emergency path and the
		// LLM-prepared path converge, so this is the single canonical detection site for both. Never
		// silent: `working.irreducible` was just re-stamped by topUpToCap from the REAL post-commit
		// projection (real summary tokens, every top-up move already tried), so a `true` here means the
		// hard-budget invariant genuinely cannot be met by this configuration — see setOverflowState.
		this.setOverflowState(working.irreducible === true, finalProjected, finalCap, view);

		const desired = this.desiredFromPlan(working, digests, view);
		const accepted = await this.applyDesired(desired);
		if (!accepted || this.prepareToken !== token) return false;
		this.appliedPlan = working;
		this.grad = draft.grad;

		// Don't clear a new recall that arrived while the proposal was crossing the socket.
		for (const [id, sequence] of this.agentTouched) {
			if (sequence <= touchSequence) this.agentTouched.delete(id);
		}
		this.schedulePersist();
		this.lastAction = "epoch";
		this.sendStatus();
		return true;
	}

	/** Record (or clear) the irreducible-overflow signal so `sendStatus` can surface it with the exact
	 *  numbers and `runTick` can gate PREPARE off an un-winnable plan. Always overwrites — there is no
	 *  latching to a stale `true`, so a config change that makes the projection fit again clears it on
	 *  the very next `commit()` (see also the `runTick` `fill <= 1.0` reset for the case where a change
	 *  drops fill under 1.0 before an emergency/commit even runs). */
	private setOverflowState(irreducible: boolean, projected: number, cap: number, view: ConductorView): void {
		this.irreducibleOverflow = irreducible;
		this.overflowTokens = irreducible ? Math.max(0, projected - cap) : 0;
		this.overflowCapTokens = cap;
		if (irreducible) {
			this.overflowProtectedTokens = protectedTailTokens(view);
			// Held (human-pinned) content OUTSIDE the tail is an equally genuine, equally immovable
			// contributor to the irreducible floor — a conductor may never override a pin either. See
			// `heldOutsideTailTokens` / the status text in `sendStatus`.
			this.overflowHeldTokens = heldOutsideTailTokens(view);
		}
	}

	/**
	 * BLOCKER 1 — guarantee the agent NEVER receives a batch whose projected live exceeds cap, using
	 * the REAL summary token counts. Deterministically merges extra folds/age-strata into the plan
	 * (skipping already-claimed units/members), then, if still over, drops our OWN strata oldest-first.
	 * Always terminates: the deterministic floor (folds + protected tail) is ≤ cap by planEpoch's
	 * hard-cap guarantee. Mutates + returns `plan`.
	 */
	private topUpToCap(plan: Plan, view: ConductorView, cap: number, draft: ReturnType<ThermoclineConductor["draftEpoch"]>): Plan {
		// settle() is the ONE exit path: it (re-)stamps `plan.irreducible` from the ACTUAL final
		// projection every time topUpToCap returns, superseding whatever planEpoch guessed before real
		// summary tokens/merges were known. This is the authoritative post-commit-math irreducibility
		// check `commit()` reads (see setOverflowState) — it runs AFTER every deterministic top-up move
		// this epoch could make, so a "true" here means genuinely un-winnable, not merely pending a move.
		const settle = (): Plan => {
			plan.irreducible = project(view, appliedShapeOf(plan)) > cap;
			return plan;
		};

		if (project(view, appliedShapeOf(plan)) <= cap) return settle();

		const liveUnits = buildUnits(view.blocks);
		const memberIdsOfUnit = new Map(liveUnits.map((u) => [u.id, u.ids]));
		const claimedUnits = new Set<string>([...plan.folds.map((f) => f.unitId), ...plan.strata.flatMap((s) => s.unitIds)]);
		const foldedMembers = new Set<string>([...plan.folds.flatMap((f) => f.ids), ...plan.strata.flatMap((s) => s.memberIds)]);

		const MAX_PASSES = 3;
		for (let pass = 0; pass < MAX_PASSES; pass++) {
			if (project(view, appliedShapeOf(plan)) <= cap) return settle();
			const det = planEpoch(view, draft.scores, draft.state, this.cfg, {
				deterministic: true, graduated: draft.grad.graduated, retained: draft.retained,
			});
			let added = false;

			// Merge NEW deterministic folds (unit not already claimed, no member already folded).
			for (const f of det.folds) {
				if (claimedUnits.has(f.unitId)) continue;
				if (f.ids.some((id) => foldedMembers.has(id))) continue;
				plan.folds.push(f);
				for (const id of f.ids) foldedMembers.add(id);
				claimedUnits.add(f.unitId);
				added = true;
			}
			// Merge NEW deterministic strata (no member already folded/claimed).
			for (const s of det.strata) {
				const units = s.unitIds ?? [];
				if (units.some((id) => claimedUnits.has(id))) continue;
				if (s.memberIds.some((id) => foldedMembers.has(id))) continue;
				plan.strata.push(s);
				for (const id of units) claimedUnits.add(id);
				for (const id of s.memberIds) foldedMembers.add(id);
				for (const uid of units) for (const mid of memberIdsOfUnit.get(uid) ?? []) foldedMembers.add(mid);
				added = true;
			}

			if (project(view, appliedShapeOf(plan)) <= cap) return settle();
			if (!added) break; // no NEW moves — fall through to dropping our own strata
		}

		// Last resort: drop our OWN strata oldest-first (frees real tokens) until ≤ cap.
		dropOwnStrataOldestFirst(plan, view, cap);
		return settle();
	}

	/** HOLD leaves live overlays in place. Only persisted, not-yet-applied strata need a write. */
	private async holdOrRestore(): Promise<void> {
		if (!this.appliedStrata.some((s) => s.groupId == null)) return;
		const view = this.materialize();
		await this.applyDesired(this.desiredFromPlan(this.retainedPlan(view), undefined, view));
	}

	// ── desired state + diff ────────────────────────────────────────────────────────
	private desiredFromPlan(plan: Pick<Plan, "folds" | "strata">, digests: Map<string, string> | undefined, view: ConductorView): Desired {
		const units = buildUnits(view.blocks);
		const byUnit = new Map(units.map((u) => [u.id, u]));
		const folds = new Map<string, string>();
		for (const f of plan.folds) {
			const u = byUnit.get(f.unitId);
			if (!u) continue;
			const ids = foldableMemberIds(u, f.ids);
			if (!ids.length) continue;
			for (const id of ids) {
				const body = f.kept ? this.appliedFolds.get(id) : foldBody(u, f.tier, digests);
				if (body !== undefined) folds.set(id, body);
			}
		}
		const strata = plan.strata.map((s) => {
			const drop = s.digestKind === "drop";
			const stratumUnits = s.unitIds.map((id) => byUnit.get(id)).filter(Boolean) as Unit[];
			return {
				firstId: s.ids[0],
				lastId: s.ids[1],
				unitIds: s.unitIds.slice(),
				memberIds: s.memberIds.slice(),
				summary: drop ? null : (s.keptSummary ?? stratumSummary(stratumUnits, s.ids, digests)),
				summaryTokens: s.summaryTokens,
			};
		});
		return { folds, strata };
	}

	/** Diff `desired` against the applied state and propose ONE transaction (undo removed folds/
	 *  strata, then apply new/changed ones). Update the applied state from what actually applied. */
	private async applyDesired(desired: Desired): Promise<boolean> {
		const signal = this.abort.signal;
		const stratumKey = (firstId: string, lastId: string) => `${firstId}|${lastId}`;
		const desiredStrataByKey = new Map(desired.strata.map((s) => [stratumKey(s.firstId, s.lastId), s]));
		const desiredStratumMembers = new Set(desired.strata.flatMap((s) => s.memberIds));

		const ops: Op[] = [];
		// 1. Ungroup strata no longer desired, or whose summary changed.
		for (const old of this.appliedStrata) {
			const want = desiredStrataByKey.get(stratumKey(old.firstId, old.lastId));
			if ((!want || want.summary !== old.summary) && old.groupId) ops.push({ kind: "ungroup", groupId: old.groupId });
		}
		// 2. Undo folds no longer desired, or now swept into a desired stratum.
		for (const [id] of this.appliedFolds) {
			if (!desired.folds.has(id) || desiredStratumMembers.has(id)) ops.push({ kind: "auto", ids: [id] });
		}
		// 3. Apply new / changed folds (skip a member now grouped).
		for (const [id, body] of desired.folds) {
			if (desiredStratumMembers.has(id)) continue;
			if (this.appliedFolds.get(id) !== body) ops.push({ kind: "replace", id, content: body, recoverable: true });
		}
		// 4. Apply new / changed strata (a changed one was ungrouped in step 1, so this re-creates it).
		//    `groupId == null` means a restored stratum tracked in memory but not yet grouped in the
		//    engine — emit the group so the first HOLD after a restore actually applies the deep zone.
		for (const s of desired.strata) {
			const prior = this.appliedStrata.find((p) => p.firstId === s.firstId && p.lastId === s.lastId);
			if (!prior || prior.summary !== s.summary || prior.groupId == null) {
				ops.push({ kind: "group", ids: [s.firstId, s.lastId], summary: s.summary });
			}
		}

		if (!ops.length) return true; // a valid decision can keep every representation unchanged

		const baseRev = this.host.stats().rev;
		const res = await this.host.propose({ baseRev, ops });
		if (signal.aborted) return false;

		// Snapshot the groups AFTER the transaction so the belt-and-braces below reads the REAL member
		// set Truth applied, not the plan's intent (one query — the loop reuses it).
		const groupsAfter = this.host.groups();
		const repairs: Op[] = [];

		// Reconcile the tracked applied state with what ACTUALLY applied (a clamped op must not enter).
		for (const r of res.results) {
			if (!r.applied) continue;
			const op = r.op;
			if (op.kind === "auto") {
				for (const id of op.ids) this.appliedFolds.delete(id);
			} else if (op.kind === "replace") {
				this.appliedFolds.set(op.id, op.content);
			} else if (op.kind === "ungroup") {
				this.appliedStrata = this.appliedStrata.filter((s) => s.groupId !== op.groupId);
			} else if (op.kind === "group") {
				const d = desiredStrataByKey.get(stratumKey(op.ids[0], op.ids[op.ids.length - 1]));
				if (!d) continue;
				const expectedId = `g:${d.firstId}`;
				const appliedId = r.detail ?? expectedId;
				// BELT-AND-BRACES (invariants 1–3). The summary we just put on the wire baked
				// foldTag("g:"+firstId) as the stratum's recall handle, and project()/the summary prompt
				// assume EXACTLY d.memberIds were grouped. Run boundaries are snapped to message atoms
				// (policy → safeRunFromUnits) so Truth's group id + member set match the plan — but if they
				// somehow DON'T (an engine change, a boundary regression), the tag can't resolve and content
				// may have been absorbed silently (a drop would lose it with no tag at all). Detect it from
				// the REAL applied id + member set, undo the group, discard the bookkeeping, and NEVER keep a
				// stratum whose baked tag is unresolvable.
				const applied = groupsAfter.find((g) => g.id === appliedId);
				const membersMatch = applied != null && sameIdSet(applied.memberIds, d.memberIds);
				if (appliedId !== expectedId || !membersMatch) {
					repairs.push({ kind: "ungroup", groupId: appliedId });
					this.appliedStrata = this.appliedStrata.filter((s) => !(s.firstId === d.firstId && s.lastId === d.lastId));
					console.warn(
						`[thermocline] stratum ${expectedId} discarded: applied group ${appliedId}` +
							` (${applied ? applied.memberIds.length : 0} members) does not match the plan` +
							` (${d.memberIds.length} members) — recall tag would not resolve; repairing.`,
					);
					continue; // do NOT record — the stratum failed
				}
				// Drop any prior entry for this range, then record the fresh group id.
				this.appliedStrata = this.appliedStrata.filter((s) => !(s.firstId === d.firstId && s.lastId === d.lastId));
				this.appliedStrata.push({
					firstId: d.firstId,
					lastId: d.lastId,
					unitIds: d.unitIds,
					memberIds: d.memberIds,
					summary: d.summary,
					summaryTokens: d.summaryTokens,
					groupId: appliedId,
				});
			}
		}

		// Apply any belt-and-braces repairs (ungroup a mismatched stratum) so no unresolvable tag rides
		// the wire. Rare-by-construction — the run-boundary snap makes a mismatch a should-never-happen.
		// `stats().rev` is read as the baseRev arg (synchronously, before the propose is invoked), so it
		// anchors to the post-first-propose rev exactly as the pre-migration synchronous call did.
		if (repairs.length) await this.host.propose({ baseRev: this.host.stats().rev, ops: repairs });
		return !signal.aborted && !repairs.length && res.results.length === ops.length &&
			res.results.every((r) => r.applied || r.clamped === "noop");
	}

	// ── background scoring ──────────────────────────────────────────────────────────
	private maybeScore(): void {
		if (this.lastFill < this.cfg.warmWater || this.scoringInFlight) return;
		const now = this.probeNow();
		if (!this.probeSchedule.ready(now)) return;
		// HOLD/COMMIT can have changed fold depth while runTick awaited a transaction.
		const blocks = this.host.blocks();
		const tailText = tailTextFromView(blocks);
		if (!tailText.trim()) return;
		// Fingerprint the capped payload, not the whole protected region. Python still applies
		// token truncation, so a different fingerprint only indicates a possible change in focus.
		const tailKey = createHash("sha256").update(tailText).digest("hex");
		const cands = this.probeSchedule.select(buildUnits(blocks), tailKey, now);
		if (!cands.length) return;

		this.scoringInFlight = true;
		this.probeSchedule.markSent(cands, now); // even failure/partial results consume the cooldown
		const candidates = cands.map((u) => ({ id: u.temperatureKey, text: u.blocks.map((b) => b.text ?? "").join("\n") }));
		const sentByKey = new Map(cands.map((u) => [u.temperatureKey, u]));
		const runId = ++this.probeRunId;
		const signal = this.abort.signal;
		void Promise.resolve().then(() => signal.aborted ? new Map<string, number>() : this.scorer({ tailText, candidates, signal }))
			.then((scores) => {
				if (signal.aborted) return;
				const doneAt = this.probeNow();
				const unitsByKey = new Map(buildUnits(this.host.blocks()).map((u) => [u.temperatureKey, u]));
				for (const [id, score] of scores) {
					const sent = sentByKey.get(id);
					const u = unitsByKey.get(id);
					if (!sent || !u || !sameIdSet(sent.ids, u.ids) || !Number.isFinite(score)) continue;
					if (u.ids.some((member) => runId <= (this.invalidatedThrough.get(member) ?? 0))) continue;
					const warm = score >= this.cfg.coldThreshold;
					const warmRunId = warm ? runId : this.observations.get(id)?.warmRunId;
					if (warm) this.everWarm.add(u.id);
					this.observations.set(id, { runId, score, warmRunId });
					this.probeSchedule.markSuccess(id, tailKey, doneAt);
				}
			})
			.catch(() => {
				// Probe unavailable: no new observation. The budget ladder still runs.
			})
			.finally(() => {
				if (signal.aborted) return;
				this.scoringInFlight = false;
				this.sendStatus();
			});
	}

	// ── map pruning (bound per-session memory) ──────────────────────────────────────
	private pruneMaps(view: ConductorView, units: Unit[]): void {
		const liveBlockIds = new Set(view.blocks.map((b) => b.id));
		const liveTempKeys = new Set(units.map((u) => u.temperatureKey));
		const liveUnitIds = new Set(units.map((u) => u.id));
		for (const k of this.observations.keys()) if (!liveTempKeys.has(k)) this.observations.delete(k);
		for (const k of this.invalidatedThrough.keys()) if (!liveBlockIds.has(k)) this.invalidatedThrough.delete(k);
		this.probeSchedule.prune(liveTempKeys);
		for (const k of this.digestCache.keys()) {
			const stale = k.startsWith("stratum:")
				? (JSON.parse(k.slice("stratum:".length)) as string[]).some((id) => !liveBlockIds.has(id))
				: !liveUnitIds.has(k);
			if (stale) this.digestCache.delete(k);
		}
	}

	// ── restore + validate persisted state ──────────────────────────────────────────
	private restore(): void {
		if (!this.sessionKey) return;
		const saved = this.loadPersisted();
		if (!saved) return;
		const savedStrata = Array.isArray(saved.strata)
			? saved.strata.filter((s) => Array.isArray(s.unitIds) && s.unitIds.length > 0)
			: [];
		if (savedStrata.length) {
			this.appliedStrata = savedStrata.map((s) => ({ ...s, unitIds: s.unitIds.slice(), memberIds: s.memberIds.slice() }));
			for (const s of this.appliedStrata) {
				if (s.summary == null) {
					s.summaryTokens = 0;
					continue;
				}
				// RECOUNT on restore (issue #11 F1, ADR 0025): the persisted `summaryTokens` was counted
				// under whatever `calibration` was in effect when it was written to disk — a value that
				// need not match THIS process's current `k` (a fresh session starts at `k=1` until its
				// own first observation re-anchors it; a model switch can also leave the two sessions on
				// different multipliers). Trusting the stale number would let `appliedForProject()`'s
				// subtraction mix units with `ViewBlock.tokens` (always calibrated to the CURRENT `k`) the
				// same way the raw chars/4 bug did. Recount via the host's calibrated `countTokens` so
				// restored strata start in the same unit as everything else `project()` reads.
				s.summaryTokens = this.host.countTokens(s.summary);
			}
			// A synthetic plan marks the restored strata as an existing epoch for water-level decisions.
			// No individual folds are persisted. projected/cap/targetTokens are sentinels.
			this.appliedPlan = {
				folds: [],
				strata: this.appliedStrata.map((s) => ({
					ids: [s.firstId, s.lastId] as [string, string],
					unitIds: s.unitIds.slice(),
					memberIds: s.memberIds.slice(),
					digestKind: s.summary == null ? "drop" : "summary",
					keptSummary: s.summary,
					summaryTokens: s.summaryTokens ?? 0,
				})),
				projected: 0,
				cap: 0,
				targetTokens: 0,
			};
			// The restored strata are only in conductor memory; the engine has no groups for them yet,
			// so `appliedStrata[i].groupId` is null until the first HOLD actually groups them.
			for (const s of this.appliedStrata) s.groupId = null;
			this.restoredPendingValidation = true;
		}
		if (Array.isArray(saved.everWarm)) for (const id of saved.everWarm) this.everWarm.add(id);
	}

	/** On the first real view after a restore, drop any stratum with a member id absent from the view
	 *  (an interior member can vanish while boundary ids survive — project() would stay low forever and
	 *  the group could swallow drifted-in live blocks). A stratum is safe only if EVERY member is live. */
	private validateRestoredStrata(view: ConductorView): void {
		if (!this.restoredPendingValidation) return;
		this.restoredPendingValidation = false;
		const liveIds = new Set(view.blocks.map((b) => b.id));
		const valid = this.appliedStrata.filter(
			(s) =>
				liveIds.has(s.firstId) &&
				liveIds.has(s.lastId) &&
				Array.isArray(s.memberIds) &&
				s.memberIds.length > 0 &&
				s.memberIds.every((id) => liveIds.has(id)),
		);
		if (valid.length !== this.appliedStrata.length) {
			this.appliedStrata = valid;
			this.appliedPlan = valid.length
				? {
						folds: [],
						strata: valid.map((s) => ({
							ids: [s.firstId, s.lastId] as [string, string],
							unitIds: s.unitIds.slice(),
							memberIds: s.memberIds.slice(),
							digestKind: s.summary == null ? "drop" : "summary",
							keptSummary: s.summary,
							summaryTokens: s.summaryTokens ?? 0,
						})),
						projected: 0,
						cap: 0,
						targetTokens: 0,
					}
				: null;
		}
	}

	private loadPersisted(): PersistedState | null {
		if (!this.sessionKey) return null;
		try {
			return JSON.parse(readFileSync(persistPath(this.persistDir, this.sessionKey), "utf8")) as PersistedState;
		} catch {
			return null;
		}
	}

	/** Defer persistence off EVERY hook path (invariant: no disk I/O on a pre-model-call hook). */
	private schedulePersist(): void {
		if (!this.sessionKey) return;
		queueMicrotask(() => this.persistNow());
	}

	private persistNow(): void {
		if (!this.sessionKey) return;
		try {
			mkdirSync(this.persistDir, { recursive: true });
		} catch {
			return; // can't even make the dir — give up silently
		}
		const data: PersistedState = {
			strata: this.appliedStrata.map((s) => ({ ...s })),
			everWarm: [...this.everWarm],
		};
		const p = persistPath(this.persistDir, this.sessionKey);
		const tmp = `${p}.${process.pid}.tmp`;
		try {
			writeFileSync(tmp, JSON.stringify(data, null, 2));
			renameSync(tmp, p); // atomic
		} catch {
			/* best-effort — the deep zone is regenerable from a fresh epoch */
		}
	}

	// ── status ──────────────────────────────────────────────────────────────────────
	private sendStatus(): void {
		const pct = Math.round((Number.isFinite(this.lastFill) ? this.lastFill : 0) * 100);
		const folded = this.appliedFolds.size;
		const strata = this.appliedStrata.length;
		const scoring = this.scoringInFlight ? " · scoring…" : "";

		// IRREDUCIBLE OVERFLOW (P1-4) — a DISTINCT state from a transient over-100%-fill reading a
		// COMMIT is about to fix: this fires only once the ladder has already exhausted every rung
		// (see Plan.irreducible / setOverflowState) and names the numbers rather than just showing
		// fill% > 100 with no explanation. `irreducibleOverflow`/`overflowTokens` are ALWAYS present in
		// metrics (not only while true) so a GUI/telemetry consumer can rely on the key existing.
		const action = this.irreducibleOverflow
			? "OVERFLOW"
			: this.preparing
				? "PREPARE"
				: this.lastAction === "emergency"
					? "EMERGENCY"
					: "HOLD";
		// Name the ACTUAL composition of the irreducible floor — not just the protected tail. A
		// conductor may never override a human pin either, so held content sitting OUTSIDE the tail
		// is an equally genuine contributor to an un-winnable configuration; blaming only the tail
		// would mislead whoever reads the status when a large pin is the real culprit.
		const text = this.irreducibleOverflow
			? this.overflowHeldTokens > 0
				? `over budget and irreducible: protected tail ≈ ${fmtK(this.overflowProtectedTokens)}k + held content ≈ ${fmtK(this.overflowHeldTokens)}k > cap ${fmtK(this.overflowCapTokens)}k — raise the budget, shrink the protected tail, or unpin held content`
				: `over budget and irreducible: protected tail ≈ ${fmtK(this.overflowProtectedTokens)}k > cap ${fmtK(this.overflowCapTokens)}k — raise the budget or shrink the protected tail`
			: `${action} ${pct}% · ${folded} folded · ${strata} strata${scoring}`;

		if (text === this.lastStatusText) return;
		this.lastStatusText = text;
		this.host.setStatus(text, {
			fullness: pct,
			action,
			folded,
			strata,
			scoring: this.scoringInFlight,
			lowWater: Math.round(this.cfg.lowWater * 100),
			highWater: Math.round(this.cfg.highWater * 100),
			irreducibleOverflow: this.irreducibleOverflow,
			overflowTokens: this.overflowTokens,
			overflowHeldTokens: this.overflowHeldTokens,
		});
	}
}

/** Σ tokens of every block from the protected tail boundary to the end — the RAW cost the ladder can
 *  never shrink (Truth refuses to fold inside the protected tail; a conductor may never override a
 *  human pin either). Used only to name the numbers in the irreducible-overflow status message. */
function protectedTailTokens(view: ConductorView): number {
	const pfi = Math.min(view.protectedFromIndex, view.blocks.length);
	let t = 0;
	for (let i = pfi; i < view.blocks.length; i++) t += view.blocks[i].tokens;
	return t;
}

/** Σ tokens of every HELD (human-pinned) block strictly BEFORE the protected tail boundary — a held
 *  block INSIDE the tail is already counted by `protectedTailTokens`, so this never double-counts. A
 *  conductor may never override a human pin, exactly as it may never fold inside the protected tail
 *  — so a large pin sitting outside the tail is an equally genuine contributor to an un-winnable
 *  configuration. Used only to name the numbers in the irreducible-overflow status message. */
function heldOutsideTailTokens(view: ConductorView): number {
	const pfi = Math.min(view.protectedFromIndex, view.blocks.length);
	let t = 0;
	for (let i = 0; i < pfi; i++) if (view.blocks[i].held) t += view.blocks[i].tokens;
	return t;
}

/** Format a token count as whole thousands for a human-readable status message (e.g. `22000` → `22`). */
function fmtK(tokens: number): string {
	return String(Math.round(tokens / 1000));
}

// ── commit helpers (pure — ported from thermocline.mjs) ─────────────────────────────

/** True iff two id collections hold the SAME set of ids (order-independent) — the belt-and-braces
 *  member-set equality between the plan's stratum and the group Truth actually applied. */
function sameIdSet(a: readonly string[], b: readonly string[]): boolean {
	if (a.length !== b.length) return false;
	const set = new Set(a);
	for (const id of b) if (!set.has(id)) return false;
	return true;
}

/** The project()-shape applied state derived from a working plan's folds + strata. */
function appliedShapeOf(plan: Plan): Applied {
	return {
		foldedIds: new Set(plan.folds.flatMap((f) => f.ids)),
		strata: plan.strata.map((s) => ({ memberIds: s.memberIds, summaryTokens: s.summaryTokens })),
	};
}

/**
 * Drop any fold/stratum the agent recalled, unfolded, or re-warmed during PREPARE before the epoch
 * is swapped in — belt-and-suspenders with the round-1 discard-on-agentUnfold. Returns a NEW plan.
 */
export function reconcilePlan(plan: Plan, touched: Set<string>): Plan {
	if (!touched || touched.size === 0) return plan;
	const folds = plan.folds.filter((f) => f.kept || !f.ids.some((id) => touched.has(id)));
	const strata = plan.strata.filter((s) => s.keptSummary !== undefined || !s.memberIds.some((id) => touched.has(id)));
	if (folds.length === plan.folds.length && strata.length === plan.strata.length) return plan;
	return { ...plan, folds, strata };
}

/** Substitute REAL LLM-summary token counts into a plan's strata (the digest text length), so the
 *  projection reflects what the agent will actually receive — not planEpoch's ~12% estimate.
 *
 *  `countTokens` MUST be the host's CALIBRATED counter (`ConductorHost.countTokens`, issue #11
 *  stage 2 / ADR 0025) — `project()` (`policy.ts`) subtracts `summaryTokens` from a calibrated
 *  `members` sum (`ViewBlock.tokens` is calibrated) in the SAME expression, so a raw chars/4
 *  `summaryTokens` would understate the subtrahend by a factor of `calibration` and overstate every
 *  committed stratum's saving by `(k−1)·digestTokens`, letting `project()` under-report the real wire
 *  size while the hard-budget invariant (this file's tick check and `onWireDeparting`'s emergency
 *  check) both read the corrupted, too-low number. This function stays pure — the caller (`commit`)
 *  threads the host's counter in rather than this module reaching for a host itself. */
export function planWithRealStratumTokens(
	plan: Plan,
	digests: Map<string, string> | undefined,
	countTokens: (text: string) => number,
): Plan {
	const d = digests ?? new Map<string, string>();
	const strata = plan.strata.map((s) => {
		if (s.digestKind === "drop" || s.keptSummary !== undefined) return s;
		const summary = d.get(stratumDigestKey(s.ids));
		if (summary == null) return s; // no LLM text yet → keep the estimate
		return { ...s, summaryTokens: countTokens(summary) };
	});
	return { ...plan, strata };
}

/** Convert a plan's OWN strata to drops OLDEST-FIRST (conversation order) until project() ≤ bound. */
export function dropOwnStrataOldestFirst(plan: Plan, view: ConductorView, bound: number): boolean {
	const orderOf = new Map(view.blocks.map((b) => [b.id, b.order]));
	const sorted = plan.strata
		.map((s) => ({ s, ord: orderOf.get(s.ids[0]) ?? Infinity }))
		.sort((a, b) => a.ord - b.ord);
	let dropped = false;
	for (const { s } of sorted) {
		if (project(view, appliedShapeOf(plan)) <= bound) break;
		if (s.digestKind !== "drop") {
			s.digestKind = "drop";
			s.summaryTokens = 0;
			dropped = true;
		}
	}
	return dropped;
}

