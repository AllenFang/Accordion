// Offline integration test and opt-in local experiment. Both use the same replay driver and Truth.
// The regression uses a message clock; the experiment can use the real subprocess and paced input.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as settle, setTimeout as wait } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { expect, test } from "vitest";
import { TestHost } from "../../../core/conductor/testhost";
import type { Conductor, CompletionRequest, CompletionResult } from "../../../core/conductor/contract";
import { isDurableId, linearize, wireToBlock, type PiMessage } from "../../../core/wire";
import { buildUnits, DEFAULT_CFG, sedimentRuns, type ConductorView, type Graduation, type Plan } from "./policy";
import { scoreCandidates, type Scorer } from "./scorer";
import { ThermoclineConductor, type ThermoclineOptions } from "./thermocline";

const root = fileURLToPath(new URL("../../..", import.meta.url));
const fixture = new URL("../../../app/static/sample-session.jsonl", import.meta.url);
const budget = 32_000;
const protect = 4_000;
const probeDelay = 4; // input messages, same for both arms; no highWater override
const bundlePath = "conductors/ws/thermocline/remote-sdk.mjs";

type Factory = new (opts: ThermoclineOptions) => Conductor;
// Test-only observation seam. The two releases have different COMMIT arguments but
// both expose the actual applied plan and dwell at the end of a decision.
type ProbeInternals = {
	appliedPlan: Plan | null;
	grad: Pick<Graduation, "dwell" | "graduated"> & Partial<Pick<Graduation, "consumed">>;
	commit(view: ConductorView, plan: Plan | { grad: Graduation }, digests?: Map<string, string>, token?: number): Promise<unknown>;
};
type Route = "graduation" | "age-or-cap" | "mixed" | "regroup" | "emergency";
type TrackedState = {
	id: string;
	state: "whole" | "folded" | "grouped";
	eligible: boolean;
	graduated: boolean;
	latestReturnedBatch: number | null;
	latestReturnedScore: number | null;
};
type Batch = {
	id: number;
	sentAt: number;
	sentMs: number;
	deliveredAt: number | null;
	deliveredMs: number | null;
	status: "pending" | "returned" | "failed";
	settledMs: number | null;
	candidates: string[];
	previouslyScored: string[];
	returned: { id: string; score: number }[];
};
type ReplayOptions = {
	budget: number;
	protect: number;
	delay: number;
	paceMs?: number;
	realScorer?: Scorer;
	trackedIds?: Set<string>;
};
const regression = { budget, protect, delay: probeDelay };
type Decision = {
	step: number;
	cutoffMs: number;
	trackedAtCutoff?: TrackedState[];
	committed: boolean;
	emergency: boolean;
	before: number;
	after: number;
	foldedAdded: string[];
	foldedRemoved: string[];
	increments: { id: string; version: number | null; before: number; after: number; repeated: boolean }[];
	groups: { id: string; members: string[]; kind: string; route: Route }[];
};

function readMessages(): PiMessage[] {
	const messages: PiMessage[] = [];
	for (const line of readFileSync(fixture, "utf8").split(/\r?\n/)) {
		if (!line.trim()) continue;
		const entry = JSON.parse(line) as { type: string; message?: PiMessage };
		if (entry.type === "compaction") break;
		if (entry.type === "message" && entry.message) messages.push(entry.message);
	}
	return messages;
}

// Run the live linearizer on prefixes, not isolated assistant messages: both order
// and any positional fallback IDs must match what a live wire sees.
function messageBatches(messages: PiMessage[]) {
	const blocks = linearize(messages).map(wireToBlock);
	let cursor = 0;
	return messages.map((_, i) => {
		const end = linearize(messages.slice(0, i + 1)).length;
		const batch = blocks.slice(cursor, end);
		cursor = end;
		return batch;
	});
}

class ReplayHost extends TestHost {
	override async complete(req: CompletionRequest): Promise<CompletionResult> {
		this.completeLog.push(req);
		return { text: req.maxOutputTokens === 600 ? "Replay summary of a range of historical messages." : "Replay digest of an individual historical block.", model: "replay-stub" };
	}
}

function snapshot(host: ReplayHost) {
	const folded = new Set<string>();
	const deep = new Set<string>();
	for (const b of host.blocks()) {
		if (b.folded) (b.grouped ? deep : folded).add(b.id);
	}
	const groups = host.truth.groups.filter((g) => g.folded).map((g) => ({
		id: g.id,
		members: g.memberIds.filter((id) => deep.has(id)),
		kind: host.truth.isDropGroup(g) ? (host.truth.isDegradedDropGroup(g) ? "drop-with-role-floor" : "drop") : "summary",
	}));
	return { folded, groups, deep };
}

async function replay(Impl: Factory, messages: PiMessage[], opts: ReplayOptions) {
	const host = new ReplayHost();
	host.setWireAttached(true);
	host.setBudget(opts.budget);
	host.setProtect(opts.protect);
	let step = 0;
	let startedAt = 0;
	const clock = () => opts.realScorer ? Math.round(performance.now() - startedAt) : step * 2_000;
	const batches: Batch[] = [];
	const inbox: (() => void)[] = [];
	const versions = new Map<string, number>(); // most recent returned batch, not necessarily accepted by the conductor
	const scores = new Map<string, number>();
	const scorer: Scorer = (args) => {
		const ids = args.candidates.map((c) => c.id);
		const batch: Batch = { id: batches.length + 1, sentAt: step, sentMs: clock(), deliveredAt: null, deliveredMs: null,
			status: "pending", settledMs: null, candidates: ids, previouslyScored: ids.filter((id) => versions.has(id)), returned: [] };
		batches.push(batch);
		const record = (result: Map<string, number>) => {
			if (args.signal?.aborted) return result;
			batch.status = "returned";
			batch.deliveredAt = step;
			batch.deliveredMs = batch.settledMs = clock();
			for (const id of ids) {
				const score = result.get(id);
				if (score == null || !Number.isFinite(score)) continue;
				versions.set(id, batch.id);
				scores.set(id, score);
				batch.returned.push({ id, score });
			}
			return result;
		};
		if (opts.realScorer) return opts.realScorer(args).then(record, (error) => {
			if (!args.signal?.aborted) {
				batch.status = "failed";
				batch.settledMs = clock();
			}
			throw error;
		});
		return new Promise((resolve) => {
			if (opts.delay === Infinity) return;
			inbox.push(() => {
				if (step < batch.sentAt + opts.delay || batch.deliveredAt != null) return;
				// A controlled all-cold signal tests coverage, not model quality.
				resolve(record(new Map(ids.map((id) => [id, 0.20]))));
			});
		});
	};
	const conductor = new Impl({ scorer, sessionKey: null, probeNow: clock });
	const internals = conductor as unknown as ProbeInternals;
	const original = internals.commit.bind(internals);
	const countedVersions = new Map<string, Set<number>>();
	let previousDwell = new Map<string, number>();
	const eligibleEpochs = new Map<string, number>();
	const decisions: Decision[] = [];
	internals.commit = async (view, plan, digests, token) => {
		const decisionStep = step;
		const cutoffMs = clock();
		const before = host.stats().liveTokens;
		const previous = internals.appliedPlan;
		const prior = snapshot(host);
		const emergency = digests === undefined;
		const units = buildUnits(view.blocks);
		const used = new Map(versions);
		const grad = "grad" in plan ? plan.grad : internals.grad;
		const trackedAtCutoff = opts.trackedIds && units.filter((u) => u.ids.some((id) => opts.trackedIds?.has(id))).map((u): TrackedState => ({
			id: u.temperatureKey,
			state: u.grouped ? "grouped" : u.blocks.every((b) => b.folded) ? "folded" : "whole",
			eligible: u.blocks.every((b) => b.folded) && !u.held && !u.protected && !u.grouped,
			graduated: grad.graduated.has(u.id),
			latestReturnedBatch: used.get(u.temperatureKey) ?? null,
			latestReturnedScore: scores.get(u.temperatureKey) ?? null,
		}));
		// Infer the route from policy-eligible member IDs and what Truth actually applied.
		// The legacy plan does not carry provenance, so don't distinguish the age and cap floors.
		const ordinary = new Set(sedimentRuns(view, scores, grad.graduated, DEFAULT_CFG, units).flatMap((r) => r.memberIds));
		const result = await original(view, plan, digests, token);
		const committed = internals.appliedPlan !== previous;

		const current = snapshot(host);
		const priorById = new Map(prior.groups.map((g) => [g.id, g]));
		const groups = current.groups.flatMap((g) => {
			const old = priorById.get(g.id);
			if (old?.kind === g.kind && JSON.stringify(old.members) === JSON.stringify(g.members)) return [];
			const fresh = g.members.filter((id) => !prior.deep.has(id));
			const graduates = fresh.filter((id) => ordinary.has(id)).length;
			const route: Route = emergency ? "emergency" : !fresh.length ? "regroup"
				: graduates === fresh.length ? "graduation" : graduates ? "mixed" : "age-or-cap";
			return [{ ...g, route }];
		});
		const increments = !committed ? [] : units.flatMap((u) => {
			if (!emergency && !u.held && !u.protected && !u.grouped && u.blocks.every((b) => b.folded) && used.has(u.temperatureKey)) {
				eligibleEpochs.set(u.id, (eligibleEpochs.get(u.id) ?? 0) + 1);
			}
			const before = previousDwell.get(u.id) ?? 0;
			const after = internals.grad.dwell.get(u.id) ?? 0;
			if (after <= before) return [];
			const delivered = used.get(u.temperatureKey);
			const consumed = internals.grad.consumed?.get(u.id) ?? delivered;
			const version = consumed === delivered ? delivered ?? null : null;
			const seen = countedVersions.get(u.id) ?? new Set<number>();
			const repeated = version != null && seen.has(version);
			if (version != null) seen.add(version);
			countedVersions.set(u.id, seen);
			return [{ id: u.id, version, before, after, repeated }];
		});
		if (committed) previousDwell = new Map(internals.grad.dwell);
		decisions.push({ step: decisionStep, cutoffMs, ...(trackedAtCutoff && { trackedAtCutoff }), committed, emergency, before, after: host.stats().liveTokens, increments, groups,
			foldedAdded: [...current.folded].filter((id) => !prior.folded.has(id)),
			foldedRemoved: [...prior.folded].filter((id) => !current.folded.has(id)),
		});
		return result;
	};

	const outgoing: { step: number; live: number; sent: number; irreducible: boolean; groupCount: number }[] = [];
	const allBatches = messageBatches(messages);
	startedAt = performance.now();
	conductor.attach(host);
	try {
		let pendingTurn = false;
		for (const [index, message] of messages.entries()) {
			// Pace only the input clock, never wait for a probe before feeding the next message.
			if (opts.realScorer && opts.paceMs && index > 0) {
				const remaining = index * opts.paceMs - (performance.now() - startedAt);
				if (remaining > 0) await wait(remaining);
			}
			step = index + 1;
			for (const release of inbox) release();
			await settle(); // drain runnable work, not pending probes
			if (message.role === "assistant" || message.role === "user") {
				if (pendingTurn) await host.commitTurn();
				await settle();
				pendingTurn = false;
			}
			if (message.role === "assistant") {
				await host.departWire();
				const wire = host.truth.serializeWire(messages.slice(0, index));
				outgoing.push({ step, live: host.stats().liveTokens, sent: wire.length, groupCount: host.groups().length,
					irreducible: host.statusLog.at(-1)?.metrics?.irreducibleOverflow === true });
				pendingTurn = true;
			}
			host.appendBlocks(allBatches[index]);
			await settle();
		}
		if (pendingTurn) await host.commitTurn();
		await settle();
	} finally {
		conductor.detach();
	}
	const final = snapshot(host);
	const repeatAdds = decisions.flatMap((e) => e.increments).filter((i) => i.repeated).length;
	const withoutEvidence = decisions.flatMap((e) => e.increments).filter((i) => i.version == null).length;
	return { batches, decisions, outgoing, repeatAdds, withoutEvidence, coveredUnits: [...eligibleEpochs].filter(([, n]) => n > 1).map(([id]) => id),
		final: { live: host.stats().liveTokens, folded: [...final.folded], groups: final.groups } };
}

type Replay = Awaited<ReturnType<typeof replay>>;
function overview(r: Replay, cap = budget) {
	const routes: Record<Route, number> = { graduation: 0, "age-or-cap": 0, mixed: 0, regroup: 0, emergency: 0 };
	for (const e of r.decisions) for (const g of e.groups) routes[g.route]++;
	const committed = r.decisions.filter((e) => e.committed);
	return { normalEpochs: committed.filter((e) => !e.emergency).length, emergencies: committed.filter((e) => e.emergency).length,
		notCommitted: r.decisions.length - committed.length, coveredUnits: r.coveredUnits.length,
		batches: r.batches.length,
		probeResults: { returned: r.batches.filter((b) => b.status === "returned").length,
			failed: r.batches.filter((b) => b.status === "failed").length, pending: r.batches.filter((b) => b.status === "pending").length },
		followUpScoresReturned: r.batches.reduce((n, b) => n + b.returned.filter(({ id }) => b.previouslyScored.includes(id)).length, 0),
		repeatedColdAdds: r.repeatAdds, groupChanges: routes,
		finalFolds: r.final.folded.length, finalGroups: r.final.groups.length,
		finalGroupsDropped: r.final.groups.filter((g) => g.kind !== "summary").length,
		finalDeepMembers: r.final.groups.reduce((n, g) => n + g.members.length, 0), live: r.final.live,
		peakDepartureLive: Math.max(0, ...r.outgoing.map((w) => w.live)),
		departuresOverBudget: r.outgoing.filter((w) => w.live > cap).length };
}

function compare(before: Replay, after: Replay) {
	const firstDeep = (r: Replay) => {
		const byId = new Map<string, { step: number; route: Route; kind: string }>();
		for (const e of r.decisions) for (const g of e.groups) for (const id of g.members) {
			if (!byId.has(id)) byId.set(id, { step: e.step, route: g.route, kind: g.kind });
		}
		return byId;
	};
	const old = firstDeep(before);
	const now = firstDeep(after);
	const foldedAtEnd = new Set(after.final.folded);
	const oldGraduated = [...old].filter(([, m]) => m.route === "graduation");
	const matched = [...old].map(([id, from]) => ({ id, before: from, after: now.get(id) ?? null, individuallyFoldedAtEnd: foldedAtEnd.has(id) }));
	return {
		counterCoverage: before.coveredUnits.length || after.coveredUnits.length ? "covered" : "not-covered",
		ordinaryGraduationCoverage: oldGraduated.length ? "covered" : "not-covered",
		baselineDeepMembersStillDeepened: matched.filter((m) => m.after != null).length,
		baselineDeepMembersOnlyIndividuallyFoldedAtEnd: matched.filter((m) => m.after == null && m.individuallyFoldedAtEnd).length,
		matched,
	};
}

// Optional: trusted local git ref only. No packages, network, old worktree, or shell needed.
async function replayBaseline(ref: string, messages: PiMessage[], opts: ReplayOptions) {
	const dir = mkdtempSync(join(tmpdir(), "thermocline-replay-"));
	const file = join(dir, "baseline.mjs");
	try {
		const sha = execFileSync("git", ["rev-parse", "--verify", "--end-of-options", `${ref}^{commit}`], { cwd: root, encoding: "utf8" }).trim();
		writeFileSync(file, execFileSync("git", ["show", `${sha}:${bundlePath}`], { cwd: root }));
		const { ThermoclineConductor: Impl } = createRequire(import.meta.url)(file) as { ThermoclineConductor: Factory };
		return { sha, result: await replay(Impl, messages, opts) };
	} finally {
		rmSync(dir, { force: true, recursive: true });
	}
}

test("Thermocline replays recorded pi messages over multiple epochs without reusing a cold observation", async () => {
	const messages = readMessages();
	expect(messages).toHaveLength(274);
	const blocks = linearize(messages);
	expect(new Set(blocks.map((b) => b.id)).size).toBe(blocks.length);
	expect(blocks.every((b) => isDurableId(b.id))).toBe(true);
	// Tool calls in fixture data are NEVER executed, even on departure: only wire serialization runs.
	const current = await replay(ThermoclineConductor, messages, regression);
	expect(current.outgoing).toHaveLength(messages.filter((m) => m.role === "assistant").length);
	expect(current.decisions.filter((e) => e.committed && !e.emergency).length).toBeGreaterThan(1);
	expect(current.decisions.some((e) => e.increments.length > 0)).toBe(true);
	expect(current.coveredUnits.length).toBeGreaterThan(0);
	expect(current.outgoing.every((w) => w.live <= budget)).toBe(true);
	expect(current.repeatAdds).toBe(0);
	expect(current.withoutEvidence).toBe(0);

	const stalled = await replay(ThermoclineConductor, messages, { ...regression, delay: Infinity });
	expect(stalled.batches).toHaveLength(1);
	expect(stalled.batches[0].deliveredAt).toBeNull();
	expect(stalled.outgoing).toHaveLength(current.outgoing.length);
	expect(stalled.decisions.some((e) => e.committed && e.step > stalled.batches[0].sentAt && e.after < e.before)).toBe(true);
	expect(stalled.outgoing.every((w) => w.live <= budget)).toBe(true);

	const ref = process.env.THERMOCLINE_REPLAY_BASELINE;
	const reportPath = process.env.THERMOCLINE_REPLAY_REPORT;
	if (ref || reportPath) {
		const baseline = ref ? await replayBaseline(ref, messages, regression) : undefined;
		const comparison = baseline ? compare(baseline.result, current) : undefined;
		const summary = { budget, protect, probeDelay, current: overview(current), stalled: overview(stalled),
			...(baseline && { baselineRef: baseline.sha, baseline: overview(baseline.result) }) };
		const { matched, ...coverage } = comparison ?? { matched: [] };
		console.log(JSON.stringify({ ...summary, ...coverage }, null, 2));
		if (reportPath) writeFileSync(reportPath, JSON.stringify({ summary, comparison, current, stalled, baseline }, null, 2) + "\n");
	}
});

// Private settings passed by the project skill. This experiment is skipped by normal test runs.
type Experiment = {
	session: string;
	baseline: string;
	report: string;
	mode: "scripted" | "qwen";
	throughLine?: number;
	track: [number, number][];
	paceMs: number;
	budget: number;
	protect: number;
};

function loadLocalSession(path: string, throughLine?: number) {
	const rows = readFileSync(path, "utf8").split(/\r?\n/);
	if (rows.at(-1) === "") rows.pop();
	if (throughLine != null && throughLine > rows.length) throw new Error("--through-line is past the end of the session");
	const entries: { line: number; message: PiMessage }[] = [];
	const omittedStructuralEvents: { line: number; type: string }[] = [];
	let previous: string | null = null;
	let headerSeen = false;
	for (let i = 0; i < (throughLine ?? rows.length); i++) {
		if (!rows[i].trim()) continue;
		const line = i + 1;
		let entry: { type?: string; id?: string; parentId?: string | null; message?: PiMessage };
		try {
			entry = JSON.parse(rows[i]);
			if (entry === null || typeof entry !== "object") throw new Error();
		} catch { throw new Error(`Invalid pi JSONL entry at line ${line}`); }
		if (!headerSeen) {
			if (entry.type !== "session") throw new Error("Expected a pi JSONL session header, not an HTML export");
			headerSeen = true;
		}
		if (entry.type !== "session" && typeof entry.id === "string") {
			if (entry.parentId !== undefined && entry.parentId !== previous) throw new Error(`Nonlinear pi history at line ${line}; use a linear prefix`);
			previous = entry.id;
		}
		if (entry.type === "compaction") throw new Error(`Native compaction at line ${line}; set --through-line to ${line - 1} or earlier`);
		if (entry.type === "context_edit" || entry.type === "branch_summary" || entry.type === "custom_message" ||
			(entry.type === "message" && entry.message?.role === "system")) {
			omittedStructuralEvents.push({ line, type: entry.type === "message" ? "system message" : entry.type });
		}
		if (entry.type === "message" && entry.message && ["user", "assistant", "toolResult"].includes(entry.message.role)) {
			entries.push({ line, message: entry.message });
		}
	}
	if (!entries.some(({ message }) => message.role === "assistant")) throw new Error("No assistant messages to replay");
	return { entries, omittedStructuralEvents };
}

test("local replay keeps source lines and refuses to flatten a branch or compaction", () => {
	const dir = mkdtempSync(join(tmpdir(), "thermocline-replay-fixture-"));
	const file = join(dir, "fixture.jsonl");
	const prefix = [
		{ type: "session" },
		{ type: "message", id: "u", parentId: null, message: { role: "user", content: "question", timestamp: 1 } },
		{ type: "context_edit", id: "edit", parentId: "u" },
		{ type: "message", id: "a", parentId: "edit", message: { role: "assistant", content: [], timestamp: 2 } },
	];
	const save = (row: object) => writeFileSync(file, [...prefix, row].map((r) => JSON.stringify(r)).join("\n"));
	try {
		save({ type: "compaction", id: "c", parentId: "a" });
		const { entries, omittedStructuralEvents } = loadLocalSession(file, 4);
		expect(entries.map((r) => r.line)).toEqual([2, 4]);
		expect(omittedStructuralEvents).toEqual([{ line: 3, type: "context_edit" }]);
		expect(() => loadLocalSession(file)).toThrow("Native compaction at line 5");
		save({ type: "message", id: "fork", parentId: "u" });
		expect(() => loadLocalSession(file)).toThrow("Nonlinear pi history at line 5");
	} finally { rmSync(dir, { force: true, recursive: true }); }
});

const localExperiment = process.env.THERMOCLINE_LOCAL_REPLAY;
test.skipIf(!localExperiment)("local pi session A/B replay", async () => {
	const config = JSON.parse(localExperiment!) as Experiment;
	const { entries, omittedStructuralEvents } = loadLocalSession(config.session, config.throughLine);
	const messages = entries.map(({ message }) => message);
	const source = messageBatches(messages).flatMap((blocks, i) => blocks.map((b) => ({
		id: b.id, kind: b.kind, callId: b.callId, line: entries[i].line,
	})));
	if (new Set(source.map((b) => b.id)).size !== source.length) throw new Error("Input has duplicate live block IDs");
	const tracked = source.filter((b) => config.track.some(([first, last]) => b.line >= first && b.line <= last));
	if (config.track.length && !tracked.length) throw new Error("No blocks land in the requested --track lines");
	const trackedIds = new Set(tracked.map((b) => b.id));
	const resultKeys = new Map(source.filter((b) => b.kind === "tool_result" && b.callId).map((b) => [b.callId, b.id]));
	const trackedKeys = new Set(tracked.map((b) => b.kind === "tool_call" ? resultKeys.get(b.callId) ?? b.id : b.id));
	const opts: ReplayOptions = { budget: config.budget, protect: config.protect, delay: probeDelay, trackedIds };
	if (config.mode === "qwen") {
		process.env.HF_HUB_OFFLINE = "1";
		process.env.TRANSFORMERS_OFFLINE = "1";
		opts.paceMs = config.paceMs;
		// Use the same checked-in Python scorer in both arms, even when the baseline bundle is temporary.
		opts.realScorer = (args) => scoreCandidates({ ...args, script: join(root, "conductors/ws/thermocline/probe/probe.py") });
	}
	const baseline = await replayBaseline(config.baseline, messages, opts);
	const current = await replay(ThermoclineConductor, messages, opts);
	const { matched, ...comparison } = compare(baseline.result, current);
	const summary = { mode: config.mode, messages: messages.length, budget: opts.budget, protect: opts.protect,
		clock: opts.realScorer ? { paceMs: opts.paceMs } : { virtualMsPerMessage: 2_000, scoreDelayMessages: opts.delay },
		baselineRef: baseline.sha, currentHead: execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim(),
		baseline: overview(baseline.result, opts.budget), current: overview(current, opts.budget), comparison };
	const foldTrace = (r: Replay) => ({
		final: { folded: r.final.folded.filter((id) => trackedIds.has(id)),
			groups: r.final.groups.filter((g) => g.members.some((id) => trackedIds.has(id))) },
		probeBatches: r.batches.flatMap((b) => {
			const candidates = b.candidates.filter((id) => trackedKeys.has(id));
			return !candidates.length ? [] : [{ ...b, candidates, previouslyScored: b.previouslyScored.filter((id) => trackedKeys.has(id)),
				returned: b.returned.filter(({ id }) => trackedKeys.has(id)) }];
		}),
		decisions: r.decisions.filter((d) => d.trackedAtCutoff?.length).map((d) => ({
			...d, line: entries[d.step - 1].line,
			increments: d.increments.filter(({ id }) => trackedIds.has(id)),
			foldedAdded: d.foldedAdded.filter((id) => trackedIds.has(id)),
			foldedRemoved: d.foldedRemoved.filter((id) => trackedIds.has(id)),
			groups: d.groups.filter((g) => g.members.some((id) => trackedIds.has(id))),
		})),
	});
	writeFileSync(config.report, JSON.stringify({ summary, throughLine: config.throughLine ?? null, omittedStructuralEvents,
		tracked: tracked.map(({ id, kind, line }) => ({ id, kind, line })),
		matched: matched.filter(({ id }) => trackedIds.has(id)), baseline: foldTrace(baseline.result), current: foldTrace(current) }, null, 2) + "\n",
		{ mode: 0o600, flag: "wx" });
	console.log(JSON.stringify(summary, null, 2));
	if (opts.realScorer && [baseline.result, current].some((arm) => !arm.batches.some((b) => b.returned.length))) {
		throw new Error("No real scores in at least one arm; inspect report for failed/pending requests and check model, Python and pace");
	}
}, 30 * 60_000);
