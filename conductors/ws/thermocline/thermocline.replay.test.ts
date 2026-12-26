// Offline integration test. Stage timing is measured in input messages, not wall time.
// The optional A/B comparison loads the real, committed pre-A1a runner from a local git ref.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as settle } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { expect, test } from "vitest";
import { TestHost } from "../../../core/conductor/testhost";
import type { Conductor, CompletionRequest, CompletionResult } from "../../../core/conductor/contract";
import { isDurableId, linearize, wireToBlock, type PiMessage } from "../../../core/wire";
import { buildUnits, DEFAULT_CFG, sedimentRuns, type ConductorView, type Graduation, type Plan } from "./policy";
import type { Scorer } from "./scorer";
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
type Decision = {
	step: number;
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

async function replay(Impl: Factory, messages: PiMessage[], delay: number) {
	const host = new ReplayHost();
	host.setWireAttached(true);
	host.setBudget(budget);
	host.setProtect(protect);
	let step = 0;
	const batches: { id: number; sentAt: number; deliveredAt: number | null; candidates: string[]; previouslyScored: string[] }[] = [];
	const inbox: (() => void)[] = [];
	const versions = new Map<string, number>(); // batch most recently delivered for each scoring key
	const scores = new Map<string, number>();
	const scorer: Scorer = ({ candidates }) => new Promise((resolve) => {
		const ids = candidates.map((c) => c.id);
		const batch = { id: batches.length + 1, sentAt: step, deliveredAt: null as number | null,
			candidates: ids, previouslyScored: ids.filter((id) => versions.has(id)) };
		batches.push(batch);
		if (delay === Infinity) return;
		inbox.push(() => {
			if (step < batch.sentAt + delay || batch.deliveredAt != null) return;
			batch.deliveredAt = step;
			// A controlled all-cold signal isolates reuse of a score from model quality.
			const result = new Map(batch.candidates.map((id) => [id, 0.20]));
			for (const [id, score] of result) {
				versions.set(id, batch.id);
				scores.set(id, score);
			}
			resolve(result);
		});
	});
	const conductor = new Impl({ scorer, sessionKey: null, probeNow: () => step * 2_000 });
	const internals = conductor as unknown as ProbeInternals;
	const original = internals.commit.bind(internals);
	const countedVersions = new Map<string, Set<number>>();
	let previousDwell = new Map<string, number>();
	const eligibleEpochs = new Map<string, number>();
	const decisions: Decision[] = [];
	internals.commit = async (view, plan, digests, token) => {
		const before = host.stats().liveTokens;
		const previous = internals.appliedPlan;
		const prior = snapshot(host);
		const emergency = digests === undefined;
		const units = buildUnits(view.blocks);
		const used = new Map(versions);
		const grad = "grad" in plan ? plan.grad : internals.grad;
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
		decisions.push({ step, committed, emergency, before, after: host.stats().liveTokens, increments, groups,
			foldedAdded: [...current.folded].filter((id) => !prior.folded.has(id)),
			foldedRemoved: [...prior.folded].filter((id) => !current.folded.has(id)),
		});
		return result;
	};

	const outgoing: { step: number; live: number; sent: number; irreducible: boolean; groupCount: number }[] = [];
	const allBatches = messageBatches(messages);
	conductor.attach(host);
	try {
		let pendingTurn = false;
		for (const [index, message] of messages.entries()) {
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
function overview(r: Replay) {
	const routes: Record<Route, number> = { graduation: 0, "age-or-cap": 0, mixed: 0, regroup: 0, emergency: 0 };
	for (const e of r.decisions) for (const g of e.groups) routes[g.route]++;
	const committed = r.decisions.filter((e) => e.committed);
	return { normalEpochs: committed.filter((e) => !e.emergency).length, emergencies: committed.filter((e) => e.emergency).length,
		notCommitted: r.decisions.length - committed.length, coveredUnits: r.coveredUnits.length,
		batches: r.batches.length,
		followUpScoresReturned: r.batches.reduce((n, b) => n + (b.deliveredAt != null ? b.previouslyScored.length : 0), 0),
		repeatedColdAdds: r.repeatAdds, groupChanges: routes,
		finalFolds: r.final.folded.length, finalGroups: r.final.groups.length,
		finalGroupsDropped: r.final.groups.filter((g) => g.kind !== "summary").length,
		finalDeepMembers: r.final.groups.reduce((n, g) => n + g.members.length, 0), live: r.final.live,
		peakDepartureLive: Math.max(...r.outgoing.map((w) => w.live)),
		departuresOverBudget: r.outgoing.filter((w) => w.live > budget).length };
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
async function replayBaseline(ref: string, messages: PiMessage[]) {
	const dir = mkdtempSync(join(tmpdir(), "thermocline-replay-"));
	const file = join(dir, "baseline.mjs");
	try {
		const sha = execFileSync("git", ["rev-parse", "--verify", "--end-of-options", `${ref}^{commit}`], { cwd: root, encoding: "utf8" }).trim();
		writeFileSync(file, execFileSync("git", ["show", `${sha}:${bundlePath}`], { cwd: root }));
		const { ThermoclineConductor: Impl } = createRequire(import.meta.url)(file) as { ThermoclineConductor: Factory };
		return { sha, result: await replay(Impl, messages, probeDelay) };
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
	const current = await replay(ThermoclineConductor, messages, probeDelay);
	expect(current.outgoing).toHaveLength(messages.filter((m) => m.role === "assistant").length);
	expect(current.decisions.filter((e) => e.committed && !e.emergency).length).toBeGreaterThan(1);
	expect(current.decisions.some((e) => e.increments.length > 0)).toBe(true);
	expect(current.coveredUnits.length).toBeGreaterThan(0);
	expect(current.outgoing.every((w) => w.live <= budget)).toBe(true);
	expect(current.repeatAdds).toBe(0);
	expect(current.withoutEvidence).toBe(0);

	const stalled = await replay(ThermoclineConductor, messages, Infinity);
	expect(stalled.batches).toHaveLength(1);
	expect(stalled.batches[0].deliveredAt).toBeNull();
	expect(stalled.outgoing).toHaveLength(current.outgoing.length);
	expect(stalled.decisions.some((e) => e.committed && e.step > stalled.batches[0].sentAt && e.after < e.before)).toBe(true);
	expect(stalled.outgoing.every((w) => w.live <= budget)).toBe(true);

	const ref = process.env.THERMOCLINE_REPLAY_BASELINE;
	const reportPath = process.env.THERMOCLINE_REPLAY_REPORT;
	if (ref || reportPath) {
		const baseline = ref ? await replayBaseline(ref, messages) : undefined;
		const comparison = baseline ? compare(baseline.result, current) : undefined;
		const summary = { budget, protect, probeDelay, current: overview(current), stalled: overview(stalled),
			...(baseline && { baselineRef: baseline.sha, baseline: overview(baseline.result) }) };
		const { matched, ...coverage } = comparison ?? { matched: [] };
		console.log(JSON.stringify({ ...summary, ...coverage }, null, 2));
		if (reportPath) writeFileSync(reportPath, JSON.stringify({ summary, comparison, current, stalled, baseline }, null, 2) + "\n");
	}
});
