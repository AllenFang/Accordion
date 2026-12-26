// Candidate selection only. The conductor owns the pressure gate, in-flight work and evidence.
import { isUnitFolded, type Unit } from "./policy";

// One bounded subprocess request per interval. These are conservative starting values, not tuned
// model parameters. Leave at least 24 places for initial scores whenever there is a backlog.
export const PROBE_INTERVAL_MS = 4_000;
const MAX_BATCH = 32;
const MAX_RESCORES = 8;

type History = {
	lastAttemptAt?: number;
	lastSuccess?: { tailKey: string; completedAt: number };
};

function canProbe(u: Unit): boolean {
	return !u.protected && !u.held && !u.grouped;
}

export class ProbeSchedule {
	private lastDispatchAt = -Infinity;
	private readonly history = new Map<string, History>();

	ready(now: number): boolean {
		return now - this.lastDispatchAt >= PROBE_INTERVAL_MS;
	}

	select(units: Unit[], tailKey: string, now: number): Unit[] {
		if (!this.ready(now)) return [];
		const initial: Unit[] = [];
		const rescore: Unit[] = [];
		for (const u of units) {
			if (!canProbe(u)) continue;
			const last = this.history.get(u.temperatureKey)?.lastSuccess;
			if (!last) initial.push(u);
			else if (last.tailKey !== tailKey && isUnitFolded(u)) rescore.push(u);
		}
		// Unattempted units go first. Order retries by their last *attempt*, not only by success,
		// so a partially failing probe can't keep taking the same slots away from later candidates.
		const olderAttemptFirst = (a: Unit, b: Unit) => {
			const pa = this.history.get(a.temperatureKey);
			const pb = this.history.get(b.temperatureKey);
			const aa = pa?.lastAttemptAt ?? -Infinity;
			const ab = pb?.lastAttemptAt ?? -Infinity;
			if (aa !== ab) return aa - ab;
			return (pa?.lastSuccess?.completedAt ?? 0) - (pb?.lastSuccess?.completedAt ?? 0) || a.order - b.order;
		};
		const repeat = rescore.sort(olderAttemptFirst).slice(0, MAX_RESCORES);
		const first = initial.sort(olderAttemptFirst).slice(0, MAX_BATCH - repeat.length);
		return [...first, ...repeat].sort((a, b) => a.order - b.order);
	}

	markSent(units: Unit[], now: number): void {
		this.lastDispatchAt = now;
		for (const { temperatureKey: key } of units) {
			this.history.set(key, { ...this.history.get(key), lastAttemptAt: now });
		}
	}

	markSuccess(key: string, tailKey: string, completedAt: number): void {
		const prev = this.history.get(key);
		if (prev) this.history.set(key, { ...prev, lastSuccess: { tailKey, completedAt } });
	}

	prune(liveKeys: Set<string>): void {
		for (const key of this.history.keys()) if (!liveKeys.has(key)) this.history.delete(key);
	}
}
