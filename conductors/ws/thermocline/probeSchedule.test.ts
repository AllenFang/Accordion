import { expect, test } from "vitest";
import type { Unit } from "./policy";
import { ProbeSchedule, PROBE_INTERVAL_MS } from "./probeSchedule";
import { tailTextFromView } from "./scorer";

function unit(order: number, flags: Partial<Pick<Unit, "held" | "protected" | "grouped">> = {}, folded = true): Unit {
	const id = `block-${order}`;
	return {
		id, temperatureKey: id, order, ids: [id], kinds: ["text"],
		blocks: [{ id, order, turn: 1, kind: "text", tokens: 1000, foldedTokens: 20, folded, held: false, protected: false, grouped: false, sent: true }],
		turn: 1, tokens: 1000, foldedTokens: 20, foldable: true, held: false, protected: false, grouped: false, ...flags,
	};
}

const keys = (units: Unit[]) => units.map((u) => u.temperatureKey);

test("a scored unit repeats only after the capped tail changes and only while individually folded and eligible", () => {
	const schedule = new ProbeSchedule();
	const units = [unit(0), unit(1, {}, false), unit(2), unit(3), unit(4)];
	schedule.markSent(units, 0);
	for (const key of keys(units)) schedule.markSuccess(key, "original tail", 10);
	units[2].grouped = true;
	units[3].held = true;
	units[4].protected = true;

	expect(schedule.select(units, "changed tail", PROBE_INTERVAL_MS - 1)).toEqual([]);
	expect(schedule.select(units, "original tail", PROBE_INTERVAL_MS)).toEqual([]);
	expect(keys(schedule.select(units, "changed tail", PROBE_INTERVAL_MS))).toEqual(["block-0"]);
});

test("repeat work is capped, leaving room for initial scores; missing results do not starve new candidates", () => {
	const schedule = new ProbeSchedule();
	const scored = Array.from({ length: 12 }, (_, i) => unit(i));
	const fresh = Array.from({ length: 40 }, (_, i) => unit(i + 12));
	schedule.markSent(scored, 0);
	for (const key of keys(scored)) schedule.markSuccess(key, "old tail", 1);

	const first = schedule.select([...scored, ...fresh], "new tail", PROBE_INTERVAL_MS);
	expect(first).toEqual([...scored.slice(0, 8), ...fresh.slice(0, 24)]);
	schedule.markSent(first, PROBE_INTERVAL_MS); // simulate a failed batch / no returned scores
	const next = schedule.select([...scored, ...fresh], "new tail", 2 * PROBE_INTERVAL_MS);
	expect(next.slice(4, 8)).toEqual(scored.slice(8));
	expect(next).toEqual(expect.arrayContaining(fresh.slice(24)));
});

test("a tail prefix outside the subprocess payload does not look like new evidence", () => {
	const newest = "x".repeat(12_000);
	const tail = (prefix: string, text = newest) => tailTextFromView([{ protected: true, text: prefix }, { protected: true, text }]);
	expect(tail("old context")).toBe(tail("different old context"));
	expect(tail("old context")).toHaveLength(12_000);
	expect(tail("old context", newest + "y")).not.toBe(tail("old context"));
});
