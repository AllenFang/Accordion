#!/usr/bin/env node
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, realpathSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const help = `Usage: node .pi/skills/thermocline-replay/scripts/replay.mjs
  --session FILE.jsonl --baseline TRUSTED_GIT_REF [options]

  --through-line N    Replay from the session header through JSONL line N (inclusive)
  --track N[:M]       Trace blocks on original JSONL lines N–M; repeat as needed
  --mode scripted|qwen   Default: scripted, with fixed cold scores
  --budget N          Default: 32000 tokens
  --protect N         Default: 4000 tokens
  --pace-ms N         Qwen mode only, default: 250 ms between input messages
  --report FILE.json  New file outside the checkout; default: private temp directory

The checkout is the current arm. For A1b vs. A1a-only use --baseline 39b8dcb.
Install the app's existing dependencies with npm --prefix app ci.
Qwen mode needs local dependencies and cached Qwen weights; ATTN_PROBE_PYTHON can select a local interpreter.`;

function number(value, label, min) {
	const n = Number(value);
	if (!/^\d+$/.test(value) || !Number.isSafeInteger(n) || n < min) throw new Error(`--${label} requires an integer >= ${min}`);
	return n;
}

function main() {
	const { values } = parseArgs({ options: {
		help: { type: "boolean", short: "h" }, session: { type: "string" }, baseline: { type: "string" },
		"through-line": { type: "string" }, track: { type: "string", multiple: true, default: [] },
		mode: { type: "string", default: "scripted" }, budget: { type: "string", default: "32000" },
		protect: { type: "string", default: "4000" }, "pace-ms": { type: "string" }, report: { type: "string" },
	} });
	if (values.help) { console.log(help); return 0; }
	if (!values.session?.endsWith(".jsonl") || !values.baseline?.trim()) throw new Error("Supply --session FILE.jsonl and --baseline TRUSTED_GIT_REF (see --help)");
	if (!["scripted", "qwen"].includes(values.mode)) throw new Error("--mode must be scripted or qwen");
	if (values.mode === "scripted" && values["pace-ms"] !== undefined) throw new Error("--pace-ms is only used with --mode qwen");
	const throughLine = values["through-line"] === undefined ? undefined : number(values["through-line"], "through-line", 1);
	const track = values.track.map((value) => {
		const [a, b = a, extra] = value.split(":");
		const first = number(a, "track", 1);
		const last = number(b, "track", first);
		if (extra !== undefined || (throughLine != null && last > throughLine)) throw new Error("--track must be a line or range inside the replay prefix");
		return [first, last];
	});
	const budget = number(values.budget, "budget", 1);
	const protect = number(values.protect, "protect", 0);
	if (protect >= budget) throw new Error("--protect must be smaller than --budget");
	const paceMs = number(values["pace-ms"] ?? "250", "pace-ms", 1);
	const session = realpathSync(values.session);
	const root = realpathSync(fileURLToPath(new URL("../../../../", import.meta.url)));
	const vitest = join(root, "app/node_modules/vitest/vitest.mjs");
	if (!existsSync(vitest)) throw new Error("Install app dependencies in this worktree: npm --prefix app ci");
	const report = values.report ? join(realpathSync(dirname(resolve(values.report))), basename(values.report))
		: join(mkdtempSync(join(tmpdir(), "thermocline-local-replay-")), "report.json");
	// Check every registered worktree, including the main checkout when running from a nested one.
	const worktrees = execFileSync("git", ["worktree", "list", "--porcelain", "-z"], { cwd: root, encoding: "utf8" });
	for (const entry of worktrees.split("\0").filter((field) => field.startsWith("worktree "))) {
		const dir = entry.slice("worktree ".length);
		if (!existsSync(dir)) continue;
		const child = relative(realpathSync(dir), report);
		if (!isAbsolute(child) && child !== ".." && !child.startsWith("../") && !child.startsWith("..\\")) {
			throw new Error("Write the report outside the repo and its worktrees");
		}
	}
	if (existsSync(report)) throw new Error("Report already exists; choose a new path");
	const config = { session, baseline: values.baseline, report, mode: values.mode, throughLine, track, budget, protect, paceMs };
	const child = spawnSync(process.execPath, [vitest, "run", "thermocline.replay.test.ts", "-t", "local pi session A/B replay"], {
		cwd: join(root, "app"), env: { ...process.env, THERMOCLINE_LOCAL_REPLAY: JSON.stringify(config) }, stdio: "inherit",
	});
	if (child.error) throw child.error;
	if (existsSync(report)) console.log(`Local replay report: ${report}`);
	return child.status ?? 1;
}

try { process.exitCode = main(); }
catch (error) { console.error(`thermocline-replay: ${error.message}`); process.exitCode = 1; }
