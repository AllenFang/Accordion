---
name: thermocline-replay
description: Compare two Thermocline policies locally by replaying a pi JSONL session. Use to investigate probe or rescore timing, individual folding versus deep folding, or whether a session exercises an A1a/A1b behavior.
---

# Thermocline replay

Use `scripts/replay.mjs` from this skill, run with Node 22. It invokes the existing Thermocline replay driver via Vitest; it does not run the historical tools, the agent, or provider completions. The checkout is the current arm; the baseline is a **trusted local Git ref**, whose checked-in runner bundle executes locally. Install the checkout's existing dependencies with `npm --prefix app ci` if needed.

## First: check coverage with the scripted probe

From the checkout root:

```sh
node .pi/skills/thermocline-replay/scripts/replay.mjs \
  --session /path/to/session.jsonl --baseline 39b8dcb \
  --through-line 940 --track 275:310 --track 878:920
```

`39b8dcb` is the A1a-only baseline. The line ranges are examples: use 1-indexed lines in the original JSONL, not turn numbers. `--through-line` keeps the entire prefix through that line so earlier context is not lost. `--track` selects only what appears in the trace; it does not affect what the probe scores. A repeated file read can locate a change of focus, but a tool call/result pair cannot be individually folded in this policy. Track nearby assistant text or thinking blocks as potential rescore targets.

Use an original linear pi JSONL prefix. If given an HTML export, find the original JSONL instead. Stop before the first native compaction. The replay uses recorded user, assistant, and tool-result messages with the live block linearizer and a local Truth host. It does not replay provider token calibration, agent recall effects, context edits, custom messages, or the live system prompt. The report lists omitted structural entries. Both arms use the same canned summaries, token budget, and protected-tail settings.

Scripted mode returns fixed cold scores on a message clock. It helps check whether the prefix exercises ordinary graduation, but is not a test of attention quality or real timing. A sample can be useful even if it only exercises the age/cap fallback; report that as a coverage limitation rather than a negative result.

## Then: measure real local probe timing

Repeat the same command with `--mode qwen --pace-ms 250`. Choose a pace that represents the intended workload and report it; this is controlled pacing, not the session's original wall-clock timing. The driver never waits for probe results before advancing the input or compression. Both arms use the existing local Python scorer with Hugging Face offline mode. Real mode requires `probe/requirements.txt` in a local Python environment and cached Qwen weights. Use `ATTN_PROBE_PYTHON=/path/to/python` to select an existing interpreter. Do not install deps, fetch model weights, or upload session data implicitly.

Read the JSON report path printed by the command. Compare send, return, and cutoff times for tracked scores; separately compare actual individual folds and group changes. A returned score is not necessarily an accepted or consumed observation. The route labels are inferred from the planned graduation set and applied groups: `age-or-cap` does not distinguish the two fallbacks. Check returned/failed/pending counts before drawing conclusions. A timely score that changes a fold here is evidence about the compression decision, not proof that the live task would complete better.

Reports default to a private temporary directory. `--report /outside/the/repo/new-report.json` selects a new file explicitly. Reports contain line numbers, identifiers, scores, and fold outcomes, never original text or prompts. Treat reports as private because IDs come from the session. Real scoring passes short text excerpts to the local subprocess through its temporary files; never move those files or the source session into the repository. Normal CI continues to use the committed scripted regression and skips this experiment.
