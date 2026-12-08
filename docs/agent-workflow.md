# Agent workflow

- [Command output and files](#command-output-and-files)
- [CI monitoring](#ci-monitoring)
- [Measure the change](#measure-the-change)

## Command output and files

Choose the smallest useful result before running a command: select fields, paths,
lines and record limits, and expand only when evidence requires it. Use the
[agent commands](../agent_commands/README.md), including `inspect_run` and
`query_jsonl`, for bounded archive inspection. Use the quiet test runner from
[AGENTS.md](../AGENTS.md); it retains failure details. Do not hide a failure's
exit status or discard diagnostics needed to investigate it. Save verbose output
to a temporary log and read targeted excerpts on failure.

Transfer file content through a file path or a tool's file input when available;
copy files directly rather than printing their contents into the conversation.
Avoid repeated full-document or base64 output. If a tool requires encoded data,
pipe or write it directly to the destination and report only a path, size, hash,
or relevant excerpt needed to verify the transfer. Respect file permissions and
avoid exposing secrets in logs or output.

## CI monitoring

After pushing, prefer the session's CI completion or failure notifications when
available. Otherwise use a single watch or paced status checks, not a tight loop
of run and job queries. Start with a compact PR check summary; inspect failed
jobs and their logs only when needed. When waiting without notifications, allow a
reasonable interval (for example one minute) between checks and stop polling
when the checks finish or the work is blocked. A notification is a cue to check,
not proof that every required check passed.

Before reporting completion, confirm the PR head is the final pushed commit and
that its required checks completed successfully. Report pending, missing,
cancelled, or failed checks explicitly; do not treat an empty check list as
success. If another commit is pushed, verify checks for the new head. Follow
project and provider requirements for CI and review even when notifications are
available.

## Measure the change

For comparable completed tasks, record the task and final commit, observation
window, number of command/tool responses and their total output bytes, and the
number of CI status, run, and job queries (including retries). Record failures,
pending checks, and whether final-head checks were verified. Compare similar
work and CI conditions before and after the guidance; report sample size and
limitations, including differences in task complexity and notification delivery.
Use available session or provider records, and say when counts are unavailable
instead of estimating. Retain failure detail and verification quality when
comparing totals. Cached token aggregates are not a measure of billable cost;
use actual billing data if making a cost claim. This procedure enables future
measurement; it does not establish a reduction by itself.
