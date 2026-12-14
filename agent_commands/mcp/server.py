"""Discover and call Tango Miner diagnostic commands over local MCP stdio."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Annotated, Literal

from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import Field

ROOT = Path(__file__).resolve().parents[2]
TIMEOUT_SECONDS = 45
OUTPUT_BYTES = 8_000
READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)

mcp = FastMCP(
    "Tango Miner",
    instructions="Inspect existing Tango Miner output, grammar docs, and dictionary setup. "
    "Relative paths resolve from this checkout. Archive tools can return source text.",
    log_level="WARNING",
)

PathText = Annotated[str, Field(min_length=1, max_length=4096, pattern=r"^[^\x00]+$")]
RunsDir = Annotated[PathText, Field(description="Archive root for automatic selection. "
                                    "Defaults to TANGO_MINER_RUNS_DIR or runs/.")]
Words = Annotated[list[str], Field(max_length=10, description="Exact candidate spellings to inspect.")]
Limit = Annotated[int, Field(strict=True, ge=0, le=50, description="Maximum entries per list.")]
Examples = Annotated[int, Field(strict=True, ge=0, le=10, description="Maximum example count.")]


def _read_output(stream):
    stream.seek(0)
    data = stream.read(OUTPUT_BYTES + 1)
    truncated = len(data) > OUTPUT_BYTES
    return data[:OUTPUT_BYTES].decode("utf-8", errors="replace").strip(), truncated


def _run(command, *paths, json_output=False, **options) -> CallToolResult:
    args = [sys.executable, "-B", "-X", "utf8", "-m", f"tango_miner.{command}"]
    for name, value in options.items():
        flag = "--" + name.replace("_", "-")
        if isinstance(value, bool):
            if value:
                args.append(flag)
        elif value is not None:
            values = value if isinstance(value, list) else [value]
            args.extend(f"{flag}={item}" for item in values)
    if paths:
        args.extend(("--", *paths))

    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        try:
            process = subprocess.run(
                args, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
                timeout=TIMEOUT_SECONDS, check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise ToolError(
                f"{command} timed out after {TIMEOUT_SECONDS}s. Try a smaller archive or run the CLI directly."
            ) from exc
        except (OSError, ValueError) as exc:
            raise ToolError(f"Could not run {command}: {exc}") from exc
        output, stdout_truncated = _read_output(stdout)
        errors, stderr_truncated = _read_output(stderr)

    result = {
        "exit_code": process.returncode,
        "truncated": stdout_truncated or stderr_truncated,
    }
    if json_output and not stdout_truncated and process.returncode == 0:
        result["data"] = json.loads(output)
    elif output:
        result["stdout"] = output
    if errors:
        result["stderr"] = errors
    if process.returncode:
        result["error"] = f"{command} exited with status {process.returncode}."
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(result, ensure_ascii=False))],
        structuredContent=result,
        isError=process.returncode != 0,
    )


@mcp.tool(annotations=READ_ONLY)
def next_grammar() -> CallToolResult:
    """Read the grammar queues. Return the next point's name and spec path, or null."""
    return _run("next_grammar", json_output=True)


@mcp.tool(annotations=READ_ONLY)
def check_grammar_docs() -> CallToolResult:
    """Read and validate grammar indexes, specifications, identities, and links."""
    return _run("check_grammar_docs")


@mcp.tool(annotations=READ_ONLY)
def check_jmdict() -> CallToolResult:
    """Hash the configured JMdict to check it against the tested baseline. Reads the full XML."""
    return _run("check_jmdict")


@mcp.tool(annotations=READ_ONLY)
def inspect_run(
    run: Annotated[PathText, Field(description="Completed run directory. Defaults to the latest.")] | None = None,
    runs_dir: RunsDir | None = None,
    words: Words | None = None,
    contains: Annotated[str, Field(description="Substring to find in candidate spellings.")] | None = None,
    status: Annotated[Literal["all", "valid", "review"], Field(description="Review includes invalid candidates.")] = "all",
    limit: Limit = 10,
    examples: Examples = 1,
    width: Annotated[int, Field(strict=True, ge=1, le=500, description="Character limit for snippets.")] = 160,
    occurrences: Annotated[bool, Field(description="Read recorded occurrence diagnostics. Requires words.")] = False,
    rejected_merges: Annotated[bool, Field(description="Read recorded rejected merges. Requires words.")] = False,
) -> CallToolResult:
    """Read candidate frequencies, definitions, examples, and optional diagnostics from a completed run."""
    if (occurrences or rejected_merges) and not words:
        raise ToolError("Supply exact words when requesting occurrences or rejected merges.")
    return _run(
        "inspect_run", *((run,) if run is not None else ()),
        runs_dir=runs_dir, word=words, contains=contains, status=status, limit=limit,
        examples=examples, width=width, occurrences=occurrences, rejected_merges=rejected_merges,
    )


@mcp.tool(annotations=READ_ONLY)
def compare_runs(
    before: Annotated[PathText, Field(description="Older run directory. Supply with after.")] | None = None,
    after: Annotated[PathText, Field(description="Newer run directory. Supply with before.")] | None = None,
    runs_dir: RunsDir | None = None,
    words: Words | None = None,
    limit: Limit = 20,
    mode: Annotated[Literal["compact", "overview"], Field(description="Overview adds run checks and sentence coverage.")] = "compact",
) -> CallToolResult:
    """Read differences between two completed runs. Omit both paths to compare the latest two."""
    if (before is None) != (after is None):
        raise ToolError("Supply both before and after, or omit both to compare the latest runs.")
    paths = (before, after) if before is not None else ()
    return _run(
        "compare_runs", *paths, runs_dir=runs_dir, word=words, limit=limit,
        compact=mode == "compact", overview=mode == "overview",
    )


@mcp.tool(annotations=READ_ONLY)
def query_jsonl(
    file: Annotated[PathText, Field(description="Diagnostic JSONL file, such as occurrences.jsonl.")],
    value: Annotated[str, Field(description="Text to match, case-sensitive.")],
    match: Annotated[Literal["contains", "exact"], Field(description="Match a substring or the complete rendered value.")] = "contains",
    field: Annotated[str, Field(description="Dotted field to search through objects and arrays. Omit to search whole records.")] | None = None,
    show: Annotated[list[str], Field(max_length=10, description="Dotted fields to display. Defaults to the whole record.")] | None = None,
    limit: Limit = 10,
    width: Annotated[int, Field(strict=True, ge=1, le=1000, description="Character limit per displayed record.")] = 300,
) -> CallToolResult:
    """Scan an existing JSONL diagnostic to count matches and show a bounded sample."""
    return _run("query_jsonl", file, field=field, show=show, limit=limit, width=width, **{match: value})


@mcp.tool(annotations=READ_ONLY)
def inspect_anki_plan(
    plan: Annotated[PathText, Field(description="Archived Anki preview JSON file.")],
    examples: Examples = 5,
) -> CallToolResult:
    """Read an archived Anki preview and summarize proposed changes. No Anki connection."""
    return _run("inspect_anki_plan", plan, examples=examples)


@mcp.tool(annotations=READ_ONLY)
def report_performance(
    runs: Annotated[list[PathText], Field(min_length=1, max_length=5, description="Run directories to report.")],
    baseline: Annotated[PathText, Field(description="Optional reference run directory.")] | None = None,
) -> CallToolResult:
    """Read archived stage timings, cache status, and recorded run differences."""
    return _run("report_performance", *runs, baseline=baseline)


@mcp.tool(annotations=READ_ONLY)
def summarize_comparison(
    comparison: Annotated[PathText, Field(description="Existing JSON from the compare_archives CLI.")],
    threshold: Annotated[float, Field(ge=0, allow_inf_nan=False, description="Exclude score-only samples at or below this absolute score change.")] = 20,
) -> CallToolResult:
    """Read a saved archive comparison and return change counts and bounded review samples."""
    return _run("summarize_comparison", comparison, json_output=True, threshold=threshold)


@mcp.tool(annotations=READ_ONLY)
def replay_grammar(
    archive: Annotated[PathText, Field(description="Historical aligned-token JSONL, usually grammar-shadow.jsonl.")],
    rule: Annotated[str, Field(description="Registered grammar rule ID.")],
    surface_contains: Annotated[str, Field(description="Count only matches containing this surface text.")] | None = None,
    limit: Limit = 15,
    max_lines: Annotated[int, Field(strict=True, ge=1, le=100_000, description="Maximum archived sentences to scan.")] = 10_000,
) -> CallToolResult:
    """Replay one rule on historical aligned tokens. Counts raw matches before pipeline precedence."""
    return _run(
        "replay_grammar", archive, rule=rule, surface_contains=surface_contains,
        limit=limit, max_lines=max_lines,
    )


if __name__ == "__main__":
    mcp.run(transport="stdio")
