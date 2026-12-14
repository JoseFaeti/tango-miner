# Project MCP server

- [Start a Codex session](#start-a-codex-session)
- [Use the tools](#use-the-tools)
- [Add or update a tool](#add-or-update-a-tool)

## Start a Codex session

Install the project's Python requirements with `python -m pip install -r requirements.txt`.
The server uses the checkout's `.venv` if present. Install the requirements
using that environment's Python, or use the standard setup script on POSIX.
Keep Python 3.11 or newer on the PATH that Codex inherits.

Open the repository or Git worktree as a trusted Codex project and start a
fresh session. The repository's `.codex/config.toml` registers the
`tango_miner` stdio server. In the CLI, use `/mcp` in the session to check
the connection. For another stdio client, use `python -B -m agent_commands.mcp`
with the checkout as the working directory.

## Use the tools

Discover the tools and parameters through MCP. Relative paths resolve from
the checkout. To inspect an archive outside the checkout, pass its path or
set `TANGO_MINER_RUNS_DIR` before starting Codex for tools that select recent
runs. Results include the command exit status and indicate when output is
truncated. Archive output can include source text.

Use the [agent command reference](../../agent_commands/README.md) for direct
CLI use, full output, or operations outside the server's scope. Full mining
and dictionary maintenance can change data. Some comparison, benchmark, and
evaluation scripts write files. Focused profiling and the general test runner
remain CLI workflows because they can take longer or accept broader arguments.
The MCP tools read existing files and use temporary files to capture output.

## Add or update a tool

Register a typed function in [the server module](../../agent_commands/mcp/server.py)
with a purpose, parameter guidance, and accurate side-effect annotations.
Delegate to the existing command through the shared runner. Verify discovery,
a representative call, and invalid input over stdio in a fresh session.
