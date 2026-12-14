"""Launch the MCP server with the checkout's virtual environment if present."""

import os
import subprocess
import sys
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[2]
    venv = root / ".venv"
    python = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if python.is_file() and Path(sys.prefix) != venv:
        return subprocess.call(
            [str(python), "-B", "-m", "agent_commands.mcp.server"], cwd=root,
        )
    from .server import mcp

    mcp.run(transport="stdio")
    return 0


if __name__ == "__main__":
    sys.exit(main())
