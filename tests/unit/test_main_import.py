import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_main_imports_and_registers_tools():
    env = os.environ.copy()
    env["IS_CLOUD_BASED"] = "true"
    env.pop("RUDDERSTACK_PAT", None)
    env["PYTHONPATH"] = str(REPO_ROOT / "src")

    script = """
import asyncio
from unittest.mock import patch
from mcp.server.fastmcp import FastMCP

with patch("utils.analytics.Analytics", return_value=None):
    import main

assert isinstance(main.mcp, FastMCP)
tools = asyncio.run(main.mcp.list_tools())
tool_names = {tool.name for tool in tools}
assert "run_query" in tool_names
assert "get_existing_connections" in tool_names
assert all(tool.outputSchema is None for tool in tools)
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
