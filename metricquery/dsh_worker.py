"""Run the pinned DeepSeek Harness Python SDK in a private, short-lived process."""
from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "runtime"
DSH_TAG = "dsh-v0.3.0-rc.4"
DSH_COMMIT = "22a53e17f6b4c38096bfa655da76c46f2f9887b3"
SDK = RUNTIME / "deepseek-harness" / "python" / "sdk" / "src"
VENV = RUNTIME / "dsh-sdk"
PYTHON = VENV / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
MODULES = RUNTIME / "dsh-cli" / "node_modules"
BIN = RUNTIME / "dsh-node" / "node_modules" / ".bin"
CLI = MODULES / "@deepseek-ai/dsh/lib/bin.js"
PLUGIN = Path(__file__).with_name("dsh_tools.mjs")


def ready() -> bool:
    try:
        version = json.loads((MODULES / "@deepseek-ai/dsh/package.json").read_text())["version"]
        return (version == DSH_TAG.removeprefix("dsh-v") and PYTHON.is_file() and CLI.is_file()
                and (SDK / "deepseek_harness/api.py").is_file() and PLUGIN.is_file()
                and (VENV / "revision").read_text().strip() == DSH_COMMIT)
    except (OSError, KeyError, ValueError):
        return False


def run(request):
    sys.path.insert(0, str(SDK))
    from deepseek_harness import DeepSeekHarness

    here = Path.cwd()
    patch = here / "platform.patch.yml"
    # sdk-minimal ships with a persistent terminal and file image reader.
    entries = [{"id": k, "disabled": True} for k in (
        "persistent-bash", "persistent-pwsh", "terminal-bash", "terminal-pwsh",
        "tool-fs", "working-directory-context", "mcp-resources",
    )]
    # Only the explicitly installed project skill is visible, in a fresh DSH home.
    ontology = ROOT / ".dsh" / "skills" / "enterprise-ontology"
    if request.get("space") == "warehouse" and (ontology / "SKILL.md").is_file():
        shutil.copytree(ontology, here / "home" / "skills" / ontology.name)
        entries.append({"insert": [
            {"id": k, "name": "@deepseek-ai/dsh-" + k}
            for k in ("skill", "skill-filesystem", "tool-skill")
        ]})
    entries.extend([
        {"id": "plugin-package-inventory-deepseek", "config": {"enabled": False}},
        {"id": "session-log-deepseek", "config": {"enabled": False}},
        {"insert": [{"id": "platform-tools", "name": PLUGIN.as_uri()}]},
    ])
    patch.write_text(json.dumps(entries), encoding="utf-8")
    cfg = request["config"]
    with DeepSeekHarness(
        dsh_bin=str(CLI), profile="sdk-minimal", patches=(str(patch),),
        cwd=str(here), dsh_home=str(here / "home"),
        provider="deepseek-official", model=cfg["model"], api_key=cfg["api_key"],
        base_url=("https://api.deepseek.com/anthropic" if cfg["base_url"] == "https://api.deepseek.com" else cfg["base_url"]), max_tokens=4096, request_timeout_seconds=100,
        env={"DSH_SYSTEM_PROMPT": request["system"], "DSH_TELEMETRY_DISABLED": "1",
             "MQ_TOOL_SCHEMA": json.dumps(request["tools"], ensure_ascii=False),
             "MQ_TOOL_DIR": str(here)},
    ) as client:
        result = client.run(request["prompt"])
    if result.finish_reason not in (None, "completed") or not result.final_response.strip():
        raise RuntimeError("DSH turn failed: " + str(result.finish_reason))
    return result.final_response.strip()


if __name__ == "__main__":
    request = json.load(sys.stdin)
    try:
        answer = run(request)
    except Exception as exc:
        # Never return SDK diagnostics, model payloads or secrets to a client.
        sys.exit(type(exc).__name__)
    Path("answer.json").write_text(json.dumps(answer), encoding="utf-8")
