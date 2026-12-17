"""Install the GitHub SDK and matching CLI privately for this checkout."""
import os
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from metricquery import dsh_worker as dsh

REPO = "https://github.com/deepseek-ai/deepseek-harness.git"


def main():
    if sys.version_info < (3, 10):
        sys.exit("需要 Python 3.10 或更高版本")
    root = dsh.RUNTIME
    root.mkdir(exist_ok=True)
    src = root / "deepseek-harness"
    if not src.exists():
        subprocess.run(["git", "clone", "--depth", "1", "--branch", dsh.DSH_TAG, REPO, src], check=True)
    git = ["git", "-C", src]
    rev = subprocess.check_output(git + ["rev-parse", "HEAD"], text=True).strip()
    dirty = subprocess.check_output(git + ["status", "--porcelain", "--", "python/sdk/src"], text=True)
    if rev != dsh.DSH_COMMIT or dirty:
        sys.exit("SDK 与指定的 Git 版本不符。请检查 runtime/deepseek-harness，已有文件不会被覆盖。")
    if not dsh.PYTHON.exists():
        subprocess.run([sys.executable, "-m", "venv", dsh.VENV], check=True)
    env = dict(os.environ)
    if sys.platform == "darwin" and Path("/etc/ssl/cert.pem").exists():
        env.setdefault("PIP_CERT", "/etc/ssl/cert.pem")
    subprocess.run([dsh.PYTHON, "-m", "pip", "install", "pydantic>=2.12,<3"], env=env, check=True)
    env["PATH"] = str(dsh.BIN) + os.pathsep + env["PATH"]
    subprocess.run(["node", "-e", """
        const [major, minor, patch] = process.versions.node.split('.').map(Number)
        if (!(major === 24 && (minor > 22 || minor === 22 && patch >= 3) ||
              major > 26 || major === 26 && (minor > 13 || minor === 13 && patch >= 1))) {
            throw new Error('DSH requires Node ^24.22.3 or >=26.13.1')
        }
    """], env=env, check=True)
    dst = dsh.MODULES.parent
    dst.mkdir(exist_ok=True)
    for f in ("package.json", "package-lock.json"):
        shutil.copyfile(Path(__file__).with_name("dsh") / f, dst / f)
    subprocess.run(["npm", "ci", "--no-audit", "--no-fund", "--ignore-scripts"], cwd=dst, env=env, check=True)
    version = subprocess.check_output([dsh.CLI, "--version"], env=env, text=True).strip()
    if "dsh-v" + version != dsh.DSH_TAG:
        sys.exit("DSH 与 Git 标签不一致")
    (dsh.VENV / "revision").write_text(rev + "\n")
    print("DeepSeek Harness", version, rev)


if __name__ == "__main__":
    main()
