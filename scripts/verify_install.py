"""Verify real install, reinstall, and a launched runtime using temporary paths.

Downloads runtime dependencies into isolated virtual environments. No existing
installation or user data is read or modified.
"""

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


def main() -> None:
    """Install twice, seed real persisted state, and prove it survives activation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--installer', choices=('pip', 'uv'), default='pip')
    parser.add_argument('--python', help='Runtime interpreter; defaults to platform selection')
    parser.add_argument('--desktop', action='store_true',
                        help='Include desktop dependencies and a real native window check')
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="pwaf-install-") as directory:
        root = Path(directory).resolve() / "Installed App With Spaces"
        command = [
            sys.executable,
            str(source / "scripts/install_runtime.py"),
            "--desktop" if args.desktop else "--browser-only",
            "--no-shortcuts",
            "--destination",
            str(root),
            '--installer', args.installer,
        ]
        if args.python:
            command += ['--python', args.python]
        subprocess.run(command, check=True)
        first = json.loads((root / "active.json").read_text())["release"]
        python = (
            root
            / "releases"
            / first
            / ".venv"
            / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        )
        assert str(python) in (root / ('run.ps1' if os.name == 'nt' else 'run.sh')).read_text()
        seed = """
import json
from pathlib import Path
from app.profiler import ProfilerSettings
from pwaf_foundation.settings import SettingsStore
from pwaf_foundation.database import Database, Migration
root = Path(__import__('sys').argv[1]); root.mkdir()
(root/'settings.json').write_text('{"app_name":"Preserved","future":{"keep":true}}')
store=SettingsStore(root/'settings.json',ProfilerSettings)
store.load(); store.update({'theme':'light'})
database=Database(root/'app.sqlite3')
database.migrate({'seed': [Migration(1, ("CREATE TABLE sample (value INTEGER)",))]})
with database.transaction() as connection:
    connection.execute("INSERT INTO sample VALUES (7)")
"""
        subprocess.run([str(python), "-c", seed, str(root / "data")], cwd=root, check=True)
        before = {
            name: (root / "data" / name).read_bytes() for name in ("settings.json", "app.sqlite3")
        }
        subprocess.run(command, check=True)
        second = json.loads((root / "active.json").read_text())["release"]
        assert second != first
        assert before == {name: (root / "data" / name).read_bytes() for name in before}
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        env = {key: value for key, value in os.environ.items() if not key.startswith("PWAF_")}
        env["PWAF_HTTP_PORT"] = str(port)
        launch = (
            [str(root / "run.sh"), '--browser-only']
            if os.name != "nt"
            else [str(root / "releases" / second / ".venv/Scripts/python.exe"), "-m", "app"]
        )
        if os.name == "nt":
            env["PWAF_DATA_DIR"] = str(root / "data")
        with tempfile.TemporaryFile(mode="w+") as log:
            process = subprocess.Popen(
                launch, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT
            )
            try:
                for _ in range(100):
                    try:
                        with urllib.request.urlopen(
                            f"http://127.0.0.1:{port}/api/brokers", timeout=1
                        ) as response:
                            assert json.load(response) == []
                            break
                    except urllib.error.URLError:
                        if process.poll() is not None:
                            log.seek(0)
                            raise RuntimeError(log.read()) from None
                        time.sleep(0.1)
                else:
                    raise RuntimeError("Installed server did not start")
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/settings") as response:
                    assert json.load(response)["app_name"] == "Preserved"
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        assert json.loads((root / "data/settings.json").read_text())["future"] == {"keep": True}
        if args.desktop:
            current_python = root / 'releases' / second / '.venv' / (
                'Scripts/python.exe' if os.name == 'nt' else 'bin/python')
            subprocess.run(
                [str(current_python), '-I', str(source / 'scripts/verify_desktop.py'),
                 '--installed', '--identity', '--identity-home', str(root / 'identity-check'),
                 '--expected-prefix', str(current_python.parent.parent)],
                cwd=root, check=True, timeout=90,
            )
        else:
            no_desktop = 'import importlib.util; assert importlib.util.find_spec("webview") is None'
            subprocess.run([str(python), "-c", no_desktop], cwd=root, check=True)
    print(
        "Real install/reinstall passed: paths with spaces, saved settings/results, "
        "dependency mode, startup."
    )


if __name__ == "__main__":
    main()
