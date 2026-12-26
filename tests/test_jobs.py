"""scripts/jobs.py end to end: a real server, a throwaway repo, a stand-in runner."""

import os
import re
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

JOBS = str(Path(__file__).resolve().parent.parent / "scripts/jobs.py")
RUNNER = """
import os, subprocess, sys, time
from pathlib import Path
body = Path(sys.argv[1]).read_text().strip()
branch = subprocess.check_output(["git", "branch", "--show-current"], text=True).strip()
print("start", time.time(), flush=True)
if body == "slow": time.sleep(float(os.environ.get("NAP", "1")))
print("ran", body, "on", branch, sys.argv[2:], "end", time.time())
sys.exit(body == "bad")
"""


@pytest.fixture
def box(tmp_path):
    repo, state = tmp_path / "repo", tmp_path / "state"
    repo.mkdir()
    state.mkdir()
    (tmp_path / "runner.py").write_text(RUNNER)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    (state / "config.toml").write_text(
        f'repo = "{repo}"\nrunner = ["{sys.executable}", "{tmp_path}/runner.py"]\n'
        'slots = 2\nenv = ["NAP"]\n'
    )

    class Box:
        env = {**os.environ, "JOBS_DIR": str(state), "JOBS_URL": f"http://127.0.0.1:{port}"}

        def git(self, *a):
            subprocess.run(
                ["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=repo, check=True
            )

        def write(self, commit=True, **files):
            for name, body in files.items():
                (repo / f"{name}.toml").write_text(body)
            if commit:
                self.git("add", ".")
                self.git("commit", "-qm", "x")

        def jobs(self, *a, **env):
            r = subprocess.run(
                [sys.executable, JOBS, *a],
                cwd=repo,
                env={**self.env, **env},
                capture_output=True,
                text=True,
                timeout=60,
            )
            return r.returncode, r.stdout + r.stderr

        def start(self):
            self.server = subprocess.Popen(
                [sys.executable, JOBS, "serve", "--port", str(port)],
                env=self.env,
                stdout=subprocess.PIPE,
                text=True,
            )
            assert "job server on" in self.server.stdout.readline()

        def stop(self, sig=signal.SIGTERM):
            self.server.send_signal(sig)
            self.server.wait(20)

        def until(self, state, jid="1"):
            for _ in range(100):
                if f'"state": "{state}"' in self.jobs("show", jid)[1]:
                    return
                time.sleep(0.1)
            raise AssertionError(self.jobs("show", jid)[1])

    b = Box()
    b.git("init", "-qb", "study")
    b.start()
    yield b
    b.stop()


def test_results_and_exit_code(box):
    box.write(a="good", b="bad")
    code, text = box.jobs("run", "a.toml", "--fill", "x", "--note", "why not")
    assert code == 0 and "ran good on study ['--note', 'why not', '--fill', 'x']" in text
    code, text = box.jobs("run", "a.toml", "b.toml")
    assert code == 1 and "ran bad" in text and "ran good" in text
    assert "| why not" in box.jobs("ls")[1]


def test_job_runs_the_submitted_commit(box):
    box.write(a="slow")
    assert box.jobs("submit", "a.toml", "a.toml")[0] == 0  # the second waits for the first
    box.write(a="changed")
    code, text = box.jobs("wait", "1-2")
    assert code == 0 and text.count("ran slow") == 2 and "changed" not in text


def test_uncommitted_work_is_refused(box):
    box.write(a="good")
    box.write(commit=False, a="edited")
    assert "commit first" in box.jobs("submit", "a.toml")[1]
    box.git("checkout", "-q", ".")
    box.write(commit=False, new="good")
    assert "not in the current commit" in box.jobs("submit", "new.toml")[1]


def test_slots_and_identical_jobs(box):
    box.write(a="slow", b="slow", c="slow")
    box.jobs("submit", "a.toml", "a.toml", "b.toml", "c.toml")
    _, text = box.jobs("wait", "1-4")
    spans = sorted((float(s), float(e)) for s, e in re.findall(r"start (\S+)\n.*end (\S+)", text))
    assert len(spans) == 4
    assert max(sum(s <= t < e for s, e in spans) for t, _ in spans) == 2
    one, two = (re.search(r"start (\S+)\n.*end (\S+)", box.jobs("show", i)[1]) for i in "12")
    assert float(two[1]) >= float(one[2])


def test_cancel(box):
    box.write(a="slow")
    box.jobs("submit", "a.toml", "a.toml", NAP="30")
    box.until("running")
    assert box.jobs("cancel", "1-2")[1].count("cancelled") == 2
    code, text = box.jobs("wait", "1-2")
    assert code == 1 and "ran slow" not in text


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
def test_restart_requeues(box, sig):
    box.write(a="slow")
    box.jobs("submit", "a.toml", NAP="3")
    box.until("running")
    box.stop(sig)
    box.start()
    code, text = box.jobs("wait", "1")
    assert code == 0 and text.count("ran slow") == 1


def test_server_down(box):
    box.write(a="good")
    box.stop()
    code, text = box.jobs("submit", "a.toml")
    assert code == 1 and "no job server at" in text
    box.start()
