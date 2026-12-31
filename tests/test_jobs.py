"""scripts/jobs.py end to end: a real server, a throwaway repo, a stand-in runner."""

import json
import os
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request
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
if len(body) == 12:
    Path(os.environ["RESULTS"], body).mkdir(exist_ok=True)
    Path(os.environ["RESULTS"], body, "record.json").write_text(
        '{"note": "n", "metrics": {"trades": 3}, "inputs": {"a": 1}}')
    print("saved", body)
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
        f'results = "{tmp_path}"\nrecord = "^saved ([0-9a-f]{{12}})"\n'
    )

    class Box:
        env = {**os.environ, "JOBS_DIR": str(state), "JOBS_URL": f"http://127.0.0.1:{port}"}
        env["RESULTS"] = str(tmp_path)
        root = repo

        def get(self, path):
            with urllib.request.urlopen(self.env["JOBS_URL"] + path) as r:
                return json.loads(r.read())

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
    assert "opened p" in b.jobs("open", "p")[1]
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


def test_a_job_needs_an_open_project(box):
    box.write(a="good")
    (box.root / ".git/jobs-project").unlink()
    code, text = box.jobs("submit", "a.toml")
    assert code == 1 and "no project" in text
    assert "not open" in box.jobs("submit", "a.toml", "--project", "typo")[1]
    assert box.jobs("run", "a.toml", "--project", "p")[0] == 0
    box.jobs("close", "p")
    assert "is closed" in box.jobs("submit", "a.toml", "--project", "p")[1]
    assert "rejoined p, 1 jobs" in box.jobs("open", "p")[1]
    assert box.jobs("open")[1].strip() == "p"
    assert "lowercase" in box.jobs("open", "Not_ok")[1]


def test_established_takes_only_trunk_commits(box):
    box.write(a="good")
    box.git("branch", "master")
    assert box.jobs("run", "a.toml", "--project", "established")[0] == 0
    box.write(a="tweaked")
    assert "is not on master" in box.jobs("submit", "a.toml", "--project", "established")[1]
    assert "stays open" in box.jobs("close", "established")[1]


def test_each_worktree_has_its_own_project(box, tmp_path):
    box.write(a="good")
    box.git("worktree", "add", "-q", str(tmp_path / "wt"))
    cmd = [sys.executable, JOBS, "open", "other", "a", "second", "idea"]
    subprocess.run(cmd, cwd=tmp_path / "wt", env=box.env, check=True, capture_output=True)
    assert box.jobs("open")[1].strip() == "p"
    other = next(p for p in box.get("/projects") if p["name"] == "other")
    assert other["note"] == "a second idea" and other["jobs"] == 0


def test_runs_lists_a_projects_results_and_open_jobs(box):
    box.write(a="aaaa11112222", b="bad", c="slow")
    box.jobs("open", "q")
    box.jobs("run", "a.toml")
    box.jobs("run", "a.toml", "b.toml", "--project", "p")
    box.jobs("run", "a.toml", "--project", "p")
    p, q, both = (box.get("/runs" + s) for s in ("?project=p", "?project=q", ""))
    assert [(r["id"], r["job"], r["trades"], r["note"]) for r in p["runs"]] == [
        ("aaaa11112222", 4, 3, "n")
    ]
    assert "inputs" not in p["runs"][0]
    assert [(j["args"], j["state"]) for j in p["jobs"]] == [(["b.toml"], "failed")]
    assert [r["job"] for r in q["runs"]] == [1] and q["jobs"] == []
    assert len(both["runs"]) == 1
    (Path(box.env["RESULTS"]) / "aaaa11112222/record.json").unlink()
    assert box.get("/runs")["runs"] == []


def test_a_database_from_before_projects_is_upgraded(box):
    box.write(a="good")
    box.jobs("run", "a.toml")
    box.stop()
    db = sqlite3.connect(Path(box.env["JOBS_DIR"]) / "jobs.db")
    db.execute("ALTER TABLE jobs DROP COLUMN project")
    db.execute("ALTER TABLE jobs DROP COLUMN record")
    db.execute("DROP TABLE projects")
    db.commit()
    db.close()
    box.start()
    assert box.get("/jobs/1")["project"] == ""
    assert [p["name"] for p in box.get("/projects")] == ["established"]


def test_a_read_only_server_follows_a_copy_and_changes_nothing(box, tmp_path):
    copy = tmp_path / "copy"
    (copy / "logs").mkdir(parents=True)
    (copy / "config.toml").write_text(f'results = "{tmp_path}"\n')

    def sync():
        new = sqlite3.connect(copy / "new.db")
        sqlite3.connect(Path(box.env["JOBS_DIR"]) / "jobs.db").backup(new)
        new.close()
        (copy / "new.db").replace(copy / "jobs.db")

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{(port := s.getsockname()[1])}"
    server = subprocess.Popen(
        [sys.executable, JOBS, "serve", "--read-only", "--port", str(port)],
        env={**box.env, "JOBS_DIR": str(copy)},
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert "showing the copy" in server.stdout.readline()
        assert "no " in box.jobs("ls", JOBS_URL=url)[1]  # nothing copied yet

        box.write(a="aaaa11112222", b="slow")
        box.jobs("submit", "b.toml", NAP="5")
        box.until("running")
        sync()
        assert "running" in box.jobs("ls", JOBS_URL=url)[1]  # not requeued: it runs elsewhere
        assert "running" in box.jobs("ls")[1]
        box.jobs("run", "a.toml")
        sync()

        def get(path):
            with urllib.request.urlopen(url + path) as r:
                return json.loads(r.read())

        assert [r["id"] for r in get("/runs?project=p")["runs"]] == ["aaaa11112222"]
        assert get("/projects") == box.get("/projects") and get("/config")["read_only"]
        before = (copy / "jobs.db").read_bytes()
        for args in (["open", "new"], ["cancel", "1"], ["close", "p"]):
            code, said = box.jobs(*args, JOBS_URL=url)
            assert code and "only shows a copy" in said
        assert (copy / "jobs.db").read_bytes() == before
    finally:
        server.terminate()
        server.wait(10)
