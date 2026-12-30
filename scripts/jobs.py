#!/usr/bin/env python3
"""A queue for backtests: one server runs them, everyone else submits.

    jobs.py serve [--read-only]                  run the server (foreground)
    jobs.py open [PROJECT [WHAT FOR]]            start or rejoin a project; no name: show it
    jobs.py projects                             every project, with its last activity
    jobs.py close PROJECT                        hide a finished one (open brings it back)
    jobs.py submit PRESET... [runner args]       queue one job per preset, print the ids
    jobs.py run PRESET... [runner args]          submit, then wait
    jobs.py wait ID...                           print results as they finish; exit 1 on a failure
    jobs.py ls [--project P] [--branch B] [--state S] [-n N]   newest jobs, and what is running
    jobs.py show ID                              one job in full, with its output
    jobs.py cancel ID...                         drop queued jobs, stop running ones

Submit from inside the checkout being tested, with the work committed. A job is
the current commit plus the arguments, and it runs in its own clone of that
commit, so editing or switching the checkout afterwards does not affect it.
Everything from the first option on goes to the runner verbatim, for every
preset. IDs can be ranges: `wait 12-27`.

Every job belongs to a project, so one line of work can be followed on its own.
`open` ties the checkout you stand in to a project (each git worktree has its
own), and submit uses it; `--project P` overrides it for one call. A job without
a project is refused. The project "established" always exists and takes only
commits that are on the trunk branch: experiments cannot end up in it.

The server reads ~/.backtest-jobs/config.toml:

    repo   = "/path/to/strategies"            # the repo submitted commits belong to
    runner = ["python3", "/path/to/run.py"]   # started in the clone, given PRESET and the args
    slots  = 8                                # jobs at once (default: cores - 4)
    env    = ["BACKTEST_BIN"]                 # variables carried over from the submitter
    trunk  = "master"                         # the branch "established" takes commits from
    results = "/path/to/runs"                 # where the runner keeps results, one directory each
    record = "^saved ([0-9a-f]{12})"          # finds a result's directory name in the job's output

`results` and `record` are optional. With them a finished job knows its result,
and /runs lists each result once (jobs with the same inputs may share one) with
the plain values of its record.json and durability.json.

Job history (jobs.db) and output (logs/ID.log) are kept beside it. JOBS_DIR moves
that directory; JOBS_URL points the client at another server. There is no login:
keep the server on localhost or a private network.

`serve --read-only` shows a copy of another machine's jobs: it answers the GET
requests from JOBS_DIR and takes no jobs. Copy jobs.db (made with sqlite's
backup), logs/ and the results there as often as you like; a replaced jobs.db is
picked up on the next request. Its config.toml needs only `results`.

HTTP: GET /jobs?ids=&project=&branch=&state=&n=, GET /jobs/ID, GET /jobs/ID/log, GET /config,
GET /projects, GET /runs?project=&n= (results, and the jobs that have none yet or failed),
POST /jobs {commit, branch, project, args, note, env}, POST /jobs/ID/cancel,
POST /projects {name, note}, POST /projects/NAME/close.
A job's state is queued, running, done, failed or cancelled; times are unix seconds.
"""

import argparse
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DIR = Path(os.environ.get("JOBS_DIR", Path.home() / ".backtest-jobs"))
URL = os.environ.get("JOBS_URL", "http://127.0.0.1:8790").rstrip("/")
ENDED = ("done", "failed", "cancelled")
ESTABLISHED = "established"
NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")


# ── Server ─────────────────────────────────────────────────────────────────


class Queue:
    read_only = False

    def __init__(self, cfg):
        self.repo = str(Path(cfg["repo"]).expanduser())
        self.runner = [os.path.expanduser(a) for a in cfg["runner"]]
        self.env = cfg.get("env", [])
        self.slots = cfg.get("slots") or max(1, (os.cpu_count() or 1) - 4)
        self.trunk = cfg.get("trunk", "master")
        self.results = Path(cfg["results"]).expanduser() if cfg.get("results") else None
        self.record = re.compile(cfg["record"], re.M) if cfg.get("record") else None
        self.summaries = {}
        self.stopping = False
        self.cond = threading.Condition(threading.RLock())
        (DIR / "logs").mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(DIR / "jobs.db", check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, state TEXT,"
            " branch TEXT, commit_sha TEXT, args TEXT, note TEXT, env TEXT,"
            " submitted REAL, started REAL, finished REAL, exit INTEGER, pid INTEGER,"
            " project TEXT NOT NULL DEFAULT '', record TEXT)"
        )
        have = {c["name"] for c in self.db.execute("PRAGMA table_info(jobs)")}
        for name, kind in (("project", "TEXT NOT NULL DEFAULT ''"), ("record", "TEXT")):
            if name not in have:  # a database from before projects
                self.db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {kind}")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS projects (name TEXT PRIMARY KEY, note TEXT,"
            " opened REAL, closed REAL)"
        )
        self.db.execute(
            "INSERT OR IGNORE INTO projects VALUES (?, ?, ?, NULL)",
            (ESTABLISHED, f"runs of what is on {self.trunk}", time.time()),
        )
        # Jobs the last server left running go back in the queue. If it was
        # killed outright their processes may still be alive: stop them first.
        for j in self.find("state = 'running'"):
            if j["pid"] and self.runner[-1] in out("ps", "-o", "command=", "-p", str(j["pid"])):
                kill(j["pid"])
        self.db.execute("UPDATE jobs SET state = 'queued', pid = NULL WHERE state = 'running'")
        shutil.rmtree(DIR / "src", ignore_errors=True)

    def find(self, where="1", params=(), tail=""):
        with self.cond:
            rows = self.db.execute(f"SELECT * FROM jobs WHERE {where} {tail}", params).fetchall()
        return [
            {**dict(r), "args": json.loads(r["args"]), "env": json.loads(r["env"])} for r in rows
        ]

    def submit(self, b):
        args, commit = b.get("args"), str(b.get("commit"))
        if not args or not all(isinstance(a, str) for a in args):
            raise ValueError("args must be a non-empty list of strings")
        if not re.fullmatch(r"[0-9a-f]{40}", commit):
            raise ValueError("commit must be a full sha")
        known = ["git", "-C", self.repo, "cat-file", "-e", commit + "^{commit}"]
        if subprocess.run(known, capture_output=True).returncode:
            subprocess.run(["git", "-C", self.repo, "fetch", "-q", "--all"], capture_output=True)
            if subprocess.run(known, capture_output=True).returncode:
                raise ValueError(f"commit {commit[:9]} is not in {self.repo}")
        project = self.check_project(b.get("project"), commit)
        env = {k: v for k, v in (b.get("env") or {}).items() if k in self.env}
        with self.cond:
            cur = self.db.execute(
                "INSERT INTO jobs (state, project, branch, commit_sha, args, note, env, submitted)"
                " VALUES ('queued', ?, ?, ?, ?, ?, ?, ?)",
                (
                    project,
                    b.get("branch") or "",
                    commit,
                    json.dumps(args),
                    b.get("note") or "",
                    json.dumps(env),
                    time.time(),
                ),
            )
            self.cond.notify_all()
        return cur.lastrowid

    def check_project(self, name, commit):
        if not name:
            raise ValueError("no project: name one with `jobs.py open NAME` in this checkout")
        with self.cond:
            row = self.db.execute("SELECT closed FROM projects WHERE name = ?", (name,)).fetchone()
        if not row or row["closed"]:
            why = "closed" if row else "not open"
            raise ValueError(f"project {name} is {why}: `jobs.py open {name}` first")
        if name == ESTABLISHED:
            on_trunk = ["git", "-C", self.repo, "merge-base", "--is-ancestor", commit, self.trunk]
            if subprocess.run(on_trunk, capture_output=True).returncode:
                raise ValueError(
                    f"{commit[:9]} is not on {self.trunk}, and {ESTABLISHED} takes nothing else:"
                    " `jobs.py open NAME` a project for this work"
                )
        return name

    def open(self, b):
        name, note = b.get("name"), b.get("note") or ""
        if not isinstance(name, str) or not NAME.fullmatch(name) or not isinstance(note, str):
            raise ValueError("a project name is lowercase letters, digits and hyphens")
        with self.cond:
            self.db.execute(
                "INSERT INTO projects VALUES (?, ?, ?, NULL) ON CONFLICT (name) DO UPDATE"
                " SET closed = NULL, note = CASE WHEN excluded.note = '' THEN note"
                " ELSE excluded.note END",
                (name, note, time.time()),
            )
        return next(p for p in self.projects() if p["name"] == name)

    def close(self, name):
        if name == ESTABLISHED:
            raise ValueError(f"{ESTABLISHED} stays open")
        with self.cond:
            if not self.db.execute(
                "UPDATE projects SET closed = ? WHERE name = ?", (time.time(), name)
            ).rowcount:
                raise ValueError(f"no project {name}")

    def projects(self):
        """Every project, the one used last first."""
        with self.cond:
            rows = self.db.execute(
                "SELECT p.*, COUNT(j.id) AS jobs, COALESCE(SUM(j.state = 'running'), 0) AS running,"
                " COALESCE(SUM(j.state = 'queued'), 0) AS queued,"
                " MAX(p.opened, COALESCE(MAX(j.submitted), 0)) AS active"
                " FROM projects p LEFT JOIN jobs j ON j.project = p.name"
                " GROUP BY p.name ORDER BY active DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def summary(self, record):
        """The plain values of a result's JSON files, reread when one changes."""
        files = [self.results / record / f for f in ("record.json", "durability.json")]
        try:
            stamp = [f.stat().st_mtime_ns if f.exists() else 0 for f in files]
            if not stamp[0]:
                return None  # deleted since
            hit = self.summaries.get(record)
            if not hit or hit[0] != stamp:
                rec, dur = (json.loads(f.read_text()) if f.exists() else {} for f in files)
                merged = {**(rec.get("metrics") or {}), **dur, **rec}
                plain = {k: v for k, v in merged.items() if not isinstance(v, (dict, list))}
                hit = self.summaries[record] = (stamp, plain)
            return hit[1]
        except (OSError, ValueError, AttributeError):
            return None  # being written; the next request reads it

    def runs(self, project, n):
        """A project's results, the last run first, and its jobs without one."""
        where, params = ("project = ?", (project,)) if project else ("1", ())
        jobs = self.find(
            f"{where} AND state IN ('queued', 'running', 'failed')",
            params,
            f"ORDER BY id DESC LIMIT {n}",
        )
        done, seen = [], set()
        if self.results:
            for j in self.find(
                f"{where} AND state = 'done' AND record IS NOT NULL",
                params,
                "ORDER BY finished DESC, id DESC",
            ):
                if j["record"] in seen:
                    continue
                seen.add(j["record"])
                if row := self.summary(j["record"]):
                    done.append(
                        {
                            **row,
                            "id": j["record"],
                            "job": j["id"],
                            "project": j["project"],
                            "finished": j["finished"],
                        }
                    )
                if len(done) == n:
                    break
        return {"runs": done, "jobs": jobs}

    def cancel(self, jid):
        with self.cond:
            for j in self.find("id = ? AND state IN ('queued', 'running')", (jid,)):
                self.db.execute(
                    "UPDATE jobs SET state = 'cancelled', finished = ? WHERE id = ?",
                    (time.time(), jid),
                )
                if j["pid"]:
                    kill(j["pid"])

    def claim(self):
        """The oldest queued job, except that two jobs with the same arguments
        never run together: they may be the same run, writing the same files."""
        with self.cond:
            while not self.stopping:
                busy = [sorted(j["args"]) for j in self.find("state = 'running'")]
                for j in self.find("state = 'queued'", tail="ORDER BY id"):
                    if sorted(j["args"]) not in busy:
                        self.db.execute(
                            "UPDATE jobs SET state = 'running', started = ? WHERE id = ?",
                            (time.time(), j["id"]),
                        )
                        return j
                self.cond.wait()

    def work(self):
        while j := self.claim():
            try:
                code = self.execute(j)
            except Exception as e:
                with open(log_path(j["id"]), "a") as log:
                    log.write(f"job server: {e}\n")
                code = -1
            shutil.rmtree(DIR / "src" / str(j["id"]), ignore_errors=True)
            found = None
            if self.record and not code:
                found = self.record.search(log_path(j["id"]).read_text(errors="replace"))
            with self.cond:
                if not self.stopping:  # else it stays 'running' and is requeued on start
                    self.db.execute(
                        "UPDATE jobs SET state = ?, exit = ?, finished = ?, record = ?, pid = NULL"
                        " WHERE id = ? AND state = 'running'",
                        (
                            "failed" if code else "done",
                            code,
                            time.time(),
                            found[1] if found else None,
                            j["id"],
                        ),
                    )
                    self.db.execute("UPDATE jobs SET pid = NULL WHERE id = ?", (j["id"],))
                self.cond.notify_all()

    def execute(self, j):
        src = DIR / "src" / str(j["id"])
        with open(log_path(j["id"]), "w") as log:

            def git(*a):
                subprocess.run(["git", *a], check=True, stdout=log, stderr=log)

            # --shared borrows the repo's objects, so this copies only the files.
            # The branch keeps its name for a runner that records it.
            git("clone", "-q", "--shared", "--no-checkout", self.repo, str(src))
            where = ["-B", j["branch"]] if j["branch"] else ["--detach"]
            git("-C", str(src), "checkout", "-q", *where, j["commit_sha"])
            note = ["--note", j["note"]] if j["note"] else []
            # The note goes after the preset: a runner may take trailing
            # arguments behind a `--`.
            cmd = [*self.runner, j["args"][0], *note, *j["args"][1:]]
            with self.cond:
                if self.stopping or self.find("id = ? AND state = 'cancelled'", (j["id"],)):
                    return -1
                proc = subprocess.Popen(
                    cmd,
                    cwd=src,
                    env={**os.environ, **j["env"]},
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    start_new_session=True,
                )
                self.db.execute("UPDATE jobs SET pid = ? WHERE id = ?", (proc.pid, j["id"]))
            return proc.wait()

    def stop(self):
        with self.cond:
            self.stopping = True
            for j in self.find("state = 'running' AND pid IS NOT NULL"):
                kill(j["pid"])
            self.cond.notify_all()


class Copy(Queue):
    """Another server's jobs, from a copy of its files that something else keeps
    current. Nothing here writes: the jobs in it run, and are requeued, elsewhere."""

    read_only = True

    def __init__(self, cfg):
        self.repo, self.runner, self.env, self.slots = "", [], [], 0
        self.results = Path(cfg["results"]).expanduser() if cfg.get("results") else None
        self.summaries = {}
        self.cond = threading.Condition(threading.RLock())
        self.opened = self.stamp = None

    @property
    def db(self):
        """The copy as it is now: a new one replaces the file, and a connection
        would go on reading the old."""
        path = DIR / "jobs.db"
        try:
            s = path.stat()
        except FileNotFoundError:
            raise ValueError(f"no {path} yet") from None
        if self.stamp != (s.st_ino, s.st_mtime_ns):
            if self.opened:
                self.opened.close()
            self.opened = sqlite3.connect(
                f"{path.as_uri()}?mode=ro", uri=True, check_same_thread=False
            )
            self.opened.row_factory = sqlite3.Row
            self.stamp = (s.st_ino, s.st_mtime_ns)
        return self.opened


def log_path(jid):
    return DIR / "logs" / f"{jid}.log"


def out(*cmd):
    return subprocess.run(cmd, capture_output=True, text=True).stdout.strip()


def kill(pid):
    try:
        os.killpg(pid, signal.SIGTERM)  # the runner and the engine it started
    except ProcessLookupError:
        pass


class Handler(BaseHTTPRequestHandler):
    queue: Queue

    def reply(self, body, code=200):
        text = isinstance(body, str)
        data = (body if text else json.dumps(body)).encode()
        self.send_response(code)
        self.send_header(
            "Content-Type", "text/plain; charset=utf-8" if text else "application/json"
        )
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        q, url = self.queue, urllib.parse.urlparse(self.path)
        try:
            if url.path == "/config":
                return self.reply(
                    {
                        "repo": q.repo,
                        "runner": q.runner,
                        "slots": q.slots,
                        "env": q.env,
                        "read_only": q.read_only,
                    }
                )
            p = dict(urllib.parse.parse_qsl(url.query))
            if url.path == "/projects":
                return self.reply(q.projects())
            if url.path == "/runs":
                return self.reply(q.runs(p.get("project"), int(p.get("n", 1000))))
            if url.path == "/jobs":
                where, params = ["1"], []
                for k in ("project", "branch", "state"):
                    if k in p:
                        where.append(f"{k} = ?")
                        params.append(p[k])
                if "ids" in p:
                    ids = [int(i) for i in p["ids"].split(",")]
                    where.append(f"id IN ({','.join(map(str, ids))})")
                return self.reply(
                    q.find(
                        " AND ".join(where),
                        params,
                        f"ORDER BY id DESC LIMIT {int(p.get('n', 1000))}",
                    )
                )
            if m := re.fullmatch(r"/jobs/(\d+)(/log)?", url.path):
                if found := q.find("id = ?", (int(m[1]),)):
                    if not m[2]:
                        return self.reply(found[0])
                    log = log_path(m[1])
                    return self.reply(log.read_text(errors="replace") if log.exists() else "")
            self.reply({"error": "not found"}, 404)
        except ValueError as e:
            self.reply({"error": str(e)}, 400)

    def do_POST(self):
        # A web page cannot send this type cross-site without a preflight, which
        # is never answered, so a browser tab cannot start jobs.
        if self.headers.get("Content-Type") != "application/json":
            return self.reply({"error": "send application/json"}, 415)
        if self.queue.read_only:
            return self.reply({"error": "this server only shows a copy of the jobs"}, 403)
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or "{}")
            if self.path == "/jobs":
                return self.reply({"id": self.queue.submit(body)})
            if m := re.fullmatch(r"/jobs/(\d+)/cancel", self.path):
                self.queue.cancel(int(m[1]))
                return self.reply({})
            if self.path == "/projects":
                return self.reply(self.queue.open(body))
            if m := re.fullmatch(r"/projects/([a-z0-9-]+)/close", self.path):
                self.queue.close(m[1])
                return self.reply({})
            self.reply({"error": "not found"}, 404)
        except (ValueError, AttributeError) as e:
            self.reply({"error": str(e)}, 400)

    def log_message(self, *a):
        pass


def serve(host, port, read_only=False):
    cfg = DIR / "config.toml"
    if not cfg.exists():
        sys.exit(f"no {cfg}; see jobs.py --help for what goes in it")
    # Bind first: a second server must fail here, before it touches the jobs.
    httpd = ThreadingHTTPServer((host, port), Handler)
    if read_only:
        Handler.queue = Copy(tomllib.loads(cfg.read_text()))
        print(f"job server on http://{host}:{port}, showing the copy in {DIR}", flush=True)
        return httpd.serve_forever()
    q = Handler.queue = Queue(tomllib.loads(cfg.read_text()))
    workers = [threading.Thread(target=q.work) for _ in range(q.slots)]
    for w in workers:
        w.start()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    print(f"job server on http://{host}:{port}, {q.slots} slots, repo {q.repo}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        q.stop()
        for w in workers:
            w.join()


# ── Client ─────────────────────────────────────────────────────────────────


def call(path, body=None):
    req = urllib.request.Request(
        URL + path,
        None if body is None else json.dumps(body).encode(),
        {"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            data = r.read().decode()
            return json.loads(data) if "json" in r.headers["Content-Type"] else data
    except urllib.error.HTTPError as e:
        sys.exit(f"job server: {json.loads(e.read())['error']}")


def checkout_file():
    """Where this checkout keeps its project: git's own directory for it, which
    each worktree has to itself and which goes away with the worktree."""
    if not (d := out("git", "rev-parse", "--absolute-git-dir")):
        sys.exit("run this from inside the checkout being tested")
    return Path(d, "jobs-project")


def checkout_project():
    f = checkout_file()
    return f.read_text().strip() if f.exists() else ""


def take(argv, option):
    """Remove `option VALUE` from argv; the value, or ""."""
    if option not in argv:
        return ""
    i = argv.index(option)
    value = "".join(argv[i + 1 : i + 2])
    del argv[i : i + 2]
    return value


def submit(argv):
    split = next((i for i, a in enumerate(argv) if a.startswith("-")), len(argv))
    presets, extra = argv[:split], argv[split:]
    if not presets:
        sys.exit("name at least one preset, before any options")
    note, project = take(extra, "--note"), take(extra, "--project")
    root = out("git", "rev-parse", "--show-toplevel")
    if not root:
        sys.exit("run this from inside the checkout being tested")
    if edits := out("git", "-C", root, "status", "--porcelain", "-uno"):
        sys.exit("a job runs the commit, not your edits; commit first:\n" + edits)
    rel = []
    for p in presets:
        path = Path(p) if Path(p).exists() else Path(root, p)
        rel.append(os.path.relpath(path.resolve(), Path(root).resolve()))
        if subprocess.run(
            ["git", "-C", root, "cat-file", "-e", f"HEAD:{rel[-1]}"], capture_output=True
        ).returncode:
            sys.exit(f"{p} is not in the current commit")
    job = {
        "commit": out("git", "rev-parse", "HEAD"),
        "branch": out("git", "branch", "--show-current"),
        "project": project or checkout_project(),
        "note": note,
        "env": {k: os.environ[k] for k in call("/config")["env"] if k in os.environ},
    }
    ids = []
    for p in rel:
        ids.append(call("/jobs", {**job, "args": [p, *extra]})["id"])
        print(f"#{ids[-1]} queued  {p}", flush=True)
    return ids


def line(j):
    end = j["finished"] or time.time()
    took = f"{end - j['started']:.0f}s" if j["started"] else "-"
    return (
        f"#{j['id']:<5} {j['state']:<9} {took:>6}  {j['project'] or '-':<16.16} "
        f"{j['branch'] or 'detached':<18.18} "
        f"{j['commit_sha'][:7]}  {' '.join(j['args'])}" + (f"  | {j['note']}" if j["note"] else "")
    )


def wait(ids):
    left, bad, misses = set(ids), False, 0
    while left:
        try:
            jobs = call("/jobs?n=100000&ids=" + ",".join(map(str, sorted(left))))
            misses = 0
        except (urllib.error.URLError, OSError):
            misses += 1  # a restart requeues its jobs, so ride one out
            if misses > 30:
                raise
            time.sleep(1)
            continue
        if missing := left - {j["id"] for j in jobs}:
            sys.exit(f"no such job: {sorted(missing)}")
        for j in reversed(jobs):
            if j["state"] in ENDED:
                left.discard(j["id"])
                bad |= j["state"] != "done"
                print(line(j) + "\n" + call(f"/jobs/{j['id']}/log").rstrip(), flush=True)
        if left:
            time.sleep(1)
    return int(bad)


def id_list(words):
    ids = []
    for w in words:
        a, _, b = w.replace("#", "").partition("-")
        ids += range(int(a), int(b or a) + 1)
    return ids


def main():
    # submit and run pass options through untouched, so argparse never sees them.
    if sys.argv[1:2] in (["submit"], ["run"]) and not {"-h", "--help"} & set(sys.argv):
        ids = submit(sys.argv[2:])
        return wait(ids) if sys.argv[1] == "run" else 0

    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True, metavar="COMMAND")
    s = sub.add_parser("serve")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8790)
    s.add_argument("--read-only", action="store_true")
    for name in ("submit", "run"):
        sub.add_parser(name)
    s = sub.add_parser("ls")
    s.add_argument("--project")
    s.add_argument("--branch")
    s.add_argument("--state")
    s.add_argument("-n", type=int, default=30)
    s = sub.add_parser("open")
    s.add_argument("name", nargs="?")
    s.add_argument("what", nargs="*")
    sub.add_parser("projects")
    sub.add_parser("close").add_argument("name")
    for name in ("wait", "show", "cancel"):
        sub.add_parser(name).add_argument("ids", nargs="+")
    a = p.parse_args()

    if a.cmd == "serve":
        serve(a.host, a.port, a.read_only)
    elif a.cmd == "wait":
        return wait(id_list(a.ids))
    elif a.cmd == "ls":
        q = {k: v for k in ("project", "branch", "state", "n") if (v := getattr(a, k))}
        for j in reversed(call("/jobs?" + urllib.parse.urlencode(q))):
            print(line(j))
    elif a.cmd == "open":
        if not a.name:
            print(checkout_project() or "this checkout has no project: jobs.py open NAME")
            return 0
        where = checkout_file()
        known = a.name in [p["name"] for p in call("/projects")]
        p = call("/projects", {"name": a.name, "note": " ".join(a.what)})
        where.write_text(a.name + "\n")
        print(f"{'rejoined' if known else 'opened'} {a.name}, {p['jobs']} jobs so far", end="")
        print(f"  | {p['note']}" if p["note"] else "")
    elif a.cmd == "projects":
        for p in call("/projects"):
            when = time.strftime("%Y-%m-%d %H:%M", time.localtime(p["active"]))
            state = "closed" if p["closed"] else f"{p['running']} running, {p['queued']} queued"
            print(f"{p['name']:<24} {when}  {p['jobs']:>5} jobs  {state}  {p['note']}")
    elif a.cmd == "close":
        call(f"/projects/{a.name}/close", {})
        print(f"closed {a.name}")
    elif a.cmd == "show":
        for i in id_list(a.ids):
            print(json.dumps(call(f"/jobs/{i}"), indent=1) + "\n" + call(f"/jobs/{i}/log").rstrip())
    elif a.cmd == "cancel":
        for i in id_list(a.ids):
            call(f"/jobs/{i}/cancel", {})
            print(line(call(f"/jobs/{i}")))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except urllib.error.URLError as e:
        sys.exit(f"no job server at {URL} ({e.reason}); start one with: jobs.py serve")
