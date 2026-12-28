import datetime as dt
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPO = "acme/web-api"
PR = REPO + "#1"
E2E = dict(E2E_REPO=REPO, E2E_WORKFLOW="test.ui.yml", E2E_CHANNEL="sample", E2E_NOTIFY_STEP='Notify "team"')
PRS = dict(PR_OWNER="acme", PR_SELF="alex", PR_SINCE="2026-01-01")
COMMITS = dict(COMMIT_REPO="acme/config", COMMIT_PATHS="prod-a=services/app/prod-a", COMMIT_EVENT="APP_PROD")
DEPLOYS = dict(
    DEPLOY_REPO=REPO, DEPLOY_WORKFLOW_IDS="publish.yml,rollback.yml",
    DEPLOY_JOB="publish", DEPLOY_STEPS="west=Ship west,east=Ship east",
    DEPLOY_PREPARE_JOB="prepare", DEPLOY_COMPONENTS="web,app",
    DEPLOY_COMPONENT_PATTERN=r"component=(\w+)", DEPLOY_TAG_PATTERN=r"tag=(\S+)",
    DEPLOY_THREAD_PATTERN=r"thread=(\d+\.\d+)",
)


def run_info(number):
    return dict(databaseId=number, status="completed", conclusion="failure", event="push",
                headBranch="main", createdAt="noon", url="https://example.com/run")


def jobs(conclusion):
    return {"jobs": [{"name": "browser", "steps": [
        {"name": E2E["E2E_NOTIFY_STEP"], "conclusion": conclusion},
        {"name": "Other", "conclusion": "success"},
    ]}]}


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.state = self.home / "watch state"
        self.state.mkdir()
        self.env = dict(HOME=folder.name, PATH=folder.name + os.pathsep + os.environ["PATH"],
                        SENTINEL_STATE_DIR=str(self.state), TZ="UTC")
        shutil.copyfile(ROOT / "tests/gh", self.home / "gh")
        (self.home / "gh").chmod(0o755)
        self.fake("curl", 'echo "$@" >> "$HOME/curls"; echo "[]"')
        self.fake("sleep", 'echo "$PPID $$ $1" >> "$HOME/children"; exec /bin/sleep "$@"')

    def fake(self, name, code):
        path = self.home / name
        path.write_text("#!/bin/bash\n" + code + "\n")
        path.chmod(0o755)

    def configure(self, **values):
        self.env.update({"SENTINEL_" + k: v for k, v in values.items()})

    def responses(self, data):
        (self.home / "responses").write_text(json.dumps(data))

    def read(self, name):
        return json.loads((self.state / name).read_text())

    def command(self, *args, body="", check=True):
        return subprocess.run(args, env=self.env, input=body, text=True, capture_output=True,
                              check=check, timeout=10)

    def poll(self, name):
        result = self.command(sys.executable, ROOT / name)
        self.assertEqual(result.stderr, "")
        return [line.split(" ", 1)[1] for line in result.stdout.splitlines()]

    def diff(self, kind, data):
        filename = {"alerts": "state", "synthetic": "synthetic_state", "gha": "gha_state"}[kind]
        body = data if isinstance(data, str) else json.dumps(data)
        result = self.command(sys.executable, "-I", ROOT / f"diff_{kind}.py",
                              self.state / (filename + ".json"), "12:00:00", body=body)
        self.assertEqual(result.stderr, "")
        return result.stdout.splitlines()

    def launch(self, *args):
        p = subprocess.Popen(args, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, start_new_session=True)
        self.addCleanup(self.stop, p)
        return p

    def stop(self, p):
        if p.poll() is None:
            p.terminate()
        return p.communicate(timeout=5)

    def until(self, condition):
        end = time.monotonic() + 10
        while not condition():
            if time.monotonic() > end:
                self.fail("Timed out waiting for the watcher")
            time.sleep(0.02)


class DiffTests(Case):
    def test_first_match_and_exact_labels(self):
        self.configure(ALERT_ROUTES=json.dumps([
            dict(alertname="Latency", labels={"team": "web", "env": "prod"}, channel="one"),
            dict(alertname="Latency$", channel="two"),
        ]))
        self.assertEqual(self.diff("alerts", []), ["12:00:00 BASELINE 0 active alerts in watched channels"])
        alerts = [
            dict(fingerprint="a", labels=dict(alertname="HighLatency", team="web", env="prod",
                                             __hidden="x", grafana_folder="x"),
                 generatorURL="https://grafana.example.com/alerting/grafana/rule/view/", startsAt="noon"),
            dict(labels=dict(alertname="Latency", team="web", env="production")),
            dict(labels=dict(alertname="Latency")),
            dict(labels=dict(alertname="Memory")),
        ]
        self.assertEqual(self.diff("alerts", alerts), [
            '12:00:00 FIRING #one HighLatency uid=rule startsAt=noon {"env": "prod", "team": "web"}',
            '12:00:00 FIRING #two Latency uid= startsAt= {"env": "production", "team": "web"}',
            '12:00:00 FIRING #two Latency uid= startsAt= {}',
        ])
        self.assertEqual(self.diff("alerts", alerts), [])
        self.assertEqual(self.diff("alerts", alerts[1:]), [
            '12:00:00 RESOLVED #one HighLatency uid=rule {"env": "prod", "team": "web"}',
        ])

    def test_outage_preserves_active_alerts_and_reports_new_ones_once(self):
        self.configure(ALERT_ROUTES='[{"alertname":".","channel":"sample"}]')
        before = dict(labels=dict(alertname="Old"), fingerprint="a")
        after = dict(labels=dict(alertname="New"), fingerprint="b")
        self.assertEqual(self.diff("alerts", [before]), ["12:00:00 BASELINE 1 active alerts in watched channels"])
        self.assertEqual(self.diff("alerts", {}), ["12:00:00 POLL_ERROR {} body='{}'"])
        self.assertEqual(self.diff("alerts", "curl failed"), [])
        self.assertTrue(self.read("state.json")["__error__"])
        self.assertEqual(self.diff("alerts", [before, after]), [
            "12:00:00 POLL_RECOVERED", "12:00:00 FIRING #sample New uid= startsAt= {}",
        ])
        self.assertEqual(self.diff("alerts", [before, after]), [])
        self.assertNotIn("__error__", self.read("state.json"))
        self.assertEqual(len(self.diff("alerts", "curl failed")), 1)

    def test_synthetic_uses_latest_sample_and_recovers(self):
        def body(*samples):
            return {"status": "success", "data": {"result": list(samples)}}

        good = dict(metric=dict(monitor="home", status="ok"), value=[0, "1"])
        bad = dict(metric=dict(monitor="home", status="failed", failure_kind="timeout"), value=[0, "2"])
        self.assertEqual(self.diff("synthetic", body(good)), ["12:00:00 SYNTH_BASELINE 1 monitors, failed=[]"])
        self.assertEqual(self.diff("synthetic", body(bad, good)),
                         ["12:00:00 FIRING #synthetic home failure_kind=timeout"])
        self.assertEqual(self.read("synthetic_state.json"), {"home": {"status": "failed", "failure_kind": "timeout"}})
        self.assertEqual(self.diff("synthetic", {}), ["12:00:00 SYNTH_POLL_ERROR {} body='{}'"])
        self.assertEqual(self.diff("synthetic", {}), [])
        self.assertEqual(self.diff("synthetic", body(bad)), ["12:00:00 SYNTH_POLL_RECOVERED"])
        self.assertEqual(self.diff("synthetic", body(good)), ["12:00:00 RESOLVED #synthetic home now=ok"])
        self.diff("synthetic", body(bad))
        self.assertEqual(self.diff("synthetic", body()), ["12:00:00 RESOLVED #synthetic home now=missing"])

    def test_e2e_only_reports_failures_with_a_notify_step(self):
        self.configure(**E2E)
        self.responses({"run view 1": jobs("success"), "run view 2": jobs("skipped"),
                        "run view 3": {"jobs": [{"name": "lint", "steps": []}]}})
        self.assertEqual(self.diff("gha", []), ["12:00:00 GHA_BASELINE 0 failed test.ui runs in last 0"])
        self.assertEqual(self.diff("gha", {}), ["12:00:00 GHA_POLL_ERROR {} body='{}'"])
        self.assertEqual(self.diff("gha", "gh failed"), [])
        runs = [run_info(1), run_info(2), run_info(3), dict(run_info(4), conclusion="success")]
        self.assertEqual(self.diff("gha", runs), [
            "12:00:00 GHA_POLL_RECOVERED",
            "12:00:00 GHA_FAILED #sample test.ui run=1 jobs=browser event=push branch=main "
            "createdAt=noon url=https://example.com/run",
        ])
        self.assertEqual(self.diff("gha", runs), [])
        self.assertEqual(self.read("gha_state.json"), {"failed_run_ids": ["1", "2", "3"]})
        self.assertEqual((self.state / "gha_quiet.log").read_text().splitlines(), [
            f"12:00:00 run={i} failed without notification createdAt=noon" for i in (2, 3)
        ])

    def test_e2e_retries_a_failed_job_lookup(self):
        self.configure(**E2E)
        self.diff("gha", [])
        self.responses({"run view 1": None})
        self.assertEqual(self.diff("gha", [run_info(1)]), [])
        self.assertEqual(self.read("gha_state.json"), {"failed_run_ids": []})
        self.responses({"run view 1": jobs("success")})
        self.assertIn(" GHA_FAILED ", self.diff("gha", [run_info(1)])[0])


def ago(minutes):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


def step(region, result, when):
    return dict(name="Ship " + region, status="completed" if result else "in_progress", conclusion=result,
                started_at=when, completed_at=when if result else None)


def deployment(steps, status="in_progress"):
    run = dict(id=1, created_at=ago(60), status=status, triggering_actor={"login": "alex"}, head_sha="abcdef0123")
    return {
        f"repos/{REPO}/actions/workflows/publish.yml/runs?per_page=5": {"workflow_runs": [run]},
        f"repos/{REPO}/actions/workflows/rollback.yml/runs?per_page=5": {"workflow_runs": []},
        f"repos/{REPO}/actions/runs/1/jobs?per_page=50": {"jobs": [
            dict(id=2, name="release / prepare", status="completed"),
            dict(id=3, name="publish release", steps=steps),
        ]},
        f"repos/{REPO}/actions/jobs/2/logs": "component=app tag=v1",
        f"repos/{REPO}/actions/jobs/3/logs": "THREAD=1.2",
    }


class DeployTests(Case):
    def test_deploy_events_and_due_checks(self):
        self.configure(**DEPLOYS)
        started, done = ago(16), ago(11)
        steps = [step("east", None, started), step("west", "success", done)]
        self.responses(deployment(steps))
        self.assertEqual(self.poll("deploy_poll.py"), [
            "DEPLOY_STARTED v1 run=1 component=app by=alex head=abcdef012",
            f"DEPLOY_STUCK v1 run=1 region=east started={started[11:19]}",
            f"DEPLOY_CHECK v1 run=1 T+10 west_done={done[11:19]} component=app thread_ts=1.2",
        ])
        run = self.read("deploy_state.json")["runs"]["1"]
        self.assertEqual(run["emitted"], ["started", "stuck-east", "5", "10"])
        self.assertEqual(run["west"]["completed"], done)
        self.assertEqual(run["east"]["started"], started)
        self.assertEqual(self.poll("deploy_poll.py"), [])
        done = ago(31)
        self.responses(deployment([step("west", "success", done), step("east", "failure", ago(1))], "completed"))
        self.assertEqual(self.poll("deploy_poll.py"), [
            "DEPLOY_FAILED v1 run=1 region=east conclusion=failure",
            f"DEPLOY_CHECK v1 run=1 T+30 west_done={done[11:19]} component=app thread_ts=1.2",
        ])
        self.assertTrue(self.read("deploy_state.json")["runs"]["1"]["final"])
        self.assertEqual(self.poll("deploy_poll.py"), [])

    def test_first_run_skips_old_checks(self):
        self.configure(**DEPLOYS)
        self.responses(deployment([step("west", "success", ago(36))], "completed"))
        self.assertEqual(self.poll("deploy_poll.py"), [])
        state = self.read("deploy_state.json")
        self.assertTrue(state["initialized"])
        self.assertTrue(state["runs"]["1"]["final"])
        self.assertEqual(state["runs"]["1"]["emitted"], [])

    def test_second_region_cannot_start_checks(self):
        self.configure(**DEPLOYS)
        self.configure(DEPLOY_THREAD_PATTERN="", DEPLOY_CHECK_MINUTES="1,3", DEPLOY_STUCK_MINUTES="2")
        started = ago(3)
        self.responses(deployment([step("west", None, started), step("east", "success", ago(6))]))
        self.assertEqual(self.poll("deploy_poll.py"), [
            "DEPLOY_STARTED v1 run=1 component=app by=alex head=abcdef012",
            f"DEPLOY_STUCK v1 run=1 region=west started={started[11:19]}",
        ])
        done = ago(4)
        self.responses(deployment([step("west", "success", done)], "completed"))
        self.assertEqual(self.poll("deploy_poll.py"), [
            f"DEPLOY_CHECK v1 run=1 T+3 west_done={done[11:19]} component=app thread_ts=?",
        ])

    def test_commit_watch_without_deploys(self):
        self.configure(**COMMITS)
        path = "repos/acme/config/commits?path=services/app/prod-a&per_page=3"
        merged = ago(42)
        old = dict(sha="aaaaaaaaa", commit=dict(committer=dict(date=ago(50)), message="Old"))
        new = dict(sha="abcdef012", commit=dict(committer=dict(date=merged), message="Update\nDetails"))
        self.responses({path: [old]})
        self.assertEqual(self.poll("deploy_poll.py"), [])
        self.responses({path: [new, old]})
        self.assertEqual(self.poll("deploy_poll.py"), [
            f"APP_PROD_MERGED prod-a sha=abcdef01 at={merged[11:19]} title=Update",
            f"APP_PROD_CHECK prod-a sha=abcdef01 T+40 merged={merged[11:19]} title=Update",
        ])
        self.assertEqual(self.poll("deploy_poll.py"), [])
        state = self.read("deploy_state.json")
        self.assertEqual(state["runs"], {})
        self.assertEqual(state["commits"]["prod-a"][new["sha"]]["emitted"], ["merged", "20", "40"])


class PullRequestTests(Case):
    def test_comments_reviews_self_done_and_unwatched(self):
        self.configure(**PRS)
        self.command(ROOT / "sentinel", "pr-add", PR, "discussion", "1")
        url = "https://example.com/pr"

        def item(number, login):
            return dict(id=number, user={"login": login}, html_url=url)

        self.responses({
            f"repos/{REPO}/issues/1/comments?per_page=100": [item(1, "pat"), item(2, "alex"), item(3, "ci[bot]")],
            f"repos/{REPO}/pulls/1/reviews?per_page=100": [
                dict(item(4, "pat"), state="APPROVED", body=""),
                dict(item(5, "pat"), state="COMMENTED", body=""),
            ],
            f"repos/{REPO}/pulls/1/comments?per_page=100": [item(6, "lee")],
            f"repos/{REPO}/pulls/1": dict(state="closed", merged_at=ago(1), merged_by=dict(login="pat"), html_url=url),
            "search prs": [dict(repository={"nameWithOwner": REPO}, number=2, url=url)],
        })
        self.assertEqual(self.poll("pr_comment_poll.py"), [
            f"PR_COMMENT {PR} kind=issue id=2 user=alex self=1 thread=discussion url={url}",
            f"PR_COMMENT {PR} kind=review-approved id=4 user=pat thread=discussion url={url}",
            f"PR_COMMENT {PR} kind=line id=6 user=lee thread=discussion url={url}",
            f"PR_DONE {PR} state=MERGED by=pat thread=discussion url={url}",
            f"PR_UNWATCHED {REPO}#2 url={url}",
        ])
        self.assertEqual(self.poll("pr_comment_poll.py"), [])
        self.assertEqual(self.read("pr_watch.json"), {
            "prs": {PR: {"seen": ["1", "2", "4", "6"], "thread": "discussion", "done": True}},
            "unwatched_notified": [REPO + "#2"],
        })
        args = json.loads((self.home / "calls").read_text().splitlines()[-1])
        self.assertEqual(args[args.index("--owner") + 1], "acme")
        self.assertEqual(args[args.index("--created") + 1], ">=2026-01-01")

    def test_pr_add_waits_for_the_poller_and_keeps_its_changes(self):
        self.configure(**PRS)
        self.responses({"search prs": [dict(repository={"nameWithOwner": REPO}, number=2, url="other")]})
        pause = self.home / "pause"
        pause.touch()
        poll = self.launch(sys.executable, ROOT / "pr_comment_poll.py")
        self.addCleanup(pause.unlink, missing_ok=True)
        self.until((self.home / "paused").exists)
        with (self.state / "pr_watch.lock").open("a") as lock:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        add = self.launch(ROOT / "sentinel", "pr-add", PR, "discussion", "7")
        with self.assertRaises(subprocess.TimeoutExpired):
            add.wait(timeout=0.3)
        pause.unlink()
        self.assertIn("PR_UNWATCHED", poll.communicate(timeout=5)[0])
        self.assertIn("kept", add.communicate(timeout=5)[0])
        self.assertEqual(self.read("pr_watch.json"), {
            "prs": {PR: {"thread": "discussion", "seen": ["7"], "done": False}},
            "unwatched_notified": [REPO + "#2"],
        })


class CommandTests(Case):
    def sleepers(self, count):
        path = self.home / "children"
        self.until(lambda: path.exists() and len(path.read_text().splitlines()) >= count)
        return [list(map(int, line.split())) for line in path.read_text().splitlines()]

    def test_start_names_missing_settings_before_reset(self):
        (self.state / "state.json").write_text("{}")
        for settings, missing in [
            (dict(GRAFANA_URL="https://grafana.example.com"), "GRAFANA_USER"),
            (dict(SYNTHETIC_DATASOURCE_UID="example", SYNTHETIC_QUERY="test"), "GRAFANA_URL"),
            (dict(E2E_REPO=REPO), "E2E_WORKFLOW"),
            (dict(DEPLOY_REPO=REPO), "DEPLOY_WORKFLOW_IDS"),
            (dict(COMMIT_REPO=REPO), "COMMIT_PATHS"),
            (dict(PR_OWNER="acme"), "PR_SELF"),
        ]:
            with self.subTest(missing=missing):
                self.configure(**settings)
                result = self.command(ROOT / "sentinel", "start", "--reset", check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("SENTINEL_" + missing, result.stderr)
                self.assertTrue((self.state / "state.json").exists())
                for name in settings:
                    del self.env["SENTINEL_" + name]

    def test_start_creates_the_default_state_directory(self):
        del self.env["SENTINEL_STATE_DIR"]
        self.configure(**COMMITS)
        self.responses({"repos/acme/config/commits?path=services/app/prod-a&per_page=3": []})
        p = self.launch(ROOT / "sentinel", "start")
        self.assertEqual(self.sleepers(1)[0][2], 60)
        self.assertEqual(self.stop(p), ("Enabled watchers: commits\n", ""))
        state = self.home / ".local/state/oncall-sentinel"
        self.assertTrue((state / "deploy_state.json").is_file())
        self.assertEqual((state / "events.log").read_text(), "")

    def test_env_file_runs_password_command_and_exports_variables(self):
        path = self.home / "my env"
        self.configure(ENV_FILE=str(path))
        path.write_text("""SENTINEL_GRAFANA_URL=https://grafana.example.com/
SENTINEL_GRAFANA_USER=alex
SENTINEL_GRAFANA_PASSWORD=$(printf 'my password')
SENTINEL_ALERT_ROUTES='[]'
SENTINEL_SYNTHETIC_DATASOURCE_UID=example
SENTINEL_SYNTHETIC_QUERY='timestamp(probe)'
""")
        self.fake("curl", """echo "$@" >> "$HOME/curls"
if [ "$6" = -G ]; then
  echo '{"status":"success","data":{"result":[]}}'
else
  echo '[]'
fi""")
        p = self.launch(ROOT / "sentinel", "start")
        self.assertEqual(self.sleepers(1)[0][2], 30)
        self.assertEqual(self.stop(p), ("Enabled watchers: alerts synthetic\n", ""))
        self.assertEqual((self.home / "curls").read_text().splitlines(), [
            "-s --max-time 20 -u alex:my password https://grafana.example.com/api/alertmanager/grafana/api/v2/alerts"
            "?active=true&silenced=false&inhibited=false",
            "-s --max-time 20 -u alex:my password -G https://grafana.example.com/api/datasources/proxy/uid/example"
            "/api/v1/query --data-urlencode query=timestamp(probe)",
        ])
        log = (self.state / "events.log").read_text()
        self.assertIn(" BASELINE 0 active alerts", log)
        self.assertIn(" SYNTH_BASELINE 0 monitors", log)

    def test_reset_keeps_pr_state_and_event_history(self):
        self.configure(GRAFANA_URL="https://grafana.example.com", GRAFANA_USER="alex",
                       GRAFANA_PASSWORD="example", ALERT_ROUTES="[]")
        self.command(ROOT / "sentinel", "pr-add", PR, "discussion")
        before = (self.state / "pr_watch.json").read_text()
        (self.state / "events.log").write_text("history\n")
        other = ["synthetic_state.json", "deploy_state.json", "gha_state.json"]
        for name in other + ["state.json"]:
            (self.state / name).write_text("{}")
        p = self.launch(ROOT / "sentinel", "start", "--reset")
        self.sleepers(1)
        self.stop(p)
        self.assertEqual((self.state / "pr_watch.json").read_text(), before)
        self.assertRegex((self.state / "events.log").read_text(), r"^history\n\d\d:\d\d:\d\d BASELINE 0 ")
        for name in other:
            self.assertFalse((self.state / name).exists())

    def test_e2e_alone_seeds_old_failures_and_checks_every_four_ticks(self):
        self.configure(**E2E)
        self.responses({"run list": [run_info(1)], "run view 1": jobs("success")})
        self.fake("sleep", """echo "$PPID $$ $1" >> "$HOME/children"
if [ "$(wc -l < "$HOME/children")" -ge 5 ]; then exec /bin/sleep "$@"; fi""")
        p = self.launch(ROOT / "sentinel", "start")
        self.assertEqual([line[2] for line in self.sleepers(5)], [30] * 5)
        self.assertEqual(self.stop(p), ("Enabled watchers: e2e\n", ""))
        self.assertFalse((self.home / "curls").exists())
        self.assertEqual((self.state / "events.log").read_text(), "")
        self.assertIn(" GHA_FAILED #sample test.ui run=1", (self.state / "seed.log").read_text())
        calls = [json.loads(line) for line in (self.home / "calls").read_text().splitlines()]
        self.assertEqual([c[1] for c in calls], ["list", "view", "list", "list"])
        self.assertEqual(calls[0][2:8], ["-R", REPO, "--workflow", "test.ui.yml", "--limit", "20"])

    def test_seed_deploy_and_pr_only_when_missing(self):
        self.configure(**DEPLOYS, **PRS)
        data = deployment([])
        data["search prs"] = [dict(repository={"nameWithOwner": REPO}, number=2, url="other")]
        self.responses(data)
        p = self.launch(ROOT / "sentinel", "start")
        self.sleepers(2)
        self.stop(p)
        seed = (self.state / "seed.log").read_text()
        self.assertIn(" DEPLOY_STARTED ", seed)
        self.assertIn(" PR_UNWATCHED ", seed)
        self.assertEqual((self.state / "events.log").read_text(), "")
        (self.home / "calls").unlink()
        p = self.launch(ROOT / "sentinel", "start")
        self.sleepers(4)
        self.stop(p)
        calls = (self.home / "calls").read_text()
        self.assertEqual(calls.count("search"), 1)
        self.assertEqual(calls.count("publish.yml"), 1)
        self.assertEqual((self.state / "events.log").read_text(), "")

    def test_poll_errors_go_to_error_files_and_all_loops_stop(self):
        self.configure(**E2E, **COMMITS, **PRS)
        self.responses({"run list": None, "repos/acme/config/commits?path=services/app/prod-a&per_page=3": None,
                        "search prs": None})
        (self.state / "gha_state.json").write_text('{"failed_run_ids":[]}')
        (self.state / "deploy_state.json").write_text('{"runs":{}}')
        (self.state / "pr_watch.json").write_text('{"prs":{}}')
        p = self.launch(ROOT / "sentinel", "start")
        children = self.sleepers(3)
        self.assertEqual(sorted(row[2] for row in children), [30, 60, 60])
        self.assertEqual(self.stop(p), ("Enabled watchers: e2e commits prs\n", ""))
        for loop, sleep, _ in children:
            for pid in (loop, sleep):
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
        events = (self.state / "events.log").read_text().splitlines()
        self.assertEqual(len(events), 1)
        self.assertIn(" GHA_POLL_ERROR ", events[0])
        self.assertIn(" COMMIT_POLL_ERROR ", (self.state / "deploy_poll.err").read_text())
        self.assertIn(" PR_POLL_ERROR ", (self.state / "pr_poll.err").read_text())

    def test_deploy_poll_failure_goes_only_to_the_error_file(self):
        self.configure(**DEPLOYS)
        self.responses({f"repos/{REPO}/actions/workflows/publish.yml/runs?per_page=5": None})
        (self.state / "deploy_state.json").write_text('{"runs":{}}')
        p = self.launch(ROOT / "sentinel", "start")
        self.sleepers(1)
        self.stop(p)
        self.assertEqual((self.state / "events.log").read_text(), "")
        self.assertIn(" DEPLOY_POLL_ERROR ", (self.state / "deploy_poll.err").read_text())

    def test_wait_only_prints_new_lines(self):
        path = self.home / ".config/oncall-sentinel/env"
        path.parent.mkdir(parents=True)
        path.write_text('SENTINEL_STATE_DIR="$HOME/custom"\n')
        del self.env["SENTINEL_STATE_DIR"]
        state = self.home / "custom"
        state.mkdir(parents=True)
        (state / "events.log").write_text("history\n")
        self.fake("sleep", 'echo "$1" >> "$HOME/delay"; printf "first\\nsecond\\n" >> "$SENTINEL_STATE_DIR/events.log"')
        result = self.command(ROOT / "sentinel", "wait", "1")
        self.assertEqual(result.stdout, "first\nsecond\n")
        self.assertEqual((self.home / "delay").read_text(), "5\n")
