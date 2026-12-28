import datetime as dt
import json
import os
import re
import subprocess
import sys
import time

SF = os.path.join(os.environ["SENTINEL_STATE_DIR"], "deploy_state.json")
REPO = os.getenv("SENTINEL_DEPLOY_REPO")
COMMIT_REPO = os.getenv("SENTINEL_COMMIT_REPO")


def gh(path):
    return json.loads(subprocess.check_output(["gh", "api", path], timeout=60))


def job_log(job):
    return subprocess.run(
        ["gh", "api", f"repos/{REPO}/actions/jobs/{job['id']}/logs"],
        capture_output=True, text=True, timeout=60,
    ).stdout


def ts(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def hhmm(t):
    return dt.datetime.fromtimestamp(t).strftime("%H:%M:%S")


def resolve_release(s, jobs):
    name = os.environ["SENTINEL_DEPLOY_PREPARE_JOB"]
    pj = [j for j in jobs if j["name"].split(" / ")[-1] == name]
    if not pj or pj[0]["status"] != "completed":
        return
    log = job_log(pj[0])
    m = re.search(os.environ["SENTINEL_DEPLOY_COMPONENT_PATTERN"], log)
    s["component"] = m.group(1) if m else "?"
    m = re.search(os.environ["SENTINEL_DEPLOY_TAG_PATTERN"], log)
    s["tag"] = m.group(1) if m else "?"


def commit_events(st, now):
    paths = os.environ["SENTINEL_COMMIT_PATHS"].split(",")
    prefix = os.environ["SENTINEL_COMMIT_EVENT"]
    checks = list(map(int, (os.getenv("SENTINEL_COMMIT_CHECK_MINUTES") or "20,40").split(",")))
    seen = st.setdefault("commits", {})
    events = []
    for pair in paths:
        env, path = pair.split("=", 1)
        commits = gh(f"repos/{COMMIT_REPO}/commits?path={path}&per_page=3")
        known = seen.setdefault(env, {})
        first = not known
        for c in reversed(commits):
            merged = ts(c["commit"]["committer"]["date"])
            title = c["commit"]["message"].split("\n")[0]
            entry = known.setdefault(c["sha"], {"merged": merged, "title": title, "emitted": ["merged"] + [str(m) for m in checks] if first else []})
            if "merged" not in entry["emitted"]:
                entry["emitted"].append("merged")
                events.append(f"{prefix}_MERGED {env} sha={c['sha'][:8]} at={hhmm(merged)} title={title}")
        for sha, entry in known.items():
            due = [m for m in checks if now >= entry["merged"] + m * 60 and str(m) not in entry["emitted"]]
            if due:
                entry["emitted"] += [str(m) for m in due]
                events.append(f"{prefix}_CHECK {env} sha={sha[:8]} T+{due[-1]} merged={hhmm(entry['merged'])} title={entry['title']}")
    return events


def deploy_events(st, now):
    workflows = os.environ["SENTINEL_DEPLOY_WORKFLOW_IDS"].split(",")
    job = os.environ["SENTINEL_DEPLOY_JOB"]
    steps = dict(pair.split("=", 1) for pair in os.environ["SENTINEL_DEPLOY_STEPS"].split(","))
    first = next(iter(steps))
    components = os.environ["SENTINEL_DEPLOY_COMPONENTS"].split(",")
    thread_pattern = os.getenv("SENTINEL_DEPLOY_THREAD_PATTERN")
    checks = list(map(int, (os.getenv("SENTINEL_DEPLOY_CHECK_MINUTES") or "5,10,30").split(",")))
    stuck_min = int(os.getenv("SENTINEL_DEPLOY_STUCK_MINUTES") or "15")
    first_run = not st.get("initialized")
    events = []
    runs = [r for w in workflows for r in gh(f"repos/{REPO}/actions/workflows/{w}/runs?per_page=5")["workflow_runs"]]
    for r in runs:
        rid = str(r["id"])
        if ts(r["created_at"]) < now - 6 * 3600:
            continue
        s = st["runs"].setdefault(rid, {"emitted": []})
        if s.get("final"):
            continue
        jobs = gh(f"repos/{REPO}/actions/runs/{rid}/jobs?per_page=50")["jobs"]
        if "component" not in s:
            resolve_release(s, jobs)
        label = f"{s.get('tag', '?')} run={rid}"
        if s.get("component") in components and "started" not in s["emitted"] and r["status"] != "completed":
            s["emitted"].append("started")
            events.append(f"DEPLOY_STARTED {label} component={s['component']} by={r['triggering_actor']['login']} head={r['head_sha'][:9]}")
        dj = [j for j in jobs if job in j["name"]]
        if dj and thread_pattern and "thread_ts" not in s:
            m = re.search(thread_pattern, job_log(dj[0]), re.I)
            if m:
                s["thread_ts"] = m.group(1)
        for step in (dj[0]["steps"] if dj else []):
            for reg, name in steps.items():
                if step["name"] == name:
                    s[reg] = {
                        "status": step["status"],
                        "conclusion": step["conclusion"],
                        "started": step["started_at"],
                        "completed": step["completed_at"],
                    }
        for reg in steps:
            info = s.get(reg)
            if not info:
                continue
            if info["conclusion"] in ("failure", "cancelled", "timed_out") and f"failed-{reg}" not in s["emitted"]:
                s["emitted"].append(f"failed-{reg}")
                events.append(f"DEPLOY_FAILED {label} region={reg} conclusion={info['conclusion']}")
            if info["status"] == "in_progress" and info["started"] and now - ts(info["started"]) > stuck_min * 60 and f"stuck-{reg}" not in s["emitted"]:
                s["emitted"].append(f"stuck-{reg}")
                events.append(f"DEPLOY_STUCK {label} region={reg} started={hhmm(ts(info['started']))}")
        primary = s.get(first) or {}
        if primary.get("conclusion") == "success":
            base = ts(primary["completed"])
            if first_run and now > base + (checks[-1] + 5) * 60:
                s["final"] = True
                continue
            due = [c for c in checks if now >= base + c * 60 and str(c) not in s["emitted"]]
            if due:
                latest = due[-1]
                for c in due:
                    s["emitted"].append(str(c))
                events.append(f"DEPLOY_CHECK {label} T+{latest} {first}_done={hhmm(base)} component={s.get('component', '?')} thread_ts={s.get('thread_ts', '?')}")
                if latest == checks[-1]:
                    s["final"] = True
        elif r["status"] == "completed":
            s["final"] = True
    return events


def main():
    st = {"runs": {}}
    if os.path.exists(SF):
        with open(SF) as f:
            st = json.load(f)
    now = time.time()
    events = deploy_events(st, now) if REPO else []
    if COMMIT_REPO:
        try:
            events += commit_events(st, now)
        except Exception as ex:
            print(f"{hhmm(time.time())} COMMIT_POLL_ERROR {type(ex).__name__}: {str(ex)[:200]}", file=sys.stderr)
    st["initialized"] = True
    with open(SF, "w") as f:
        json.dump(st, f, indent=1)
    stamp = hhmm(time.time())
    for e in events:
        print(f"{stamp} {e}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as ex:
        print(f"{hhmm(time.time())} DEPLOY_POLL_ERROR {type(ex).__name__}: {str(ex)[:200]}", file=sys.stderr)
