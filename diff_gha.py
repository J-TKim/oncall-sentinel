import json
import os
import subprocess
import sys

CHANNEL = os.environ["SENTINEL_E2E_CHANNEL"]
WORKFLOW = os.path.splitext(os.environ["SENTINEL_E2E_WORKFLOW"])[0]
REPO = os.environ["SENTINEL_E2E_REPO"]
NOTIFY_STEP = os.environ["SENTINEL_E2E_NOTIFY_STEP"]


def notified_jobs(run_id):
    jq = f'[.jobs[] | select(any(.steps[]; .name == {json.dumps(NOTIFY_STEP)} and .conclusion != "skipped")) | .name]'
    try:
        out = subprocess.run(
            ["gh", "run", "view", str(run_id), "-R", REPO, "--json", "jobs", "--jq", jq],
            capture_output=True, text=True, timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if out.returncode != 0:
        return None
    return json.loads(out.stdout or "[]")


def main():
    state_path = sys.argv[1]
    now = sys.argv[2]
    raw = sys.stdin.read()
    previous = {}
    had_state = os.path.exists(state_path)
    if had_state:
        with open(state_path) as f:
            previous = json.load(f)
    try:
        runs = json.loads(raw)
        if not isinstance(runs, list):
            raise ValueError(raw[:200])
    except ValueError as error:
        if not previous.get("__error__"):
            print(f"{now} GHA_POLL_ERROR {str(error)[:120]} body={raw[:160]!r}", flush=True)
        previous["__error__"] = True
        with open(state_path, "w") as f:
            json.dump(previous, f)
        return
    if previous.pop("__error__", None):
        print(f"{now} GHA_POLL_RECOVERED", flush=True)
    seen = set(previous.get("failed_run_ids", []))
    failed = [run for run in runs if run.get("status") == "completed" and run.get("conclusion") == "failure"]
    if not had_state:
        print(f"{now} GHA_BASELINE {len(failed)} failed {WORKFLOW} runs in last {len(runs)}", flush=True)
    else:
        quiet_path = os.path.join(os.path.dirname(state_path), "gha_quiet.log")
        for run in failed:
            run_id = str(run["databaseId"])
            if run_id in seen:
                continue
            jobs = notified_jobs(run_id)
            if jobs is None:
                continue
            if jobs:
                print(f"{now} GHA_FAILED #{CHANNEL} {WORKFLOW} run={run_id} jobs={','.join(jobs)} event={run.get('event')} branch={run.get('headBranch')} createdAt={run.get('createdAt')} url={run.get('url')}", flush=True)
            else:
                with open(quiet_path, "a") as f:
                    f.write(f"{now} run={run_id} failed without notification createdAt={run.get('createdAt')}\n")
            seen.add(run_id)
    kept = sorted(seen, key=int)[-50:]
    with open(state_path, "w") as f:
        json.dump({"failed_run_ids": kept}, f)


main()
