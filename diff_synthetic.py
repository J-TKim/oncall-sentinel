import json
import os
import sys


def latest_status_by_monitor(result):
    latest = {}
    for series in result:
        labels = series["metric"]
        monitor = labels.get("monitor")
        if not monitor:
            continue
        sampled_at = float(series["value"][1])
        if monitor not in latest or sampled_at > latest[monitor]["sampled_at"]:
            latest[monitor] = {
                "status": labels.get("status", ""),
                "failure_kind": labels.get("failure_kind", ""),
                "sampled_at": sampled_at,
            }
    return {
        monitor: {"status": item["status"], "failure_kind": item["failure_kind"]}
        for monitor, item in latest.items()
    }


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
        body = json.loads(raw)
        if not isinstance(body, dict) or body.get("status") != "success":
            raise ValueError(raw[:200])
        result = body["data"]["result"]
    except (ValueError, KeyError, TypeError) as error:
        if not previous.get("__error__"):
            print(f"{now} SYNTH_POLL_ERROR {str(error)[:120]} body={raw[:160]!r}", flush=True)
        previous["__error__"] = True
        with open(state_path, "w") as f:
            json.dump(previous, f)
        return
    if previous.pop("__error__", None):
        print(f"{now} SYNTH_POLL_RECOVERED", flush=True)
    current = latest_status_by_monitor(result)
    failed_now = sorted(m for m, item in current.items() if item["status"] == "failed")
    if not had_state:
        print(f"{now} SYNTH_BASELINE {len(current)} monitors, failed={failed_now}", flush=True)
    else:
        for monitor in failed_now:
            if previous.get(monitor, {}).get("status") != "failed":
                print(f"{now} FIRING #synthetic {monitor} failure_kind={current[monitor]['failure_kind']}", flush=True)
        for monitor, item in previous.items():
            if item.get("status") == "failed" and current.get(monitor, {}).get("status") != "failed":
                state = current.get(monitor, {}).get("status", "missing")
                print(f"{now} RESOLVED #synthetic {monitor} now={state}", flush=True)
    with open(state_path, "w") as f:
        json.dump(current, f)


main()
