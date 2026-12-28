import json
import os
import re
import sys

ROUTES = json.loads(os.environ["SENTINEL_ALERT_ROUTES"])


def channel_of(labels):
    for route in ROUTES:
        if not re.search(route["alertname"], labels.get("alertname", "")):
            continue
        if all(labels.get(k) == v for k, v in route.get("labels", {}).items()):
            return route["channel"]
    return None


def summarize(alert):
    labels = alert["labels"]
    shown = {k: v for k, v in labels.items() if not k.startswith("__") and k not in ("alertname", "grafana_folder")}
    rule_uid = alert.get("generatorURL", "").rstrip("/").split("/")[-2] if "/alerting/grafana/" in alert.get("generatorURL", "") else ""
    return {
        "channel": channel_of(labels),
        "alertname": labels.get("alertname", ""),
        "rule_uid": rule_uid,
        "labels": json.dumps(shown, ensure_ascii=False, sort_keys=True)[:300],
        "startsAt": alert.get("startsAt", ""),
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
        alerts = json.loads(raw)
        if not isinstance(alerts, list):
            raise ValueError(raw[:200])
    except ValueError as error:
        if not previous.get("__error__"):
            print(f"{now} POLL_ERROR {str(error)[:120]} body={raw[:160]!r}", flush=True)
        previous["__error__"] = True
        with open(state_path, "w") as f:
            json.dump(previous, f)
        return
    if previous.pop("__error__", None):
        print(f"{now} POLL_RECOVERED", flush=True)
    current = {}
    for alert in alerts:
        item = summarize(alert)
        if item["channel"] is None:
            continue
        key = alert.get("fingerprint") or item["alertname"] + item["labels"]
        current[key] = item
    if not had_state:
        print(f"{now} BASELINE {len(current)} active alerts in watched channels", flush=True)
    else:
        for key, item in current.items():
            if key not in previous:
                print(f"{now} FIRING #{item['channel']} {item['alertname']} uid={item['rule_uid']} startsAt={item['startsAt']} {item['labels']}", flush=True)
        for key, item in previous.items():
            if key not in current:
                print(f"{now} RESOLVED #{item['channel']} {item['alertname']} uid={item['rule_uid']} {item['labels']}", flush=True)
    with open(state_path, "w") as f:
        json.dump(current, f)


main()
