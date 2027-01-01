import json
import os
import re
import sys

ROUTES = json.loads(os.environ["SENTINEL_AIRFLOW_ROUTES"])
OVERLAP_MS = 10 * 60 * 1000
MAX_LOOK_BACK_MS = 24 * 60 * 60 * 1000
ROW_LIMIT = 1000
QUERY = (
    "fields @timestamp, @message"
    " | filter @message like /TaskInstance Finished:/ and @message like /, state=failed,/"
    f" | sort @timestamp asc | limit {ROW_LIMIT}"
)
FINISHED = re.compile(
    r"TaskInstance Finished: dag_id=(.+?), task_id=(.+?), run_id=(.+?), map_index=(-?\d+), "
    r".*?run_end_date=(.+?), .*?try_number=(\d+)"
)


def channel_of(dag_id):
    for route in ROUTES:
        if re.search(route["dag"], dag_id):
            return route["channel"]
    return None


def request_body(state_path, to):
    start = to - OVERLAP_MS
    if os.path.exists(state_path):
        with open(state_path) as f:
            start = max(json.load(f)["end"] - OVERLAP_MS, to - MAX_LOOK_BACK_MS)
    log_group = os.environ["SENTINEL_AIRFLOW_LOG_GROUP"]
    return {
        "queries": [{
            "refId": "A",
            "datasource": {"type": "cloudwatch", "uid": os.environ["SENTINEL_AIRFLOW_DATASOURCE_UID"]},
            "queryMode": "Logs",
            "region": os.environ["SENTINEL_AIRFLOW_REGION"],
            "expression": QUERY,
            "logGroups": [{"name": log_group}],
            "logGroupNames": [log_group],
        }],
        "from": str(start),
        "to": str(to),
    }


def rows_of(result):
    rows = []
    for frame in result.get("frames", []):
        schema = frame["schema"]
        if schema.get("meta", {}).get("custom", {}).get("Status", "Complete") != "Complete":
            raise ValueError("Query did not complete")
        values = frame.get("data", {}).get("values")
        if values:
            columns = dict(zip((field["name"] for field in schema["fields"]), values))
            rows.extend(zip(columns["@timestamp"], columns["@message"]))
    return rows


def main():
    if sys.argv[1] == "--query":
        print(json.dumps(request_body(sys.argv[2], int(sys.argv[3]))))
        return
    state_path = sys.argv[1]
    now = sys.argv[2]
    to = int(sys.argv[3])
    raw = sys.stdin.read()
    previous = {}
    had_state = os.path.exists(state_path)
    if had_state:
        with open(state_path) as f:
            previous = json.load(f)
    try:
        body = json.loads(raw)
        if not isinstance(body, dict) or "results" not in body or body["results"]["A"].get("error"):
            raise ValueError(raw[:200])
        rows = rows_of(body["results"]["A"])
    except (ValueError, KeyError, TypeError) as error:
        if not previous.get("__error__"):
            print(f"{now} AIRFLOW_POLL_ERROR {str(error)[:120]} body={raw[:160]!r}", flush=True)
        previous["__error__"] = True
        previous.setdefault("end", to)
        with open(state_path, "w") as f:
            json.dump(previous, f)
        return
    if previous.pop("__error__", None):
        print(f"{now} AIRFLOW_POLL_RECOVERED", flush=True)
    seen = previous.get("seen", {})
    failed = {}
    unparsed = []
    for _, message in rows:
        match = FINISHED.search(message)
        if not match:
            unparsed.append(message)
            continue
        dag_id, task_id, run_id, map_index, run_end_date, try_number = match.groups()
        channel = channel_of(dag_id)
        if channel is None:
            continue
        item = f"{dag_id} task={task_id} map_index={map_index} run={run_id} try={try_number} end={run_end_date.replace(' ', 'T')}"
        failed[item] = channel
    if not had_state:
        print(f"{now} AIRFLOW_BASELINE {len(failed)} failed tasks in watched DAGs", flush=True)
    else:
        for item, channel in failed.items():
            if item not in seen:
                print(f"{now} AIRFLOW_FAILED #{channel} {item}", flush=True)
    new_unparsed = [message for message in unparsed if message not in seen]
    if new_unparsed:
        print(f"{now} AIRFLOW_UNPARSED {len(new_unparsed)} lines first={new_unparsed[0][:300]!r}", flush=True)
    end = to
    if len(rows) >= ROW_LIMIT:
        end = min(to, rows[-1][0] // 1000 * 1000 + OVERLAP_MS)
    kept = {key: returned_by for key, returned_by in seen.items() if returned_by >= end - OVERLAP_MS}
    kept.update(dict.fromkeys([*failed, *unparsed], to))
    with open(state_path, "w") as f:
        json.dump({"end": end, "seen": kept}, f)


main()
