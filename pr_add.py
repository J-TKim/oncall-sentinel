import fcntl
import json
import os
import sys

directory = os.environ["SENTINEL_STATE_DIR"]
path = os.path.join(directory, "pr_watch.json")
key, thread, *seen = sys.argv[1:]

with open(os.path.join(directory, "pr_watch.lock"), "a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    state = {"prs": {}, "unwatched_notified": []}
    if os.path.exists(path):
        with open(path) as f:
            state = json.load(f)
    state["prs"][key] = {"thread": thread, "seen": seen, "done": False}
    with open(path, "w") as f:
        json.dump(state, f, indent=1)
    print("kept", state["prs"][key])
