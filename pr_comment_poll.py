import datetime as dt
import fcntl
import json
import os
import subprocess
import sys

D = os.environ["SENTINEL_STATE_DIR"]
SF = os.path.join(D, "pr_watch.json")
OWNER = os.environ["SENTINEL_PR_OWNER"]
SELF = os.environ["SENTINEL_PR_SELF"]
WATCH_SINCE = os.environ["SENTINEL_PR_SINCE"]


def gh(path):
    return json.loads(subprocess.check_output(["gh", "api", path], timeout=60))


def human(u):
    return u and u.get("type") != "Bot" and not u["login"].endswith("[bot]")


def collect(repo, n):
    items = []
    for c in gh(f"repos/{repo}/issues/{n}/comments?per_page=100"):
        if human(c["user"]):
            items.append(("issue", c["id"], c["user"]["login"], c["html_url"]))
    for r in gh(f"repos/{repo}/pulls/{n}/reviews?per_page=100"):
        if human(r["user"]) and (r["body"] or r["state"] in ("APPROVED", "CHANGES_REQUESTED")):
            items.append((f"review-{r['state'].lower()}", r["id"], r["user"]["login"], r["html_url"]))
    for c in gh(f"repos/{repo}/pulls/{n}/comments?per_page=100"):
        if human(c["user"]):
            items.append(("line", c["id"], c["user"]["login"], c["html_url"]))
    return items


def main():
    st = {"prs": {}}
    if os.path.exists(SF):
        with open(SF) as f:
            st = json.load(f)
    stamp = dt.datetime.now().strftime("%H:%M:%S")
    events = []
    for key, p in st["prs"].items():
        if p.get("done"):
            continue
        repo, n = key.split("#")
        seen = set(p.setdefault("seen", []))
        for kind, cid, login, url in collect(repo, n):
            if str(cid) in seen:
                continue
            p["seen"].append(str(cid))
            events.append(f"PR_COMMENT {key} kind={kind} id={cid} user={login}{' self=1' if login == SELF else ''} thread={p['thread']} url={url}")
        pr = gh(f"repos/{repo}/pulls/{n}")
        if pr["state"] == "closed":
            p["done"] = True
            by = (pr.get("merged_by") or {}).get("login", "?")
            events.append(f"PR_DONE {key} state={'MERGED' if pr.get('merged_at') else 'CLOSED'} by={by} thread={p['thread']} url={pr['html_url']}")
    known = set(st["prs"]) | set(st.setdefault("unwatched_notified", []))
    search = ["gh", "search", "prs", "--author", "@me", "--owner", OWNER, "--state", "open",
              "--created", ">=" + WATCH_SINCE, "--limit", "100", "--json", "repository,number,url"]
    for it in json.loads(subprocess.check_output(search, timeout=60)):
        key = f"{it['repository']['nameWithOwner']}#{it['number']}"
        if key not in known:
            st["unwatched_notified"].append(key)
            events.append(f"PR_UNWATCHED {key} url={it['url']}")
    with open(SF, "w") as f:
        json.dump(st, f, indent=1)
    for e in events:
        print(f"{stamp} {e}", flush=True)


if __name__ == "__main__":
    try:
        with open(os.path.join(D, "pr_watch.lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            main()
    except Exception as ex:
        print(f"{dt.datetime.now().strftime('%H:%M:%S')} PR_POLL_ERROR {type(ex).__name__}: {str(ex)[:200]}", file=sys.stderr)
