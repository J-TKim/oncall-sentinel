# oncall-sentinel

Oncall Sentinel watches Grafana alerts, synthetic monitors, Airflow task failures, GitHub Actions, deploys, commits, and pull requests. It writes one line per event for a coding agent to read.

## How the agent gets events

1. The watch loops append events to `events.log`.
2. The agent runs `./sentinel wait <seen>` with the number of lines it has read. Start at zero for a new log.
3. Every five seconds, the command checks for new lines. It prints them and exits when they arrive.
4. The agent reads the output, adds the number of new lines to its count, and waits again.

## Setup

Use macOS or Linux with Bash 3.2 or later, Python 3.9 or later, `curl`, and `gh`. Sign in with `gh auth login` for GitHub watches.

```sh
mkdir -p ~/.config/oncall-sentinel
cp .env.example ~/.config/oncall-sentinel/env
chmod 600 ~/.config/oncall-sentinel/env
```

Edit the copy. Replace the sample values and remove unused watchers. Bash sources this file and exports its variables on each command. Use a trusted file. The password example reads from macOS Keychain. On Linux, replace it with your own lookup.

Run `./sentinel start` in the foreground. Use a second terminal for the agent or to register a pull request.

```sh
./sentinel pr-add 'acme/web-api#1' discussion 7 8
./sentinel wait 0
```

The second argument to `pr-add` identifies the discussion thread. Optional comment and review IDs mark items as already seen.

Start keeps saved state. When state is missing, the first deploy, commit, e2e, and PR polls write to `seed.log` so old items stay out of the event log. Use `./sentinel start --reset` to clear the alert, synthetic, Airflow, deploy, and e2e state files. Deploy state includes commits. Reset keeps `pr_watch.json` and `events.log`.

## Variables

Every name in the table starts with `SENTINEL_`. The first setting in each watcher row enables it. The other settings are required unless marked optional. Separate list entries and `key=value` pairs with commas. See [.env.example](.env.example) for complete names and values.

| Scope | Settings after `SENTINEL_` | Meaning |
| --- | --- | --- |
| Files | `ENV_FILE`, `STATE_DIR` | Both optional. Set `SENTINEL_ENV_FILE` in your shell. The defaults are `~/.config/oncall-sentinel/env` and `~/.local/state/oncall-sentinel`. |
| Alerts | `GRAFANA_URL`, `GRAFANA_USER`, `GRAFANA_PASSWORD`, `ALERT_ROUTES` | Base URL, basic auth, and a JSON array of routes. The first matching route wins. |
| Synthetic | `SYNTHETIC_DATASOURCE_UID`, `SYNTHETIC_QUERY` | Requires alerts. Use PromQL with the sample time as the value and labels `monitor`, `status`, and `failure_kind`. |
| Airflow | `AIRFLOW_DATASOURCE_UID`, `AIRFLOW_REGION`, `AIRFLOW_LOG_GROUP`, `AIRFLOW_ROUTES` | Requires alerts. Use a CloudWatch datasource in Grafana, its AWS region, the log group with the Airflow scheduler log, and a JSON array of routes. |
| E2e | `E2E_REPO`, `E2E_WORKFLOW`, `E2E_CHANNEL`, `E2E_NOTIFY_STEP` | Repository, workflow filename, channel, and exact notification step name. Works without Grafana. |
| Deploys | `DEPLOY_REPO`, `DEPLOY_WORKFLOW_IDS`, `DEPLOY_JOB`, `DEPLOY_STEPS` | Workflow list, job name substring, and `region=step name` pairs. The first region starts the check timers. |
| Release details | `DEPLOY_PREPARE_JOB`, `DEPLOY_COMPONENTS`, `DEPLOY_COMPONENT_PATTERN`, `DEPLOY_TAG_PATTERN` | Required for deploys. Set the prepare job, allowed components, and two log patterns with one capture group each. |
| Deploy options | `DEPLOY_THREAD_PATTERN`, `DEPLOY_CHECK_MINUTES`, `DEPLOY_STUCK_MINUTES` | All optional. The thread pattern uses one capture group and ignores case. Check times default to `5,10,30`. The stuck threshold defaults to `15`. |
| Commits | `COMMIT_REPO`, `COMMIT_PATHS`, `COMMIT_EVENT`, `COMMIT_CHECK_MINUTES` | Use `name=path` pairs and an event prefix. Check times are optional and default to `20,40`. Works without deploys. |
| Pull requests | `PR_OWNER`, `PR_SELF`, `PR_SINCE` | GitHub owner, your login, and the earliest creation date to search (`YYYY-MM-DD`). |

Each alert route has an `alertname` regex and a `channel` without the leading `#`. Python uses `re.search` on the alert name. If a route has `labels`, all listed values must match exactly. Unmatched alerts are ignored.

Each Airflow route has a `dag` regex and a `channel` without the leading `#`. Python uses `re.search` on the DAG ID. The first matching route wins. Unmatched DAGs are ignored.

## Event types

| Events | Meaning |
| --- | --- |
| `BASELINE`, `SYNTH_BASELINE`, `AIRFLOW_BASELINE`, `GHA_BASELINE` | First snapshot of alerts, monitors, Airflow failures, or e2e failures. |
| `FIRING`, `RESOLVED` | An alert or synthetic failure appeared or cleared. |
| `POLL_ERROR`, `POLL_RECOVERED` | One event when polling fails and one when it recovers. Synthetic, Airflow, and e2e polls add `SYNTH_`, `AIRFLOW_`, and `GHA_`. |
| `AIRFLOW_FAILED` | A task instance failed and will not retry. A cleared task that fails again fires again. |
| `AIRFLOW_UNPARSED` | Failure lines did not have the expected format. Shows the count and the start of the first line. |
| `GHA_FAILED` | A failed run reached the notification step. Other failed runs go to `gha_quiet.log`. |
| `DEPLOY_STARTED`, `DEPLOY_CHECK` | A deploy started or a check is due after the first region succeeded. |
| `DEPLOY_FAILED`, `DEPLOY_STUCK` | A regional step failed, was cancelled, timed out, or ran too long. |
| `<prefix>_MERGED`, `<prefix>_CHECK` | A new commit touched a watched path or a follow-up check is due. |
| `PR_COMMENT`, `PR_DONE`, `PR_UNWATCHED` | A comment or review arrived, a PR closed or merged, or an open PR needs registration. |

## Limits

Keep the machine awake. Alerts and synthetic monitors poll every 30 seconds. Airflow failures and e2e runs poll on the first tick and every fourth tick after that. Deploys, commits, and PRs poll every 60 seconds.

Alerts that start and end while Grafana is unreachable are missed. A new alert still active on recovery fires once.

Each Airflow query covers the time since the last successful one and overlaps it by 10 minutes, so failures during an outage or sleep fire on recovery. It looks back at most 24 hours. Older failures and log lines that reach CloudWatch more than 10 minutes late are missed.

During normal polling, deploy and commit errors go only to `deploy_poll.err`. PR errors go only to `pr_poll.err`.

## Tests

Run `python3 -m unittest discover -s tests`. The tests use temporary files and local stand-ins for `gh` and `curl`. They need no network access.
