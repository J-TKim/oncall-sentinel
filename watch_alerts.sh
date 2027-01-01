#!/bin/bash
D=$(cd "$(dirname "$0")" && pwd)
state=$SENTINEL_STATE_DIR
base=${SENTINEL_GRAFANA_URL%/}
url="$base/api/alertmanager/grafana/api/v2/alerts?active=true&silenced=false&inhibited=false"
synth_url="$base/api/datasources/proxy/uid/$SENTINEL_SYNTHETIC_DATASOURCE_UID/api/v1/query"
auth="$SENTINEL_GRAFANA_USER:$SENTINEL_GRAFANA_PASSWORD"
tick=0
while true; do
  now=$(date '+%H:%M:%S')
  if [ -n "$SENTINEL_GRAFANA_URL" ]; then
    body=$(curl -s --max-time 20 -u "$auth" "$url" || echo "curl failed")
    printf '%s' "$body" | python3 -I "$D/diff_alerts.py" "$state/state.json" "$now"
  fi
  if [ -n "$SENTINEL_SYNTHETIC_DATASOURCE_UID" ]; then
    body=$(curl -s --max-time 20 -u "$auth" -G "$synth_url" --data-urlencode "query=$SENTINEL_SYNTHETIC_QUERY" || echo "curl failed")
    printf '%s' "$body" | python3 -I "$D/diff_synthetic.py" "$state/synthetic_state.json" "$now"
  fi
  if [ -n "$SENTINEL_E2E_REPO" ] && [ $((tick % 4)) -eq 0 ]; then
    body=$(gh run list -R "$SENTINEL_E2E_REPO" --workflow "$SENTINEL_E2E_WORKFLOW" --limit 20 \
      --json databaseId,conclusion,status,event,headBranch,createdAt,url 2>/dev/null || echo "gh failed")
    printf '%s' "$body" | python3 -I "$D/diff_gha.py" "$state/gha_state.json" "$now"
  fi
  if [ -n "$SENTINEL_AIRFLOW_DATASOURCE_UID" ] && [ $((tick % 4)) -eq 0 ]; then
    to=$(date '+%s')000
    query=$(python3 -I "$D/diff_airflow.py" --query "$state/airflow_state.json" "$to")
    body=$(curl -s --max-time 60 -u "$auth" -H "Content-Type: application/json" -d "$query" "$base/api/ds/query" || echo "curl failed")
    printf '%s' "$body" | python3 -I "$D/diff_airflow.py" "$state/airflow_state.json" "$now" "$to"
  fi
  tick=$((tick + 1))
  sleep 30
done
