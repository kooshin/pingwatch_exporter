#!/bin/sh
set -eu

docker compose up --build -d

wait_for_url() {
  url=$1
  attempt=0
  until curl -fsS "$url" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then
      echo "timed out waiting for $url" >&2
      docker compose logs
      exit 1
    fi
    sleep 2
  done
}

wait_for_exporter_window() {
  attempt=0
  until curl -fsS http://localhost:9427/metrics 2>/dev/null |
    grep -q '^pingwatch_loss_ratio{'; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 120 ]; then
      echo "timed out waiting for the first complete exporter minute" >&2
      docker compose logs
      exit 1
    fi
    sleep 2
  done
}

wait_for_prometheus_window() {
  attempt=0
  until curl -fsS --get --data-urlencode 'query=pingwatch_loss_ratio' \
    http://localhost:9090/api/v1/query 2>/dev/null |
    grep -q '"result":\[{'; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then
      echo "timed out waiting for Prometheus to scrape pingwatch_loss_ratio" >&2
      docker compose logs
      exit 1
    fi
    sleep 2
  done
}

wait_for_grafana_dashboard() {
  attempt=0
  until curl -fsS -u admin:admin \
    http://localhost:3000/api/dashboards/uid/pingwatch-filtered-comparison \
    2>/dev/null | grep -q '"uid":"pingwatch-filtered-comparison"'; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then
      echo "timed out waiting for the comparison dashboard" >&2
      docker compose logs grafana
      exit 1
    fi
    sleep 2
  done
}

wait_for_url http://localhost:9427/readyz
wait_for_url http://localhost:9090/-/ready
wait_for_url http://localhost:3000/api/health
wait_for_exporter_window
wait_for_prometheus_window
wait_for_grafana_dashboard

curl -fsS http://localhost:9427/metrics | grep -q '^pingwatch_ready 1'
curl -fsS --get --data-urlencode 'query=pingwatch_ready' \
  http://localhost:9090/api/v1/query | grep -q '"status":"success"'
curl -fsS --get \
  --data-urlencode 'query=sum(pingwatch_probes{result="timeout"}) / sum(pingwatch_probes{result=~"success|timeout"})' \
  http://localhost:9090/api/v1/query | grep -q '"status":"success"'
curl -fsS --get \
  --data-urlencode 'query=sum(pingwatch_rtt_avg_seconds * ignoring(result) pingwatch_probes{result="success"}) / sum(pingwatch_probes{result="success"})' \
  http://localhost:9090/api/v1/query | grep -q '"status":"success"'
curl -fsS http://localhost:3000/api/health | grep -q '"database": "ok"\|"database":"ok"'

echo "compose smoke test passed"
