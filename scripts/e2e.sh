#!/bin/sh
# Usage: e2e.sh
#
# The end-to-end check: replays the demo recording through the whole pipeline (ingestor, NATS,
# detector, TimescaleDB) and waits until the opportunities table holds every opportunity listed
# in fixtures/recordings/demo.expected, closed for the expected reason with the expected peak.
#
# The stack runs as its own compose project with no published ports (deploy/docker-compose.e2e.yml),
# and is removed with its volumes at the end. E2E_KEEP=1 keeps it for a look; E2E_TIMEOUT sets
# how many seconds to wait (default 180: a pass of the recording takes 48).
set -eu

cd "$(dirname "$0")/.."
project=arbscanner-e2e
compose="docker compose -p $project -f deploy/docker-compose.yml -f deploy/docker-compose.replay.yml -f deploy/docker-compose.e2e.yml"
expected=fixtures/recordings/demo.expected
timeout=${E2E_TIMEOUT:-180}

cleanup() {
	if [ -n "${E2E_KEEP:-}" ]; then
		echo "e2e: kept; remove it with: $compose down -v"
	else
		$compose down -v --remove-orphans >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

$compose up -d --wait --build ingestor detector

# One row per distinct closed opportunity. The recording loops, so each comes back every pass.
# detector_stopped rows are not the recording's doing.
query="SELECT buy_exchange, sell_exchange, close_reason, round(peak_net_bps, 4), round(peak_gross_bps, 4)
FROM opportunities
WHERE close_reason IS NOT NULL AND close_reason <> 'detector_stopped'
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1, 2, 3, 4, 5"
want=$(grep -v -e '^#' -e '^$' "$expected")

started=$(date +%s)
while :; do
	# A failing query (the database restarting, say) counts as nothing stored yet: the loop
	# retries, and the timeout prints the logs.
	got=$($compose exec -T timescale psql -U arbscanner -d arbscanner -tA -c "$query") || got=""
	missing=$(printf '%s\n' "$want" | while IFS= read -r row; do
		printf '%s\n' "$got" | grep -qxF "$row" || printf '%s\n' "$row"
	done)
	elapsed=$(($(date +%s) - started))
	if [ -z "$missing" ]; then
		echo "e2e: every expected opportunity stored after ${elapsed}s:"
		printf '%s\n' "$want"
		# A detector that starts part-way through the first pass can see an opportunity open
		# after its start or peak: it is listed, not failed, since the next pass is complete.
		extra=$(printf '%s\n' "$got" | grep -vxF "$want" || true)
		if [ -n "$extra" ]; then
			echo "e2e: also stored (a pass the detector joined part-way through):"
			printf '%s\n' "$extra"
		fi
		exit 0
	fi
	if [ "$elapsed" -ge "$timeout" ]; then
		echo "e2e: after ${elapsed}s these opportunities are missing:" >&2
		printf '%s\n' "$missing" >&2
		echo "e2e: stored:" >&2
		printf '%s\n' "${got:-(none)}" >&2
		$compose logs --no-color --tail 100 ingestor detector >&2
		exit 1
	fi
	sleep 5
done
