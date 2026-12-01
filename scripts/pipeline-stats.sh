#!/bin/sh
# Usage: pipeline-stats.sh
#
# Prints the pipeline's latency and throughput over the last WINDOW (default 10m) as a markdown
# table, from the Prometheus of the local stack (PROMETHEUS_URL, default http://localhost:9090).
# The quantiles are interpolated within the histograms' buckets.
#
# Measure the live feeds (`make up`): on a recording, the end-to-end lag is the recorded one.
# Needs curl and jq.
set -eu

prom=${PROMETHEUS_URL:-http://localhost:9090}
window=${WINDOW:-10m}
tab=$(printf '\t')

# query PROMQL [LABEL...]: one line per series, "values of the LABELs<TAB>number", or "-" for
# the labels when none are given.
query() {
	promql=$1
	shift
	curl -fsS --get "$prom/api/v1/query" --data-urlencode "query=$promql" |
		jq -r --arg labels "$*" '.data.result[]
			| [(.metric as $m | [$labels | splits(" ") | select(. != "") | $m[.]] | join(" ") | if . == "" then "-" else . end), .value[1]]
			| @tsv'
}

# row NAME UNIT HISTOGRAM [LABEL...]: a table row of HISTOGRAM's p50 and p99 per series of the
# LABELs.
row() {
	name=$1 unit=$2 hist=$3
	shift 3
	by=$(printf ', %s' "$@")
	p50=$(query "histogram_quantile(0.5, sum by (le$by) (rate(${hist}_bucket[$window])))" "$@")
	p99=$(query "histogram_quantile(0.99, sum by (le$by) (rate(${hist}_bucket[$window])))" "$@")
	printf '%s\n' "$p50" | while IFS="$tab" read -r labels v50; do
		[ -n "$v50" ] || continue
		v99=$(printf '%s\n' "$p99" | awk -F "$tab" -v l="$labels" '$1 == l { print $2 }')
		[ "$labels" = "-" ] && labels="" || labels=", $labels"
		printf '| %s%s | %s | %s |\n' "$name" "$labels" "$(fmt "$v50" "$unit")" "$(fmt "$v99" "$unit")"
	done
}

# fmt SECONDS UNIT: seconds in ms or µs, NaN (no samples) as "n/a".
fmt() {
	case $1 in
	NaN | "") echo "n/a" ;;
	*) awk -v s="$1" -v u="$2" 'BEGIN { if (u == "us") printf "%.0f µs", s * 1e6; else printf "%.1f ms", s * 1e3 }' ;;
	esac
}

curl -fsS "$prom/-/ready" >/dev/null || {
	echo "pipeline-stats: Prometheus is not ready at $prom; start the stack with \`make up\`" >&2
	exit 1
}

echo "Over the last $window:"
echo
echo "| Measure | p50 | p99 |"
echo "|---|--:|--:|"
row "End-to-end lag" ms end_to_end_lag_seconds kind exchange
row "JetStream publish" ms publish_duration_seconds kind
row "Detection per book" us detection_duration_seconds

# The lag is measured against the exchanges' clocks. A host clock behind theirs makes lags
# negative, and a histogram counts those in its first bucket (5 ms), so the quantiles look fine.
# The mean shows it: since the detector started, as rate() reads a falling _sum as a counter reset.
skewed=$(query "sum by (kind, exchange) (end_to_end_lag_seconds_sum) / sum by (kind, exchange) (end_to_end_lag_seconds_count) < 0" kind exchange)
if [ -n "$skewed" ]; then
	echo
	echo "Warning: the mean end-to-end lag is negative, so this host's clock is behind the exchanges' and"
	echo "the lag quantiles above are not meaningful. Sync the clock (on WSL2: \`sudo hwclock -s\` or a"
	echo "WSL restart) and measure again. Mean lag since the detector started:"
	printf '%s\n' "$skewed" | while IFS="$tab" read -r labels v; do
		printf '  %s: %s\n' "$labels" "$(fmt "$v" ms)"
	done
fi
echo
echo "| Throughput (per second) | Value |"
echo "|---|--:|"
query "sum by (exchange) (rate(updates_total[$window]))" exchange | while IFS="$tab" read -r ex v; do
	printf '| Book updates received, %s | %.1f |\n' "$ex" "$v"
done
query "sum by (exchange) (rate(books_published_total[$window]))" exchange | while IFS="$tab" read -r ex v; do
	printf '| Books published (throttled), %s | %.1f |\n' "$ex" "$v"
done
query "sum by (exchange) (rate(trades_total[$window]))" exchange | while IFS="$tab" read -r ex v; do
	printf '| Trades, %s | %.2f |\n' "$ex" "$v"
done
