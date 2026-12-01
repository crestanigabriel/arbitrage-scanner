#!/bin/sh
# Usage: screenshots.sh
#
# Captures the README's images into docs/images: a PNG of each Grafana dashboard and demo.gif,
# one 48 s pass of the demo recording on the Market dashboard.
#
# It starts the local stack on the demo recording (`make up-replay`), so a live stack switches to
# replay, and waits until the ingestor has run for MIN_UPTIME seconds (default 600), so the
# charts' time ranges are full. A stack that was not running is stopped again at the end.
# Playwright and ffmpeg run in containers, at pinned versions: nothing to install but Docker.
set -eu

cd "$(dirname "$0")/.."
playwright_version=1.65.1
ffmpeg_image=jrottenberg/ffmpeg:9.0.3-alpine320
compose="docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.replay.yml"
min_uptime=${MIN_UPTIME:-600}
out=docs/images

was_up=$($compose ps -q --status running grafana)
work=$(mktemp -d)
cleanup() {
	rm -rf "$work"
	if [ -z "$was_up" ]; then
		$compose down
	fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

REPLAY=demo.ndjson REPLAY_SPEED=1 $compose up -d --wait --build

# Docker can restart a container with its bind mounts empty (seen on WSL2 after Docker Desktop
# restarts): Grafana then has no dashboards.
dashboards=$($compose exec -T grafana wget -qO- 'http://localhost:3000/api/search?type=dash-db' | grep -o '"uid"' | wc -l)
if [ "$dashboards" -lt 3 ]; then
	echo "screenshots: Grafana has $dashboards dashboards, not 3: its bind mounts may be empty." >&2
	echo "screenshots: recreate it with: $compose up -d --force-recreate grafana loki alloy" >&2
	exit 1
fi

# Uptime computed by the database, so the date arithmetic is portable.
started=$(docker inspect -f '{{.State.StartedAt}}' "$($compose ps -q ingestor)")
uptime() {
	$compose exec -T timescale psql -U arbscanner -d arbscanner -tA \
		-c "SELECT extract(epoch FROM now() - timestamptz '$started')::int"
}
while [ "$(uptime)" -lt "$min_uptime" ]; do
	echo "screenshots: the replay has run for $(uptime) s; waiting for $min_uptime s"
	sleep 30
done

network=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' "$($compose ps -q grafana)")
mkdir -p "$work/app" "$work/frames"
cp scripts/screenshots/capture.mjs "$work/app/"
docker run --rm --network "$network" --user "$(id -u):$(id -g)" \
	-e HOME=/tmp -e PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 -e OUT_DIR=/work \
	-v "$work:/work" -w /work/app \
	"mcr.microsoft.com/playwright:v$playwright_version-noble" \
	sh -c "npm install --silent --no-audit --no-fund playwright@$playwright_version && node capture.mjs"

# A frame a second, played at twice the speed, with one palette for all the frames.
docker run --rm --user "$(id -u):$(id -g)" -v "$work:/work" "$ffmpeg_image" \
	-hide_banner -loglevel error -framerate 2 -i /work/frames/%04d.png \
	-vf 'split[a][b];[a]palettegen=max_colors=64:stats_mode=full[p];[b][p]paletteuse=dither=none:diff_mode=rectangle' \
	-loop 0 /work/demo.gif

mkdir -p "$out"
cp "$work"/*.png "$work/demo.gif" "$out/"
ls -l "$out"
