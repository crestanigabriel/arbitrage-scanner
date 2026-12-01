// Captures the README's images from Grafana: a PNG of each dashboard, and a frame a second of one
// pass of the demo recording (frames/0000.png, …), which scripts/screenshots.sh turns into a GIF.
// Screenshots rather than a video: a video's compression noise changes every pixel of every
// frame, and the GIF grows tenfold.
//
// Runs in the Playwright image, on the compose network, from scripts/screenshots.sh. Reads
// GRAFANA_URL (default http://grafana:3000), OUT_DIR (default /out) and FRAMES (default 50: one
// 48 s pass of the demo).
import { chromium } from "playwright";

const grafana = process.env.GRAFANA_URL ?? "http://grafana:3000";
const out = process.env.OUT_DIR ?? "/out";
const frames = Number(process.env.FRAMES ?? "50");

// Each dashboard at a height that shows all its panels, over a range the replay has filled.
const stills = [
  { uid: "opportunities", from: "now-30m", width: 1600, height: 1250 },
  { uid: "market", from: "now-10m", width: 1600, height: 1290 },
  { uid: "pipeline-health", from: "now-15m", width: 1600, height: 2700 },
];

// The GIF: the dashboard live, at the size it is shown in the README.
const animation = { uid: "market", from: "now-5m", width: 1280, height: 800, refresh: "5s" };

function url({ uid, from, refresh }) {
  const params = new URLSearchParams({ from, to: "now", theme: "dark" });
  if (refresh) params.set("refresh", refresh);
  // kiosk hides Grafana's navigation; it takes no value.
  return `${grafana}/d/${uid}?${params}&kiosk`;
}

// Panels load their queries once the page is idle; give the charts a moment to draw.
async function settle(page) {
  await page.waitForLoadState("networkidle");
  await page.waitForTimeout(2000);
}

const browser = await chromium.launch();
try {
  for (const shot of stills) {
    const page = await browser.newPage({ viewport: { width: shot.width, height: shot.height } });
    await page.goto(url(shot));
    await settle(page);
    await page.screenshot({ path: `${out}/${shot.uid}.png` });
    console.log(`captured ${shot.uid}.png`);
    await page.close();
  }

  const page = await browser.newPage({
    viewport: { width: animation.width, height: animation.height },
  });
  await page.goto(url(animation));
  await settle(page);
  const start = Date.now();
  for (let i = 0; i < frames; i++) {
    const path = `${out}/frames/${String(i).padStart(4, "0")}.png`;
    await page.screenshot({ path });
    // On the second, whatever the screenshot took.
    await page.waitForTimeout(Math.max(0, start + (i + 1) * 1000 - Date.now()));
  }
  console.log(`captured ${frames} frames of ${animation.uid}`);
} finally {
  await browser.close();
}
