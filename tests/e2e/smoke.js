const assert = require("node:assert/strict");
const { chromium } = require("playwright");

const BASE_URL = process.env.CRUCIBLE_URL || "http://127.0.0.1:8080";

async function main() {
  const browser = await chromium.launch({ headless: true });
  const context = await browser.newContext({ viewport: { width: 1440, height: 960 } });
  const page = await context.newPage();

  const pageErrors = [];
  const consoleErrors = [];
  page.on("pageerror", (err) => pageErrors.push(String(err)));
  page.on("console", (msg) => {
    if (msg.type() === "error") {
      consoleErrors.push(msg.text());
    }
  });

  try {
    console.log("1. Navigating to Crucible console:", BASE_URL);
    await page.goto(BASE_URL, { waitUntil: "networkidle" });

    // Verify dual-theme toggle (charcoal <-> paper).
    const initialTheme = await page.evaluate(() => document.documentElement.getAttribute("data-theme"));
    assert.equal(initialTheme, "charcoal", `expected default theme charcoal, got ${initialTheme}`);
    await page.locator("#theme-toggle-btn").click();
    const paperTheme = await page.evaluate(() => document.documentElement.getAttribute("data-theme"));
    assert.equal(paperTheme, "paper", `expected theme paper after toggle, got ${paperTheme}`);
    await page.locator("#theme-toggle-btn").click();
    const backTheme = await page.evaluate(() => document.documentElement.getAttribute("data-theme"));
    assert.equal(backTheme, "charcoal", `expected theme back to charcoal, got ${backTheme}`);
    console.log("   Verified theme toggle (charcoal <-> paper)");

    // Verify Ctrl+K Command Palette opens & Escape closes cleanly.
    await page.keyboard.press("Control+k");
    await page.waitForFunction(() => {
      const el = document.getElementById("cmd-palette-backdrop");
      return el && !el.classList.contains("hidden");
    }, { timeout: 5000 });
    await page.keyboard.press("Escape");
    await page.waitForFunction(() => {
      const el = document.getElementById("cmd-palette-backdrop");
      return el && el.classList.contains("hidden");
    }, { timeout: 5000 });
    console.log("   Verified Ctrl+K Command Palette opens & Escape closes cleanly");

    // Wait for both compose workers (worker-1 and worker-2) and [Crash] chaos controls in fleet header.
    await page.waitForFunction(() => {
      const text = document.getElementById("worker-fleet")?.textContent || "";
      const crashBtns = document.querySelectorAll("[data-crash-worker]").length;
      return text.includes("worker-1") && text.includes("worker-2") && crashBtns >= 2;
    }, { timeout: 20000 });
    console.log("   Verified worker-1 & worker-2 active with [Crash] controls in fleet bar");

    // 2. 1-click Python Eval Diamond DAG -> SVG DAG 4/4 + Gantt Waterfall + Security Spec + Provenance.
    await page.locator('[data-preset="eval"]').click();
    await page.locator("#submit-run-btn").click();
    await page.waitForSelector("#submit-feedback.ok", { timeout: 10000 });
    const evalFeedback = await page.locator("#submit-feedback").textContent();
    console.log("2. Submitted Eval DAG:", evalFeedback.trim());

    await page.waitForFunction(() => {
      const badge = document.getElementById("selected-run-badge")?.textContent || "";
      const cards = document.querySelectorAll(".dag-node-card.state-succeeded").length;
      const artBadges = document.querySelectorAll(".dag-node-card .badge-artifact").length;
      const ganttRows = document.querySelectorAll("#gantt-chart .gantt-row").length;
      const execSegs = document.querySelectorAll("#gantt-chart .gantt-seg.seg-exec").length;
      return badge.includes("succeeded") && cards === 4 && artBadges === 4 && ganttRows === 4 && execSegs === 4;
    }, { timeout: 45000 });
    console.log("   Verified SVG DAG (4/4 succeeded + 4 sha256 badges) & Gantt Waterfall (4 rows + segments)");

    // Click Gantt waterfall row for aggregate_verdict -> synchronizes DAG selection + inspector.
    await page.locator("#gantt-chart .gantt-row", { hasText: "aggregate_verdict" }).click();
    await page.waitForFunction(() => {
      const selectedDag = document.querySelector(".dag-node-card.selected")?.textContent || "";
      const logs = document.getElementById("log-terminal")?.textContent || "";
      return selectedDag.includes("aggregate_verdict") && logs.includes("FINAL_VERDICT winner=model_beta");
    }, { timeout: 15000 });

    await page.waitForFunction(() => {
      const timingText = document.getElementById("task-timing-bar")?.textContent || "";
      const timingVisible = !document.getElementById("task-timing-bar")?.classList.contains("hidden");
      const secText = document.getElementById("task-security-spec")?.textContent || "";
      const secVisible = !document.getElementById("task-security-spec")?.classList.contains("hidden");
      const hashBadge = document.getElementById("artifact-hash-badge")?.textContent || "";
      const provText = document.getElementById("artifact-provenance")?.textContent || "";
      const payloadText = document.getElementById("artifact-payload")?.textContent || "";
      const copyVisible = !document.getElementById("copy-artifact-btn")?.classList.contains("hidden");
      return (
        timingVisible &&
        timingText.includes("Queue:") &&
        timingText.includes("Boot:") &&
        timingText.includes("Exec:") &&
        timingText.includes("Total:") &&
        secVisible &&
        secText.includes("NET: NONE") &&
        secText.includes("READ-ONLY") &&
        secText.includes("MiB (NO-SWAP)") &&
        secText.includes("PIDS:") &&
        hashBadge.startsWith("sha256:") &&
        provText.includes("eval_model_alpha") &&
        provText.includes("eval_model_beta") &&
        payloadText.includes('"winner": "model_beta"') &&
        copyVisible
      );
    }, { timeout: 15000 });
    console.log("   Verified Gantt click sync, Security Spec strip, Timing pills & Artifact Provenance");

    // 3. 1-click Adversarial Sandbox Suite -> OOM 137 / fork contained / TRUNCATED / network blocked.
    await page.locator('[data-preset="adversarial"]').click();
    await page.locator("#submit-run-btn").click();
    await page.waitForSelector("#submit-feedback.ok", { timeout: 10000 });

    await page.waitForFunction(() => {
      const badge = document.getElementById("selected-run-badge")?.textContent || "";
      return badge.includes("failed");
    }, { timeout: 45000 });

    await page.waitForFunction(() => {
      const svg = document.getElementById("dag-svg");
      if (!svg) return false;
      const nodes = Array.from(svg.querySelectorAll(".dag-node-card"));
      if (nodes.length !== 4) return false;
      const byKey = (k) => nodes.find((n) => n.textContent.includes(k));
      const oom = byKey("oom_bomb");
      const fork = byKey("fork_bomb");
      const flood = byKey("stdout_flood");
      const net = byKey("network_exfil");
      return (
        oom?.textContent.includes("exit=137") &&
        fork?.classList.contains("state-dead_letter") &&
        flood?.textContent.includes("TRUNCATED") &&
        net?.classList.contains("state-dead_letter")
      );
    }, { timeout: 20000 });
    console.log("3. Verified Adversarial Suite badges (OOM 137, fork dead_letter, TRUNCATED, network dead_letter)");

    await page.locator(".dag-node-card", { hasText: "oom_bomb" }).click();
    await page.waitForFunction(() => {
      const diag = document.getElementById("task-diagnostic-banner");
      const timing = document.getElementById("task-timing-bar");
      const sec = document.getElementById("task-security-spec");
      return (
        diag &&
        !diag.classList.contains("hidden") &&
        diag.textContent.includes("OOM_KILLED") &&
        timing &&
        !timing.classList.contains("hidden") &&
        timing.textContent.includes("Exec:") &&
        sec &&
        sec.textContent.includes("32 MiB (NO-SWAP)")
      );
    }, { timeout: 15000 });
    console.log("   Verified OOM_KILLED diagnostic banner, timing pills & 32 MiB security spec on oom_bomb");

    // 4. 1-click DLQ Replay Demo -> dead_letter + failed cascade -> Replay DLQ increments attempt/epoch.
    await page.locator('[data-preset="dlq"]').click();
    await page.locator("#submit-run-btn").click();
    await page.waitForSelector("#submit-feedback.ok", { timeout: 10000 });

    await page.waitForFunction(() => {
      const svg = document.getElementById("dag-svg");
      const badge = document.getElementById("selected-run-badge")?.textContent || "";
      if (!svg || !badge.includes("failed")) return false;
      const root = Array.from(svg.querySelectorAll(".dag-node-card")).find((n) =>
        n.textContent.includes("flaky_root")
      );
      const child = Array.from(svg.querySelectorAll(".dag-node-card")).find((n) =>
        n.textContent.includes("downstream_eval")
      );
      return (
        root?.classList.contains("state-dead_letter") &&
        root?.textContent.includes("Replay DLQ") &&
        child?.classList.contains("state-failed")
      );
    }, { timeout: 30000 });
    console.log("4. Verified DLQ initial failure + downstream cascade");

    await page.locator(".btn-replay").click();

    await page.waitForFunction(() => {
      const svg = document.getElementById("dag-svg");
      if (!svg) return false;
      const root = Array.from(svg.querySelectorAll(".dag-node-card")).find((n) =>
        n.textContent.includes("flaky_root")
      );
      if (!root) return false;
      const txt = root.textContent;
      const epMatch = txt.match(/ep:(\d+)/);
      const attMatch = txt.match(/att:(\d+)\/(\d+)/);
      return (
        epMatch &&
        Number(epMatch[1]) >= 2 &&
        attMatch &&
        Number(attMatch[2]) >= 2 &&
        root.classList.contains("state-dead_letter")
      );
    }, { timeout: 30000 });
    console.log("   Verified Replay DLQ incremented lease_epoch & max_attempts/attempt cleanly");

    // 5. 1-click Cancel Demo (15s) -> wait until running -> click [ Cancel Run ] -> verify CANCELLED cleanly.
    await page.locator('[data-preset="cancel"]').click();
    await page.locator("#submit-run-btn").click();
    await page.waitForSelector("#submit-feedback.ok", { timeout: 10000 });

    await page.waitForFunction(() => {
      const badge = document.getElementById("selected-run-badge")?.textContent || "";
      const cancelBtn = document.getElementById("cancel-run-btn");
      const stageA = Array.from(document.querySelectorAll(".dag-node-card")).find((n) =>
        n.textContent.includes("slow_stage_a")
      );
      return (
        badge.includes("running") &&
        cancelBtn &&
        !cancelBtn.classList.contains("hidden") &&
        stageA?.classList.contains("state-running")
      );
    }, { timeout: 20000 });
    console.log("5. Cancel Demo running; [ Cancel Run ] button visible");

    await page.locator(".dag-node-card", { hasText: "slow_stage_a" }).click();
    await page.waitForFunction(() => {
      const logs = document.getElementById("log-terminal")?.textContent || "";
      return logs.includes("[stage_a] progress tick 1/15");
    }, { timeout: 15000 });

    await page.locator("#cancel-run-btn").click();

    await page.waitForFunction(() => {
      const badge = document.getElementById("selected-run-badge")?.textContent || "";
      const cancelBtn = document.getElementById("cancel-run-btn");
      const cancelledCards = document.querySelectorAll(".dag-node-card.state-cancelled").length;
      const sseStatus = document.getElementById("sse-status")?.textContent || "";
      return (
        badge.includes("cancelled") &&
        cancelBtn?.classList.contains("hidden") &&
        cancelledCards === 3 &&
        sseStatus.includes("cancelled")
      );
    }, { timeout: 15000 });
    console.log("   Verified live run cancellation -> CANCELLED (3/3 DAG nodes, SSE done, button hidden)");

    assert.equal(pageErrors.length, 0, `Unexpected pageerror(s): ${pageErrors.join("; ")}`);
    assert.equal(consoleErrors.length, 0, `Unexpected console error(s): ${consoleErrors.join("; ")}`);
    console.log("ALL PLAYWRIGHT E2E CHECKS PASSED WITH 0 PAGE/CONSOLE ERRORS!");
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
