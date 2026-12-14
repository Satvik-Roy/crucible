const PRESETS = {
  eval: {
    name: "python-eval-diamond-dag",
    tasks: [
      {
        key: "generate_benchmark_suite",
        name: "Generate Eval Benchmark Suite",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import json\nsuite = {\n  'task': 'merge_intervals',\n  'test_cases': [\n    {'input': [[1, 3], [2, 6], [8, 10]], 'expected': [[1, 6], [8, 10]]},\n    {'input': [[5, 7], [1, 6]], 'expected': [[1, 7]]},\n    {'input': [[1, 10], [2, 5]], 'expected': [[1, 10]]},\n    {'input': [], 'expected': []}\n  ],\n  'candidates': {\n    'model_alpha': 'def solve(ivs):\\n  if not ivs: return []\\n  out=[ivs[0][:]]\\n  for s,e in ivs[1:]:\\n    if s<=out[-1][1]: out[-1][1]=e\\n    else: out.append([s,e])\\n  return out',\n    'model_beta': 'def solve(ivs):\\n  out=[]\\n  for s,e in sorted(ivs):\\n    if not out or s>out[-1][1]: out.append([s,e])\\n    else: out[-1][1]=max(out[-1][1],e)\\n  return out'\n  }\n}\nprint(f\"[gen] prepared {len(suite['test_cases'])} eval cases for 2 candidate models\")\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps(suite))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2,
        network_disabled: true
      },
      {
        key: "eval_model_alpha",
        name: "Evaluate Candidate Model Alpha",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["generate_benchmark_suite"],
        command: [
          "python3",
          "-c",
          "import json, os\ninp = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])['generate_benchmark_suite']\nns = {}\nexec(inp['candidates']['model_alpha'], ns)\nfn = ns['solve']\npassed = 0\nfailures = []\nfor i, tc in enumerate(inp['test_cases']):\n  got = fn([list(x) for x in tc['input']])\n  if got == tc['expected']:\n    passed += 1\n  else:\n    failures.append({'case': i, 'got': got, 'expected': tc['expected']})\ntotal = len(inp['test_cases'])\nscore = passed / total\nprint(f\"[eval] model=model_alpha passed={passed}/{total} pass_rate={score:.2f}\")\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'model': 'model_alpha', 'passed': passed, 'total': total, 'pass_rate': score, 'failures': failures}))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2,
        network_disabled: true
      },
      {
        key: "eval_model_beta",
        name: "Evaluate Candidate Model Beta",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["generate_benchmark_suite"],
        command: [
          "python3",
          "-c",
          "import json, os\ninp = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])['generate_benchmark_suite']\nns = {}\nexec(inp['candidates']['model_beta'], ns)\nfn = ns['solve']\npassed = 0\nfailures = []\nfor i, tc in enumerate(inp['test_cases']):\n  got = fn([list(x) for x in tc['input']])\n  if got == tc['expected']:\n    passed += 1\n  else:\n    failures.append({'case': i, 'got': got, 'expected': tc['expected']})\ntotal = len(inp['test_cases'])\nscore = passed / total\nprint(f\"[eval] model=model_beta passed={passed}/{total} pass_rate={score:.2f}\")\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'model': 'model_beta', 'passed': passed, 'total': total, 'pass_rate': score, 'failures': failures}))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2,
        network_disabled: true
      },
      {
        key: "aggregate_verdict",
        name: "Aggregate Eval Verdict",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["eval_model_alpha", "eval_model_beta"],
        command: [
          "python3",
          "-c",
          "import json, os\ninputs = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])\nprov = json.loads(os.environ['CRUCIBLE_INPUT_PROVENANCE_JSON'])\na = inputs['eval_model_alpha']\nb = inputs['eval_model_beta']\nwinner = max([a, b], key=lambda r: (r['pass_rate'], r['model']))['model']\nhashes = {p['parent_task_key']: p['sha256_hex'] for p in prov}\nprint(f\"FINAL_VERDICT winner={winner} alpha={a['pass_rate']:.2f} beta={b['pass_rate']:.2f}\")\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'winner': winner, 'scores': {'model_alpha': a['pass_rate'], 'model_beta': b['pass_rate']}, 'parent_hashes': hashes}))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2,
        network_disabled: true
      }
    ]
  },
  adversarial: {
    name: "adversarial-sandbox-suite",
    tasks: [
      {
        key: "oom_bomb",
        name: "OOM Bomb (32MB)",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: ["python3", "-c", "x = bytearray(64 * 1024 * 1024); print(len(x))"],
        cpu_millicores: 500,
        memory_mb: 32,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 1
      },
      {
        key: "fork_bomb",
        name: "Fork Bomb (PIDs=16)",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import os, time\nfor _ in range(64):\n    pid = os.fork()\n    if pid == 0:\n        time.sleep(5)\n        os._exit(0)"
        ],
        cpu_millicores: 500,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 4,
        max_attempts: 1
      },
      {
        key: "stdout_flood",
        name: "2 MiB Stdout + NUL Flood",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import sys; sys.stdout.buffer.write(b'A\\x00' * (1024 * 1024)); sys.stdout.buffer.flush()"
        ],
        cpu_millicores: 500,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 1
      },
      {
        key: "network_exfil",
        name: "Blocked Network Exfil",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import socket; socket.create_connection(('1.1.1.1', 80), timeout=2)"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 10,
        max_attempts: 1,
        network_disabled: true
      }
    ]
  },
  dlq: {
    name: "dlq-replay-demo",
    tasks: [
      {
        key: "flaky_root",
        name: "Deterministic Fail Root",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import sys; print('attempt failing deliberately', file=sys.stderr); sys.exit(2)"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 10,
        max_attempts: 1
      },
      {
        key: "downstream_eval",
        name: "Downstream Eval",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["flaky_root"],
        command: ["python3", "-c", "print('downstream recovered!')"],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 10,
        max_attempts: 1
      }
    ]
  },
  cancel: {
    name: "cancel-demo-pipeline",
    tasks: [
      {
        key: "slow_stage_a",
        name: "Slow Stage A (15s)",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-u",
          "-c",
          "import time\nfor i in range(1, 16):\n  print(f'[stage_a] progress tick {i}/15', flush=True)\n  time.sleep(1)\nprint('__CRUCIBLE_ARTIFACT__={\"stage\":\"a\",\"ticks\":15}')"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 30,
        max_attempts: 1,
        network_disabled: true
      },
      {
        key: "slow_stage_b",
        name: "Slow Stage B (10s)",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["slow_stage_a"],
        command: [
          "python3",
          "-u",
          "-c",
          "import time\nfor i in range(1, 11):\n  print(f'[stage_b] step {i}/10', flush=True)\n  time.sleep(1)\nprint('__CRUCIBLE_ARTIFACT__={\"stage\":\"b\",\"steps\":10}')"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 25,
        max_attempts: 1,
        network_disabled: true
      },
      {
        key: "final_summary",
        name: "Final Summary",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["slow_stage_b"],
        command: ["python3", "-c", "print('[summary] pipeline complete')"],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 15,
        max_attempts: 1,
        network_disabled: true
      }
    ]
  },
  chaos: {
    name: "chaos-failover-pipeline",
    tasks: [
      {
        key: "stage_prepare",
        name: "Prepare Failover Payload (2s)",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-u",
          "-c",
          "import json, time\nprint('[prepare] generating dataset seed', flush=True)\ntime.sleep(2)\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'seed': 'failover-v1', 'items': 42}))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 20,
        max_attempts: 3,
        network_disabled: true
      },
      {
        key: "stage_resilient_eval",
        name: "Resilient Eval (8s)",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["stage_prepare"],
        command: [
          "python3",
          "-u",
          "-c",
          "import json, os, time\np = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])['stage_prepare']\nfor i in range(1, 9):\n  print(f'[resilient] seed={p[\"seed\"]} progress {i}/8', flush=True)\n  time.sleep(1)\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'seed': p['seed'], 'evaluated': p['items'], 'status': 'ok'}))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 25,
        max_attempts: 3,
        network_disabled: true
      },
      {
        key: "stage_finalize",
        name: "Finalize Failover Result (1s)",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["stage_resilient_eval"],
        command: [
          "python3",
          "-u",
          "-c",
          "import json, os, time\nr = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])['stage_resilient_eval']\ntime.sleep(1)\nprint(f\"[finalize] seed={r['seed']} evaluated={r['evaluated']} status={r['status']}\", flush=True)"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 16,
        timeout_seconds: 15,
        max_attempts: 3,
        network_disabled: true
      }
    ]
  }
};

let selectedRunId = null;
let selectedTaskId = null;
let activeEventSource = null;
let latestSelectedRun = null;
let latestRunsList = [];
let latestWorkers = [];
let chaosEnabled = false;
let currentArtifactJson = "";
let cmdFilteredActions = [];
let cmdActiveIdx = 0;

const dagTextarea = document.getElementById("dag-json");
const idemInput = document.getElementById("idempotency-key");
const submitFeedback = document.getElementById("submit-feedback");
const runsListEl = document.getElementById("runs-list");
const statusFilterEl = document.getElementById("status-filter");
const dagSvgEl = document.getElementById("dag-svg");
const ganttChartEl = document.getElementById("gantt-chart");
const ganttSpanEl = document.getElementById("gantt-span");
const logTerminalEl = document.getElementById("log-terminal");
const sseStatusEl = document.getElementById("sse-status");
const artifactMetaEl = document.getElementById("artifact-meta");
const artifactHashBadgeEl = document.getElementById("artifact-hash-badge");
const artifactProvenanceEl = document.getElementById("artifact-provenance");
const artifactPayloadEl = document.getElementById("artifact-payload");
const copyArtifactBtnEl = document.getElementById("copy-artifact-btn");
const cancelRunBtnEl = document.getElementById("cancel-run-btn");
const taskTimingBarEl = document.getElementById("task-timing-bar");
const taskSecuritySpecEl = document.getElementById("task-security-spec");
const taskDiagnosticBannerEl = document.getElementById("task-diagnostic-banner");
const themeToggleBtnEl = document.getElementById("theme-toggle-btn");
const cmdPaletteBtnEl = document.getElementById("cmd-palette-btn");
const cmdBackdropEl = document.getElementById("cmd-palette-backdrop");
const cmdInputEl = document.getElementById("cmd-palette-input");
const cmdListEl = document.getElementById("cmd-palette-list");

function applyTheme(theme) {
  const next = theme === "paper" ? "paper" : "charcoal";
  document.documentElement.setAttribute("data-theme", next);
  try {
    localStorage.setItem("crucible-theme", next);
  } catch {
    // Ignore storage restriction.
  }
  themeToggleBtnEl.textContent = next === "paper"
    ? "[THEME: WARM PAPER | CHARCOAL]"
    : "[THEME: CHARCOAL | WARM PAPER]";
}

function toggleTheme() {
  const cur = document.documentElement.getAttribute("data-theme") || "charcoal";
  applyTheme(cur === "charcoal" ? "paper" : "charcoal");
}

function setPreset(key) {
  dagTextarea.value = JSON.stringify(PRESETS[key], null, 2);
}

function showFeedback(ok, msg) {
  submitFeedback.textContent = msg;
  submitFeedback.className = "feedback " + (ok ? "ok" : "err");
}

function escapeHtml(str) {
  return String(str)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function parseIsoMs(iso) {
  if (!iso) return null;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : null;
}

function clearArtifactPanel() {
  currentArtifactJson = "";
  copyArtifactBtnEl.classList.add("hidden");
  artifactMetaEl.textContent = "No task selected.";
  artifactHashBadgeEl.textContent = "none";
  artifactHashBadgeEl.className = "badge badge-idle";
  artifactProvenanceEl.innerHTML = '<div class="muted small">Direct parent artifact hashes &amp; epochs appear here.</div>';
  artifactPayloadEl.textContent = "";
  artifactPayloadEl.classList.add("hidden");
}

function clearTaskInsights() {
  taskTimingBarEl.innerHTML = "";
  taskTimingBarEl.classList.add("hidden");
  taskSecuritySpecEl.innerHTML = "";
  taskSecuritySpecEl.classList.add("hidden");
  taskDiagnosticBannerEl.innerHTML = "";
  taskDiagnosticBannerEl.className = "diag-banner hidden";
}

function renderTaskInsights(taskObj) {
  if (!taskObj) {
    clearTaskInsights();
    return;
  }

  const tm = taskObj.timing;
  if (tm && (tm.queue_wait_ms !== undefined || tm.sandbox_boot_ms !== undefined || tm.execution_ms !== undefined || tm.total_ms !== undefined)) {
    const parts = [];
    if (tm.queue_wait_ms !== undefined) parts.push(`<span class="spec-pill"><strong>Queue:</strong> ${tm.queue_wait_ms} ms</span>`);
    if (tm.sandbox_boot_ms !== undefined) parts.push(`<span class="spec-pill"><strong>Boot:</strong> ${tm.sandbox_boot_ms} ms</span>`);
    if (tm.execution_ms !== undefined) parts.push(`<span class="spec-pill"><strong>Exec:</strong> ${tm.execution_ms} ms</span>`);
    if (tm.total_ms !== undefined) parts.push(`<span class="spec-pill"><strong>Total:</strong> ${tm.total_ms} ms</span>`);
    taskTimingBarEl.innerHTML = parts.join("");
    taskTimingBarEl.classList.remove("hidden");
  } else {
    taskTimingBarEl.innerHTML = "";
    taskTimingBarEl.classList.add("hidden");
  }

  const rtUpper = String(taskObj.runtime || "docker").toUpperCase();
  const netSpec = taskObj.network_disabled ? "NONE" : "BRIDGE";
  const rootfsSpec = taskObj.runtime === "docker" ? "READ-ONLY (/tmp 32m)" : "HOST-PGID";
  const capSpec = taskObj.runtime === "docker" ? "ALL-DROPPED + NO-NEW-PRIVS" : "SET-PGID";
  taskSecuritySpecEl.innerHTML = [
    `<span class="spec-pill spec-pill-sec"><strong>RUNTIME:</strong> ${escapeHtml(rtUpper)}</span>`,
    `<span class="spec-pill"><strong>IMG:</strong> ${escapeHtml(taskObj.image || "local")}</span>`,
    `<span class="spec-pill"><strong>CPU:</strong> ${taskObj.cpu_millicores}m</span>`,
    `<span class="spec-pill"><strong>RAM:</strong> ${taskObj.memory_mb} MiB (NO-SWAP)</span>`,
    `<span class="spec-pill"><strong>PIDS:</strong> ${taskObj.pids_limit}</span>`,
    `<span class="spec-pill ${taskObj.network_disabled ? "spec-pill-sec" : "spec-pill-warn"}"><strong>NET:</strong> ${netSpec}</span>`,
    `<span class="spec-pill spec-pill-sec"><strong>ROOTFS:</strong> ${rootfsSpec}</span>`,
    `<span class="spec-pill"><strong>CAPS:</strong> ${capSpec}</span>`
  ].join("");
  taskSecuritySpecEl.classList.remove("hidden");

  const diag = taskObj.diagnostic;
  if (diag) {
    const sevClass = diag.severity === "error" || diag.severity === "warning" || diag.severity === "info"
      ? `diag-${diag.severity}`
      : "diag-info";
    taskDiagnosticBannerEl.className = `diag-banner ${sevClass}`;
    taskDiagnosticBannerEl.innerHTML =
      `<strong>[${escapeHtml(diag.code)}] ${escapeHtml(diag.title)}</strong> — ${escapeHtml(diag.summary)}`;
  } else {
    taskDiagnosticBannerEl.innerHTML = "";
    taskDiagnosticBannerEl.className = "diag-banner hidden";
  }
}

async function apiFetch(url, opts = {}) {
  const resp = await fetch(url, opts);
  const text = await resp.text();
  let data = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { raw: text };
    }
  }
  if (!resp.ok) {
    const errMsg = data?.error?.message || resp.statusText;
    throw new Error(`${resp.status}: ${errMsg}`);
  }
  return { status: resp.status, data };
}

async function submitRun() {
  let payload;
  try {
    payload = JSON.parse(dagTextarea.value);
  } catch (e) {
    showFeedback(false, "Invalid JSON: " + e.message);
    return;
  }

  const headers = { "Content-Type": "application/json" };
  const idem = idemInput.value.trim();
  if (idem) {
    headers["Idempotency-Key"] = idem;
  }

  try {
    const { status, data } = await apiFetch("/v1/runs", {
      method: "POST",
      headers,
      body: JSON.stringify(payload)
    });
    showFeedback(true, `${status === 201 ? "Created" : "Replayed"} run ${data.id}`);
    selectedRunId = data.id;
    selectedTaskId = null;
    closeLogStream();
    clearArtifactPanel();
    clearTaskInsights();
    await Promise.all([refreshRuns(), refreshSelectedRun()]);
  } catch (e) {
    showFeedback(false, e.message);
  }
}

async function replayTask(taskId) {
  try {
    await apiFetch(`/v1/tasks/${taskId}/replay`, { method: "POST" });
    await Promise.all([refreshRuns(), refreshSelectedRun()]);
    if (selectedTaskId === taskId) {
      openLogStream(taskId);
    }
  } catch (e) {
    showFeedback(false, "Replay failed: " + e.message);
  }
}

async function cancelSelectedRun() {
  if (!selectedRunId) return;
  try {
    const { data } = await apiFetch(`/v1/runs/${selectedRunId}/cancel`, { method: "POST" });
    const note = data.already_cancelled
      ? `Run ${data.run_id} was already cancelled`
      : `Cancelled run ${data.run_id} (${data.cancelled_tasks} task${data.cancelled_tasks === 1 ? "" : "s"} cancelled)`;
    showFeedback(true, note);
    await Promise.all([refreshMetricsAndWorkers(), refreshRuns(), refreshSelectedRun()]);
  } catch (e) {
    showFeedback(false, "Cancel failed: " + e.message);
  }
}

async function crashWorker(workerId) {
  try {
    await apiFetch(`/v1/chaos/workers/${encodeURIComponent(workerId)}/crash`, { method: "POST" });
    showFeedback(true, `Triggered chaos crash on ${workerId} — watching reaper failover...`);
    await Promise.all([refreshMetricsAndWorkers(), refreshRuns(), refreshSelectedRun()]);
  } catch (e) {
    showFeedback(false, `Crash trigger failed on ${workerId}: ${e.message}`);
  }
}

function selectRun(runId) {
  selectedRunId = runId;
  selectedTaskId = null;
  closeLogStream();
  clearArtifactPanel();
  clearTaskInsights();
  refreshRuns();
  refreshSelectedRun();
}

function selectTask(taskId, taskObj, run) {
  if (!taskObj && run) {
    taskObj = (run.tasks || []).find((t) => t.id === taskId);
  }
  if (selectedTaskId !== taskId) {
    selectedTaskId = taskId;
    if (run) {
      renderDAG(run);
      renderGanttWaterfall(run);
    }
    openLogStream(taskId, taskObj);
  }
  renderTaskInsights(taskObj);
  refreshSelectedTaskArtifact(taskId, taskObj, latestSelectedRun || run);
}

async function refreshMetricsAndWorkers() {
  try {
    const [{ data: m }, { data: wData }] = await Promise.all([
      apiFetch("/metrics"),
      apiFetch("/v1/workers")
    ]);

    chaosEnabled = Boolean(m.chaos_enabled);
    document.getElementById("m-runs-running").textContent = (m.runs_by_status?.running || 0) + (m.runs_by_status?.pending || 0);
    document.getElementById("m-runs-succeeded").textContent = m.runs_by_status?.succeeded || 0;
    document.getElementById("m-runs-failed").textContent = m.runs_by_status?.failed || 0;
    document.getElementById("m-runs-cancelled").textContent = m.runs_by_status?.cancelled || 0;
    document.getElementById("m-tasks-running").textContent = m.tasks_by_state?.running || 0;
    document.getElementById("m-workers").textContent = m.active_workers || 0;
    document.getElementById("m-reaped").textContent = m.reaped_leases_total || 0;

    const fleetEl = document.getElementById("worker-fleet");
    latestWorkers = wData.workers || [];
    if (latestWorkers.length === 0) {
      fleetEl.innerHTML = '<span class="muted">No active workers connected.</span>';
    } else {
      fleetEl.innerHTML = latestWorkers.map((w) => {
        const crashBtn = chaosEnabled
          ? `<button class="btn-crash" type="button" data-crash-worker="${escapeHtml(w.id)}" title="Simulate abrupt worker crash (ENABLE_CHAOS_API)">[⚡ CRASH]</button>`
          : "";
        return `<span class="worker-chip"><span class="dot"></span>${escapeHtml(w.id)} (${escapeHtml(w.runtime)} · c=${w.concurrency})${crashBtn}</span>`;
      }).join("");
      fleetEl.querySelectorAll("[data-crash-worker]").forEach((btn) => {
        btn.addEventListener("click", () => crashWorker(btn.dataset.crashWorker));
      });
    }
  } catch {
    // Transient polling errors ignored until next tick.
  }
}

async function refreshRuns() {
  try {
    const status = statusFilterEl.value;
    const qs = new URLSearchParams({ limit: "30" });
    if (status) qs.set("status", status);
    const { data } = await apiFetch("/v1/runs?" + qs.toString());
    const runs = data.runs || [];
    latestRunsList = runs;

    if (!selectedRunId && runs.length > 0) {
      selectedRunId = runs[0].id;
    }

    if (runs.length === 0) {
      runsListEl.innerHTML = '<div class="muted">No matching runs.</div>';
      return;
    }

    runsListEl.innerHTML = runs.map((r) => {
      const sum = r.task_summary || { total: 0, succeeded: 0, failed: 0, dead_letter: 0, cancelled: 0 };
      const activeClass = r.id === selectedRunId ? "active" : "";
      const cancPart = sum.cancelled ? ` · ${sum.cancelled} canc` : "";
      return `
        <div class="run-card ${activeClass}" data-run-id="${r.id}">
          <div class="run-card-top">
            <span class="run-name">${escapeHtml(r.name)}</span>
            <span class="badge badge-${escapeHtml(r.status)}">${escapeHtml(r.status)}</span>
          </div>
          <div class="run-card-meta">
            <span>${escapeHtml(r.id.slice(0, 8))}</span>
            <span>${sum.succeeded}/${sum.total} ok · ${sum.dead_letter} dlq${cancPart}</span>
          </div>
        </div>
      `;
    }).join("");

    runsListEl.querySelectorAll(".run-card").forEach((card) => {
      card.addEventListener("click", () => selectRun(card.dataset.runId));
    });
  } catch {
    // Ignore transient errors.
  }
}

async function refreshSelectedRun() {
  if (!selectedRunId) return;
  try {
    const { data: run } = await apiFetch(`/v1/runs/${selectedRunId}`);
    latestSelectedRun = run;
    document.getElementById("selected-run-title").textContent = run.name;
    document.getElementById("selected-run-meta").textContent =
      `ID: ${run.id} · TASKS: ${(run.tasks || []).length} · EDGES: ${(run.edges || []).length} · ARTIFACTS: ${(run.artifacts || []).length}`;
    document.getElementById("selected-run-badge").innerHTML =
      `<span class="badge badge-${escapeHtml(run.status)}">${escapeHtml(run.status)}</span>`;
    cancelRunBtnEl.classList.toggle("hidden", run.status !== "running");

    renderDAG(run);
    renderGanttWaterfall(run);

    if (selectedTaskId) {
      const taskObj = (run.tasks || []).find((t) => t.id === selectedTaskId);
      if (taskObj) {
        renderTaskInsights(taskObj);
        await refreshSelectedTaskArtifact(selectedTaskId, taskObj, run);
      }
    }
  } catch {
    // Ignore transient errors.
  }
}

async function refreshSelectedTaskArtifact(taskId, taskObj, run) {
  const artifactsByTask = new Map((run?.artifacts || []).map((a) => [a.task_id, a]));
  const parentIds = (run?.edges || [])
    .filter((e) => e.child_task_id === taskId)
    .map((e) => e.parent_task_id);
  const hasAnyArtifact = artifactsByTask.has(taskId) || parentIds.some((pid) => artifactsByTask.has(pid));

  if (!hasAnyArtifact) {
    currentArtifactJson = "";
    copyArtifactBtnEl.classList.add("hidden");
    artifactMetaEl.textContent = `${taskObj?.task_key || taskId} · no artifact committed`;
    artifactHashBadgeEl.textContent = "none";
    artifactHashBadgeEl.className = "badge badge-idle";
    artifactProvenanceEl.innerHTML = '<div class="muted small">No artifact or parent provenance recorded for this task.</div>';
    artifactPayloadEl.textContent = "";
    artifactPayloadEl.classList.add("hidden");
    return;
  }

  try {
    const { data: detail } = await apiFetch(`/v1/tasks/${taskId}/artifact`);
    if (selectedTaskId !== taskId) return;

    if (detail.artifact) {
      artifactHashBadgeEl.textContent = `sha256:${detail.artifact.sha256_hex.slice(0, 12)}`;
      artifactHashBadgeEl.className = "badge badge-artifact";
      artifactHashBadgeEl.title = detail.artifact.sha256_hex;
      artifactMetaEl.textContent =
        `${detail.task_key} · attempt ${detail.artifact.attempt} · epoch ${detail.artifact.lease_epoch} · ${detail.artifact.size_bytes} B`;
      currentArtifactJson = JSON.stringify(detail.artifact.payload, null, 2);
      artifactPayloadEl.textContent = currentArtifactJson;
      artifactPayloadEl.classList.remove("hidden");
      copyArtifactBtnEl.classList.remove("hidden");
    } else {
      currentArtifactJson = "";
      copyArtifactBtnEl.classList.add("hidden");
      artifactHashBadgeEl.textContent = "no output";
      artifactHashBadgeEl.className = "badge badge-idle";
      artifactMetaEl.textContent = `${detail.task_key} · consumed upstream inputs only`;
      artifactPayloadEl.textContent = "";
      artifactPayloadEl.classList.add("hidden");
    }

    const consumed = detail.consumed_inputs || [];
    if (consumed.length === 0) {
      artifactProvenanceEl.innerHTML = '<div class="muted small">Root task · no parent artifact inputs consumed.</div>';
    } else {
      artifactProvenanceEl.innerHTML = consumed.map((c) => `
        <div class="prov-chip" title="sha256:${escapeHtml(c.sha256_hex)}">
          <strong>${escapeHtml(c.parent_task_key)}</strong>
          · sha256:${escapeHtml(c.sha256_hex.slice(0, 12))}
          · att:${c.attempt} ep:${c.lease_epoch} (${c.size_bytes} B)
        </div>
      `).join("");
    }
  } catch {
    // Ignore transient fetch errors.
  }
}

function computeTopologicalOrder(tasks, edges) {
  const byId = new Map(tasks.map((t) => [t.id, t]));
  const parents = new Map(tasks.map((t) => [t.id, []]));
  for (const e of edges) {
    if (parents.has(e.child_task_id)) parents.get(e.child_task_id).push(e.parent_task_id);
  }
  const depth = new Map();
  const getDepth = (id) => {
    if (depth.has(id)) return depth.get(id);
    const ps = parents.get(id) || [];
    const d = ps.length === 0 ? 0 : 1 + Math.max(...ps.map(getDepth));
    depth.set(id, d);
    return d;
  };
  tasks.forEach((t) => getDepth(t.id));

  const sorted = [...tasks].sort((a, b) => {
    const da = depth.get(a.id);
    const db = depth.get(b.id);
    if (da !== db) return da - db;
    return a.task_key.localeCompare(b.task_key);
  });
  return { byId, depth, sorted };
}

function renderDAG(run) {
  const tasks = run.tasks || [];
  const edges = run.edges || [];
  if (tasks.length === 0) {
    dagSvgEl.innerHTML = "";
    return;
  }

  const artifactsByTask = new Map((run.artifacts || []).map((a) => [a.task_id, a]));
  const { byId, depth, sorted } = computeTopologicalOrder(tasks, edges);
  const topoIndex = new Map(sorted.map((t, i) => [t.id, `N${String(i + 1).padStart(2, "0")}`]));

  const layers = new Map();
  for (const t of sorted) {
    const d = depth.get(t.id);
    if (!layers.has(d)) layers.set(d, []);
    layers.get(d).push(t);
  }

  const nodeW = 250;
  const nodeH = 104;
  const gapX = 72;
  const gapY = 22;
  const padX = 22;
  const padY = 28;

  const maxDepth = Math.max(...layers.keys());
  const maxRows = Math.max(...Array.from(layers.values()).map((arr) => arr.length));
  const svgW = Math.max(620, padX * 2 + (maxDepth + 1) * nodeW + maxDepth * gapX);
  const svgH = Math.max(264, padY * 2 + maxRows * nodeH + (maxRows - 1) * gapY);

  dagSvgEl.setAttribute("width", svgW);
  dagSvgEl.setAttribute("height", svgH);
  dagSvgEl.setAttribute("viewBox", `0 0 ${svgW} ${svgH}`);

  const coords = new Map();
  for (const [d, layerTasks] of layers.entries()) {
    layerTasks.forEach((t, row) => {
      const x = padX + d * (nodeW + gapX);
      const y = padY + row * (nodeH + gapY);
      coords.set(t.id, { x, y });
    });
  }

  let html = `
    <defs>
      <marker id="arrow" markerWidth="8" markerHeight="8" refX="7" refY="3.5" orient="auto">
        <polygon points="0 0, 8 3.5, 0 7" fill="currentColor" style="color: var(--edge)"></polygon>
      </marker>
    </defs>
  `;

  for (const e of edges) {
    const from = coords.get(e.parent_task_id);
    const to = coords.get(e.child_task_id);
    if (!from || !to) continue;
    const x1 = from.x + nodeW;
    const y1 = from.y + nodeH / 2;
    const x2 = to.x - 2;
    const y2 = to.y + nodeH / 2;
    const cx = (x1 + x2) / 2;
    const pathD = `M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}`;
    html += `<path d="${pathD}" class="dag-edge-base" marker-end="url(#arrow)" />`;

    const parentTask = byId.get(e.parent_task_id);
    const childTask = byId.get(e.child_task_id);
    const hasArtifactFlow = artifactsByTask.has(e.parent_task_id) ||
      parentTask?.state === "running" ||
      childTask?.state === "running";
    if (hasArtifactFlow) {
      html += `<path d="${pathD}" class="dag-edge-pulse" />`;
    }
  }

  for (const t of sorted) {
    const pos = coords.get(t.id);
    const isSelected = t.id === selectedTaskId ? "selected" : "";
    const exitStr = t.exit_code !== undefined && t.exit_code !== null ? `exit=${t.exit_code}` : "";
    const workerStr = t.worker_id ? escapeHtml(t.worker_id) : "-";
    const truncBadge = t.output_truncated ? `<span class="badge badge-truncated">TRUNCATED</span>` : "";
    const art = artifactsByTask.get(t.id);
    const artBadge = art
      ? `<span class="badge badge-artifact" title="sha256:${escapeHtml(art.sha256_hex)}">sha:${escapeHtml(art.sha256_hex.slice(0, 8))}</span>`
      : "";
    const replayBtn = t.state === "dead_letter"
      ? `<button class="btn-replay" type="button" data-replay-id="${t.id}">Replay DLQ</button>`
      : "";
    const pulseDot = t.state === "running" ? `<span class="running-pulse"></span>` : "";
    const nIdx = topoIndex.get(t.id);

    html += `
      <foreignObject x="${pos.x}" y="${pos.y}" width="${nodeW}" height="${nodeH}">
        <div xmlns="http://www.w3.org/1999/xhtml" class="dag-node-card state-${escapeHtml(t.state)} ${isSelected}" data-task-id="${t.id}">
          <div class="dag-node-head">
            <div class="dag-node-title">
              <span class="node-idx">${nIdx}</span>
              ${pulseDot}
              <span class="dag-node-key" title="${escapeHtml(t.task_key)}">${escapeHtml(t.task_key)}</span>
            </div>
            <span class="badge badge-${escapeHtml(t.state)}">${escapeHtml(t.state)}</span>
          </div>
          <div class="dag-node-meta">
            <span>w:${workerStr}</span>
            <span>ep:${t.lease_epoch}</span>
            <span>att:${t.attempt}/${t.max_attempts}</span>
            ${exitStr ? `<span>${exitStr}</span>` : ""}
          </div>
          <div class="dag-node-foot">
            <span>${truncBadge}${artBadge}</span>
            <span>${replayBtn}</span>
          </div>
        </div>
      </foreignObject>
    `;
  }

  dagSvgEl.innerHTML = html;

  dagSvgEl.querySelectorAll(".dag-node-card").forEach((el) => {
    el.addEventListener("click", (ev) => {
      if (ev.target.dataset.replayId) {
        ev.stopPropagation();
        replayTask(ev.target.dataset.replayId);
        return;
      }
      const tid = el.dataset.taskId;
      selectTask(tid, byId.get(tid), latestSelectedRun || run);
    });
  });
}

function renderGanttWaterfall(run) {
  const tasks = run.tasks || [];
  const edges = run.edges || [];
  if (tasks.length === 0) {
    ganttSpanEl.textContent = "SPAN: 0 ms";
    ganttChartEl.innerHTML = '<div class="muted small">No tasks to chart.</div>';
    return;
  }

  const { byId, sorted } = computeTopologicalOrder(tasks, edges);
  const topoIndex = new Map(sorted.map((t, i) => [t.id, `N${String(i + 1).padStart(2, "0")}`]));

  const activeStarts = [];
  const activeEnds = [];
  const nowMs = Date.now();

  for (const t of sorted) {
    const avail = parseIsoMs(t.available_at);
    const claim = parseIsoMs(t.claimed_at);
    const boot = parseIsoMs(t.container_started_at);
    const fin = parseIsoMs(t.finished_at);

    if (claim !== null) {
      activeStarts.push(avail !== null ? Math.min(avail, claim) : claim);
    } else if (avail !== null && t.state !== "pending") {
      activeStarts.push(avail);
    }

    if (fin !== null) {
      activeEnds.push(fin);
    } else if (boot !== null || claim !== null) {
      activeEnds.push(Math.max(nowMs, boot || claim));
    }
  }

  const runCreated = parseIsoMs(run.created_at) || nowMs;
  const tMin = activeStarts.length > 0 ? Math.min(...activeStarts) : runCreated;
  const tMax = activeEnds.length > 0 ? Math.max(...activeEnds, tMin + 1) : tMin + 1;
  const spanMs = Math.max(1, tMax - tMin);
  ganttSpanEl.textContent = `SPAN: ${activeEnds.length > 0 ? spanMs : 0} ms`;

  const pct = (ms) => Math.max(0, Math.min(100, ((ms - tMin) / spanMs) * 100));
  const widthPct = (a, b) => Math.max(0.6, Math.min(100 - pct(a), ((Math.max(a, b) - a) / spanMs) * 100));

  ganttChartEl.innerHTML = sorted.map((t) => {
    const avail = parseIsoMs(t.available_at);
    const claim = parseIsoMs(t.claimed_at);
    const boot = parseIsoMs(t.container_started_at);
    const fin = parseIsoMs(t.finished_at);
    const selectedCls = t.id === selectedTaskId ? "selected" : "";
    const nIdx = topoIndex.get(t.id);

    let trackHtml = "";
    if (claim !== null) {
      const qStart = avail !== null ? Math.min(avail, claim) : claim;
      if (claim >= qStart) {
        trackHtml += `<div class="gantt-seg seg-queue" style="left:${pct(qStart)}%;width:${widthPct(qStart, claim)}%" title="Queue Wait"></div>`;
      }
      if (boot !== null) {
        trackHtml += `<div class="gantt-seg seg-boot" style="left:${pct(claim)}%;width:${widthPct(claim, boot)}%" title="Sandbox Boot"></div>`;
        const execEnd = fin !== null ? fin : Math.max(nowMs, boot);
        const execCls = t.state === "running"
          ? "seg-exec-run"
          : (t.state === "cancelled" ? "seg-exec-cancel" : (t.state === "succeeded" ? "seg-exec" : "seg-exec-err"));
        trackHtml += `<div class="gantt-seg ${execCls}" style="left:${pct(boot)}%;width:${widthPct(boot, execEnd)}%" title="Execution"></div>`;
      } else if (fin !== null) {
        const execCls = t.state === "cancelled" ? "seg-exec-cancel" : "seg-exec-err";
        trackHtml += `<div class="gantt-seg ${execCls}" style="left:${pct(claim)}%;width:${widthPct(claim, fin)}%" title="Pre-boot failure/cancel"></div>`;
      }
    } else {
      trackHtml = `<div class="gantt-unclaimed">${escapeHtml(t.state)}</div>`;
    }

    let readout = escapeHtml(t.state);
    if (t.timing) {
      const q = t.timing.queue_wait_ms !== undefined ? t.timing.queue_wait_ms : "-";
      const b = t.timing.sandbox_boot_ms !== undefined ? t.timing.sandbox_boot_ms : "-";
      const e = t.timing.execution_ms !== undefined ? t.timing.execution_ms : "-";
      const tot = t.timing.total_ms !== undefined ? `${t.timing.total_ms}ms` : "running";
      readout = `${tot} (Q:${q} B:${b} E:${e})`;
    }

    return `
      <div class="gantt-row ${selectedCls}" data-task-id="${t.id}">
        <div class="gantt-label">
          <span class="node-idx">${nIdx}</span>
          <span class="gantt-label-key" title="${escapeHtml(t.task_key)}">${escapeHtml(t.task_key)}</span>
        </div>
        <div class="gantt-track">${trackHtml}</div>
        <div class="gantt-readout">${readout}</div>
      </div>
    `;
  }).join("");

  ganttChartEl.querySelectorAll(".gantt-row").forEach((row) => {
    row.addEventListener("click", () => {
      const tid = row.dataset.taskId;
      selectTask(tid, byId.get(tid), latestSelectedRun || run);
    });
  });
}

function closeLogStream() {
  if (activeEventSource) {
    activeEventSource.close();
    activeEventSource = null;
  }
  sseStatusEl.textContent = "idle";
  sseStatusEl.className = "badge badge-idle";
}

function openLogStream(taskId, taskObj) {
  closeLogStream();
  logTerminalEl.innerHTML = "";
  if (taskObj) {
    document.getElementById("selected-task-info").textContent =
      `${taskObj.task_key} (${taskObj.state}) · attempt ${taskObj.attempt} · epoch ${taskObj.lease_epoch}`;
  }

  sseStatusEl.textContent = "streaming";
  sseStatusEl.className = "badge badge-running";

  const es = new EventSource(`/v1/tasks/${taskId}/logs/stream`);
  activeEventSource = es;

  es.addEventListener("log", (ev) => {
    try {
      const entry = JSON.parse(ev.data);
      const span = document.createElement("span");
      span.className = `log-line-${entry.stream || "stdout"}`;
      span.textContent = entry.chunk;
      logTerminalEl.appendChild(span);
      logTerminalEl.scrollTop = logTerminalEl.scrollHeight;
    } catch {
      // Ignore malformed chunk.
    }
  });

  es.addEventListener("done", (ev) => {
    let stateLabel = "done";
    try {
      const payload = JSON.parse(ev.data);
      stateLabel = payload.state || "done";
    } catch {
      // ignore
    }
    sseStatusEl.textContent = stateLabel;
    sseStatusEl.className = `badge badge-${stateLabel}`;
    es.close();
    if (activeEventSource === es) {
      activeEventSource = null;
    }
    refreshSelectedRun();
    refreshRuns();
  });

  es.onerror = () => {
    if (es.readyState === EventSource.CLOSED) {
      sseStatusEl.textContent = "closed";
      sseStatusEl.className = "badge badge-idle";
    }
  };
}

function buildCommandActions() {
  const actions = [
    { label: "Preset: Python Eval Diamond DAG", tag: "PRESET", run: () => setPreset("eval") },
    { label: "Preset: Adversarial Sandbox Suite", tag: "PRESET", run: () => setPreset("adversarial") },
    { label: "Preset: DLQ Replay Demo", tag: "PRESET", run: () => setPreset("dlq") },
    { label: "Preset: Cancel Demo (15s)", tag: "PRESET", run: () => setPreset("cancel") },
    { label: "Preset: Chaos Failover (8s)", tag: "PRESET", run: () => setPreset("chaos") },
    { label: "Submit Active DAG JSON", tag: "ACTION", run: () => submitRun() },
    { label: "Toggle Theme (Charcoal / Warm Paper)", tag: "THEME", run: () => toggleTheme() }
  ];

  if (latestSelectedRun && latestSelectedRun.status === "running") {
    actions.push({
      label: `Cancel Active Run (${latestSelectedRun.name})`,
      tag: "CANCEL",
      run: () => cancelSelectedRun()
    });
  }

  if (chaosEnabled) {
    for (const w of latestWorkers) {
      actions.push({
        label: `Crash Worker: ${w.id}`,
        tag: "CHAOS",
        run: () => crashWorker(w.id)
      });
    }
  }

  for (const r of latestRunsList.slice(0, 6)) {
    actions.push({
      label: `Jump to Run: ${r.name} (${r.status})`,
      tag: r.id.slice(0, 8),
      run: () => selectRun(r.id)
    });
  }

  return actions;
}

function renderCommandPaletteList() {
  const query = cmdInputEl.value.trim().toLowerCase();
  const all = buildCommandActions();
  cmdFilteredActions = query
    ? all.filter((a) => a.label.toLowerCase().includes(query) || a.tag.toLowerCase().includes(query))
    : all;

  if (cmdActiveIdx >= cmdFilteredActions.length) {
    cmdActiveIdx = Math.max(0, cmdFilteredActions.length - 1);
  }

  if (cmdFilteredActions.length === 0) {
    cmdListEl.innerHTML = '<div class="muted small">No matching commands.</div>';
    return;
  }

  cmdListEl.innerHTML = cmdFilteredActions.map((a, idx) => `
    <div class="cmd-item ${idx === cmdActiveIdx ? "active" : ""}" role="option" aria-selected="${idx === cmdActiveIdx}" data-cmd-idx="${idx}">
      <span>${escapeHtml(a.label)}</span>
      <span class="cmd-item-tag">${escapeHtml(a.tag)}</span>
    </div>
  `).join("");

  cmdListEl.querySelectorAll(".cmd-item").forEach((el) => {
    el.addEventListener("click", () => {
      const idx = Number(el.dataset.cmdIdx);
      const act = cmdFilteredActions[idx];
      closeCommandPalette();
      if (act) act.run();
    });
  });
}

function openCommandPalette() {
  cmdBackdropEl.classList.remove("hidden");
  cmdInputEl.value = "";
  cmdActiveIdx = 0;
  renderCommandPaletteList();
  cmdInputEl.focus();
}

function closeCommandPalette() {
  cmdBackdropEl.classList.add("hidden");
}

copyArtifactBtnEl.addEventListener("click", async () => {
  if (!currentArtifactJson) return;
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(currentArtifactJson);
    }
    copyArtifactBtnEl.textContent = "COPIED";
    setTimeout(() => {
      copyArtifactBtnEl.textContent = "Copy JSON";
    }, 1200);
  } catch {
    // Ignore clipboard API refusal in headless contexts.
  }
});

themeToggleBtnEl.addEventListener("click", toggleTheme);
cmdPaletteBtnEl.addEventListener("click", openCommandPalette);
cmdBackdropEl.addEventListener("click", (ev) => {
  if (ev.target === cmdBackdropEl) {
    closeCommandPalette();
  }
});
cmdInputEl.addEventListener("input", () => {
  cmdActiveIdx = 0;
  renderCommandPaletteList();
});
cmdInputEl.addEventListener("keydown", (ev) => {
  if (ev.key === "ArrowDown") {
    ev.preventDefault();
    if (cmdFilteredActions.length > 0) {
      cmdActiveIdx = (cmdActiveIdx + 1) % cmdFilteredActions.length;
      renderCommandPaletteList();
    }
  } else if (ev.key === "ArrowUp") {
    ev.preventDefault();
    if (cmdFilteredActions.length > 0) {
      cmdActiveIdx = (cmdActiveIdx - 1 + cmdFilteredActions.length) % cmdFilteredActions.length;
      renderCommandPaletteList();
    }
  } else if (ev.key === "Enter") {
    ev.preventDefault();
    const act = cmdFilteredActions[cmdActiveIdx];
    closeCommandPalette();
    if (act) act.run();
  } else if (ev.key === "Escape") {
    ev.preventDefault();
    closeCommandPalette();
  }
});

document.addEventListener("keydown", (ev) => {
  if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "k") {
    ev.preventDefault();
    if (cmdBackdropEl.classList.contains("hidden")) {
      openCommandPalette();
    } else {
      closeCommandPalette();
    }
  } else if (ev.key === "Escape" && !cmdBackdropEl.classList.contains("hidden")) {
    ev.preventDefault();
    closeCommandPalette();
  }
});

document.querySelectorAll("[data-preset]").forEach((btn) => {
  btn.addEventListener("click", () => setPreset(btn.dataset.preset));
});
document.getElementById("submit-run-btn").addEventListener("click", submitRun);
cancelRunBtnEl.addEventListener("click", cancelSelectedRun);
statusFilterEl.addEventListener("change", refreshRuns);
document.getElementById("clear-logs-btn").addEventListener("click", () => {
  logTerminalEl.innerHTML = "";
});

let savedTheme = "charcoal";
try {
  savedTheme = localStorage.getItem("crucible-theme") || "charcoal";
} catch {
  savedTheme = "charcoal";
}
applyTheme(savedTheme);
setPreset("eval");
refreshMetricsAndWorkers();
refreshRuns();
setInterval(() => {
  refreshMetricsAndWorkers();
  refreshRuns();
  refreshSelectedRun();
}, 1500);
