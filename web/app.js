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
        command: [
          "python3",
          "-c",
          "print('[summary] pipeline complete')"
        ],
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

const dagTextarea = document.getElementById("dag-json");
const idemInput = document.getElementById("idempotency-key");
const submitFeedback = document.getElementById("submit-feedback");
const runsListEl = document.getElementById("runs-list");
const statusFilterEl = document.getElementById("status-filter");
const dagSvgEl = document.getElementById("dag-svg");
const logTerminalEl = document.getElementById("log-terminal");
const sseStatusEl = document.getElementById("sse-status");
const artifactMetaEl = document.getElementById("artifact-meta");
const artifactHashBadgeEl = document.getElementById("artifact-hash-badge");
const artifactProvenanceEl = document.getElementById("artifact-provenance");
const artifactPayloadEl = document.getElementById("artifact-payload");
const cancelRunBtnEl = document.getElementById("cancel-run-btn");
const taskTimingBarEl = document.getElementById("task-timing-bar");
const taskDiagnosticBannerEl = document.getElementById("task-diagnostic-banner");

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

function clearArtifactPanel() {
  artifactMetaEl.textContent = "Click any DAG node to inspect its SHA-256 artifact and consumed parent hashes";
  artifactHashBadgeEl.textContent = "none";
  artifactHashBadgeEl.className = "badge badge-idle";
  artifactProvenanceEl.innerHTML = '<div class="muted small">No task selected.</div>';
  artifactPayloadEl.textContent = "";
  artifactPayloadEl.classList.add("hidden");
}

function clearTaskInsights() {
  taskTimingBarEl.innerHTML = "";
  taskTimingBarEl.classList.add("hidden");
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
    if (tm.queue_wait_ms !== undefined) parts.push(`<span class="timing-pill"><strong>Queue:</strong> ${tm.queue_wait_ms} ms</span>`);
    if (tm.sandbox_boot_ms !== undefined) parts.push(`<span class="timing-pill"><strong>Boot:</strong> ${tm.sandbox_boot_ms} ms</span>`);
    if (tm.execution_ms !== undefined) parts.push(`<span class="timing-pill"><strong>Exec:</strong> ${tm.execution_ms} ms</span>`);
    if (tm.total_ms !== undefined) parts.push(`<span class="timing-pill"><strong>Total:</strong> ${tm.total_ms} ms</span>`);
    taskTimingBarEl.innerHTML = parts.join("");
    taskTimingBarEl.classList.remove("hidden");
  } else {
    taskTimingBarEl.innerHTML = "";
    taskTimingBarEl.classList.add("hidden");
  }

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

async function refreshMetricsAndWorkers() {
  try {
    const [{ data: m }, { data: wData }] = await Promise.all([
      apiFetch("/metrics"),
      apiFetch("/v1/workers")
    ]);

    document.getElementById("m-runs-running").textContent = (m.runs_by_status?.running || 0) + (m.runs_by_status?.pending || 0);
    document.getElementById("m-runs-succeeded").textContent = m.runs_by_status?.succeeded || 0;
    document.getElementById("m-runs-failed").textContent = m.runs_by_status?.failed || 0;
    document.getElementById("m-runs-cancelled").textContent = m.runs_by_status?.cancelled || 0;
    document.getElementById("m-tasks-running").textContent = m.tasks_by_state?.running || 0;
    document.getElementById("m-workers").textContent = m.active_workers || 0;
    document.getElementById("m-reaped").textContent = m.reaped_leases_total || 0;

    const fleetEl = document.getElementById("worker-fleet");
    const workers = wData.workers || [];
    if (workers.length === 0) {
      fleetEl.innerHTML = '<span class="muted">No active workers connected.</span>';
    } else {
      fleetEl.innerHTML = workers.map((w) => {
        const crashBtn = m.chaos_enabled
          ? `<button class="btn-crash" data-crash-worker="${escapeHtml(w.id)}" title="Simulate abrupt worker crash (ENABLE_CHAOS_API)">[Crash]</button>`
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
      card.addEventListener("click", () => {
        selectedRunId = card.dataset.runId;
        selectedTaskId = null;
        closeLogStream();
        clearArtifactPanel();
        clearTaskInsights();
        refreshRuns();
        refreshSelectedRun();
      });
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
      `ID: ${run.id} · Tasks: ${(run.tasks || []).length} · Edges: ${(run.edges || []).length} · Artifacts: ${(run.artifacts || []).length}`;
    document.getElementById("selected-run-badge").innerHTML =
      `<span class="badge badge-${escapeHtml(run.status)}">${escapeHtml(run.status)}</span>`;
    cancelRunBtnEl.classList.toggle("hidden", run.status !== "running");

    renderDAG(run);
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
      artifactPayloadEl.textContent = JSON.stringify(detail.artifact.payload, null, 2);
      artifactPayloadEl.classList.remove("hidden");
    } else {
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

function renderDAG(run) {
  const tasks = run.tasks || [];
  const edges = run.edges || [];
  if (tasks.length === 0) {
    dagSvgEl.innerHTML = "";
    return;
  }

  const artifactsByTask = new Map((run.artifacts || []).map((a) => [a.task_id, a]));
  const byId = new Map(tasks.map((t) => [t.id, t]));
  const parents = new Map(tasks.map((t) => [t.id, []]));
  const children = new Map(tasks.map((t) => [t.id, []]));
  for (const e of edges) {
    if (parents.has(e.child_task_id)) parents.get(e.child_task_id).push(e.parent_task_id);
    if (children.has(e.parent_task_id)) children.get(e.parent_task_id).push(e.child_task_id);
  }

  // Compute topological depth (longest path from roots).
  const depth = new Map();
  const getDepth = (id) => {
    if (depth.has(id)) return depth.get(id);
    const ps = parents.get(id) || [];
    const d = ps.length === 0 ? 0 : 1 + Math.max(...ps.map(getDepth));
    depth.set(id, d);
    return d;
  };
  tasks.forEach((t) => getDepth(t.id));

  const layers = new Map();
  for (const t of tasks) {
    const d = depth.get(t.id);
    if (!layers.has(d)) layers.set(d, []);
    layers.get(d).push(t);
  }

  const nodeW = 245;
  const nodeH = 102;
  const gapX = 72;
  const gapY = 22;
  const padX = 20;
  const padY = 20;

  const maxDepth = Math.max(...layers.keys());
  const maxRows = Math.max(...Array.from(layers.values()).map((arr) => arr.length));
  const svgW = Math.max(600, padX * 2 + (maxDepth + 1) * nodeW + maxDepth * gapX);
  const svgH = Math.max(250, padY * 2 + maxRows * nodeH + (maxRows - 1) * gapY);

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
        <polygon points="0 0, 8 3.5, 0 7" fill="#475569"></polygon>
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
    html += `<path d="M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}" fill="none" stroke="#475569" stroke-width="2" marker-end="url(#arrow)" />`;
  }

  for (const t of tasks) {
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
      ? `<button class="btn-replay" data-replay-id="${t.id}">Replay DLQ</button>`
      : "";

    html += `
      <foreignObject x="${pos.x}" y="${pos.y}" width="${nodeW}" height="${nodeH}">
        <div xmlns="http://www.w3.org/1999/xhtml" class="dag-node-card state-${escapeHtml(t.state)} ${isSelected}" data-task-id="${t.id}">
          <div class="dag-node-head">
            <span class="dag-node-key" title="${escapeHtml(t.task_key)}">${escapeHtml(t.task_key)}</span>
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
      const taskObj = byId.get(tid);
      if (selectedTaskId !== tid) {
        selectedTaskId = tid;
        renderDAG(run);
        openLogStream(tid, taskObj);
      }
      renderTaskInsights(taskObj);
      refreshSelectedTaskArtifact(tid, taskObj, latestSelectedRun || run);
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
      `${taskObj.task_key} (${taskObj.state}) · attempt ${taskObj.attempt}`;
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

document.querySelectorAll("[data-preset]").forEach((btn) => {
  btn.addEventListener("click", () => setPreset(btn.dataset.preset));
});
document.getElementById("submit-run-btn").addEventListener("click", submitRun);
cancelRunBtnEl.addEventListener("click", cancelSelectedRun);
statusFilterEl.addEventListener("change", refreshRuns);
document.getElementById("clear-logs-btn").addEventListener("click", () => {
  logTerminalEl.innerHTML = "";
});

setPreset("eval");
refreshMetricsAndWorkers();
refreshRuns();
setInterval(() => {
  refreshMetricsAndWorkers();
  refreshRuns();
  refreshSelectedRun();
}, 1500);
