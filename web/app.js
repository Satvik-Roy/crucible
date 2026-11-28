const PRESETS = {
  eval: {
    name: "python-eval-diamond-dag",
    tasks: [
      {
        key: "generate_cases",
        name: "Generate Eval Cases",
        runtime: "docker",
        image: "python:3.12-alpine",
        command: [
          "python3",
          "-c",
          "import json; cases=[{'id':i,'x':i,'expected':i*i} for i in range(1,6)]; print('CASE_DATA=' + json.dumps(cases))"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2
      },
      {
        key: "eval_correctness",
        name: "Eval Correctness",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["generate_cases"],
        command: [
          "python3",
          "-c",
          "print('correctness_passed=5/5 score=1.00')"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2
      },
      {
        key: "eval_edge_cases",
        name: "Eval Edge Cases",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["generate_cases"],
        command: [
          "python3",
          "-c",
          "print('edge_cases_passed=4/4 score=1.00')"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2
      },
      {
        key: "aggregate_score",
        name: "Aggregate Eval Score",
        runtime: "docker",
        image: "python:3.12-alpine",
        depends_on: ["eval_correctness", "eval_edge_cases"],
        command: [
          "python3",
          "-c",
          "print('FINAL_SCORE=1.00 STATUS=PASS')"
        ],
        cpu_millicores: 250,
        memory_mb: 64,
        pids_limit: 32,
        timeout_seconds: 15,
        max_attempts: 2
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
  }
};

let selectedRunId = null;
let selectedTaskId = null;
let activeEventSource = null;

const dagTextarea = document.getElementById("dag-json");
const idemInput = document.getElementById("idempotency-key");
const submitFeedback = document.getElementById("submit-feedback");
const runsListEl = document.getElementById("runs-list");
const statusFilterEl = document.getElementById("status-filter");
const dagSvgEl = document.getElementById("dag-svg");
const logTerminalEl = document.getElementById("log-terminal");
const sseStatusEl = document.getElementById("sse-status");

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

async function refreshMetricsAndWorkers() {
  try {
    const [{ data: m }, { data: wData }] = await Promise.all([
      apiFetch("/metrics"),
      apiFetch("/v1/workers")
    ]);

    document.getElementById("m-runs-running").textContent = (m.runs_by_status?.running || 0) + (m.runs_by_status?.pending || 0);
    document.getElementById("m-runs-succeeded").textContent = m.runs_by_status?.succeeded || 0;
    document.getElementById("m-runs-failed").textContent = m.runs_by_status?.failed || 0;
    document.getElementById("m-tasks-running").textContent = m.tasks_by_state?.running || 0;
    document.getElementById("m-workers").textContent = m.active_workers || 0;
    document.getElementById("m-reaped").textContent = m.reaped_leases_total || 0;

    const fleetEl = document.getElementById("worker-fleet");
    const workers = wData.workers || [];
    if (workers.length === 0) {
      fleetEl.innerHTML = '<span class="muted">No active workers connected.</span>';
    } else {
      fleetEl.innerHTML = workers.map((w) =>
        `<span class="worker-chip"><span class="dot"></span>${escapeHtml(w.id)} (${escapeHtml(w.runtime)} · c=${w.concurrency})</span>`
      ).join("");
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
      const sum = r.task_summary || { total: 0, succeeded: 0, failed: 0, dead_letter: 0 };
      const activeClass = r.id === selectedRunId ? "active" : "";
      return `
        <div class="run-card ${activeClass}" data-run-id="${r.id}">
          <div class="run-card-top">
            <span class="run-name">${escapeHtml(r.name)}</span>
            <span class="badge badge-${escapeHtml(r.status)}">${escapeHtml(r.status)}</span>
          </div>
          <div class="run-card-meta">
            <span>${escapeHtml(r.id.slice(0, 8))}</span>
            <span>${sum.succeeded}/${sum.total} ok · ${sum.dead_letter} dlq</span>
          </div>
        </div>
      `;
    }).join("");

    runsListEl.querySelectorAll(".run-card").forEach((card) => {
      card.addEventListener("click", () => {
        selectedRunId = card.dataset.runId;
        selectedTaskId = null;
        closeLogStream();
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
    document.getElementById("selected-run-title").textContent = run.name;
    document.getElementById("selected-run-meta").textContent =
      `ID: ${run.id} · Tasks: ${(run.tasks || []).length} · Edges: ${(run.edges || []).length}`;
    document.getElementById("selected-run-badge").innerHTML =
      `<span class="badge badge-${escapeHtml(run.status)}">${escapeHtml(run.status)}</span>`;

    renderDAG(run);
  } catch {
    // Ignore transient errors.
  }
}

function renderDAG(run) {
  const tasks = run.tasks || [];
  const edges = run.edges || [];
  if (tasks.length === 0) {
    dagSvgEl.innerHTML = "";
    return;
  }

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

  const nodeW = 225;
  const nodeH = 98;
  const gapX = 72;
  const gapY = 22;
  const padX = 20;
  const padY = 20;

  const maxDepth = Math.max(...layers.keys());
  const maxRows = Math.max(...Array.from(layers.values()).map((arr) => arr.length));
  const svgW = Math.max(600, padX * 2 + (maxDepth + 1) * nodeW + maxDepth * gapX);
  const svgH = Math.max(260, padY * 2 + maxRows * nodeH + (maxRows - 1) * gapY);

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
            <span>${truncBadge}</span>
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
      if (selectedTaskId !== tid) {
        selectedTaskId = tid;
        renderDAG(run);
        openLogStream(tid, byId.get(tid));
      }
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
