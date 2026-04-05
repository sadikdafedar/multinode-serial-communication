/* ══════════════════════════════════════════════════════════════════════════
   Serial Communication Simulator — Frontend Logic
   Handles WebSocket, controls, animated packets, and live log.
   ══════════════════════════════════════════════════════════════════════════ */

(() => {
  "use strict";

  // ── Config ──────────────────────────────────────────────────────────────
  const API_BASE = `${location.protocol}//${location.host}`;
  const WS_URL   = `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/ws`;

  const NODE_NAMES = ["A", "B", "C", "D"];

  // Bus-tap X positions for each node (match SVG layout)
  const NODE_BUS_X = { 0: 175, 1: 385, 2: 515, 3: 725 };
  const BUS_Y = 170;

  // ── DOM refs ────────────────────────────────────────────────────────────
  const $ = (sel) => document.querySelector(sel);
  const $id = (id) => document.getElementById(id);

  const wsStatusDot   = $(".ws-dot");
  const wsStatusLabel = $(".ws-label");
  const valTx         = $id("val-transmissions");
  const valCol        = $id("val-collisions");
  const valBaud       = $id("val-baud");
  const valBus        = $id("val-bus");
  const busFill       = $id("bus-bar-fill");
  const busLine       = $id("bus-line");
  const packetGroup   = $id("packet-group");
  const packetRect    = $id("packet-rect");
  const packetText    = $id("packet-text");
  const logBody       = $id("log-body");
  const selSource     = $id("sel-source");
  const selDest       = $id("sel-dest");
  const inpMsg        = $id("inp-message");
  const selBaud       = $id("sel-baud");
  const btnSend       = $id("btn-send");
  const btnAuto       = $id("btn-auto");
  const btnReset      = $id("btn-reset");

  // ── State ───────────────────────────────────────────────────────────────
  let ws             = null;
  let autoSimRunning = false;
  let packetAnimating = false;
  let logEntries     = 0;

  // ── WebSocket ───────────────────────────────────────────────────────────
  function connectWS() {
    ws = new WebSocket(WS_URL);

    ws.onopen = () => {
      wsStatusDot.classList.add("connected");
      wsStatusLabel.textContent = "Connected";
    };

    ws.onclose = () => {
      wsStatusDot.classList.remove("connected");
      wsStatusLabel.textContent = "Disconnected";
      setTimeout(connectWS, 2000);
    };

    ws.onerror = () => {
      wsStatusDot.classList.remove("connected");
      wsStatusLabel.textContent = "Error";
    };

    ws.onmessage = (ev) => {
      try {
        const data = JSON.parse(ev.data);
        handleWSMessage(data);
      } catch (err) {
        console.error("WS message parse error:", err);
      }
    };
  }

  function handleWSMessage(data) {
    switch (data.type) {
      case "state":
        updateState(data);
        break;
      case "packet_start":
        animatePacket(data.source, data.destination, data.message, data.duration);
        break;
      case "packet_end":
        appendLog(data);
        break;
      case "collision":
        flashCollision(data.source, data.destination);
        appendLog(data);
        break;
    }
  }

  // ── State Update ────────────────────────────────────────────────────────
  function updateState(state) {
    valTx.textContent  = state.total_transmissions ?? 0;
    valCol.textContent = state.collision_count ?? 0;
    valBaud.textContent = (state.baud_rate ?? 9600).toLocaleString();

    const util = state.bus_utilization ?? 0;
    valBus.textContent = util + "%";
    busFill.style.width = util + "%";

    // Node statuses
    if (state.nodes) {
      for (const [id, node] of Object.entries(state.nodes)) {
        const card   = $id(`node-card-${id}`);
        const led    = $id(`node-led-${id}`);
        const status = $id(`node-status-${id}`);
        if (!card) continue;

        card.classList.remove("active", "error");
        led.classList.remove("active", "error");
        status.classList.remove("active", "error");

        const s = node.status;
        if (s === "active") {
          card.classList.add("active");
          led.classList.add("active");
          status.classList.add("active");
          status.textContent = "Active";
        } else if (s === "error") {
          card.classList.add("error");
          led.classList.add("error");
          status.classList.add("error");
          status.textContent = "Error";
        } else {
          status.textContent = "Idle";
        }
      }
    }

    // Bus line visual
    if (state.bus_busy) {
      busLine.classList.add("busy");
    } else {
      busLine.classList.remove("busy");
    }

    // Auto sim button state
    autoSimRunning = state.auto_sim ?? false;
    btnAuto.classList.toggle("active", autoSimRunning);
    btnAuto.querySelector(".btn-icon").textContent = autoSimRunning ? "⏹" : "🤖";
    const autoLabel = btnAuto.childNodes[btnAuto.childNodes.length - 1];
    if (autoLabel.nodeType === Node.TEXT_NODE) {
      autoLabel.textContent = autoSimRunning ? " Stop Sim" : " Auto Sim";
    }
  }

  // ── Packet Animation ───────────────────────────────────────────────────
  function animatePacket(src, dst, msg, duration) {
    if (packetAnimating) return; // simple debounce
    packetAnimating = true;

    const x1 = NODE_BUS_X[src];
    const x2 = NODE_BUS_X[dst];
    const label = msg.length > 5 ? msg.slice(0, 5) : msg;

    packetText.textContent = label;
    packetGroup.classList.remove("hidden");

    // Start position
    packetGroup.setAttribute("transform", `translate(${x1 - 20}, ${BUS_Y - 10})`);

    const startTime = performance.now();
    const durationMs = Math.max(duration * 1000, 400);

    function step(now) {
      const elapsed = now - startTime;
      const t = Math.min(elapsed / durationMs, 1);
      // Ease in-out
      const ease = t < 0.5 ? 2 * t * t : -1 + (4 - 2 * t) * t;
      const cx = x1 + (x2 - x1) * ease - 20;
      packetGroup.setAttribute("transform", `translate(${cx}, ${BUS_Y - 10})`);
      if (t < 1) {
        requestAnimationFrame(step);
      } else {
        packetGroup.classList.add("hidden");
        packetAnimating = false;
      }
    }

    requestAnimationFrame(step);
  }

  // ── Collision Flash ─────────────────────────────────────────────────────
  function flashCollision(src, dst) {
    busLine.classList.add("collision");
    setTimeout(() => busLine.classList.remove("collision"), 800);
  }

  // ── Log ─────────────────────────────────────────────────────────────────
  function appendLog(entry) {
    // Remove "no transmissions" placeholder
    const empty = logBody.querySelector(".log-empty");
    if (empty) empty.remove();

    logEntries++;
    const row = document.createElement("div");
    row.className = "log-row";

    const time = new Date(entry.timestamp * 1000);
    const ts = time.toLocaleTimeString("en-GB", { hour12: false });

    const statusClass = entry.status; // ack | nack | collision

    row.innerHTML = `
      <span class="log-time">${ts}</span>
      <span class="log-src">Node ${NODE_NAMES[entry.source]}</span>
      <span class="log-dst">Node ${NODE_NAMES[entry.destination]}</span>
      <span class="log-msg" title="${escapeHtml(entry.message)}">${escapeHtml(entry.message)}</span>
      <span class="log-status ${statusClass}">
        <span class="log-status-dot"></span>${entry.status.toUpperCase()}
      </span>
    `;

    logBody.prepend(row);

    // Limit rendered rows to 150
    while (logBody.children.length > 150) {
      logBody.lastChild.remove();
    }
  }

  function escapeHtml(str) {
    const div = document.createElement("div");
    div.textContent = str;
    return div.innerHTML;
  }

  // ── API Calls ───────────────────────────────────────────────────────────
  async function sendMessage() {
    const src  = parseInt(selSource.value);
    const dst  = parseInt(selDest.value);
    const msg  = inpMsg.value.trim();
    const baud = parseInt(selBaud.value);

    if (src === dst) {
      flashButton(btnSend, "Same node!");
      return;
    }
    if (!msg) {
      flashButton(btnSend, "No message!");
      return;
    }

    btnSend.disabled = true;
    try {
      await fetch(`${API_BASE}/send`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ source: src, destination: dst, message: msg, baud_rate: baud }),
      });
    } catch (e) {
      console.error("Send error:", e);
    }
    btnSend.disabled = false;
  }

  async function toggleAutoSim() {
    const action = autoSimRunning ? "stop" : "start";
    try {
      await fetch(`${API_BASE}/auto-sim/${action}`, { method: "POST" });
    } catch (e) {
      console.error("Auto sim error:", e);
    }
  }

  async function resetSimulator() {
    try {
      await fetch(`${API_BASE}/reset`, { method: "POST" });
      logBody.innerHTML = '<div class="log-empty">No transmissions yet — send a message to begin.</div>';
      logEntries = 0;
    } catch (e) {
      console.error("Reset error:", e);
    }
  }

  async function setBaudRate(rate) {
    try {
      await fetch(`${API_BASE}/baud-rate/${rate}`, { method: "POST" });
    } catch (e) {
      console.error("Baud rate error:", e);
    }
  }

  // ── Helpers ─────────────────────────────────────────────────────────────
  function flashButton(btn, text) {
    const orig = btn.innerHTML;
    btn.innerHTML = `<span style="color:var(--accent-warn)">${text}</span>`;
    setTimeout(() => (btn.innerHTML = orig), 1200);
  }

  // ── Event Listeners ────────────────────────────────────────────────────
  btnSend.addEventListener("click", sendMessage);
  btnAuto.addEventListener("click", toggleAutoSim);
  btnReset.addEventListener("click", resetSimulator);

  selBaud.addEventListener("change", () => {
    setBaudRate(parseInt(selBaud.value));
  });

  // Enter key sends
  inpMsg.addEventListener("keydown", (e) => {
    if (e.key === "Enter") sendMessage();
  });

  // ── Init ────────────────────────────────────────────────────────────────
  connectWS();
})();
