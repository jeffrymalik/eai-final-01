/*
 * UI B — Dapur Kantin (operator).
 *
 * Tampilan (hash routing):
 *   #/login          login operator
 *   #/               papan antrean (kanban) + ringkasan + kontrol worker
 *   #/orders/<id>    detail pesanan + timeline event + tombol ubah status
 *
 * Semua panggilan lewat /api (diteruskan nginx ke app-b). Token operator disimpan di
 * sessionStorage. Service token A->B TIDAK pernah ada di frontend.
 * Data di-refresh dengan polling setiap POLL_MS.
 */
"use strict";

const API = "/api";
const POLL_MS = 4000;
const REQUEST_TIMEOUT_MS = 5000;

const STATUS_LABEL = {
  ACCEPTED: "Diterima",
  PREPARING: "Dimasak",
  READY: "Siap diambil",
  PICKED_UP: "Sudah diambil",
  REJECTED: "Ditolak",
  FAILED: "Gagal",
};
const NEXT_ACTION = {
  ACCEPTED: { next: "PREPARING", label: "Mulai masak" },
  PREPARING: { next: "READY", label: "Tandai siap" },
  READY: { next: "PICKED_UP", label: "Sudah diambil" },
};
const REASON_LABEL = {
  INSUFFICIENT_PORTIONS: "Porsi tidak cukup",
  MENU_INACTIVE: "Menu nonaktif",
  MENU_NOT_FOUND: "Menu tidak ditemukan",
  INVALID_COMMAND: "Command tidak sesuai kontrak",
  RETRY_EXHAUSTED: "Gagal setelah 3x percobaan",
};
const ACTIVE = new Set(["ACCEPTED", "PREPARING", "READY"]);
const LANES = [
  ["ACCEPTED", "Pesanan masuk", "Belum dimasak"],
  ["PREPARING", "Sedang dimasak", "Di dapur"],
  ["READY", "Siap diambil", "Menunggu pemesan"],
];
const FILTERS = [
  ["ACTIVE", "Papan aktif"],
  ["ALL", "Semua"],
  ["PICKED_UP", "Sudah diambil"],
  ["REJECTED", "Ditolak"],
  ["FAILED", "Gagal"],
];
const FLOW = ["ACCEPTED", "PREPARING", "READY", "PICKED_UP"];

const ICON = {
  play: '<path d="M7 5v14l11-7z"/>',
  pause: '<path d="M8 5v14M16 5v14"/>',
  back: '<path d="M15 5l-7 7 7 7"/>',
  inbox: '<path d="M4 13l2.5-7h11l2.5 7v6H4z"/><path d="M4 13h5l1 2h4l1-2h5"/>',
  alert: '<path d="M12 4l9 16H3z"/><path d="M12 10v4M12 17v.01"/>',
  box: '<path d="M4 8l8-4 8 4v8l-8 4-8-4z"/><path d="M4 8l8 4 8-4M12 12v8"/>',
  send: '<path d="M4 12l16-8-6 16-2-6z"/>',
  arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  clock: '<circle cx="12" cy="12" r="8"/><path d="M12 8v4l3 2"/>',
};
function icon(name, cls = "ic") {
  return `<svg class="${cls}" viewBox="0 0 24 24" aria-hidden="true">${ICON[name] || ""}</svg>`;
}

const state = {
  token: sessionStorage.getItem("b_token"),
  username: sessionStorage.getItem("b_user"),
  filter: "ACTIVE",
  pollTimer: null,
  busy: new Set(), // transaction_id yang sedang diubah statusnya (cegah klik ganda)
  techOpen: false,
};

// ---------- util ----------

function esc(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function time(iso) {
  if (!iso) return "-";
  const d = new Date(iso);
  return isNaN(d) ? esc(iso) : d.toLocaleTimeString("id-ID", { hour12: false });
}

function ago(iso) {
  const d = new Date(iso);
  if (!iso || isNaN(d)) return "";
  const min = Math.max(0, Math.round((Date.now() - d) / 60000));
  return min < 1 ? "baru saja" : min < 60 ? `${min} mnt lalu` : `${Math.floor(min / 60)} j ${min % 60} mnt lalu`;
}

function rupiah(n) {
  return "Rp" + Number(n || 0).toLocaleString("id-ID");
}

function badge(status) {
  return `<span class="badge badge-${esc(status)}">${esc(STATUS_LABEL[status] || status)}</span>`;
}

function reasonText(reason) {
  return reason ? esc(REASON_LABEL[reason] || reason) : "";
}

const $app = document.getElementById("app");

function banner(message) {
  const el = document.getElementById("banner");
  el.hidden = !message;
  el.textContent = message || "";
}

let toastTimer = null;
function toast(message, kind = "ok") {
  const el = document.getElementById("toast");
  el.textContent = message;
  el.className = `toast toast-${kind}`;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (el.hidden = true), 4000);
}

// ---------- API ----------

class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function api(path, { method = "GET", body } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  const headers = { Accept: "application/json" };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (state.token) headers.Authorization = `Bearer ${state.token}`;

  let res;
  try {
    res = await fetch(API + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: controller.signal,
    });
  } catch (err) {
    const msg = err.name === "AbortError"
      ? `API dapur tidak merespons dalam ${REQUEST_TIMEOUT_MS / 1000} detik`
      : "API dapur tidak dapat dihubungi";
    throw new ApiError(0, "NETWORK", msg);
  } finally {
    clearTimeout(timer);
  }

  let data = null;
  const text = await res.text();
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = null;
  }

  if (res.status === 401 && path !== "/v1/auth/login") {
    logout("Sesi berakhir, silakan login lagi.");
    throw new ApiError(401, "UNAUTHENTICATED", "Sesi berakhir");
  }
  if (!res.ok) {
    const code = data?.code || `HTTP_${res.status}`;
    const message = data?.message || (res.status >= 502 ? "API dapur tidak tersedia" : `Error HTTP ${res.status}`);
    throw new ApiError(res.status, code, message);
  }
  return data;
}

// ---------- auth ----------

function logout(message) {
  const token = state.token;
  state.token = null;
  state.username = null;
  sessionStorage.removeItem("b_token");
  sessionStorage.removeItem("b_user");
  if (token) {
    fetch(API + "/v1/auth/logout", { method: "POST", headers: { Authorization: `Bearer ${token}` } }).catch(() => {});
  }
  location.hash = "#/login";
  if (message) toast(message, "warn");
}

function renderTopbar() {
  const el = document.getElementById("topbar-right");
  if (!state.token) {
    el.innerHTML = "";
    return;
  }
  el.innerHTML = `
    <span id="sys-status" class="sys" tabindex="0">Memeriksa sistem...</span>
    <span class="who">${esc(state.username)}</span>
    <button class="btn btn-ghost" id="btn-logout">Keluar</button>`;
  document.getElementById("btn-logout").onclick = () => logout("Anda sudah keluar.");
}

function renderLogin() {
  $app.innerHTML = `
    <div class="login-wrap">
      <section class="panel login">
        <p class="eyebrow">Dapur Kantin</p>
        <h1>Masuk operator</h1>
        <p class="muted">Kelola antrean pesanan dari aplikasi pemesanan mahasiswa.</p>
        <form id="login-form" novalidate>
          <label for="username">Username</label>
          <input id="username" name="username" autocomplete="username" required maxlength="50">
          <label for="password">Password</label>
          <input id="password" name="password" type="password" autocomplete="current-password" required maxlength="200">
          <p id="login-error" class="error" role="alert" hidden></p>
          <button class="btn btn-primary btn-block" type="submit">Masuk</button>
        </form>
      </section>
    </div>`;
  const form = document.getElementById("login-form");
  form.username.focus();
  form.onsubmit = async (ev) => {
    ev.preventDefault();
    const errEl = document.getElementById("login-error");
    errEl.hidden = true;
    if (!form.username.value.trim() || !form.password.value) {
      errEl.textContent = "Username dan password wajib diisi.";
      errEl.hidden = false;
      return;
    }
    const btn = form.querySelector("button");
    btn.disabled = true;
    btn.textContent = "Memeriksa...";
    try {
      const res = await api("/v1/auth/login", {
        method: "POST",
        body: { username: form.username.value.trim(), password: form.password.value },
      });
      state.token = res.access_token;
      state.username = res.username;
      sessionStorage.setItem("b_token", res.access_token);
      sessionStorage.setItem("b_user", res.username);
      location.hash = "#/";
    } catch (err) {
      errEl.textContent = err.message;
      errEl.hidden = false;
      btn.disabled = false;
      btn.textContent = "Masuk";
    }
  };
}

// ---------- ubah status ----------

async function advance(order) {
  const action = NEXT_ACTION[order.status];
  if (!action || state.busy.has(order.transaction_id)) return;
  state.busy.add(order.transaction_id);
  refresh(); // tampilkan tombol nonaktif
  try {
    const updated = await api(`/v1/operator/orders/${encodeURIComponent(order.transaction_id)}/status`, {
      method: "POST",
      body: { next_status: action.next, expected_version: order.aggregate_version },
    });
    toast(`Antrean #${updated.queue_number}: ${STATUS_LABEL[updated.status]} (v${updated.aggregate_version})`);
  } catch (err) {
    if (err.status === 409) toast(`${err.message}`, "warn");
    else toast(`Gagal mengubah status: ${err.message}`, "error");
  } finally {
    state.busy.delete(order.transaction_id);
    refresh();
  }
}

function actionButton(order, big = false) {
  const action = NEXT_ACTION[order.status];
  if (!action) return "";
  const busy = state.busy.has(order.transaction_id);
  return `<button class="btn btn-act act-${esc(order.status)} ${big ? "btn-lg" : "btn-block"}" data-advance="${esc(order.transaction_id)}" ${busy ? "disabled" : ""}>
    ${busy ? '<span class="spin" aria-hidden="true"></span> Menyimpan...' : `${esc(action.label)} ${icon("arrow", "ic ic-sm")}`}</button>`;
}

function bindActionButtons(orders) {
  const byId = new Map(orders.map((o) => [o.transaction_id, o]));
  $app.querySelectorAll("[data-advance]").forEach((btn) => {
    btn.onclick = (ev) => {
      ev.stopPropagation();
      ev.preventDefault();
      const order = byId.get(btn.dataset.advance);
      if (order) advance(order);
    };
  });
}

// ---------- papan + ringkasan + worker ----------

function renderWorker(worker) {
  const paused = worker.worker === "PAUSED";
  return `
    <section class="panel worker ${paused ? "is-paused" : "is-running"}" aria-labelledby="worker-title">
      <div class="worker-head">
        <span class="led" aria-hidden="true"></span>
        <div>
          <h2 id="worker-title">Worker pesanan</h2>
          <p class="worker-state">${paused ? "Dijeda" : "Berjalan"}</p>
        </div>
      </div>
      <div class="worker-q">
        <span class="num">${worker.queue_depth ?? "?"}</span>
        <span class="muted">pesan menunggu di queue RabbitMQ</span>
      </div>
      <p class="muted small">${paused
        ? "Pesanan baru tetap masuk ke queue dan diproses saat worker dilanjutkan."
        : "Pesanan baru dari aplikasi pemesanan diproses otomatis."}</p>
      <button class="btn ${paused ? "btn-primary" : "btn-warn"} btn-block" id="btn-worker">
        ${paused ? `${icon("play")} Lanjutkan worker` : `${icon("pause")} Jeda worker`}</button>
    </section>`;
}

function renderStats(summary) {
  const c = summary.orders_by_status;
  const stat = (s, key) => `
    <button class="stat st-${s} ${state.filter === key ? "on" : ""}" data-filter="${key}" aria-pressed="${state.filter === key}">
      <span class="num">${c[s] ?? 0}</span><span class="lbl">${esc(STATUS_LABEL[s])}</span></button>`;
  return `
    <div class="stats" aria-label="Ringkasan pesanan per status">
      ${stat("ACCEPTED", "ACTIVE")}${stat("PREPARING", "ACTIVE")}${stat("READY", "ACTIVE")}
      ${stat("PICKED_UP", "PICKED_UP")}${stat("REJECTED", "REJECTED")}${stat("FAILED", "FAILED")}
    </div>`;
}

function renderSide(summary) {
  const low = summary.low_stock.length
    ? summary.low_stock.map((m) => `
        <li><span>${esc(m.name)}${m.is_active ? "" : ' <span class="muted">(nonaktif)</span>'}</span>
          <b class="num ${m.portions_left === 0 ? "danger" : "warn"}">${m.portions_left}</b></li>`).join("")
    : '<li class="muted">Semua menu stoknya aman.</li>';
  return `
    <section class="panel">
      <h2>${icon("box")} Stok menipis <span class="muted small">≤ 5 porsi</span></h2>
      <ul class="lowstock">${low}</ul>
    </section>
    <section class="panel outbox ${summary.outbox_pending ? "has-pending" : ""}">
      <h2>${icon("send")} Event ke Kafka</h2>
      <p><span class="num">${summary.outbox_pending}</span> <span class="muted">belum terkirim</span></p>
    </section>`;
}

function ticket(o) {
  return `
    <article class="ticket st-${esc(o.status)}">
      <a class="ticket-link" href="#/orders/${esc(o.transaction_id)}" aria-label="Detail pesanan nomor ${esc(o.queue_number ?? "")}">
        <div class="ticket-head">
          <span class="qn">#${esc(o.queue_number ?? "-")}</span>
          <span class="ticket-time">${icon("clock", "ic ic-sm")} ${time(o.received_at)}</span>
        </div>
        <p class="ticket-name">${esc(o.pickup_name || "-")}</p>
        <ul class="ticket-items">${o.items.map((i) => `<li><b class="num">${i.quantity}×</b> ${esc(i.name)}</li>`).join("")}</ul>
        ${o.note ? `<p class="note">Catatan: ${esc(o.note)}</p>` : ""}
        <p class="ticket-meta">${ago(o.received_at)} · v${o.aggregate_version}</p>
      </a>
      ${actionButton(o)}
    </article>`;
}

function renderBoard(orders) {
  return `<div class="board">${LANES.map(([s, title, sub]) => {
    const list = orders.filter((o) => o.status === s);
    return `
      <section class="lane lane-${s}" aria-labelledby="lane-${s}">
        <header class="lane-head">
          <h2 id="lane-${s}">${title} <span class="count">${list.length}</span></h2>
          <span class="muted small">${sub}</span>
        </header>
        <div class="lane-body">${list.length ? list.map(ticket).join("") : `<p class="lane-empty">Kosong</p>`}</div>
      </section>`;
  }).join("")}</div>`;
}

function renderList(orders) {
  const shown = orders.filter((o) => state.filter === "ALL" || o.status === state.filter);
  const rows = shown.length
    ? shown.map((o) => `
        <tr data-open="${esc(o.transaction_id)}" class="clickable" tabindex="0">
          <td class="qn">#${esc(o.queue_number ?? "-")}</td>
          <td>${esc(o.pickup_name || "-")}</td>
          <td>${o.items.map((i) => `${esc(i.name)} ×${i.quantity}`).join("<br>")}${o.note ? `<div class="note">Catatan: ${esc(o.note)}</div>` : ""}</td>
          <td>${badge(o.status)}${o.status_reason ? `<div class="reason">${reasonText(o.status_reason)}</div>` : ""}</td>
          <td class="num muted">v${o.aggregate_version}</td>
          <td class="num muted">${time(o.received_at)}</td>
          <td>${actionButton(o)}</td>
        </tr>`).join("")
    : `<tr><td colspan="7" class="muted center">Tidak ada pesanan.</td></tr>`;
  return `
    <section class="panel table-panel">
      <div class="scroll">
        <table class="orders stack">
          <thead><tr><th>No.</th><th>Pemesan</th><th>Item</th><th>Status</th><th>Versi</th><th>Masuk</th><th>Aksi</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>
      </div>
    </section>`;
}

async function loadDashboard() {
  const [orders, summary, worker] = await Promise.all([
    api("/v1/operator/orders?limit=200"),
    api("/v1/operator/summary"),
    api("/v1/operator/worker"),
  ]);
  const tabs = FILTERS.map(([key, label]) =>
    `<button class="tab ${state.filter === key ? "tab-on" : ""}" data-filter="${key}" aria-pressed="${state.filter === key}">${label}</button>`).join("");
  $app.innerHTML = `
    <div class="dash">
      <div class="dash-main">
        ${renderStats(summary)}
        <div class="toolbar">
          <div class="tabs" role="group" aria-label="Tampilan antrean">${tabs}</div>
          <span class="muted small live"><span class="led led-sm" aria-hidden="true"></span>Diperbarui ${time(new Date().toISOString())} · tiap ${POLL_MS / 1000} detik</span>
        </div>
        ${state.filter === "ACTIVE" ? renderBoard(orders) : renderList(orders)}
      </div>
      <aside class="dash-side">${renderWorker(worker)}${renderSide(summary)}</aside>
    </div>`;

  $app.querySelectorAll("[data-filter]").forEach((b) => (b.onclick = () => { state.filter = b.dataset.filter; refresh(); }));
  $app.querySelectorAll("[data-open]").forEach((tr) => {
    tr.onclick = () => { location.hash = `#/orders/${tr.dataset.open}`; };
    tr.onkeydown = (ev) => { if (ev.key === "Enter") tr.onclick(); };
  });
  labelStackCells();
  bindActionButtons(orders);

  const btn = document.getElementById("btn-worker");
  btn.onclick = async () => {
    btn.disabled = true;
    const paused = worker.worker === "PAUSED";
    try {
      const res = await api(`/v1/operator/worker/${paused ? "resume" : "pause"}`, { method: "POST" });
      toast(res.worker === "PAUSED" ? "Worker dijeda" : "Worker berjalan lagi");
    } catch (err) {
      toast(`Gagal: ${err.message}`, "error");
    }
    refresh();
  };
}

// Label sel tabel untuk tampilan ponsel (setiap baris menjadi kartu)
function labelStackCells() {
  $app.querySelectorAll("table.stack").forEach((t) => {
    const heads = [...t.querySelectorAll("thead th")].map((th) => th.textContent);
    t.querySelectorAll("tbody tr").forEach((tr) => [...tr.cells].forEach((td, i) => { td.dataset.l = heads[i] || ""; }));
  });
}

// ---------- detail ----------

function flow(order) {
  if (!FLOW.includes(order.status)) return "";
  const at = FLOW.indexOf(order.status);
  return `<ol class="flow" aria-label="Alur status">${FLOW.map((s, i) => `
    <li class="${i < at ? "done" : i === at ? "now" : ""}" ${i === at ? 'aria-current="step"' : ""}>${esc(STATUS_LABEL[s])}</li>`).join("")}</ol>`;
}

async function loadDetail(txid) {
  let order;
  try {
    order = await api(`/v1/operator/orders/${encodeURIComponent(txid)}`);
  } catch (err) {
    if (err.status === 404) {
      $app.innerHTML = `<a href="#/" class="back">${icon("back", "ic ic-sm")} Kembali ke antrean</a><section class="panel"><p>Pesanan tidak ditemukan.</p></section>`;
      return;
    }
    throw err;
  }
  const timeline = order.timeline.map((t) => `
      <li>
        <div class="tl-head"><span class="num muted">v${t.aggregate_version}</span>
          ${t.previous_status ? badge(t.previous_status) + icon("arrow", "ic ic-sm muted") : ""}${badge(t.status)}
          ${t.reason ? `<span class="reason">${reasonText(t.reason)}</span>` : ""}</div>
        <div class="muted small">${time(t.occurred_at)} ·
          ${t.delivery === "SENT"
            ? `<span class="ok">terkirim ke Kafka ${time(t.sent_at)}</span>`
            : '<span class="warn">belum terkirim ke Kafka</span>'}</div>
        <div class="muted small">event_id <code>${esc(t.event_id)}</code></div>
      </li>`).join("");

  $app.innerHTML = `
    <a href="#/" class="back">${icon("back", "ic ic-sm")} Kembali ke antrean</a>
    <section class="panel detail-hero st-${esc(order.status)}">
      <div class="dh-q"><span class="muted small">Antrean</span><span class="qn">#${esc(order.queue_number ?? "-")}</span></div>
      <div class="dh-main">
        <div class="dh-top">${badge(order.status)}<span class="muted">masuk ${time(order.received_at)} · ${ago(order.received_at)}</span></div>
        <h1>${esc(order.pickup_name || "-")}</h1>
        ${order.status_reason ? `<p class="reason">Alasan: ${reasonText(order.status_reason)}</p>` : ""}
        ${flow(order)}
      </div>
      <div class="dh-act">${actionButton(order, true) || '<span class="muted">Tidak ada tindakan lanjutan untuk status ini.</span>'}</div>
    </section>
    <div class="detail-grid">
      <section class="panel">
        <h2>Item pesanan</h2>
        <ul class="items">${order.items.map((i) => `
          <li><b class="num">${i.quantity}×</b><span>${esc(i.name)}</span><span class="muted num">${esc(i.menu_id)}</span></li>`).join("")
          || '<li class="muted">Tidak ada item (command tidak valid)</li>'}</ul>
        <p class="total"><span class="muted">Total</span><b class="num">${rupiah(order.total_price)}</b></p>
        ${order.note ? `<p class="note">Catatan: ${esc(order.note)}</p>` : ""}
        <details class="tech">
          <summary>Info teknis</summary>
          <dl class="meta">
            <dt>transaction_id</dt><dd><code>${esc(order.transaction_id)}</code></dd>
            <dt>correlation_id</dt><dd><code>${esc(order.correlation_id)}</code></dd>
            <dt>Versi</dt><dd class="num">v${order.aggregate_version}</dd>
            <dt>Diperbarui</dt><dd class="num">${time(order.updated_at)}</dd>
          </dl>
        </details>
      </section>
      <section class="panel">
        <h2>Timeline event</h2>
        <ol class="timeline">${timeline || '<li class="muted">Belum ada event</li>'}</ol>
      </section>
    </div>`;
  const det = $app.querySelector("details.tech");
  det.open = state.techOpen;
  det.ontoggle = () => { state.techOpen = det.open; };
  bindActionButtons([order]);
}

// ---------- status sistem (health) ----------

async function loadSystemStatus() {
  const el = document.getElementById("sys-status");
  if (!el) return;
  try {
    const res = await fetch(API + "/health/ready", { cache: "no-store" });
    const data = await res.json();
    const bad = Object.entries(data.components).filter(([, c]) => !c.ok).map(([name]) => name);
    el.className = `sys ${bad.length ? "sys-bad" : "sys-ok"}`;
    el.textContent = bad.length ? `Bermasalah: ${bad.join(", ")}` : "Sistem siap";
    el.title = Object.entries(data.components).map(([n, c]) => `${n}: ${c.detail}`).join("\n");
  } catch {
    el.className = "sys sys-bad";
    el.textContent = "Status sistem tidak diketahui";
  }
}

// ---------- routing & polling ----------

async function refresh() {
  const hash = location.hash || "#/";
  if (!state.token) {
    if (hash !== "#/login") location.hash = "#/login";
    return;
  }
  try {
    const m = hash.match(/^#\/orders\/(.+)$/);
    if (m) await loadDetail(decodeURIComponent(m[1]));
    else await loadDashboard();
    banner(null);
  } catch (err) {
    if (err.status !== 401) banner(`${err.message}. Data yang tampil mungkin sudah tidak terbaru; mencoba lagi otomatis...`);
  }
  loadSystemStatus();
}

function route() {
  clearInterval(state.pollTimer);
  renderTopbar();
  if (!state.token || location.hash === "#/login") {
    if (state.token) {
      location.hash = "#/";
      return;
    }
    banner(null);
    renderLogin();
    return;
  }
  window.scrollTo(0, 0);
  $app.innerHTML = '<p class="muted loading"><span class="spin" aria-hidden="true"></span> Memuat...</p>';
  refresh();
  state.pollTimer = setInterval(refresh, POLL_MS);
}

window.addEventListener("hashchange", route);
route();
