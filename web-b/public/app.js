/*
 * UI B — Dapur Kantin (operator).
 *
 * Tampilan (hash routing):
 *   #/login          login operator
 *   #/               antrean + ringkasan + kontrol worker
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
const FILTERS = [
  ["ACTIVE", "Aktif"],
  ["ALL", "Semua"],
  ["READY", "Siap diambil"],
  ["PICKED_UP", "Sudah diambil"],
  ["REJECTED", "Ditolak"],
  ["FAILED", "Gagal"],
];

const state = {
  token: sessionStorage.getItem("b_token"),
  username: sessionStorage.getItem("b_user"),
  filter: "ACTIVE",
  pollTimer: null,
  busy: new Set(), // transaction_id yang sedang diubah statusnya (cegah klik ganda)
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
    <span id="sys-status" class="sys"></span>
    <span class="muted">${esc(state.username)}</span>
    <button class="btn btn-ghost" id="btn-logout">Keluar</button>`;
  document.getElementById("btn-logout").onclick = () => logout("Anda sudah keluar.");
}

function renderLogin() {
  $app.innerHTML = `
    <section class="card login">
      <h1>Masuk operator dapur</h1>
      <form id="login-form">
        <label>Username <input name="username" autocomplete="username" required maxlength="50"></label>
        <label>Password <input name="password" type="password" autocomplete="current-password" required maxlength="200"></label>
        <p id="login-error" class="error" hidden></p>
        <button class="btn btn-primary" type="submit">Masuk</button>
      </form>
    </section>`;
  const form = document.getElementById("login-form");
  form.username.focus();
  form.onsubmit = async (ev) => {
    ev.preventDefault();
    const errEl = document.getElementById("login-error");
    errEl.hidden = true;
    const btn = form.querySelector("button");
    btn.disabled = true;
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

function actionButton(order) {
  const action = NEXT_ACTION[order.status];
  if (!action) return "";
  const busy = state.busy.has(order.transaction_id);
  return `<button class="btn btn-primary btn-sm" data-advance="${esc(order.transaction_id)}" ${busy ? "disabled" : ""}>
    ${busy ? "Menyimpan..." : esc(action.label)}</button>`;
}

function bindActionButtons(orders) {
  const byId = new Map(orders.map((o) => [o.transaction_id, o]));
  $app.querySelectorAll("[data-advance]").forEach((btn) => {
    btn.onclick = (ev) => {
      ev.stopPropagation();
      const order = byId.get(btn.dataset.advance);
      if (order) advance(order);
    };
  });
}

// ---------- antrean + ringkasan + worker ----------

function renderSummary(summary) {
  const c = summary.orders_by_status;
  const tiles = ["ACCEPTED", "PREPARING", "READY", "PICKED_UP", "REJECTED", "FAILED"]
    .map((s) => `<div class="tile"><div class="tile-num">${c[s] ?? 0}</div><div class="tile-label">${badge(s)}</div></div>`)
    .join("");
  const low = summary.low_stock.length
    ? summary.low_stock
        .map((m) => `<li><span>${esc(m.name)}</span><b class="${m.portions_left === 0 ? "danger" : ""}">${m.portions_left}</b>${m.is_active ? "" : ' <span class="muted">(nonaktif)</span>'}</li>`)
        .join("")
    : '<li class="muted">Semua menu stoknya aman</li>';
  return `
    <section class="card">
      <h2>Ringkasan</h2>
      <div class="tiles">${tiles}</div>
      <div class="summary-foot">
        <div>
          <h3>Stok menipis (≤ 5 porsi)</h3>
          <ul class="lowstock">${low}</ul>
        </div>
        <div>
          <h3>Event belum terkirim ke Kafka</h3>
          <p class="big ${summary.outbox_pending ? "warn" : ""}">${summary.outbox_pending}</p>
        </div>
      </div>
    </section>`;
}

function renderWorker(worker) {
  const paused = worker.worker === "PAUSED";
  return `
    <section class="card worker ${paused ? "worker-paused" : ""}">
      <h2>Worker pesanan (RabbitMQ)</h2>
      <p class="worker-state">${paused ? "⏸ PAUSED" : "▶ RUNNING"}</p>
      <p>Pesanan menunggu di queue: <b>${worker.queue_depth ?? "?"}</b></p>
      <p class="muted">${paused
        ? "Pesanan baru tetap masuk ke queue dan akan diproses saat worker dilanjutkan."
        : "Pesanan baru dari aplikasi pemesanan diproses otomatis."}</p>
      <button class="btn ${paused ? "btn-primary" : "btn-warn"}" id="btn-worker">${paused ? "Lanjutkan worker" : "Jeda worker"}</button>
    </section>`;
}

function renderOrderTable(orders) {
  const shown = orders.filter((o) =>
    state.filter === "ALL" ? true : state.filter === "ACTIVE" ? ACTIVE.has(o.status) : o.status === state.filter);
  const tabs = FILTERS.map(([key, label]) =>
    `<button class="tab ${state.filter === key ? "tab-on" : ""}" data-filter="${key}">${label}</button>`).join("");
  const rows = shown.length
    ? shown.map((o) => `
        <tr data-open="${esc(o.transaction_id)}" class="clickable">
          <td class="q">${o.queue_number ? "#" + o.queue_number : "-"}</td>
          <td>${esc(o.pickup_name || "-")}</td>
          <td>${o.items.map((i) => `${esc(i.name)} ×${i.quantity}`).join("<br>")}${o.note ? `<div class="note">Catatan: ${esc(o.note)}</div>` : ""}</td>
          <td>${badge(o.status)}${o.status_reason ? `<div class="reason">${reasonText(o.status_reason)}</div>` : ""}</td>
          <td class="muted">v${o.aggregate_version}</td>
          <td class="muted">${time(o.received_at)}</td>
          <td>${actionButton(o)}</td>
        </tr>`).join("")
    : `<tr><td colspan="7" class="muted center">Tidak ada pesanan${state.filter === "ACTIVE" ? " aktif" : ""}.</td></tr>`;
  return `
    <section class="card">
      <div class="card-head">
        <h2>Antrean pesanan</h2>
        <div class="tabs">${tabs}</div>
      </div>
      <table class="orders">
        <thead><tr><th>No.</th><th>Pemesan</th><th>Item</th><th>Status</th><th>Versi</th><th>Masuk</th><th></th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </section>`;
}

async function loadDashboard() {
  const [orders, summary, worker] = await Promise.all([
    api("/v1/operator/orders?limit=200"),
    api("/v1/operator/summary"),
    api("/v1/operator/worker"),
  ]);
  $app.innerHTML = `
    <div class="grid">
      <div class="col-main">${renderOrderTable(orders)}</div>
      <div class="col-side">${renderWorker(worker)}${renderSummary(summary)}</div>
    </div>
    <p class="muted small">Diperbarui ${time(new Date().toISOString())} · otomatis setiap ${POLL_MS / 1000} detik</p>`;

  $app.querySelectorAll("[data-filter]").forEach((b) => (b.onclick = () => { state.filter = b.dataset.filter; refresh(); }));
  $app.querySelectorAll("[data-open]").forEach((tr) => (tr.onclick = () => { location.hash = `#/orders/${tr.dataset.open}`; }));
  bindActionButtons(orders);

  const btn = document.getElementById("btn-worker");
  btn.onclick = async () => {
    btn.disabled = true;
    const paused = worker.worker === "PAUSED";
    try {
      const res = await api(`/v1/operator/worker/${paused ? "resume" : "pause"}`, { method: "POST" });
      toast(`Worker ${res.worker}`);
    } catch (err) {
      toast(`Gagal: ${err.message}`, "error");
    }
    refresh();
  };
}

// ---------- detail ----------

async function loadDetail(txid) {
  let order;
  try {
    order = await api(`/v1/operator/orders/${encodeURIComponent(txid)}`);
  } catch (err) {
    if (err.status === 404) {
      $app.innerHTML = `<section class="card"><p>Pesanan tidak ditemukan.</p><a href="#/">← Kembali ke antrean</a></section>`;
      return;
    }
    throw err;
  }
  const timeline = order.timeline.map((t) => `
      <li>
        <div class="tl-head">v${t.aggregate_version} · ${t.previous_status ? badge(t.previous_status) + " → " : ""}${badge(t.status)}
          ${t.reason ? `<span class="reason">${reasonText(t.reason)}</span>` : ""}</div>
        <div class="muted small">${time(t.occurred_at)} ·
          ${t.delivery === "SENT"
            ? `terkirim ke Kafka ${time(t.sent_at)}`
            : '<span class="warn">belum terkirim ke Kafka (PENDING)</span>'}
          · event_id <code>${esc(t.event_id)}</code></div>
      </li>`).join("");

  $app.innerHTML = `
    <a href="#/" class="back">← Kembali ke antrean</a>
    <div class="grid">
      <section class="card col-main">
        <div class="card-head">
          <h2>Pesanan ${order.queue_number ? "#" + order.queue_number : ""} · ${esc(order.pickup_name || "-")}</h2>
          ${badge(order.status)}
        </div>
        ${order.status_reason ? `<p class="reason">Alasan: ${reasonText(order.status_reason)}</p>` : ""}
        <table class="items">
          <thead><tr><th>Menu</th><th>Jumlah</th></tr></thead>
          <tbody>${order.items.map((i) => `<tr><td>${esc(i.name)} <span class="muted">${esc(i.menu_id)}</span></td><td>×${i.quantity}</td></tr>`).join("")
            || '<tr><td colspan="2" class="muted">Tidak ada item (command tidak valid)</td></tr>'}</tbody>
        </table>
        <p>Total: <b>${rupiah(order.total_price)}</b></p>
        ${order.note ? `<p class="note">Catatan: ${esc(order.note)}</p>` : ""}
        <div class="actions">${actionButton(order) || '<span class="muted">Tidak ada tindakan lanjutan untuk status ini.</span>'}</div>
        <dl class="meta">
          <dt>transaction_id</dt><dd><code>${esc(order.transaction_id)}</code></dd>
          <dt>correlation_id</dt><dd><code>${esc(order.correlation_id)}</code></dd>
          <dt>Versi</dt><dd>v${order.aggregate_version}</dd>
          <dt>Masuk</dt><dd>${time(order.received_at)}</dd>
          <dt>Diperbarui</dt><dd>${time(order.updated_at)}</dd>
        </dl>
      </section>
      <section class="card col-side">
        <h2>Timeline event</h2>
        <ol class="timeline">${timeline || '<li class="muted">Belum ada event</li>'}</ol>
      </section>
    </div>`;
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
    el.textContent = bad.length ? `Sistem bermasalah: ${bad.join(", ")}` : "Sistem siap";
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
    if (err.status !== 401) banner(`⚠ ${err.message}. Data yang tampil mungkin sudah tidak terbaru; mencoba lagi otomatis...`);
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
  $app.innerHTML = '<p class="muted">Memuat...</p>';
  refresh();
  state.pollTimer = setInterval(refresh, POLL_MS);
}

window.addEventListener("hashchange", route);
route();
