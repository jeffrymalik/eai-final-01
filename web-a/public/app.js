/*
 * UI A — Pemesanan Kantin (mahasiswa).
 *
 * Tampilan (hash routing, maksimal 3 tampilan utama + login):
 *   #/login          login mahasiswa
 *   #/               katalog menu + keranjang (form pesanan)
 *   #/orders         daftar pesanan saya
 *   #/orders/<id>    detail pesanan + timeline status
 *
 * Semua panggilan lewat /api (diteruskan nginx ke app-a). Browser tidak pernah memanggil B,
 * RabbitMQ, atau Kafka. Status dibaca dari backend A dengan polling setiap POLL_MS.
 */
"use strict";

const API = "/api";
const POLL_MS = 4000;
const REQUEST_TIMEOUT_MS = 10000; // > timeout REST (3 s) + deadline gRPC (2 s) di backend A

const STATUS_LABEL = {
  PENDING: "Menunggu dapur",
  ACCEPTED: "Diterima dapur",
  PREPARING: "Sedang dimasak",
  READY: "Siap diambil",
  PICKED_UP: "Sudah diambil",
  REJECTED: "Ditolak dapur",
  FAILED: "Gagal diproses",
};
const STATUS_HINT = {
  PENDING: "Pesanan sudah tersimpan dan sedang dikirim ke antrean dapur. Belum diterima dapur.",
  ACCEPTED: "Dapur sudah menerima pesanan Anda.",
  PREPARING: "Pesanan sedang dimasak.",
  READY: "Silakan ambil pesanan di kantin.",
  PICKED_UP: "Pesanan sudah diambil. Selamat makan!",
  REJECTED: "Dapur menolak pesanan ini. Tidak ada pembayaran yang diproses.",
  FAILED: "Dapur gagal memproses pesanan ini. Silakan pesan ulang atau hubungi kantin.",
};
const REASON_LABEL = {
  OUT_OF_STOCK: "Habis",
  INSUFFICIENT_PORTIONS: "Porsi tidak cukup",
  MENU_INACTIVE: "Menu tidak dijual",
  MENU_NOT_FOUND: "Menu tidak ditemukan",
  INVALID_COMMAND: "Pesan tidak sesuai kontrak",
  RETRY_EXHAUSTED: "Gagal setelah beberapa kali percobaan",
};
const CATEGORY_LABEL = { MAKANAN: "Makanan", MINUMAN: "Minuman", CEMILAN: "Cemilan" };
const FINAL = new Set(["PICKED_UP", "REJECTED", "FAILED"]);

const state = {
  token: sessionStorage.getItem("a_token"),
  name: sessionStorage.getItem("a_name"),
  menu: null, // daftar menu terakhir dari backend A
  menuError: null,
  category: "ALL",
  cart: JSON.parse(sessionStorage.getItem("a_cart") || "{}"), // menu_id -> quantity
  note: "",
  idemKey: null, // Idempotency-Key untuk isi keranjang saat ini
  submitting: false,
  pollTimer: null,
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

function dateTime(iso) {
  if (!iso) return "-";
  const d = new Date(iso);
  return isNaN(d) ? esc(iso) : d.toLocaleString("id-ID", { hour12: false, dateStyle: "short", timeStyle: "medium" });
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

function uuid() {
  if (crypto.randomUUID) return crypto.randomUUID();
  return "10000000-1000-4000-8000-100000000000".replace(/[018]/g, (c) =>
    (c ^ (crypto.getRandomValues(new Uint8Array(1))[0] & (15 >> (c / 4)))).toString(16));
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
  toastTimer = setTimeout(() => (el.hidden = true), 5000);
}

// ---------- API ----------

class ApiError extends Error {
  constructor(status, code, message, details, correlationId) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
    this.correlationId = correlationId;
  }
}

async function api(path, { method = "GET", body, headers: extra = {} } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  const headers = { Accept: "application/json", ...extra };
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
      ? `Server tidak merespons dalam ${REQUEST_TIMEOUT_MS / 1000} detik`
      : "Server pemesanan tidak dapat dihubungi";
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
    throw new ApiError(401, "UNAUTHORIZED", "Sesi berakhir");
  }
  if (!res.ok) {
    const code = data?.code || `HTTP_${res.status}`;
    const message = data?.message || (res.status >= 502 ? "Server pemesanan tidak tersedia" : `Error HTTP ${res.status}`);
    throw new ApiError(res.status, code, message, data?.details, data?.correlation_id);
  }
  return data;
}

// ---------- auth ----------

function logout(message) {
  const token = state.token;
  state.token = null;
  state.name = null;
  sessionStorage.removeItem("a_token");
  sessionStorage.removeItem("a_name");
  if (token) {
    fetch(API + "/v1/auth/logout", { method: "POST", headers: { Authorization: `Bearer ${token}` } }).catch(() => {});
  }
  location.hash = "#/login";
  if (message) toast(message, "warn");
}

function renderChrome(route) {
  const nav = document.getElementById("nav");
  const right = document.getElementById("topbar-right");
  if (!state.token) {
    nav.innerHTML = "";
    right.innerHTML = "";
    return;
  }
  const count = Object.values(state.cart).reduce((a, b) => a + b, 0);
  nav.innerHTML = `
    <a href="#/" class="${route === "menu" ? "on" : ""}">Menu${count ? ` (${count})` : ""}</a>
    <a href="#/orders" class="${route === "orders" ? "on" : ""}">Pesanan saya</a>`;
  right.innerHTML = `
    <span class="muted">${esc(state.name)}</span>
    <button class="btn btn-ghost" id="btn-logout">Keluar</button>`;
  document.getElementById("btn-logout").onclick = () => logout("Anda sudah keluar.");
}

function renderLogin() {
  $app.innerHTML = `
    <section class="card login">
      <h1>Masuk mahasiswa</h1>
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
      state.name = res.display_name;
      sessionStorage.setItem("a_token", res.access_token);
      sessionStorage.setItem("a_name", res.display_name);
      location.hash = "#/";
    } catch (err) {
      errEl.textContent = err.message;
      errEl.hidden = false;
      btn.disabled = false;
    }
  };
}

// ---------- katalog + keranjang ----------

function saveCart() {
  sessionStorage.setItem("a_cart", JSON.stringify(state.cart));
  state.idemKey = null; // isi keranjang berubah -> pesanan baru, key baru
}

function setQty(menuId, qty) {
  if (qty <= 0) delete state.cart[menuId];
  else state.cart[menuId] = Math.min(qty, 10);
  saveCart();
  renderChrome("menu");
  renderMenuView();
}

async function loadMenu() {
  try {
    const res = await api("/v1/menu");
    state.menu = res.items;
    state.menuError = null;
    banner(null);
  } catch (err) {
    if (err.status === 401) return;
    state.menuError = err;
    banner(`Menu tidak dapat dimuat: ${err.message}`);
  }
  if (currentRoute().name === "menu") renderMenuView();
}

function menuCard(m) {
  const inCart = state.cart[m.menu_id] || 0;
  const soldOut = m.portions_left <= 0;
  const control = soldOut
    ? `<span class="small danger">Habis</span>`
    : inCart
      ? `<span class="qty">
           <button data-qty="${esc(m.menu_id)}" data-d="-1" aria-label="kurangi">−</button>
           <b>${inCart}</b>
           <button data-qty="${esc(m.menu_id)}" data-d="1" aria-label="tambah" ${inCart >= Math.min(10, m.portions_left) ? "disabled" : ""}>+</button>
         </span>`
      : `<button class="btn btn-primary btn-sm" data-qty="${esc(m.menu_id)}" data-d="1">Tambah</button>`;
  return `
    <div class="menu-item ${soldOut ? "soldout" : ""}">
      <span class="cat">${esc(CATEGORY_LABEL[m.category] || m.category)} · ${esc(m.menu_id)}</span>
      <span class="name">${esc(m.name)}</span>
      <div class="row">
        <span>${rupiah(m.price)}</span>
        <span class="small muted">sisa ${m.portions_left}</span>
      </div>
      <div class="row">${control}</div>
    </div>`;
}

function renderMenuView() {
  const cats = [["ALL", "Semua"], ["MAKANAN", "Makanan"], ["MINUMAN", "Minuman"], ["CEMILAN", "Cemilan"]];
  let menuHtml;
  if (state.menu === null && !state.menuError) {
    menuHtml = `<p class="empty">Memuat menu dari dapur...</p>`;
  } else if (state.menuError) {
    menuHtml = `
      <p class="error">Menu tidak tersedia: ${esc(state.menuError.message)}
        <span class="small muted">(${esc(state.menuError.code)}${state.menuError.correlationId ? `, correlation_id ${esc(state.menuError.correlationId)}` : ""})</span></p>
      <button class="btn btn-light" id="btn-reload">Coba lagi</button>`;
  } else {
    const shown = state.menu.filter((m) => state.category === "ALL" || m.category === state.category);
    menuHtml = shown.length ? `<div class="menu-grid">${shown.map(menuCard).join("")}</div>`
      : `<p class="empty">Tidak ada menu.</p>`;
  }

  const byId = new Map((state.menu || []).map((m) => [m.menu_id, m]));
  const lines = Object.entries(state.cart).map(([id, qty]) => ({ id, qty, m: byId.get(id) }));
  const total = lines.reduce((s, l) => s + (l.m ? l.m.price * l.qty : 0), 0);
  const cartHtml = lines.length
    ? lines.map((l) => `
        <div class="cart-line">
          <span>${esc(l.m ? l.m.name : l.id)} <span class="muted small">×${l.qty}</span></span>
          <span>${l.m ? rupiah(l.m.price * l.qty) : "-"}</span>
        </div>`).join("")
    : `<p class="empty">Keranjang kosong. Pilih menu di sebelah kiri.</p>`;

  $app.innerHTML = `
    <div class="grid">
      <section class="card">
        <div class="card-head">
          <h2>Menu hari ini</h2>
          <div class="tabs">${cats.map(([k, v]) => `<button class="tab ${state.category === k ? "tab-on" : ""}" data-cat="${k}">${v}</button>`).join("")}</div>
        </div>
        ${menuHtml}
      </section>
      <aside class="col-side">
        <section class="card">
          <h2>Keranjang</h2>
          ${cartHtml}
          ${lines.length ? `<div class="cart-total"><span>Total</span><span>${rupiah(total)}</span></div>` : ""}
          <label class="small muted" for="note">Catatan untuk dapur (opsional)</label>
          <textarea id="note" maxlength="200" rows="2" placeholder="mis. tidak pedas">${esc(state.note)}</textarea>
          <p id="order-error" class="error" hidden></p>
          <button class="btn btn-primary btn-block" id="btn-order" ${!lines.length || state.submitting ? "disabled" : ""}>
            ${state.submitting ? "Memeriksa ke dapur..." : "Pesan"}</button>
          <div class="hint">Saat menekan <b>Pesan</b>, ketersediaan menu dicek ke dapur (gRPC). Status awal
            pesanan adalah <b>Menunggu dapur</b> sampai dapur benar-benar menerimanya.</div>
        </section>
      </aside>
    </div>`;

  $app.querySelectorAll("[data-cat]").forEach((b) => (b.onclick = () => { state.category = b.dataset.cat; renderMenuView(); }));
  $app.querySelectorAll("[data-qty]").forEach((b) => (b.onclick = () => {
    const id = b.dataset.qty;
    setQty(id, (state.cart[id] || 0) + Number(b.dataset.d));
  }));
  const reload = document.getElementById("btn-reload");
  if (reload) reload.onclick = () => { state.menuError = null; state.menu = null; renderMenuView(); loadMenu(); };
  document.getElementById("note").oninput = (ev) => { state.note = ev.target.value; };
  document.getElementById("btn-order").onclick = submitOrder;
}

async function submitOrder() {
  const items = Object.entries(state.cart).map(([menu_id, quantity]) => ({ menu_id, quantity }));
  if (!items.length || state.submitting) return;
  // Key yang sama dipakai ulang jika pengguna menekan "Pesan" lagi untuk keranjang yang sama
  state.idemKey = state.idemKey || uuid();
  state.submitting = true;
  renderMenuView();
  try {
    const res = await api("/v1/orders", {
      method: "POST",
      body: { items, note: state.note.trim() || null },
      headers: { "Idempotency-Key": state.idemKey },
    });
    state.cart = {};
    state.note = "";
    saveCart();
    toast("Pesanan tersimpan, menunggu dapur.");
    location.hash = `#/orders/${res.transaction_id}`;
  } catch (err) {
    showOrderError(err);
  } finally {
    state.submitting = false;
    if (currentRoute().name === "menu") {
      const errEl = document.getElementById("order-error");
      const keep = errEl && !errEl.hidden ? errEl.innerHTML : null;
      renderMenuView();
      if (keep) {
        const el = document.getElementById("order-error");
        el.innerHTML = keep;
        el.hidden = false;
      }
    }
  }
}

function showOrderError(err) {
  if (err.status === 401) return;
  let html;
  if (err.code === "MENU_UNAVAILABLE") {
    const bad = (err.details?.items || []).map((i) =>
      `<li>${esc(i.menu_id)}: ${reasonText(i.reason)}${i.portions_left != null ? ` (sisa ${i.portions_left})` : ""}</li>`).join("");
    html = `Pesanan tidak dibuat. ${esc(err.message)}:<ul>${bad}</ul>`;
    loadMenu(); // segarkan sisa porsi
  } else if (err.code === "KITCHEN_TIMEOUT" || err.code === "KITCHEN_UNREACHABLE") {
    html = `Pesanan <b>tidak</b> dibuat. ${esc(err.message)}.`;
  } else {
    html = `Pesanan tidak dibuat. ${esc(err.message)}`;
  }
  if (err.correlationId) html += `<br><span class="small muted">correlation_id ${esc(err.correlationId)}</span>`;
  const el = document.getElementById("order-error");
  if (el) {
    el.innerHTML = html;
    el.hidden = false;
  }
  toast("Pesanan tidak dibuat", "error");
}

// ---------- daftar pesanan ----------

async function renderOrders() {
  let orders;
  try {
    orders = await api("/v1/orders");
    banner(null);
  } catch (err) {
    if (err.status === 401) return;
    banner(`Daftar pesanan tidak dapat dimuat: ${err.message}`);
    if (!$app.querySelector("table")) $app.innerHTML = `<section class="card"><h2>Pesanan saya</h2><p class="error">${esc(err.message)}</p></section>`;
    return;
  }
  if (currentRoute().name !== "orders") return;
  const rows = orders.map((o) => `
    <tr class="clickable" data-id="${esc(o.transaction_id)}">
      <td class="q">${o.queue_number != null ? "#" + o.queue_number : "-"}</td>
      <td>${badge(o.status)}${o.status_reason ? `<br><span class="reason">${reasonText(o.status_reason)}</span>` : ""}</td>
      <td>${o.items.map((i) => `${esc(i.name)} ×${i.quantity}`).join("<br>")}</td>
      <td>${rupiah(o.total_price)}</td>
      <td class="small">${dateTime(o.created_at)}</td>
    </tr>`).join("");
  $app.innerHTML = `
    <section class="card">
      <div class="card-head"><h2>Pesanan saya</h2><span class="small muted">diperbarui otomatis tiap ${POLL_MS / 1000} detik</span></div>
      ${orders.length ? `
        <table>
          <thead><tr><th>Antrean</th><th>Status</th><th>Item</th><th>Total</th><th>Dibuat</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>` : `<p class="empty">Belum ada pesanan. <a href="#/">Pesan sekarang</a>.</p>`}
    </section>`;
  $app.querySelectorAll("tr[data-id]").forEach((tr) => (tr.onclick = () => (location.hash = `#/orders/${tr.dataset.id}`)));
}

// ---------- detail ----------

async function renderDetail(id) {
  let o;
  try {
    o = await api(`/v1/orders/${encodeURIComponent(id)}`);
    banner(null);
  } catch (err) {
    if (err.status === 401) return;
    if (err.status === 404 || err.status === 400) {
      $app.innerHTML = `<section class="card"><a class="back" href="#/orders">← Pesanan saya</a><p class="error">Pesanan tidak ditemukan.</p></section>`;
      stopPolling();
      return;
    }
    banner(`Status pesanan tidak dapat dimuat: ${err.message}`);
    return;
  }
  const r = currentRoute();
  if (r.name !== "detail" || r.id !== id) return;

  const d = o.dispatch;
  const dispatchText = !d ? "-"
    : d.status === "SENT" ? `terkirim ke antrean dapur ${time(d.sent_at)}`
      : `belum terkirim ke antrean (percobaan ${d.attempts})${d.last_error ? `: <span class="danger">${esc(d.last_error)}</span>` : ""}`;

  const timeline = o.timeline.slice().reverse().map((t) => `
    <li class="${t.ignored ? "tl-ignored" : ""}">
      <div class="tl-head">${badge(t.status)} <span class="small muted">v${t.aggregate_version} · ${time(t.at)}</span></div>
      ${t.reason ? `<div class="reason">${reasonText(t.reason)}</div>` : ""}
      ${t.ignored ? `<div class="small muted">diabaikan: versi lama, tidak menimpa status</div>` : ""}
      ${t.version_gap ? `<div class="small warn">ada versi yang terlewat, status terbaru diterapkan</div>` : ""}
      ${t.event_id ? `<div class="small muted">event_id <code>${esc(t.event_id)}</code></div>` : `<div class="small muted">dibuat di Aplikasi A</div>`}
    </li>`).join("");

  $app.innerHTML = `
    <a class="back" href="#/orders">← Pesanan saya</a>
    <div class="grid">
      <section class="card">
        <div class="status-hero">
          ${badge(o.status)}
          ${o.queue_number != null ? `<span class="big">#${o.queue_number}</span><span class="muted">nomor antrean</span>` : ""}
        </div>
        <p>${esc(STATUS_HINT[o.status] || "")}${o.status_reason ? ` <span class="reason">(${reasonText(o.status_reason)})</span>` : ""}</p>
        ${o.estimated_ready_at && !FINAL.has(o.status) ? `<p class="small">Perkiraan siap: <b>${time(o.estimated_ready_at)}</b></p>` : ""}
        <h3>Item</h3>
        <table class="items">
          <tbody>${o.items.map((i) => `<tr><td>${esc(i.name)}</td><td>×${i.quantity}</td><td>${rupiah(i.unit_price * i.quantity)}</td></tr>`).join("")}</tbody>
          <tfoot><tr><td><b>Total</b></td><td></td><td><b>${rupiah(o.total_price)}</b></td></tr></tfoot>
        </table>
        ${o.note ? `<p class="note">Catatan: ${esc(o.note)}</p>` : ""}
        <dl class="meta">
          <dt>transaction_id</dt><dd><code>${esc(o.transaction_id)}</code></dd>
          <dt>correlation_id</dt><dd><code>${esc(o.correlation_id)}</code></dd>
          <dt>versi</dt><dd>v${o.aggregate_version}</dd>
          <dt>command</dt><dd>${dispatchText}</dd>
          <dt>dibuat</dt><dd>${dateTime(o.created_at)}</dd>
        </dl>
      </section>
      <aside class="card">
        <h2>Timeline</h2>
        <ul class="timeline">${timeline}</ul>
        <p class="small muted">${FINAL.has(o.status) ? "Status akhir." : `Diperbarui otomatis tiap ${POLL_MS / 1000} detik.`}</p>
      </aside>
    </div>`;
  if (FINAL.has(o.status)) stopPolling();
}

// ---------- router ----------

function currentRoute() {
  const h = location.hash.replace(/^#/, "") || "/";
  if (h === "/login") return { name: "login" };
  if (h === "/orders") return { name: "orders" };
  const m = h.match(/^\/orders\/([0-9a-fA-F-]{36})$/);
  if (m) return { name: "detail", id: m[1] };
  return { name: "menu" };
}

function stopPolling() {
  clearInterval(state.pollTimer);
  state.pollTimer = null;
}

function poll(fn) {
  stopPolling();
  fn();
  state.pollTimer = setInterval(fn, POLL_MS);
}

function route() {
  stopPolling();
  banner(null);
  const r = currentRoute();
  if (!state.token && r.name !== "login") {
    location.hash = "#/login";
    return;
  }
  if (state.token && r.name === "login") {
    location.hash = "#/";
    return;
  }
  renderChrome(r.name === "detail" ? "orders" : r.name);
  if (r.name === "login") renderLogin();
  else if (r.name === "orders") { $app.innerHTML = `<p class="empty">Memuat...</p>`; poll(renderOrders); }
  else if (r.name === "detail") { $app.innerHTML = `<p class="empty">Memuat...</p>`; poll(() => renderDetail(r.id)); }
  else { renderMenuView(); loadMenu(); }
}

window.addEventListener("hashchange", route);
route();
