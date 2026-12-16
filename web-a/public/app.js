/*
 * UI A — Pemesanan Kantin (mahasiswa).
 *
 * Tampilan (hash routing, maksimal 3 tampilan utama + login):
 *   #/login          login mahasiswa
 *   #/               katalog menu + keranjang (form pesanan)
 *   #/orders         daftar pesanan saya
 *   #/orders/<id>    detail pesanan + progres + timeline status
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
  ACCEPTED: "Dapur sudah menerima pesanan Anda. Tunggu sebentar, pesanan akan segera dimasak.",
  PREPARING: "Pesanan Anda sedang dimasak.",
  READY: "Pesanan sudah siap. Silakan ambil di kantin dengan menyebutkan nomor antrean.",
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
// Urutan langkah yang dilihat mahasiswa pada pelacak pesanan
const STEPS = ["PENDING", "ACCEPTED", "PREPARING", "READY", "PICKED_UP"];
const STEP_LABEL = { PENDING: "Dikirim", ACCEPTED: "Diterima", PREPARING: "Dimasak", READY: "Siap", PICKED_UP: "Diambil" };

// Ikon SVG (gaya garis, satu set) — dekoratif, selalu didampingi teks
const ICON = {
  MAKANAN: '<path d="M4 11h16a8 8 0 0 1-16 0z"/><path d="M8 7c0-1.5 1.5-1.5 1.5-3M12 7c0-1.5 1.5-1.5 1.5-3M16 7c0-1.5 1.5-1.5 1.5-3"/>',
  MINUMAN: '<path d="M6 4h12l-1.5 16h-9z"/><path d="M6.5 9h11"/><path d="M14 4l2-2"/>',
  CEMILAN: '<circle cx="12" cy="12" r="8"/><circle cx="9" cy="10" r="1"/><circle cx="14" cy="9" r="1"/><circle cx="13" cy="14" r="1"/><circle cx="9.5" cy="14.5" r="1"/>',
  ALL: '<rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="7" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/><rect x="13" y="13" width="7" height="7" rx="1.5"/>',
  cart: '<path d="M3 4h2l2.4 11.2a1.5 1.5 0 0 0 1.5 1.2h8.6a1.5 1.5 0 0 0 1.5-1.1L21 8H6.2"/><circle cx="9.5" cy="20" r="1.3"/><circle cx="17.5" cy="20" r="1.3"/>',
  receipt: '<path d="M6 3h12v18l-3-2-3 2-3-2-3 2z"/><path d="M9 8h6M9 12h6"/>',
  check: '<path d="M5 12.5l4.5 4.5L19 7.5"/>',
  x: '<path d="M6 6l12 12M18 6L6 18"/>',
  back: '<path d="M15 5l-7 7 7 7"/>',
  info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8v.01"/>',
};
function icon(name, cls = "ic") {
  return `<svg class="${cls}" viewBox="0 0 24 24" aria-hidden="true">${ICON[name] || ""}</svg>`;
}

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
  return isNaN(d) ? esc(iso) : d.toLocaleString("id-ID", { hour12: false, dateStyle: "medium", timeStyle: "short" });
}

function time(iso) {
  if (!iso) return "-";
  const d = new Date(iso);
  return isNaN(d) ? esc(iso) : d.toLocaleTimeString("id-ID", { hour12: false, hour: "2-digit", minute: "2-digit" });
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

function cartCount() {
  return Object.values(state.cart).reduce((a, b) => a + b, 0);
}

function renderChrome(route) {
  const nav = document.getElementById("nav");
  const right = document.getElementById("topbar-right");
  if (!state.token) {
    nav.innerHTML = "";
    right.innerHTML = "";
    return;
  }
  const count = cartCount();
  nav.innerHTML = `
    <a href="#/" class="${route === "menu" ? "on" : ""}" ${route === "menu" ? 'aria-current="page"' : ""}>
      ${icon("ALL")}<span>Menu</span>${count ? `<span class="pill" aria-label="${count} item di keranjang">${count}</span>` : ""}</a>
    <a href="#/orders" class="${route === "orders" ? "on" : ""}" ${route === "orders" ? 'aria-current="page"' : ""}>
      ${icon("receipt")}<span>Pesanan saya</span></a>`;
  right.innerHTML = `
    <span class="who" title="${esc(state.name)}">${esc(state.name)}</span>
    <button class="btn btn-ghost" id="btn-logout">Keluar</button>`;
  document.getElementById("btn-logout").onclick = () => logout("Anda sudah keluar.");
}

function renderLogin() {
  const steps = [
    ["ALL", "Pilih menu", "Lihat menu hari ini dan sisa porsinya."],
    ["cart", "Pesan", "Ketersediaan dicek langsung ke dapur."],
    ["check", "Ambil", "Ambil saat status berubah menjadi Siap diambil."],
  ];
  $app.innerHTML = `
    <div class="login-wrap">
      <section class="login-hero">
        <h1>Pesan makan siang tanpa antre</h1>
        <p class="lead">Pilih menu, kirim pesanan, lalu pantau statusnya sampai siap diambil.</p>
        <ol class="how">${steps.map(([ic, t, d]) => `
          <li>${icon(ic)}<div><b>${t}</b><span>${d}</span></div></li>`).join("")}
        </ol>
      </section>
      <section class="card login">
        <h2>Masuk mahasiswa</h2>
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
      state.name = res.display_name;
      sessionStorage.setItem("a_token", res.access_token);
      sessionStorage.setItem("a_name", res.display_name);
      location.hash = "#/";
    } catch (err) {
      errEl.textContent = err.message;
      errEl.hidden = false;
      btn.disabled = false;
      btn.textContent = "Masuk";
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

function stockText(m) {
  if (m.portions_left <= 0) return `<span class="stock stock-out">${icon("x", "ic ic-sm")}Habis</span>`;
  if (m.portions_left <= 5) return `<span class="stock stock-low">Sisa ${m.portions_left} porsi</span>`;
  return `<span class="stock">Sisa ${m.portions_left} porsi</span>`;
}

function menuCard(m) {
  const inCart = state.cart[m.menu_id] || 0;
  const soldOut = m.portions_left <= 0;
  const control = soldOut
    ? `<button class="btn btn-light btn-block" disabled>Habis</button>`
    : inCart
      ? `<div class="qty" role="group" aria-label="Jumlah ${esc(m.name)}">
           <button data-qty="${esc(m.menu_id)}" data-d="-1" aria-label="Kurangi ${esc(m.name)}">−</button>
           <b aria-live="polite">${inCart}</b>
           <button data-qty="${esc(m.menu_id)}" data-d="1" aria-label="Tambah ${esc(m.name)}" ${inCart >= Math.min(10, m.portions_left) ? "disabled" : ""}>+</button>
         </div>`
      : `<button class="btn btn-primary btn-block" data-qty="${esc(m.menu_id)}" data-d="1">Tambah</button>`;
  return `
    <article class="menu-item cat-${esc(m.category)} ${soldOut ? "soldout" : ""} ${inCart ? "picked" : ""}">
      <div class="menu-art">${icon(m.category, "ic ic-art")}<span>${esc(CATEGORY_LABEL[m.category] || m.category)}</span></div>
      <div class="menu-body">
        <h3 class="name">${esc(m.name)}</h3>
        <div class="row"><span class="price">${rupiah(m.price)}</span>${stockText(m)}</div>
        ${control}
      </div>
    </article>`;
}

function renderMenuView() {
  const cats = [["ALL", "Semua"], ["MAKANAN", "Makanan"], ["MINUMAN", "Minuman"], ["CEMILAN", "Cemilan"]];
  let menuHtml;
  if (state.menu === null && !state.menuError) {
    menuHtml = `<div class="menu-grid">${'<div class="menu-item skeleton"></div>'.repeat(6)}</div>`;
  } else if (state.menuError) {
    menuHtml = `
      <div class="state state-error">
        ${icon("info", "ic ic-lg")}
        <h3>Menu tidak tersedia</h3>
        <p>${esc(state.menuError.message)}</p>
        <p class="small muted">${esc(state.menuError.code)}${state.menuError.correlationId ? ` · correlation_id ${esc(state.menuError.correlationId)}` : ""}</p>
        <button class="btn btn-light" id="btn-reload">Coba lagi</button>
      </div>`;
  } else {
    const shown = state.menu.filter((m) => state.category === "ALL" || m.category === state.category);
    menuHtml = shown.length ? `<div class="menu-grid">${shown.map(menuCard).join("")}</div>`
      : `<div class="state"><p>Tidak ada menu di kategori ini.</p></div>`;
  }

  const byId = new Map((state.menu || []).map((m) => [m.menu_id, m]));
  const lines = Object.entries(state.cart).map(([id, qty]) => ({ id, qty, m: byId.get(id) }));
  const total = lines.reduce((s, l) => s + (l.m ? l.m.price * l.qty : 0), 0);
  const count = cartCount();
  const cartHtml = lines.length
    ? `<ul class="cart-lines">${lines.map((l) => `
        <li>
          <span class="cart-name">${esc(l.m ? l.m.name : l.id)}</span>
          <span class="cart-qty">×${l.qty}</span>
          <span class="cart-price">${l.m ? rupiah(l.m.price * l.qty) : "-"}</span>
        </li>`).join("")}</ul>
       <div class="cart-total"><span>Total</span><span>${rupiah(total)}</span></div>`
    : `<div class="cart-empty">${icon("cart", "ic ic-lg")}<p>Keranjang masih kosong.<br>Tekan <b>Tambah</b> pada menu.</p></div>`;

  $app.innerHTML = `
    <div class="page-head">
      <div>
        <h1>Menu hari ini</h1>
        <p class="muted">Halo, ${esc(state.name || "")}. Pilih menu lalu tekan <b>Pesan</b>.</p>
      </div>
    </div>
    <div class="grid">
      <section aria-label="Daftar menu">
        <div class="tabs" role="tablist" aria-label="Kategori menu">${cats.map(([k, v]) => `
          <button class="tab ${state.category === k ? "tab-on" : ""}" role="tab" aria-selected="${state.category === k}" data-cat="${k}">
            ${icon(k)}<span>${v}</span></button>`).join("")}
        </div>
        ${menuHtml}
      </section>
      <aside class="cart-col">
        <section class="card cart" id="cart" aria-labelledby="cart-title">
          <h2 id="cart-title">${icon("cart")} Keranjang ${count ? `<span class="pill">${count}</span>` : ""}</h2>
          ${cartHtml}
          <label class="field-label" for="note">Catatan untuk dapur <span class="muted">(opsional)</span></label>
          <textarea id="note" maxlength="200" rows="2" placeholder="mis. tidak pedas">${esc(state.note)}</textarea>
          <p id="order-error" class="error-box" role="alert" hidden></p>
          <button class="btn btn-primary btn-block btn-lg" id="btn-order" ${!lines.length || state.submitting ? "disabled" : ""}>
            ${state.submitting ? '<span class="spin" aria-hidden="true"></span> Memeriksa ke dapur...' : `Pesan${lines.length ? ` · ${rupiah(total)}` : ""}`}</button>
          <p class="hint">${icon("info", "ic ic-sm")}<span>Setelah dipesan, status awal adalah <b>Menunggu dapur</b> sampai dapur benar-benar menerima pesanan Anda.</span></p>
        </section>
      </aside>
    </div>
    ${lines.length ? `<a class="cart-bar" href="#cart"><span>${icon("cart")} ${count} item</span><b>${rupiah(total)}</b><span>Lihat keranjang</span></a>` : ""}`;

  $app.querySelectorAll("[data-cat]").forEach((b) => (b.onclick = () => { state.category = b.dataset.cat; renderMenuView(); }));
  $app.querySelectorAll("[data-qty]").forEach((b) => (b.onclick = () => {
    const id = b.dataset.qty;
    setQty(id, (state.cart[id] || 0) + Number(b.dataset.d));
  }));
  const reload = document.getElementById("btn-reload");
  if (reload) reload.onclick = () => { state.menuError = null; state.menu = null; renderMenuView(); loadMenu(); };
  document.getElementById("note").oninput = (ev) => { state.note = ev.target.value; };
  document.getElementById("btn-order").onclick = submitOrder;
  const bar = $app.querySelector(".cart-bar");
  if (bar) bar.onclick = (ev) => { ev.preventDefault(); document.getElementById("cart").scrollIntoView({ behavior: "smooth" }); };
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
    html = `<b>Pesanan tidak dibuat.</b> ${esc(err.message)}:<ul>${bad}</ul>`;
    loadMenu(); // segarkan sisa porsi
  } else if (err.code === "KITCHEN_TIMEOUT" || err.code === "KITCHEN_UNREACHABLE") {
    html = `<b>Pesanan tidak dibuat.</b> ${esc(err.message)}.`;
  } else {
    html = `<b>Pesanan tidak dibuat.</b> ${esc(err.message)}`;
  }
  if (err.correlationId) html += `<br><span class="small">correlation_id ${esc(err.correlationId)}</span>`;
  const el = document.getElementById("order-error");
  if (el) {
    el.innerHTML = html;
    el.hidden = false;
  }
  toast("Pesanan tidak dibuat", "error");
}

// ---------- progres status ----------

function progress(o, compact = false) {
  if (o.status === "REJECTED" || o.status === "FAILED") {
    return `<div class="progress progress-stop ${compact ? "compact" : ""}">${icon("x", "ic ic-sm")}<span>${esc(STATUS_LABEL[o.status])}</span></div>`;
  }
  // status akhir "Sudah diambil" -> semua langkah selesai
  const at = o.status === "PICKED_UP" ? STEPS.length : STEPS.indexOf(o.status);
  return `<ol class="progress ${compact ? "compact" : ""}" aria-label="Progres pesanan: ${esc(STATUS_LABEL[o.status] || o.status)}">${STEPS.map((s, i) => `
    <li class="${i < at ? "done" : i === at ? "now" : ""}" ${i === at ? 'aria-current="step"' : ""}>
      <span class="dot">${i < at ? icon("check", "ic ic-xs") : ""}</span>${compact ? "" : `<span class="lbl">${STEP_LABEL[s]}</span>`}
    </li>`).join("")}</ol>`;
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
    if (!$app.querySelector(".order-list")) $app.innerHTML = `<div class="state state-error">${icon("info", "ic ic-lg")}<h3>Pesanan tidak dapat dimuat</h3><p>${esc(err.message)}</p></div>`;
    return;
  }
  if (currentRoute().name !== "orders") return;
  const active = orders.filter((o) => !FINAL.has(o.status)).length;
  const cards = orders.map((o) => `
    <li>
      <a class="order-card st-${esc(o.status)}" href="#/orders/${esc(o.transaction_id)}">
        <div class="oc-queue"><span>Antrean</span><b>${o.queue_number != null ? "#" + o.queue_number : "—"}</b></div>
        <div class="oc-main">
          <div class="oc-top">${badge(o.status)}<span class="small muted">${dateTime(o.created_at)}</span></div>
          <p class="oc-items">${o.items.map((i) => `${esc(i.name)} ×${i.quantity}`).join(", ")}</p>
          ${o.status_reason ? `<p class="reason">${reasonText(o.status_reason)}</p>` : ""}
          ${progress(o, true)}
        </div>
        <div class="oc-total">${rupiah(o.total_price)}</div>
      </a>
    </li>`).join("");
  $app.innerHTML = `
    <div class="page-head">
      <div>
        <h1>Pesanan saya</h1>
        <p class="muted">${orders.length ? `${active} pesanan masih berjalan · diperbarui otomatis tiap ${POLL_MS / 1000} detik` : "Belum ada pesanan."}</p>
      </div>
      <a class="btn btn-light" href="#/">${icon("ALL")} Pesan lagi</a>
    </div>
    ${orders.length ? `<ul class="order-list">${cards}</ul>`
      : `<div class="state">${icon("receipt", "ic ic-lg")}<h3>Belum ada pesanan</h3><p>Pesanan yang Anda buat akan muncul di sini.</p><a class="btn btn-primary" href="#/">Lihat menu</a></div>`}`;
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
      $app.innerHTML = `<a class="back" href="#/orders">${icon("back", "ic ic-sm")} Pesanan saya</a><div class="state state-error"><h3>Pesanan tidak ditemukan</h3></div>`;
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
      <div class="tl-head">${badge(t.status)} <time class="small muted">${time(t.at)}</time></div>
      ${t.reason ? `<div class="reason">${reasonText(t.reason)}</div>` : ""}
      ${t.ignored ? `<div class="small muted">Diabaikan: versi lama, tidak menimpa status.</div>` : ""}
      ${t.version_gap ? `<div class="small warn">Ada versi yang terlewat, status terbaru diterapkan.</div>` : ""}
      <div class="tl-tech small muted">v${t.aggregate_version} · ${t.event_id ? `event_id <code>${esc(t.event_id)}</code>` : "dibuat di Aplikasi A"}</div>
    </li>`).join("");

  $app.innerHTML = `
    <a class="back" href="#/orders">${icon("back", "ic ic-sm")} Pesanan saya</a>
    <section class="hero st-${esc(o.status)}" aria-live="polite">
      <div class="hero-queue">
        <span>Nomor antrean</span>
        <b>${o.queue_number != null ? "#" + o.queue_number : "—"}</b>
      </div>
      <div class="hero-main">
        ${badge(o.status)}
        <h1>${esc(STATUS_LABEL[o.status] || o.status)}</h1>
        <p>${esc(STATUS_HINT[o.status] || "")}${o.status_reason ? ` <span class="reason">(${reasonText(o.status_reason)})</span>` : ""}</p>
        ${o.estimated_ready_at && !FINAL.has(o.status) ? `<p class="eta">Perkiraan siap pukul <b>${time(o.estimated_ready_at)}</b></p>` : ""}
      </div>
      ${progress(o)}
    </section>
    <div class="grid">
      <section class="card">
        <h2>Rincian pesanan</h2>
        <ul class="cart-lines">${o.items.map((i) => `
          <li><span class="cart-name">${esc(i.name)}</span><span class="cart-qty">×${i.quantity}</span><span class="cart-price">${rupiah(i.unit_price * i.quantity)}</span></li>`).join("")}
        </ul>
        <div class="cart-total"><span>Total</span><span>${rupiah(o.total_price)}</span></div>
        ${o.note ? `<p class="note">Catatan: ${esc(o.note)}</p>` : ""}
        <p class="small muted">Dipesan ${dateTime(o.created_at)}</p>
        <details class="tech">
          <summary>Info teknis</summary>
          <dl class="meta">
            <dt>transaction_id</dt><dd><code>${esc(o.transaction_id)}</code></dd>
            <dt>correlation_id</dt><dd><code>${esc(o.correlation_id)}</code></dd>
            <dt>versi</dt><dd>v${o.aggregate_version}</dd>
            <dt>command</dt><dd>${dispatchText}</dd>
          </dl>
          <p class="small muted">Versi dan event_id tiap status ditampilkan di riwayat status.</p>
        </details>
      </section>
      <aside class="card">
        <h2>Riwayat status</h2>
        <ul class="timeline ${state.techOpen ? "show-tech" : ""}">${timeline}</ul>
        <p class="small muted">${FINAL.has(o.status) ? "Status akhir." : `Diperbarui otomatis tiap ${POLL_MS / 1000} detik.`}</p>
      </aside>
    </div>`;
  // pertahankan <details> tetap terbuka saat polling merender ulang
  const det = $app.querySelector("details.tech");
  det.open = state.techOpen === true;
  det.ontoggle = () => {
    state.techOpen = det.open;
    $app.querySelector(".timeline").classList.toggle("show-tech", det.open);
  };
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
  document.body.dataset.view = r.name;
  renderChrome(r.name === "detail" ? "orders" : r.name);
  window.scrollTo(0, 0);
  if (r.name === "login") renderLogin();
  else if (r.name === "orders") { $app.innerHTML = `<div class="state"><span class="spin" aria-hidden="true"></span> Memuat pesanan...</div>`; poll(renderOrders); }
  else if (r.name === "detail") { $app.innerHTML = `<div class="state"><span class="spin" aria-hidden="true"></span> Memuat status...</div>`; poll(() => renderDetail(r.id)); }
  else { renderMenuView(); loadMenu(); }
}

window.addEventListener("hashchange", route);
route();
