"use strict";
/* CollabNet UI — JavaScript thuần phía client. Nói chuyện với gateway cục bộ qua fetch/XHR và nhận cập nhật
   realtime qua Server-Sent Events. Mọi nội dung do người dùng nhập đều đi qua textContent (không dùng innerHTML).
   Tính năng kiểu Zalo: trả lời, thả cảm xúc, thu hồi, ghim, chuyển tiếp, xoá ở phía tôi, "đang soạn tin",
   "đã nhận / đã xem", "truy cập X phút trước", nhóm tự tạo, tìm tin nhắn, @nhắc tên, xem ảnh phóng to. */
const $ = (id) => document.getElementById(id);
const H = { "X-Requested-With": "collabnet" };
const MAX_TEXT = 8000, HARD_MAX_UPLOAD = 2 * 1024 ** 3, SPARK_N = 60;
const REACTIONS = ["❤️", "👍", "😆", "😮", "😢", "😡"];
const RECALL_WINDOW = 24 * 3600, TYPING_TTL = 4000, TYPING_EVERY = 2500;
const S = {
  user: null, peers: [], status: "offline", online: false,
  active: "*", pane: "list", panel: false,
  convs: new Map(),            // key ("*", "#nhóm" hoặc tên người) -> { key, items[], byId }
  unread: new Map(),           // key -> số tin chưa đọc
  mentions: new Set(),         // key các cuộc trò chuyện có tin chưa đọc nhắc tên mình
  drafts: new Map(), nodes: new Map(),
  files: new Map(), blobs: new Map(),   // File gốc (để gửi lại) và URL xem trước ảnh của file mình gửi
  maxFile: HARD_MAX_UPLOAD, filter: "", rtt: [], cwnd: [], nearBottom: true, pending: 0,
  known: {}, groups: new Map(), seenMine: {}, seenOthers: {},
  e2e: { enabled: false, peers: {} },   // mã hoá đầu cuối: ai có khoá + mã bảo mật của từng cặp
  typing: new Map(),           // conv -> Map(user -> hạn hết hiệu lực)
  reply: null, hidden: new Set(), search: { q: "", hits: [], idx: -1 }, lmId: null,
  lastTyping: { to: null, t: 0 },
};

/* ───────────────────────── tiện ích DOM ───────────────────────── */
const NS = "http://www.w3.org/2000/svg";
function el(tag, cls, text) { const e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; }
function icon(name, cls) {
  const s = document.createElementNS(NS, "svg"); s.setAttribute("class", "ic" + (cls ? " " + cls : ""));
  const u = document.createElementNS(NS, "use"); u.setAttribute("href", "#i-" + name); s.appendChild(u); return s;
}
function toast(text, kind) {
  const t = el("div", "toast " + (kind || ""), text); $("toasts").appendChild(t); setTimeout(() => t.remove(), 5200);
}
/* Định dạng số / ngày giờ theo ngôn ngữ giao diện (đổi ngôn ngữ thì tải lại trang). */
const LOC = LANG === "en" ? "en-GB" : "vi-VN";
const nf = new Intl.NumberFormat(LOC, { maximumFractionDigits: 1 });
const fmtSize = (n) => n < 1024 ? n + " B" : n < 1048576 ? nf.format(n / 1024) + " KB" : n < 1073741824 ? nf.format(n / 1048576) + " MB" : nf.format(n / 1073741824) + " GB";
const fmtTime = (ts) => new Date(ts * 1000).toLocaleTimeString(LOC, { hour: "2-digit", minute: "2-digit" });
const dayKey = (ts) => new Date(ts * 1000).toDateString();
function dayLabel(ts) {
  const d = new Date(ts * 1000), t = new Date(), y = new Date(Date.now() - 864e5);
  if (d.toDateString() === t.toDateString()) return tr("Hôm nay");
  if (d.toDateString() === y.toDateString()) return tr("Hôm qua");
  return d.toLocaleDateString(LOC, { weekday: "long", day: "numeric", month: "numeric" });
}
/* "Truy cập 5 phút trước" như Zalo. */
function fmtAgo(ts) {
  if (!ts) return "";
  const s = Math.max(0, Date.now() / 1000 - ts);
  if (s < 60) return tr("vừa xong");
  if (s < 3600) return Math.floor(s / 60) + tr(" phút trước");
  if (s < 86400) return Math.floor(s / 3600) + tr(" giờ trước");
  if (s < 7 * 86400) return Math.floor(s / 86400) + tr(" ngày trước");
  return new Date(ts * 1000).toLocaleDateString(LOC);
}
function hue(name) { let h = 0; for (const c of String(name)) h = (h * 31 + c.codePointAt(0)) % 360; return h; }
const isGroup = (k) => typeof k === "string" && k.startsWith("#");
const isMulti = (k) => k === "*" || isGroup(k);
function convName(k) {
  if (k === "*") return tr("Cả nhóm");
  if (isGroup(k)) { const g = S.groups.get(k); return g ? g.name : tr("Nhóm"); }
  return k;
}
function avatar(key, cls, presence) {
  const a = el("div", "av" + (cls ? " " + cls : ""));
  if (key === "*") { a.classList.add("grp"); a.appendChild(icon("users")); }
  else if (isGroup(key)) { a.classList.add("grp", "own"); a.style.setProperty("--h", hue(key)); a.textContent = (Array.from(convName(key))[0] || "#").toUpperCase(); }
  else { a.style.setProperty("--h", hue(key)); a.textContent = (Array.from(key)[0] || "?").toUpperCase(); }
  if (presence !== undefined) a.appendChild(el("i", "pres" + (presence ? "" : " off")));
  return a;
}
/* Chuyển thông báo lỗi tiếng Anh của server sang tiếng Việt dễ hiểu. */
function vi(t) {
  t = String(t || "");
  let m;
  if ((m = t.match(/New server pinned: (.*)/))) return tr("Đã ghi nhớ khoá của server (") + m[1].slice(0, 17) + "…).";
  if (/Reconnected to server/i.test(t)) return tr("Đã kết nối lại với server.");
  if ((m = t.match(/End-to-end key of (.+) changed/))) return tr("Khoá mã hoá đầu cuối của ") + m[1] + tr(" vừa thay đổi (đổi máy hoặc cài lại). Hãy so lại mã bảo mật.");
  if (/Re-login failed/i.test(t)) return tr("Đăng nhập lại thất bại: ") + vi(t.replace(/^Re-login failed:\s*/i, ""));
  if (/SERVER KEY CHANGED/i.test(t)) return tr("Khoá của server đã thay đổi (có thể bị tấn công man-in-the-middle). Đã từ chối kết nối.");
  if (/wrong password/i.test(t)) return tr("Sai mật khẩu.");
  if (/password too short/i.test(t)) return tr("Mật khẩu cần ít nhất 4 ký tự.");
  if (/invalid username/i.test(t)) return tr("Tên người dùng gồm 2–24 ký tự: chữ, số, _ . -");
  if (/is not online/i.test(t)) return tr("Người nhận đang offline.");
  if (/too large|invalid or too large/i.test(t)) return tr("File vượt quá giới hạn của server.");
  if (/corrupted or incomplete/i.test(t)) return tr("File bị lỗi hoặc truyền chưa đủ.");
  if (/logged in from another/i.test(t)) return tr("Tài khoản này vừa đăng nhập ở nơi khác.");
  if (/rejected by server/i.test(t)) return tr("Server từ chối file này.");
  if (/upload interrupted/i.test(t)) return tr("Đã dừng gửi.");
  if (/peer key mismatch/i.test(t)) return tr("Khoá của người nhận đã thay đổi. Đã từ chối kết nối P2P.");
  if (/peer-to-peer/i.test(t)) return tr("Không kết nối trực tiếp (P2P) được tới người nhận. Kiểm tra firewall / mạng LAN.");
  if (/not a member of this group/i.test(t)) return tr("Bạn không còn là thành viên của nhóm này.");
  if (/only the group owner/i.test(t)) return tr("Chỉ trưởng nhóm mới xoá được thành viên.");
  if (/needs a name and at least one/i.test(t)) return tr("Nhóm cần có tên và ít nhất một thành viên khác.");
  if (/own messages/i.test(t)) return tr("Chỉ thu hồi được tin của chính bạn.");
  if (/too late to recall/i.test(t)) return tr("Chỉ thu hồi được tin gửi trong vòng 24 giờ.");
  if (/message not found/i.test(t)) return tr("Không tìm thấy tin nhắn (có thể chưa lưu trên server).");
  if (/not available on this machine/i.test(t)) return tr("File không còn trên máy này nên không chuyển tiếp được.");
  if (/not connected/i.test(t)) return tr("Chưa kết nối tới server.");
  return t;
}
async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : { method: "POST", headers: { ...H, "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(d.error || r.statusText);
  return d;
}
const act = (op, args) => api("/api/action", { op, ...args });

/* ───────────────────────── dữ liệu hội thoại ───────────────────────── */
function conv(key) {
  let c = S.convs.get(key);
  if (!c) { c = { key, items: [], byId: new Map() }; S.convs.set(key, c); }
  return c;
}
const convKey = (it) => (isMulti(it.to) ? it.to : it.mine ? it.to : it.from);
const visible = (it) => !S.hidden.has(it.id);
/* Xếp theo ts của server: mỗi tin đi một stream riêng nên có thể đến không đúng thứ tự (đó là cái giá của việc không bị HoL). */
function addItem(it) {
  const c = conv(convKey(it));
  const old = c.byId.get(it.id);
  if (old) { Object.assign(old, it); return { c, it: old, isNew: false }; }
  c.byId.set(it.id, it);
  let i = c.items.length;
  while (i > 0 && c.items[i - 1].ts > it.ts) i--;
  c.items.splice(i, 0, it);
  return { c, it, isNew: true, last: i === c.items.length - 1 };
}
function findItem(id) {
  for (const c of S.convs.values()) { const it = c.byId.get(id); if (it) return { c, it }; }
  return null;
}
function removeItem(id) {
  const f = findItem(id); if (!f) return;
  f.c.byId.delete(id); f.c.items.splice(f.c.items.indexOf(f.it), 1);
  const n = S.nodes.get(id); if (n) { n.row.remove(); S.nodes.delete(id); }
}
function asItem(m) {
  if (m.kind === "file" || m.type === "file") {
    const it = { type: "file", phase: "net", status: "queued", done: 0, ...m };
    delete it.kind;
    return it;
  }
  if (m.kind === "sys" || m.type === "sys") return { ...m, type: "sys" };
  return { type: "msg", ...m };
}
function hydrate(snap) {
  for (const m of snap.history || []) addItem(asItem(m));
  for (const f of snap.files || []) { const old = findItem(f.id); if (!old || old.it.phase !== "upload") addItem({ type: "file", phase: "net", ...f }); }
  recountUnread();
  renderAll(true);
}
const mentionsMe = (it) => it.type === "msg" && !it.mine && S.user && new RegExp("(^|[^\\w.-])@" + S.user.replace(/[.\\-]/g, "\\$&") + "(?![\\w-])", "i").test(it.text || "");
function notifyIncoming(key, it) {
  if (it.mine || it.type === "sys") return;
  if (key !== S.active || document.hidden) {
    S.unread.set(key, (S.unread.get(key) || 0) + 1);
    if (mentionsMe(it)) { S.mentions.add(key); toast(it.from + tr(" đã nhắc đến bạn trong ") + convName(key)); }
    updateTitle();
  }
}
/* Số tin chưa đọc tính lại từ mốc "đã xem" mà server lưu: đăng nhập lại / máy khác vẫn đúng. */
function recountUnread() {
  S.unread.clear(); S.mentions.clear();
  for (const c of S.convs.values()) {
    if (c.key === S.active && !document.hidden) continue;
    const since = +(S.seenMine[c.key] || 0);
    let n = 0, at = false;
    for (const it of c.items) if (!it.mine && it.type !== "sys" && it.ts > since && visible(it)) { n++; if (mentionsMe(it)) at = true; }
    if (n) S.unread.set(c.key, n);
    if (at) S.mentions.add(c.key);
  }
  updateTitle();
}
function updateTitle() {
  let n = 0; for (const v of S.unread.values()) n += v;
  document.title = (n ? "(" + n + ") " : "") + "CollabNet";
}
let seenTimer = 0;
/* Báo server "đã xem" tới tin mới nhất của người khác trong cuộc trò chuyện đang mở. */
function markSeen() {
  clearTimeout(seenTimer);
  seenTimer = setTimeout(() => {
    const k = S.active; if (!S.online || document.hidden || !S.user) return;
    let ts = 0; for (const it of conv(k).items) if (!it.mine && it.ts > ts) ts = it.ts;
    if (!ts || ts <= +(S.seenMine[k] || 0)) return;
    S.seenMine[k] = ts;
    act("seen", { conv: k, ts }).catch(() => {});
  }, 300);
}

/* ───────────────────────── vẽ danh sách hội thoại ───────────────────────── */
const dirty = new Set(); let raf = 0;
function schedule(k) { dirty.add(k); if (!raf) raf = requestAnimationFrame(() => { raf = 0; const d = [...dirty]; dirty.clear(); for (const x of d) ({ rail: renderRail, head: renderHead, panel: renderFiles }[x])(); }); }
const others = () => S.peers.filter((p) => p.user !== S.user);
const peerOf = (k) => S.peers.find((p) => p.user === k);
function sysText(it) {
  const who = it.from === S.user ? tr("Bạn") : it.from, us = (it.users || []).map((u) => (u === S.user ? tr("bạn") : u)).join(", ");
  switch (it.sys) {
    case "create": return who + tr(" đã tạo nhóm “") + (it.name || "") + "”" + (us ? tr(" cùng ") + us : "");
    case "rename": return who + tr(" đã đổi tên nhóm thành “") + (it.name || "") + "”";
    case "add": return who + tr(" đã thêm ") + us + tr(" vào nhóm");
    case "remove": return who + tr(" đã xoá ") + us + tr(" khỏi nhóm");
    case "leave": return who + tr(" đã rời nhóm");
    default: return who + tr(" đã cập nhật nhóm");
  }
}
function snippet(it) {
  if (it.recalled) return tr("Tin nhắn đã được thu hồi");
  if (it.type === "sys") return sysText(it);
  return it.type === "file" ? tr("Tệp ") + it.name : (it.text || "").replace(/\s+/g, " ");
}
function typers(k) {
  const m = S.typing.get(k); if (!m) return [];
  const now = Date.now(); for (const [u, t] of m) if (t < now) m.delete(u);
  return [...m.keys()];
}
function preview(c) {
  const t = typers(c.key);
  if (t.length) return { text: (isMulti(c.key) ? t.join(", ") + " " : "") + tr("đang soạn tin…"), typing: true };
  const vis = c.items.filter(visible), it = vis[vis.length - 1];
  if (!it) return { text: c.key === "*" ? tr("Chưa có tin nhắn") : isGroup(c.key) ? tr("Nhóm mới, gửi lời chào nhé") : tr("Bắt đầu trò chuyện") };
  const who = it.type === "sys" ? "" : it.mine ? tr("Bạn: ") : isMulti(c.key) ? it.from + ": " : "";
  return { text: who + snippet(it) };
}
function lastAct(k) {
  const c = S.convs.get(k); let it = c && c.items[c.items.length - 1];
  if (it) return it.ts;
  if (isGroup(k)) return (S.groups.get(k) || {}).created || 0;
  return 0;
}
const fold = (s) => String(s).normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/đ/g, "d").replace(/Đ/g, "D").toLowerCase();
function renderRail() {
  const box = $("convs"), q = fold(S.filter.trim());
  const dms = new Set(others().map((p) => p.user));
  for (const k of S.convs.keys()) if (!isMulti(k) && S.convs.get(k).items.length) dms.add(k);
  if (q) for (const u of Object.keys(S.known)) if (u !== S.user) dms.add(u);   // tìm cả người đang offline trong danh bạ
  const match = (k) => !q || fold(convName(k)).includes(q);
  const byAct = (a, b) => lastAct(b) - lastAct(a) || convName(a).localeCompare(convName(b));
  const groups = [...S.groups.keys()].filter(match).sort(byAct);
  const list = [...dms].filter(match).sort(byAct);
  box.replaceChildren();
  const row = (k) => {
    const c = conv(k), online = isMulti(k) || !!peerOf(k), un = S.unread.get(k) || 0;
    const b = el("button", "conv" + (un ? " unread" : "") + (online ? "" : " gone"));
    b.dataset.key = k; b.setAttribute("aria-current", String(k === S.active));
    const body = el("div"), top = el("div", "c-top"), bot = el("div", "c-bot");
    const last = c.items[c.items.length - 1], pv = preview(c);
    top.append(el("span", "c-name", convName(k)), el("span", "c-time", last ? fmtTime(last.ts) : ""));
    const off = !online ? (S.known[k] ? tr("Truy cập ") + fmtAgo(S.known[k]) + " · " : "Offline · ") : "";
    bot.appendChild(el("span", "c-prev" + (pv.typing ? " typing-txt" : ""), pv.typing ? pv.text : off + pv.text));
    if (S.mentions.has(k)) bot.appendChild(el("span", "badge at", "@"));
    if (un) bot.appendChild(el("span", "badge", un > 99 ? "99+" : String(un)));
    body.append(top, bot);
    b.append(avatar(k, "", isMulti(k) ? undefined : online), body);
    b.onclick = () => openConv(k);
    return b;
  };
  if (!q || fold(tr("cả nhóm")).includes(q)) box.appendChild(row("*"));
  if (groups.length) box.appendChild(el("div", "sect", tr("Nhóm")));
  for (const k of groups) box.appendChild(row(k));
  if (list.length) box.appendChild(el("div", "sect", q ? tr("Danh bạ") : tr("Tin nhắn riêng")));
  for (const k of list) box.appendChild(row(k));
  if (!list.length && !groups.length && !q) box.appendChild(el("p", "empty-note", tr("Chưa có ai khác online. Khi có người đăng nhập, họ sẽ hiện ở đây. Bấm biểu tượng ＋ để tạo nhóm."))).style.padding = "10px 12px";
  if (q && !list.length && !groups.length) box.appendChild(el("p", "empty-note", tr("Không tìm thấy “") + S.filter.trim() + "”.")).style.padding = "10px 12px";
}
function renderHead() {
  const k = S.active, p = peerOf(k);
  $("chatTitle").textContent = convName(k);
  let sub;
  if (k === "*") sub = others().length ? others().length + 1 + tr(" người đang online") : tr("Chỉ có bạn đang online");
  else if (isGroup(k)) {
    const g = S.groups.get(k), mem = g ? g.members : [];
    const on = mem.filter((u) => u === S.user || peerOf(u)).length;
    sub = mem.length + tr(" thành viên · ") + on + tr(" đang online");
  } else {
    sub = p ? tr("Đang online · ") + p.ip + ":" + p.port : S.known[k] ? tr("Truy cập ") + fmtAgo(S.known[k]) : tr("Đang offline");
    sub += " · " + (S.e2e.peers[k] ? tr("Mã hoá đầu cuối") : tr("Chưa mã hoá đầu cuối"));
  }
  $("chatSub").textContent = sub;
  $("headAv").replaceChildren(avatar(k, "", isMulti(k) ? undefined : !!p));
  $("infoBtn").classList.toggle("hidden", k === "*");
  const info = isGroup(k) ? tr("Thông tin nhóm") : tr("Bảo mật cuộc trò chuyện");
  $("infoBtn").title = info; $("infoBtn").setAttribute("aria-label", info);
  renderPins();
  updateComposer();
}
function updateComposer() {
  const k = S.active, gone = !isMulti(k) && !peerOf(k), ok = S.online;
  const t = $("text");
  t.disabled = !ok; $("sendBtn").disabled = !ok || !t.value.trim(); $("attach").disabled = !ok;
  t.placeholder = !S.online ? tr("Đang chờ kết nối…") : gone ? tr("Nhắn cho ") + k + tr(" (nhận khi họ đăng nhập lại)") : k === "*" ? tr("Nhắn hoặc gửi file cho cả nhóm · @ để nhắc tên") : isGroup(k) ? tr("Nhắn tới ") + convName(k) + tr(" · @ để nhắc tên") : tr("Nhắn cho ") + k;
  const n = $("cnotice");
  if (gone && ok) { n.textContent = k + tr(" đang offline") + (S.known[k] ? tr(" (truy cập ") + fmtAgo(S.known[k]) + ")" : "") + tr(". Tin nhắn và file vẫn được gửi; họ sẽ thấy khi đăng nhập lại."); n.classList.remove("hidden"); }
  else n.classList.add("hidden");
}
function openConv(k, keepPane) {
  S.drafts.set(S.active, $("text").value);
  if (S.active !== k) { setReply(null); closeSearch(); }
  S.active = k; S.unread.delete(k); S.mentions.delete(k); updateTitle();
  if (!keepPane) { S.pane = "chat"; $("app").dataset.pane = "chat"; }
  $("text").value = S.drafts.get(k) || ""; autosize();
  renderRail(); renderHead(); renderLog(true); renderFiles(); renderTyping();
  markSeen();
  if (!matchMedia("(max-width:760px)").matches) $("text").focus();
}

/* ───────────────────────── vẽ khung tin nhắn ───────────────────────── */
const URL_RE = /(https?:\/\/[^\s<>"']+)/g;
const MENTION_RE = /(@[A-Za-z0-9_-](?:[A-Za-z0-9_.-]{0,22}[A-Za-z0-9_-])?)/;
/* Chèn `s` vào `parent`, tô <mark> các đoạn khớp từ khoá tìm kiếm (so khớp không dấu). */
function addHl(parent, s, q) {
  if (!q) { parent.appendChild(document.createTextNode(s)); return; }
  const chars = [...s]; let f = ""; const map = [];
  chars.forEach((c, i) => { const x = fold(c); for (let j = 0; j < x.length; j++) { f += x[j]; map.push(i); } });
  let from = 0, pos = 0, j;
  while ((j = f.indexOf(q, from)) >= 0) {
    const a = map[j], b = map[j + q.length - 1] + 1;
    if (a > pos) parent.appendChild(document.createTextNode(chars.slice(pos, a).join("")));
    parent.appendChild(el("mark", "", chars.slice(a, b).join(""))); pos = b; from = j + q.length;
  }
  if (pos < chars.length) parent.appendChild(document.createTextNode(chars.slice(pos).join("")));
}
function richText(text, q) {
  const frag = document.createDocumentFragment();
  const names = new Set([...Object.keys(S.known), ...S.peers.map((p) => p.user)]);
  const plain = (s) => s.split(MENTION_RE).forEach((p, i) => {
    if (!p) return;
    if (i % 2 && names.has(p.slice(1))) { const m = el("span", "mention" + (p.slice(1) === S.user ? " at-me" : "")); addHl(m, p, q); frag.appendChild(m); }
    else addHl(frag, p, q);
  });
  text.split(URL_RE).forEach((part, i) => {
    if (i % 2 === 0) { if (part) plain(part); return; }
    const m = part.match(/^(.*?)([.,;:!?)\]]*)$/), a = el("a", "", m[1]);
    a.href = m[1]; a.target = "_blank"; a.rel = "noopener noreferrer";
    frag.append(a, document.createTextNode(m[2]));
  });
  return frag;
}
const isImg = (n) => /\.(png|jpe?g|gif|webp)$/i.test(n || "");
const ext = (n) => ((n || "").split(".").pop() || "").slice(0, 4).toUpperCase() || "FILE";
function stateText(it) {
  if (it.status === "pending") return tr("Đang gửi…");
  if (it.status === "failed") return vi(it.error) || tr("Chưa gửi được");
  // Tin khôi phục từ HISTORY không có trường `n` (chỉ tin vừa gửi mới biết số người nhận).
  if (isMulti(it.to)) return it.n == null ? tr("Đã gửi") : (it.n === 0 ? tr("Đã lưu · người offline sẽ thấy khi đăng nhập") : tr("Đã gửi tới ") + it.n + tr(" người đang online"));
  return tr("Đã gửi");
}
function lastMine(c) {
  for (let i = c.items.length - 1; i >= 0; i--) { const it = c.items[i]; if (it.mine && it.type !== "sys" && visible(it) && !it.recalled) return it; }
  return null;
}
/* "Đã nhận / Đã xem" (tin riêng) hoặc "Đã xem bởi …" (nhóm) — chỉ hiện ở tin cuối cùng của mình, như Zalo. */
function receiptText(it) {
  const k = convKey(it), seen = S.seenOthers[k] || {};
  if (!isMulti(k)) {
    if ((seen[k] || 0) >= it.ts) return tr("Đã xem");
    return it.n > 0 || peerOf(k) ? tr("Đã nhận") : tr("Đã gửi");
  }
  const by = Object.keys(seen).filter((u) => u !== S.user && seen[u] >= it.ts);
  if (!by.length) return stateText(it);
  return tr("Đã xem bởi ") + (by.length <= 3 ? by.join(", ") : by.slice(0, 3).join(", ") + tr(" và ") + (by.length - 3) + tr(" người"));
}
function refreshReceipt() {
  const c = conv(S.active), lm = lastMine(c);
  if (S.lmId && (!lm || S.lmId !== lm.id)) { const old = c.byId.get(S.lmId); S.lmId = null; if (old) patch(old); }
  if (lm) { S.lmId = lm.id; patch(lm); }
}
function fillMeta(it, meta) {
  meta.replaceChildren();
  if (it.pinned) { const p = icon("pin", "pinned-ic"); meta.appendChild(p); }
  meta.appendChild(el("span", "", fmtTime(it.ts)));
  if (!it.mine || it.type === "file" || it.recalled) return;       // trạng thái file nằm ngay trong thẻ file
  const s = el("span", "state");
  if (it.status === "failed") s.appendChild(icon("alert"));
  else if (it.status === "sent") s.appendChild(icon("check"));
  s.appendChild(document.createTextNode(it.status === "sent" && it.id === S.lmId ? receiptText(it) : stateText(it)));
  meta.appendChild(s);
  if (it.status === "failed" && it.type === "msg") {
    const b = el("button"); b.append(icon("retry"), document.createTextNode(tr("Gửi lại"))); b.onclick = () => retryMsg(it); meta.appendChild(b);
  }
}
function buildQuote(rq) {
  const q = el("button", "quote"); q.type = "button";
  q.append(el("strong", "", rq.from === S.user ? tr("Bạn") : rq.from || ""), el("span", "", rq.recalled ? tr("Tin nhắn đã được thu hồi") : (rq.kind === "file" ? "📎 " : "") + (rq.text || "")));
  q.onclick = (e) => { e.stopPropagation(); jumpTo(rq.id); };
  return q;
}
function buildReacts(it, ref) {
  const r = it.reactions || {}, keys = REACTIONS.filter((e) => (r[e] || []).length);
  ref.reacts.replaceChildren(); ref.reacts.classList.toggle("hidden", !keys.length);
  for (const e of keys) {
    const us = r[e], b = el("button", "react" + (us.includes(S.user) ? " own" : ""));
    b.type = "button"; b.title = us.map((u) => (u === S.user ? tr("Bạn") : u)).join(", ");
    b.append(document.createTextNode(e), el("span", "", us.length > 1 ? String(us.length) : ""));
    b.onclick = () => react(it, e);
    ref.reacts.appendChild(b);
  }
}
function buildRow(it, grouped) {
  if (it.type === "sys") {
    const row = el("div", "sysrow"); row.appendChild(el("span", "", sysText(it)));
    S.nodes.set(it.id, { row, sys: true }); return row;
  }
  const row = el("div", "row" + (it.mine ? " mine" : "") + (grouped ? " grouped" : ""));
  row.dataset.id = it.id;
  const group = isMulti(S.active) && !it.mine;
  if (group) row.appendChild(grouped ? el("div", "gap") : avatar(it.from, "sm"));
  const wrap = el("div", "bwrap"), b = el("div", "bubble");
  if (group && !grouped) { const w = el("div", "who", it.from); w.style.setProperty("--h", hue(it.from)); b.appendChild(w); }
  const meta = el("div", "meta"), reacts = el("div", "reacts hidden"), ref = { row, bubble: b, meta, reacts, grouped };
  if (it.recalled) { b.classList.add("recalled"); b.appendChild(el("div", "text", tr("Tin nhắn đã được thu hồi"))); }
  else {
    if (it.fwd) { const f = el("div", "fwd"); f.append(icon("fwd"), document.createTextNode(tr("Đã chuyển tiếp"))); b.appendChild(f); }
    if (it.rq) b.appendChild(buildQuote(it.rq));
    if (it.type === "msg" && it.e2e_error) { const t = el("div", "text undecryptable"); t.append(icon("lock"), document.createTextNode(tr("Không giải mã được tin nhắn này"))); b.appendChild(t); }
    else if (it.type === "msg") { const t = el("div", "text"); t.appendChild(richText(it.text || "", S.search.q)); b.appendChild(t); }
    else buildFile(it, b, ref);
  }
  b.appendChild(meta); wrap.append(b, reacts);
  // thanh thao tác hiện khi rê chuột (máy tính) — trên điện thoại giữ lâu tin nhắn để mở menu
  const acts = el("div", "acts");
  if (!it.recalled && it.status !== "pending" && it.status !== "failed") {
    const rb = el("button"); rb.type = "button"; rb.title = tr("Trả lời"); rb.setAttribute("aria-label", tr("Trả lời")); rb.appendChild(icon("reply")); rb.onclick = () => setReply(it);
    const lk = el("button", "quick"); lk.type = "button"; lk.title = tr("Thích"); lk.setAttribute("aria-label", tr("Thả tim")); lk.textContent = "❤️"; lk.onclick = () => react(it, "❤️");
    acts.append(rb, lk);
  }
  const mb = el("button"); mb.type = "button"; mb.title = tr("Thêm"); mb.setAttribute("aria-label", tr("Thêm thao tác")); mb.appendChild(icon("more")); mb.onclick = (e) => { e.stopPropagation(); openMenu(it, mb); };
  acts.appendChild(mb);
  row.append(wrap, acts);
  row.addEventListener("contextmenu", (e) => { e.preventDefault(); openMenu(it, b); });
  S.nodes.set(it.id, ref);
  patch(it);
  return row;
}
function buildFile(it, b, ref) {
  const url = it.mine ? S.blobs.get(it.id) : null;
  ref.thumbHost = el("div"); b.appendChild(ref.thumbHost);
  const card = el("div", "fcard"), info = el("div"), fa = el("div", "fact");
  ref.name = el("div", "fname"); ref.sub = el("div", "fsub"); ref.bar = el("div", "pbar"); ref.fill = el("i"); ref.bar.appendChild(ref.fill);
  ref.act = fa; info.append(ref.name, ref.sub, ref.bar);
  card.append(el("div", "ficon", ext(it.name)), info, fa); b.appendChild(card);
  if (url) setThumb(ref, url, url, it.name);
}
function setThumb(ref, src, href, name) {
  if (ref.thumb) { ref.thumb.src = src; return; }
  const a = el("a"); a.href = href; a.target = "_blank"; a.rel = "noopener";
  a.onclick = (e) => { e.preventDefault(); openViewer(href, name); };
  const img = el("img", "thumb"); img.src = src; img.alt = ""; img.loading = "lazy"; a.appendChild(img);
  ref.thumb = img; ref.thumbHost.appendChild(a);
}
/* Cập nhật một mục đã vẽ (không dựng lại cả khung → không làm giật khi tiến trình file chạy). */
function patch(it) {
  const ref = S.nodes.get(it.id); if (!ref || ref.sys) return;
  ref.bubble.classList.toggle("failed", it.status === "failed");
  ref.bubble.classList.toggle("done", it.status === "done");
  ref.bubble.classList.toggle("is-pinned", !!it.pinned);
  fillMeta(it, ref.meta);
  buildReacts(it, ref);
  if (it.type === "msg" || it.recalled) return;
  const pct = it.size ? Math.min(100, (it.done / it.size) * 100) : 100;
  ref.fill.style.width = pct + "%"; ref.name.replaceChildren(); addHl(ref.name, it.name || "", S.search.q);
  let sub;
  if (it.status === "failed") sub = vi(it.error) || tr("Không gửi được");
  else if (it.status === "queued") sub = it.mine ? tr("Sẽ gửi khi người nhận online") : tr("Đang chờ người gửi truyền file");
  else if (it.status === "done") sub = (it.mine ? (isMulti(it.to) ? tr("Đã gửi vào nhóm ") : tr("Đã gửi ")) : tr("Đã nhận ")) + fmtSize(it.size);
  else if (it.phase === "upload" && it.mine) sub = tr("Đang chuẩn bị… ") + Math.round(pct) + "%";
  else {
    const sp = it._t && it._t.speed; let eta = "";
    if (sp > 1024) { const s = Math.ceil((it.size - it.done) / sp); eta = tr(" · còn ") + (s >= 60 ? Math.ceil(s / 60) + tr(" phút") : s + tr(" giây")); }
    sub = (it.mine ? tr("Đang gửi ") : tr("Đang nhận ")) + Math.round(pct) + "% · " + fmtSize(it.done) + " / " + fmtSize(it.size) + (sp > 1024 ? " · " + fmtSize(sp) + "/s" + eta : "");
  }
  ref.sub.textContent = sub;
  ref.act.replaceChildren();
  if (it.status === "active" && it.mine && it.xhr) {
    const x = el("button"); x.title = tr("Huỷ gửi"); x.setAttribute("aria-label", tr("Huỷ gửi")); x.appendChild(icon("x")); x.onclick = () => cancelUpload(it); ref.act.appendChild(x);
  }
  if (it.status === "failed" && it.mine && S.files.has(it.id)) {
    const r = el("button"); r.title = tr("Gửi lại"); r.setAttribute("aria-label", tr("Gửi lại")); r.appendChild(icon("retry")); r.onclick = () => retryFile(it); ref.act.appendChild(r);
  }
  if (it.status === "done" && !it.mine) {
    const a = el("a"); a.href = "/api/download/" + encodeURIComponent(it.name); a.download = it.name; a.title = tr("Tải về"); a.setAttribute("aria-label", tr("Tải ") + it.name); a.appendChild(icon("download")); ref.act.appendChild(a);
    if (isImg(it.name)) setThumb(ref, "/api/download/" + encodeURIComponent(it.name) + "?inline=1", "/api/download/" + encodeURIComponent(it.name) + "?inline=1", it.name);
  }
}
/* Dựng lại một hàng (khi tin bị thu hồi / có trích dẫn mới) mà không vẽ lại cả khung. */
function rebuild(it) {
  const ref = S.nodes.get(it.id); if (!ref) return;
  const row = buildRow(it, ref.grouped); ref.row.replaceWith(row);
}
function emptyState() {
  const d = el("div", "empty"), k = S.active;
  d.append(el("strong", "", k === "*" ? tr("Chưa có tin nhắn nào") : isGroup(k) ? tr("Chào mừng tới ") + convName(k) : tr("Trò chuyện riêng với ") + k),
    document.createTextNode(k === "*" ? tr("Gửi lời chào hoặc thả file vào đây. Người đang offline vẫn nhận được khi đăng nhập lại.")
      : isGroup(k) ? tr("Chỉ thành viên nhóm mới thấy tin nhắn và file ở đây. Gõ @ để nhắc tên một thành viên.")
        : tr("Tin nhắn và file ở đây chỉ gửi tới ") + k + tr(", kể cả khi họ đang offline.")));
  return d;
}
function renderLog(stick) {
  const log = $("log"), c = conv(S.active), keep = S.nearBottom;
  log.replaceChildren(); S.nodes.clear(); S.lmId = null;
  const items = c.items.filter(visible);
  if (!items.length) { log.appendChild(emptyState()); renderPins(); return; }
  let prev = null;
  for (const it of items) { appendRow(log, it, prev); prev = it; }
  refreshReceipt(); renderPins(); markHits();
  if (stick || keep) scrollBottom(false);
}
function appendRow(log, it, prev) {
  const sameDay = prev && dayKey(prev.ts) === dayKey(it.ts);
  if (!sameDay) log.appendChild(el("div", "day", dayLabel(it.ts)));
  const grouped = !!(sameDay && prev.type !== "sys" && it.type !== "sys" && prev.from === it.from && it.ts - prev.ts < 180);
  log.appendChild(buildRow(it, grouped));
}
function nearBottom() { const l = $("log"); return l.scrollHeight - l.scrollTop - l.clientHeight < 90; }
function scrollBottom(smooth) { const l = $("log"); l.style.scrollBehavior = smooth ? "smooth" : "auto"; l.scrollTop = l.scrollHeight; S.nearBottom = true; S.pending = 0; $("jump").classList.add("hidden"); }
$("log").addEventListener("scroll", () => { S.nearBottom = nearBottom(); if (S.nearBottom) { S.pending = 0; $("jump").classList.add("hidden"); markSeen(); } closeMenu(); });
$("jump").onclick = () => scrollBottom(true);
/* Thêm một mục mới vào khung đang mở; nếu nó không nằm cuối (đến muộn hơn tin khác) thì vẽ lại cho đúng thứ tự. */
function showNew(res) {
  const { c, it } = res;
  if (c.key !== S.active || !visible(it)) return;
  const log = $("log");
  if (!res.last) return renderLog(false);
  if (log.querySelector(".empty")) log.replaceChildren();
  const vis = c.items.filter(visible), idx = vis.indexOf(it), keep = S.nearBottom || it.mine;
  appendRow(log, it, idx > 0 ? vis[idx - 1] : null);
  refreshReceipt();
  if (keep) { scrollBottom(true); markSeen(); }
  else { S.pending++; $("jumpText").textContent = S.pending + tr(" tin mới"); $("jump").classList.remove("hidden"); }
}
/* Cuộn tới một tin (bấm vào trích dẫn / tin đã ghim / kết quả tìm kiếm) và nháy sáng nó. */
function jumpTo(id) {
  const ref = S.nodes.get(id);
  if (!ref) return toast(tr("Không tìm thấy tin nhắn gốc trong cuộc trò chuyện này."));
  ref.row.scrollIntoView({ block: "center", behavior: "smooth" });
  ref.row.classList.remove("flash"); void ref.row.offsetWidth; ref.row.classList.add("flash");
}

/* ───────────────────────── tin đã ghim ───────────────────────── */
function renderPins() {
  const box = $("pins"), c = conv(S.active);
  const pins = c.items.filter((it) => it.pinned && visible(it) && !it.recalled).sort((a, b) => (b.pinned.ts || 0) - (a.pinned.ts || 0));
  box.replaceChildren(); box.classList.toggle("hidden", !pins.length);
  if (!pins.length) return;
  const top = pins[0], main = el("button", "pin-main"); main.type = "button";
  const txt = el("div", "pin-txt");
  txt.append(el("strong", "", tr("Tin nhắn đã ghim") + (pins.length > 1 ? " · " + pins.length : "")), el("span", "", (top.mine ? tr("Bạn") : top.from) + ": " + snippet(top)));
  main.append(icon("pin"), txt); main.onclick = () => jumpTo(top.id);
  box.appendChild(main);
  if (pins.length > 1) {
    const more = el("button", "iconbtn"); more.type = "button"; more.title = tr("Xem tất cả tin đã ghim"); more.setAttribute("aria-label", tr("Xem tất cả tin đã ghim")); more.appendChild(icon("chev"));
    const list = el("div", "pin-list hidden");
    for (const p of pins) {
      const r = el("div", "pin-row"), go = el("button", "", (p.mine ? tr("Bạn") : p.from) + ": " + snippet(p)); go.type = "button"; go.onclick = () => { list.classList.add("hidden"); jumpTo(p.id); };
      const un = el("button", "pin-un", tr("Bỏ ghim")); un.type = "button"; un.onclick = () => pin(p, false);
      r.append(go, un); list.appendChild(r);
    }
    more.onclick = (e) => { e.stopPropagation(); list.classList.toggle("hidden"); };
    box.append(more, list);
  } else {
    const un = el("button", "pin-un", tr("Bỏ ghim")); un.type = "button"; un.onclick = () => pin(top, false); box.appendChild(un);
  }
}

/* ───────────────────────── menu thao tác tin nhắn ───────────────────────── */
let menuFor = null;
function closeMenu() { $("msgMenu").classList.add("hidden"); menuFor = null; }
function openMenu(it, anchor) {
  const m = $("msgMenu"); m.replaceChildren(); menuFor = it.id;
  const ok = !it.recalled && it.status !== "pending" && it.status !== "failed";
  if (ok) {
    const row = el("div", "menu-reacts");
    const mineE = Object.keys(it.reactions || {}).find((e) => (it.reactions[e] || []).includes(S.user));
    for (const e of REACTIONS) { const b = el("button", e === mineE ? "own" : "", e); b.type = "button"; b.setAttribute("aria-label", tr("Thả ") + e); b.onclick = () => { closeMenu(); react(it, e); }; row.appendChild(b); }
    m.appendChild(row);
  }
  const item = (ic, label, fn, cls) => { const b = el("button", "menu-item" + (cls ? " " + cls : "")); b.type = "button"; b.setAttribute("role", "menuitem"); b.append(icon(ic), document.createTextNode(label)); b.onclick = () => { closeMenu(); fn(); }; m.appendChild(b); };
  if (ok) {
    item("reply", tr("Trả lời"), () => setReply(it));
    item("fwd", tr("Chuyển tiếp"), () => openForward(it));
    item("pin", it.pinned ? tr("Bỏ ghim") : tr("Ghim tin nhắn"), () => pin(it, !it.pinned));
    if (it.type === "msg") item("copy", tr("Sao chép"), () => { navigator.clipboard.writeText(it.text || "").then(() => toast(tr("Đã sao chép.")), () => toast(tr("Không sao chép được."), "error")); });
    if (it.mine && Date.now() / 1000 - it.ts < RECALL_WINDOW) item("undo", tr("Thu hồi"), () => recall(it), "danger");
  }
  item("trash", tr("Xoá ở phía tôi"), () => hideItem(it), "danger");
  m.classList.remove("hidden");
  const r = anchor.getBoundingClientRect(), mw = m.offsetWidth, mh = m.offsetHeight;
  let x = it.mine ? r.right - mw : r.left, y = r.bottom + 6;
  if (y + mh > innerHeight - 8) y = Math.max(8, r.top - mh - 6);
  x = Math.min(Math.max(8, x), innerWidth - mw - 8);
  m.style.left = x + "px"; m.style.top = y + "px";
  const first = m.querySelector("button"); if (first) first.focus();
}
addEventListener("click", (e) => {
  if (!$("msgMenu").contains(e.target)) closeMenu();
  if (!$("pins").contains(e.target)) { const l = $("pins").querySelector(".pin-list"); if (l) l.classList.add("hidden"); }
  if (!$("mention").contains(e.target) && e.target !== $("text")) closeMention();
});
async function react(it, e) {
  const mine = (it.reactions && it.reactions[e] || []).includes(S.user);
  try { await act("react", { id: it.id, emoji: mine ? "" : e }); } catch (err) { toast(vi(err.message), "error"); }
}
async function pin(it, on) { try { await act("pin", { id: it.id, on }); } catch (err) { toast(vi(err.message), "error"); } }
async function recall(it) {
  if (!confirm(tr("Thu hồi tin nhắn này với mọi người?"))) return;
  try { await act("recall", { id: it.id }); } catch (err) { toast(vi(err.message), "error"); }
}
/* Xoá ở phía tôi: chỉ ẩn trên máy này (lưu trong localStorage), người khác vẫn thấy. */
function hiddenKey() { return "collabnet-hidden-" + S.user; }
function loadHidden() { S.hidden = new Set(); try { for (const id of JSON.parse(localStorage.getItem(hiddenKey()) || "[]")) S.hidden.add(id); } catch (_) { /* bỏ qua */ } }
function hideItem(it) {
  S.hidden.add(it.id);
  try { localStorage.setItem(hiddenKey(), JSON.stringify([...S.hidden].slice(-3000))); } catch (_) { /* bỏ qua */ }
  if (S.reply && S.reply.id === it.id) setReply(null);
  renderLog(false); schedule("rail"); schedule("panel");
}

/* ───────────────────────── trả lời ───────────────────────── */
function setReply(it) {
  S.reply = it;
  $("replyBar").classList.toggle("hidden", !it);
  if (!it) return;
  $("replyWho").textContent = tr("Trả lời ") + (it.mine ? tr("chính bạn") : it.from);
  $("replySnip").textContent = snippet(it);
  $("text").focus();
}
$("replyClose").onclick = () => setReply(null);

/* ───────────────────────── đang soạn tin ───────────────────────── */
function renderTyping() {
  const t = typers(S.active), box = $("typing");
  box.classList.toggle("hidden", !t.length);
  if (t.length) box.textContent = (isMulti(S.active) ? (t.length > 2 ? t.slice(0, 2).join(", ") + tr(" và ") + (t.length - 2) + tr(" người khác") : t.join(", ")) : t[0]) + tr(" đang soạn tin…");
}
function onTyping(d) {
  if (!d.user || d.user === S.user) return;
  let m = S.typing.get(d.conv); if (!m) { m = new Map(); S.typing.set(d.conv, m); }
  m.set(d.user, Date.now() + TYPING_TTL);
  if (d.conv === S.active) renderTyping();
  schedule("rail");
  setTimeout(() => { if (d.conv === S.active) renderTyping(); schedule("rail"); }, TYPING_TTL + 100);
}
function stopTyping(conv, user) { const m = S.typing.get(conv); if (m && m.delete(user)) { if (conv === S.active) renderTyping(); } }
function sendTyping() {
  const k = S.active, now = Date.now();
  if (!S.online || !$("text").value.trim()) return;
  if (S.lastTyping.to === k && now - S.lastTyping.t < TYPING_EVERY) return;
  S.lastTyping = { to: k, t: now };
  act("typing", { to: k }).catch(() => {});
}

/* ───────────────────────── @nhắc tên ───────────────────────── */
const M = { items: [], idx: 0, start: -1 };
function mentionPool() {
  const k = S.active;
  if (isGroup(k)) return ((S.groups.get(k) || {}).members || []).filter((u) => u !== S.user);
  if (k === "*") return [...new Set([...others().map((p) => p.user), ...Object.keys(S.known)])].filter((u) => u !== S.user);
  return [];
}
function closeMention() { $("mention").classList.add("hidden"); M.items = []; M.start = -1; }
function updateMention() {
  const t = $("text"), pos = t.selectionStart, before = t.value.slice(0, pos), m = before.match(/(^|\s)@([A-Za-z0-9_.-]{0,24})$/);
  if (!m || !isMulti(S.active)) return closeMention();
  const q = m[2].toLowerCase(), pool = mentionPool();
  M.items = pool.filter((u) => u.toLowerCase().includes(q)).sort((a, b) => (!!peerOf(b) - !!peerOf(a)) || a.localeCompare(b)).slice(0, 8);
  M.start = pos - m[2].length - 1; M.idx = 0;
  if (!M.items.length) return closeMention();
  drawMention();
}
function drawMention() {
  const box = $("mention"); box.replaceChildren();
  M.items.forEach((u, i) => {
    const b = el("button", i === M.idx ? "on" : ""); b.type = "button"; b.setAttribute("role", "option");
    b.append(avatar(u, "sm", !!peerOf(u)), el("span", "", u)); b.onmousedown = (e) => { e.preventDefault(); pickMention(u); };
    box.appendChild(b);
  });
  box.classList.remove("hidden");
}
function pickMention(u) {
  const t = $("text"), pos = t.selectionStart;
  t.setRangeText("@" + u + " ", M.start, pos, "end"); closeMention(); autosize(); t.focus();
}

/* ───────────────────────── tìm tin nhắn trong cuộc trò chuyện ───────────────────────── */
function openSearch() { $("searchBar").classList.remove("hidden"); $("msgSearch").focus(); $("msgSearch").select(); }
function closeSearch() {
  $("searchBar").classList.add("hidden");
  if (S.search.q) { S.search = { q: "", hits: [], idx: -1 }; $("msgSearch").value = ""; $("searchCount").textContent = ""; renderLog(false); }
}
function runSearch() {
  const q = fold($("msgSearch").value.trim());
  S.search.q = q;
  const c = conv(S.active);
  S.search.hits = q ? c.items.filter((it) => visible(it) && !it.recalled && it.type !== "sys" && fold(it.type === "file" ? it.name : it.text || "").includes(q)).map((it) => it.id) : [];
  S.search.idx = S.search.hits.length - 1;     // bắt đầu từ kết quả mới nhất, như Zalo
  renderLog(false); focusHit();
}
function markHits() {
  for (const id of S.search.hits) { const r = S.nodes.get(id); if (r && r.row) r.row.classList.add("hit"); }
}
function focusHit() {
  const { hits, idx, q } = S.search;
  $("searchCount").textContent = q ? (hits.length ? idx + 1 + "/" + hits.length : tr("Không có kết quả")) : "";
  document.querySelectorAll(".row.hit-cur").forEach((r) => r.classList.remove("hit-cur"));
  if (idx < 0 || !hits.length) return;
  const r = S.nodes.get(hits[idx]); if (!r) return;
  r.row.classList.add("hit-cur"); r.row.scrollIntoView({ block: "center" });
}
let searchTimer = 0;
$("msgSearch").addEventListener("input", () => { clearTimeout(searchTimer); searchTimer = setTimeout(runSearch, 180); });
$("msgSearch").addEventListener("keydown", (e) => {
  if (e.key === "Enter") { e.preventDefault(); step(e.shiftKey ? 1 : -1); }
  if (e.key === "Escape") { e.preventDefault(); closeSearch(); }
});
function step(d) { const n = S.search.hits.length; if (!n) return; S.search.idx = (S.search.idx + d + n) % n; focusHit(); }
$("searchBtn").onclick = () => ($("searchBar").classList.contains("hidden") ? openSearch() : closeSearch());
$("searchPrev").onclick = () => step(-1);
$("searchNext").onclick = () => step(1);
$("searchClose").onclick = closeSearch;

/* ───────────────────────── bảng phải: đường truyền + tệp ───────────────────────── */
function spark(svg, data, fmt) {
  svg.replaceChildren(); if (data.length < 2) return;
  const max = Math.max(...data, 1) * 1.2, dx = 120 / (SPARK_N - 1), x0 = 120 - (data.length - 1) * dx;
  const pts = data.map((v, i) => (x0 + i * dx).toFixed(1) + "," + (38 - (v / max) * 34).toFixed(1));
  const area = document.createElementNS(NS, "path"), line = document.createElementNS(NS, "polyline");
  area.setAttribute("class", "area"); area.setAttribute("d", "M" + x0.toFixed(1) + ",40 L" + pts.join(" L") + " L120,40 Z");
  line.setAttribute("class", "line"); line.setAttribute("points", pts.join(" "));
  svg.append(area, line);
}
function showStats(s) {
  if (!s) return;
  S.stats = s;
  S.rtt.push(s.srtt_ms); S.cwnd.push(s.cwnd / 1024);
  if (S.rtt.length > SPARK_N) { S.rtt.shift(); S.cwnd.shift(); }
  $("rttNow").textContent = nf.format(s.srtt_ms) + " ms"; $("cwndNow").textContent = nf.format(s.cwnd / 1024) + " KB";
  $("stFlight").textContent = nf.format(s.in_flight / 1024) + " KB";
  $("stLost").textContent = s.lost_pkts + " / " + s.sent_pkts + (s.sent_pkts ? " (" + nf.format(s.lost_pkts / s.sent_pkts * 100) + "%)" : "");
  $("stCc").textContent = s.cc.toUpperCase() + " · " + s.cc_state;
  $("chipText").textContent = nf.format(Math.round(s.srtt_ms)) + " ms · " + s.cc.toUpperCase();
  if (S.panel) { spark($("rttSvg"), S.rtt); spark($("cwndSvg"), S.cwnd); }
}
function renderFiles() {
  const ul = $("tlist"); ul.replaceChildren();
  const all = S.active === "*";
  const pool = all ? [...S.convs.values()].flatMap((c) => c.items) : conv(S.active).items;   // chat chung: gom tệp của mọi cuộc trò chuyện
  const files = pool.filter((i) => i.type === "file" && visible(i) && !i.recalled).sort((a, b) => b.ts - a.ts);
  $("filesTitle").textContent = all ? tr("Tất cả tệp đã chia sẻ") : tr("Tệp trong cuộc trò chuyện");
  $("tempty").classList.toggle("hidden", files.length > 0);
  $("tempty").textContent = tr("Chưa có tệp nào. Kéo thả file vào khung chat để gửi.");
  for (const f of files) {
    const place = f.to === "*" ? tr("cả nhóm") : isGroup(f.to) ? tr("nhóm ") + convName(f.to) : null;
    const peer = place || (f.mine ? f.to : f.from);
    const li = el("li"), mid = el("div");
    mid.append(el("div", "t-name", f.name), el("div", "t-sub", (f.mine ? tr("Bạn gửi ") + peer : f.from + tr(" gửi ") + (place || tr("bạn"))) + " · " + fmtSize(f.size) + (f.status === "failed" ? tr(" · lỗi") : f.status === "queued" ? tr(" · chờ gửi") : f.status === "active" ? tr(" · đang truyền") : "")));
    li.append(el("div", "ficon", ext(f.name)), mid);
    if (f.status === "done" && !f.mine) { const a = el("a"); a.href = "/api/download/" + encodeURIComponent(f.name); a.download = f.name; a.title = tr("Tải về"); a.appendChild(icon("download")); li.appendChild(a); }
    ul.appendChild(li);
  }
}
function setPanel(open) {
  S.panel = open; $("app").classList.toggle("panel-open", open); $("panelBtn").setAttribute("aria-expanded", String(open));
  if (open && S.stats) { spark($("rttSvg"), S.rtt); spark($("cwndSvg"), S.cwnd); }
}
$("panelBtn").onclick = () => setPanel(!S.panel);
$("linkChip").onclick = () => setPanel(!S.panel);

/* ───────────────────────── trạng thái kết nối ───────────────────────── */
const STATUS_VI = { online: tr("Đã kết nối"), connecting: tr("Đang kết nối…"), reconnecting: tr("Đang kết nối lại…"), offline: tr("Chưa kết nối") };
function setStatus(s, reason) {
  S.status = s; S.online = s === "online";
  $("statusDot").className = "dot " + (S.online ? "on" : s === "offline" ? "off" : "mid");
  $("statusText").textContent = STATUS_VI[s] || s;
  $("chipDot").className = "dot " + (S.online ? "on" : s === "offline" ? "off" : "mid");
  if (!S.online) $("chipText").textContent = STATUS_VI[s] || s;
  $("linkLine").textContent = S.online ? tr("Kết nối ổn định, đang mã hoá AES-256-GCM.") : STATUS_VI[s] || s;
  const b = $("banner");
  if (s === "reconnecting" || s === "connecting") { b.textContent = tr("Mất kết nối") + (reason ? " (" + vi(reason) + ")" : "") + tr(". Đang thử kết nối lại, tin nhắn chưa gửi sẽ không được giữ."); b.classList.remove("hidden"); }
  else b.classList.add("hidden");
  if (s === "offline") {
    S.user = null; showLogin();
    if (reason) $("loginErr").textContent = vi(reason);
  }
  updateComposer();
}
function showApp() { $("login").classList.add("hidden"); $("app").classList.remove("hidden"); }
function showLogin() { $("app").classList.add("hidden"); $("login").classList.remove("hidden"); }
function onLogin(user) {
  if (S.user && S.user !== user) resetChat();
  S.user = user; showApp(); loadHidden();
  $("meName").textContent = user; $("meAv").replaceChildren(avatar(user));
}
function resetChat() {
  S.convs.clear(); S.unread.clear(); S.mentions.clear(); S.drafts.clear(); S.groups.clear(); S.typing.clear();
  S.known = {}; S.seenMine = {}; S.seenOthers = {}; S.reply = null; S.lmId = null;
}

/* ───────────────────────── gửi tin nhắn ───────────────────────── */
function autosize() {
  const t = $("text"); t.style.height = "auto"; t.style.height = Math.min(t.scrollHeight, 160) + "px";
  const n = t.value.length, c = $("counter");
  c.classList.toggle("hidden", n < MAX_TEXT * 0.8); c.textContent = n + "/" + MAX_TEXT; c.classList.toggle("warn", n >= MAX_TEXT * 0.95);
  $("sendBtn").disabled = t.disabled || !t.value.trim();
}
async function sendText() {
  const t = $("text"), text = t.value.trim();
  if (!text || t.disabled) return;
  if (text.length > MAX_TEXT) return toast(tr("Tin nhắn dài tối đa ") + MAX_TEXT + tr(" ký tự."), "error");
  const reply = S.reply;
  t.value = ""; autosize(); setReply(null); closeMention();
  try { await api("/api/send", { to: S.active, text, reply: reply ? reply.id : undefined }); }
  catch (err) { t.value = text; autosize(); setReply(reply); toast(vi(err.message), "error"); }
}
async function retryMsg(it) {
  removeItem(it.id);
  try { await api("/api/send", { to: it.to, text: it.text, reply: it.rq ? it.rq.id : undefined }); } catch (err) { toast(vi(err.message), "error"); }
}
$("composer").onsubmit = (e) => { e.preventDefault(); sendText(); };
$("text").addEventListener("input", () => { autosize(); updateMention(); sendTyping(); });
$("text").addEventListener("click", updateMention);
$("text").addEventListener("keydown", (e) => {
  if (M.items.length) {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); M.idx = (M.idx + (e.key === "ArrowDown" ? 1 : -1) + M.items.length) % M.items.length; drawMention(); return; }
    if ((e.key === "Enter" || e.key === "Tab") && !e.isComposing) { e.preventDefault(); pickMention(M.items[M.idx]); return; }
    if (e.key === "Escape") { e.preventDefault(); closeMention(); return; }
  }
  if (e.key === "Escape" && S.reply) { e.preventDefault(); setReply(null); return; }
  if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); sendText(); }
});
$("text").addEventListener("paste", (e) => {
  const fs = [...(e.clipboardData ? e.clipboardData.files : [])];
  if (fs.length) { e.preventDefault(); handleFiles(fs); }
});
/* Emoji */
const EMOJI = "😀 😂 🥹 😍 😎 🤔 😅 😭 👍 👎 🙏 👏 🎉 🔥 ❤️ 💯 ✅ ❌ ⚠️ 📎 📌 💡 🚀 ☕".split(" ");
for (const e of EMOJI) { const b = el("button", "", e); b.type = "button"; b.setAttribute("aria-label", e); b.onclick = () => { const t = $("text"), s = t.selectionStart; t.setRangeText(e, s, t.selectionEnd, "end"); autosize(); t.focus(); }; $("emoji").appendChild(b); }
$("emojiBtn").onclick = (e) => { e.stopPropagation(); $("emoji").classList.toggle("hidden"); };
addEventListener("click", (e) => { if (!$("emoji").contains(e.target)) $("emoji").classList.add("hidden"); });
addEventListener("keydown", (e) => {
  if (e.key !== "Escape") return;
  $("emoji").classList.add("hidden"); closeMenu();
  if (!$("viewer").classList.contains("hidden")) closeViewer();
});

/* ───────────────────────── gửi file ───────────────────────── */
function handleFiles(files) {
  files = [...files]; if (!files.length) return;
  if (!S.online) return toast(tr("Chưa kết nối tới server."), "error");
  const to = S.active;
  files.forEach((f) => uploadFile(f, to));
}
function uploadFile(file, to) {
  if (!file.size) return toast(file.name + tr(": file rỗng."), "error");
  if (file.size > S.maxFile) return toast(file.name + tr(": vượt giới hạn ") + fmtSize(S.maxFile) + tr(" của server."), "error");
  const id = Math.random().toString(16).slice(2, 14);
  S.files.set(id, file);
  if (isImg(file.name)) S.blobs.set(id, URL.createObjectURL(file));
  const it = { type: "file", id, from: S.user, to, name: file.name, size: file.size, ts: Date.now() / 1000, mine: true, status: "active", done: 0, phase: "upload" };
  if (S.active !== to) openConv(to);
  const res = addItem(it); showNew(res); schedule("rail"); schedule("panel");
  const xhr = new XMLHttpRequest(); it.xhr = xhr;
  xhr.open("POST", "/api/upload");
  for (const [k, v] of Object.entries({ ...H, "X-To": encodeURIComponent(to), "X-Filename": encodeURIComponent(file.name), "X-File-Id": id })) xhr.setRequestHeader(k, v);
  xhr.upload.onprogress = (ev) => { if (ev.lengthComputable && it.phase === "upload" && it.status === "active") { it.done = ev.loaded; patch(it); } };
  const fail = (msg) => { if (it.status === "active") { it.status = "failed"; it.error = msg; it.xhr = null; patch(it); schedule("panel"); } };
  xhr.onerror = () => fail(tr("Mất kết nối tới ứng dụng khách."));
  xhr.onabort = () => fail(tr("Đã huỷ gửi."));
  xhr.onload = () => {
    if (xhr.status === 200) return;
    let msg = xhr.status === 413 ? tr("File quá lớn.") : tr("Gửi file thất bại.");
    try { msg = JSON.parse(xhr.responseText).error || msg; } catch (_) { /* giữ nguyên */ }
    fail(msg);
  };
  xhr.send(file);
}
function cancelUpload(it) { if (it.xhr) { it.cancelled = true; it.xhr.abort(); } }
function retryFile(it) { const f = S.files.get(it.id); if (!f) return; removeItem(it.id); uploadFile(f, it.to); }
$("attach").onclick = () => $("file").click();
$("file").onchange = (e) => { handleFiles(e.target.files); e.target.value = ""; };
let depth = 0;
const hasFiles = (e) => e.dataTransfer && [...e.dataTransfer.types].includes("Files");
addEventListener("dragenter", (e) => { if (!hasFiles(e) || $("app").classList.contains("hidden")) return; e.preventDefault(); depth++; $("dropSub").textContent = S.active === "*" ? tr("Gửi vào chat chung") : isGroup(S.active) ? tr("Gửi vào nhóm ") + convName(S.active) : tr("Gửi tới ") + S.active; $("dropHint").classList.remove("hidden"); });
addEventListener("dragleave", () => { if (--depth <= 0) { depth = 0; $("dropHint").classList.add("hidden"); } });
addEventListener("dragover", (e) => { if (hasFiles(e)) e.preventDefault(); });
addEventListener("drop", (e) => { if (!hasFiles(e)) return; e.preventDefault(); depth = 0; $("dropHint").classList.add("hidden"); if (!$("app").classList.contains("hidden")) handleFiles(e.dataTransfer.files); });

/* ───────────────────────── chuyển tiếp ───────────────────────── */
function targets() {
  const ks = ["*", ...[...S.groups.keys()].sort((a, b) => lastAct(b) - lastAct(a))];
  const users = Object.keys(S.known).filter((u) => u !== S.user).sort((a, b) => (!!peerOf(b) - !!peerOf(a)) || lastAct(b) - lastAct(a) || a.localeCompare(b));
  return ks.concat(users);
}
function openForward(it) {
  const d = $("picker"), list = $("pickerList");
  d.querySelector("h3").textContent = tr("Chuyển tiếp tới…");
  $("pickerSub").textContent = it.type === "file" ? tr("Tệp: ") + it.name : "“" + snippet(it).slice(0, 80) + "”";
  list.replaceChildren();
  for (const k of targets()) {
    const b = el("button"); b.type = "button";
    b.append(avatar(k, "sm", isMulti(k) ? undefined : !!peerOf(k)), el("span", "", convName(k)));
    b.onclick = async () => {
      d.close();
      try {
        if (it.type === "file") await act("forward_file", { to: k, id: it.id });
        else await api("/api/send", { to: k, text: it.text, fwd: true });
        toast(tr("Đã chuyển tiếp tới ") + convName(k) + ".");
      } catch (err) { toast(vi(err.message), "error"); }
    };
    list.appendChild(b);
  }
  d.showModal();
}

/* ───────────────────────── nhóm: tạo / thông tin / thành viên ───────────────────────── */
const G = { mode: "create", gid: null, picked: new Set() };
function openGroupDlg(gid) {
  G.mode = gid ? "info" : "create"; G.gid = gid || null; G.picked = new Set();
  const g = gid ? S.groups.get(gid) : null;
  $("groupDlgTitle").textContent = g ? tr("Thông tin nhóm") : tr("Tạo nhóm");
  $("groupName").value = g ? g.name : "";
  $("groupPick").value = "";
  $("groupPickLabel").textContent = g ? tr("Thêm thành viên") : tr("Chọn thành viên");
  $("groupLeave").classList.toggle("hidden", !g);
  $("groupOk").textContent = g ? tr("Lưu") : tr("Tạo nhóm");
  renderGroupDlg();
  $("groupDlg").showModal();
  if (!g) $("groupName").focus();
}
function renderGroupDlg() {
  const g = G.gid ? S.groups.get(G.gid) : null, mem = $("groupMembers"), list = $("groupList");
  mem.classList.toggle("hidden", !g); mem.replaceChildren();
  if (g) {
    mem.appendChild(el("div", "sect", g.members.length + tr(" thành viên")));
    for (const u of g.members) {
      const r = el("div", "member");
      r.append(avatar(u, "sm", u === S.user || !!peerOf(u)), el("span", "m-name", u === S.user ? u + tr(" (bạn)") : u));
      if (u === g.owner) r.appendChild(el("span", "tag", tr("Trưởng nhóm")));
      if (g.owner === S.user && u !== S.user) {
        const x = el("button", "btn quiet danger", tr("Xoá")); x.type = "button";
        x.onclick = async () => { if (!confirm(tr("Xoá ") + u + tr(" khỏi nhóm?"))) return; try { await act("group_edit", { gid: g.gid, remove: [u] }); } catch (err) { toast(vi(err.message), "error"); } };
        r.appendChild(x);
      }
      mem.appendChild(r);
    }
  }
  const q = fold($("groupPick").value.trim()), inG = new Set(g ? g.members : [S.user]);
  const pool = Object.keys(S.known).filter((u) => !inG.has(u) && (!q || fold(u).includes(q)))
    .sort((a, b) => (!!peerOf(b) - !!peerOf(a)) || a.localeCompare(b));
  list.replaceChildren();
  if (!pool.length) list.appendChild(el("p", "empty-note", q ? tr("Không tìm thấy người dùng này.") : tr("Không còn ai để thêm.")));
  for (const u of pool) {
    const lab = el("label", "check"), cb = el("input"); cb.type = "checkbox"; cb.checked = G.picked.has(u);
    cb.onchange = () => { cb.checked ? G.picked.add(u) : G.picked.delete(u); };
    lab.append(cb, avatar(u, "sm", !!peerOf(u)), el("span", "", u), el("span", "m-sub", peerOf(u) ? tr("Đang online") : S.known[u] ? tr("Truy cập ") + fmtAgo(S.known[u]) : ""));
    list.appendChild(lab);
  }
}
$("groupPick").addEventListener("input", renderGroupDlg);
/* Enter trong ô nhập không được "submit" form (nút mặc định của form là Đóng). */
for (const id of ["groupName", "groupPick"]) $(id).addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); if (id === "groupName") $("groupOk").click(); } });
$("groupOk").onclick = async () => {
  const name = $("groupName").value.trim(), picked = [...G.picked], btn = $("groupOk");
  btn.disabled = true;
  try {
    if (G.mode === "create") {
      if (!name) { toast(tr("Hãy đặt tên nhóm."), "error"); return; }
      if (!picked.length) { toast(tr("Chọn ít nhất một thành viên."), "error"); return; }
      const { gid } = await act("group_create", { name, members: picked });
      $("groupDlg").close(); openConv(gid);
    } else {
      const g = S.groups.get(G.gid); if (!g) return;
      const args = { gid: g.gid, add: picked };
      if (name && name !== g.name) args.name = name;
      if (args.name || picked.length) await act("group_edit", args);
      $("groupDlg").close();
    }
  } catch (err) { toast(vi(err.message), "error"); }
  finally { btn.disabled = false; }
};
$("groupLeave").onclick = async () => {
  const g = S.groups.get(G.gid); if (!g || !confirm(tr("Rời nhóm “") + g.name + tr("”? Bạn sẽ không còn thấy tin nhắn của nhóm."))) return;
  try { await act("group_leave", { gid: g.gid }); $("groupDlg").close(); } catch (err) { toast(vi(err.message), "error"); }
};
$("newGroupBtn").onclick = () => openGroupDlg(null);
$("infoBtn").onclick = () => { if (isGroup(S.active)) openGroupDlg(S.active); else if (S.active !== "*") openE2eDlg(S.active); };
/* Hộp thoại bảo mật của cuộc trò chuyện riêng: đã mã hoá đầu cuối chưa + mã bảo mật để hai người so với nhau. */
function openE2eDlg(k) {
  const code = S.e2e.peers[k];
  $("e2eWhat").textContent = code ? tr("Tin nhắn riêng giữa bạn và ") + k + tr(" được mã hoá đầu cuối: server chỉ chuyển và lưu bản mã, không đọc được nội dung.")
    : k + tr(" chưa có khoá mã hoá đầu cuối (chưa đăng nhập bằng phiên bản mới). Tin nhắn vẫn được mã hoá trên đường truyền nhưng server đọc được.");
  $("e2eCodeBox").classList.toggle("hidden", !code);
  $("e2eCode").textContent = code || "";
  $("e2eDlg").showModal();
}
function onGroupGone(gid) {
  const name = convName(gid);
  S.groups.delete(gid); S.convs.delete(gid); S.unread.delete(gid);
  if ($("groupDlg").open && G.gid === gid) $("groupDlg").close();
  if (S.active === gid) { openConv("*", true); toast(tr("Bạn không còn ở trong nhóm “") + name + "”."); }
  schedule("rail");
}

/* ───────────────────────── xem ảnh phóng to ───────────────────────── */
function openViewer(src, name) {
  $("viewerImg").src = src; $("viewerDl").href = src.replace(/\?inline=1$/, ""); $("viewerDl").download = name || "";
  $("viewer").classList.remove("hidden");
}
function closeViewer() { $("viewer").classList.add("hidden"); $("viewerImg").removeAttribute("src"); }
$("viewerClose").onclick = closeViewer;
$("viewer").onclick = (e) => { if (e.target === $("viewer")) closeViewer(); };

/* ───────────────────────── sự kiện realtime (SSE) ───────────────────────── */
function trackSpeed(it) {
  const now = performance.now(), t = it._t;
  if (!t) { it._t = { t: now, done: it.done, speed: 0 }; return; }
  const dt = (now - t.t) / 1000;
  if (dt >= 0.5) { const inst = Math.max(0, (it.done - t.done) / dt); t.speed = t.speed ? t.speed * 0.6 + inst * 0.4 : inst; t.t = now; t.done = it.done; }
}
function connectEvents() {
  const es = new EventSource("/api/events");
  const on = (name, fn) => es.addEventListener(name, (e) => fn(JSON.parse(e.data)));
  on("status", (d) => { if (d.user && S.user !== d.user) onLogin(d.user); setStatus(d.status, d.reason); });
  on("peers", (d) => {
    S.peers = d.peers;
    if (d.known) S.known = d.known;
    renderHead(); schedule("rail");
    if (!isMulti(S.active) && !peerOf(S.active) && !(S.active in S.known) && !conv(S.active).items.length) openConv("*");
  });
  on("msg", (m) => {
    const r = addItem(asItem(m));
    if (r.isNew) { stopTyping(convKey(r.it), r.it.from); notifyIncoming(convKey(r.it), r.it); showNew(r); }
    if (r.it.type === "sys" && isGroup(r.it.to)) schedule("head");
    schedule("rail");
  });
  /* Lịch sử cũ do server gửi lại sau khi đăng nhập: thêm vào hội thoại, số chưa đọc tính từ mốc "đã xem". */
  on("history", (d) => {
    let added = false;
    for (const m of d.items || []) if (addItem(asItem(m)).isNew) added = true;
    if (added || (d.items || []).length) { recountUnread(); schedule("rail"); schedule("panel"); renderLog(false); }
  });
  on("sent", (d) => {
    const f = findItem(d.ref); if (!f) return;
    Object.assign(f.it, { status: "sent", n: d.n });
    const before = f.c.items.map((i) => i.id).join();
    if (d.ts) f.it.ts = d.ts;                                  // đồng hồ server làm chuẩn sắp xếp chung cho mọi người
    f.c.items.sort((a, b) => a.ts - b.ts);
    if (f.c.key === S.active && f.c.items.map((i) => i.id).join() !== before) renderLog(false); else { patch(f.it); if (f.c.key === S.active) refreshReceipt(); }
    schedule("rail");
  });
  on("error", (d) => {
    const f = findItem(d.ref);
    // Lỗi của thao tác trên tin đã gửi xong (thả cảm xúc, ghim, thu hồi…) chỉ báo toast, không đánh dấu tin hỏng.
    const settled = f && (f.it.status === "sent" || f.it.type === "sys" || (f.it.type === "file" && f.it.status === "done"));
    if (f && !settled) {
      if (f.it.status === "failed" && f.it.error) return;
      const cancelled = f.it.cancelled;
      Object.assign(f.it, { status: "failed", error: cancelled ? tr("Đã huỷ gửi.") : d.text, xhr: null }); patch(f.it); schedule("panel");
    } else toast(vi(d.text), "error");
  });
  on("patch", (d) => {
    const f = findItem(d.id); if (!f) return;
    const wasRecalled = f.it.recalled;
    for (const k of ["reactions", "pinned", "recalled", "text"]) if (k in d) f.it[k] = d[k];
    if (d.recalled && !wasRecalled) { if (S.reply && S.reply.id === d.id) setReply(null); }
    // trích dẫn tới tin vừa bị thu hồi cũng phải đổi theo
    if (d.recalled) for (const it of f.c.items) if (it.rq && it.rq.id === d.id) { it.rq = { ...it.rq, recalled: true, text: "" }; if (f.c.key === S.active) rebuild(it); }
    if (f.c.key === S.active) { if ("recalled" in d) rebuild(f.it); else patch(f.it); refreshReceipt(); renderPins(); }
    if ("pinned" in d && d.pinned && d.by && d.by !== S.user && f.c.key === S.active) toast(d.by + tr(" đã ghim một tin nhắn."));
    schedule("rail"); schedule("panel");
  });
  on("typing", onTyping);
  on("seen", (d) => {
    (S.seenOthers[d.conv] = S.seenOthers[d.conv] || {})[d.user] = d.ts;
    if (d.conv === S.active) refreshReceipt();
  });
  on("seen_all", (d) => { S.seenMine = { ...(d.mine || {}) }; S.seenOthers = d.others || {}; recountUnread(); schedule("rail"); if (S.user) refreshReceipt(); });
  on("groups", (d) => { S.groups = new Map((d.groups || []).map((g) => [g.gid, g])); schedule("rail"); schedule("head"); });
  on("group", (d) => {
    const g = d.group, isNew = !S.groups.has(g.gid);
    S.groups.set(g.gid, g);
    if (isNew && g.owner !== S.user && g.members.includes(S.user)) toast(tr("Bạn đã được thêm vào nhóm “") + g.name + "”.");
    if ($("groupDlg").open && G.gid === g.gid) renderGroupDlg();
    schedule("rail"); schedule("head");
  });
  on("group_gone", (d) => onGroupGone(d.gid));
  on("e2e", (d) => { S.e2e = d; schedule("head"); });
  on("notice", (d) => toast(vi(d.text), d.level === "error" ? "error" : ""));
  on("stats", (d) => showStats(d.stats));
  on("file_start", (d) => {
    const old = findItem(d.id);
    if (old) { Object.assign(old.it, { phase: "net", size: d.size, status: old.it.status === "done" ? "done" : "active" }); patch(old.it); return; }
    const it = { type: "file", id: d.id, from: d.frm, to: d.to || S.user, name: d.name, size: d.size, ts: Date.now() / 1000, mine: d.dir === "up", status: "active", done: 0, phase: "net" };
    const r = addItem(it); notifyIncoming(convKey(it), it); showNew(r); schedule("rail"); schedule("panel");
  });
  on("file_progress", (d) => { const f = findItem(d.id); if (!f || f.it.status !== "active") return; f.it.done = d.done; f.it.phase = "net"; trackSpeed(f.it); patch(f.it); });
  on("file_sent", (d) => { const f = findItem(d.id); if (!f) return; Object.assign(f.it, { status: "done", done: d.size, xhr: null }); patch(f.it); schedule("panel"); schedule("rail"); });
  on("file_queued", (d) => { const f = findItem(d.id); if (!f) return; Object.assign(f.it, { status: "queued", done: 0, xhr: null }); patch(f.it); schedule("panel"); schedule("rail"); });
  on("file_received", (d) => {
    const f = findItem(d.id); if (!f) return;
    Object.assign(f.it, { status: "done", done: d.size, name: d.name }); patch(f.it); schedule("panel"); schedule("rail");
    if (f.c.key !== S.active || document.hidden) toast(d.from + tr(" vừa gửi file ") + d.name);
  });
  es.onopen = () => { if (S.user) loadState(); };
  es.onerror = () => { if (S.user && es.readyState === EventSource.CONNECTING) setStatus("reconnecting", tr("giao diện")); };
}
async function loadState() {
  const s = await api("/api/state");
  S.peers = s.peers; S.maxFile = Math.min(s.max_file || HARD_MAX_UPLOAD, HARD_MAX_UPLOAD);
  if (s.user) onLogin(s.user);
  S.known = s.known || {}; S.groups = new Map((s.groups || []).map((g) => [g.gid, g]));
  S.seenMine = { ...(s.seen_mine || {}) }; S.seenOthers = s.seen_others || {};
  S.e2e = s.e2e || { enabled: false, peers: {} };
  setStatus(s.status);
  if (s.user) { hydrate(s); showStats(s.stats); }
}

/* ───────────────────────── đăng nhập / đăng xuất ───────────────────────── */
$("loginForm").onsubmit = async (e) => {
  e.preventDefault();
  $("loginErr").textContent = ""; $("loginBtn").disabled = true; $("loginBtn").textContent = tr("Đang kết nối…");
  try {
    const d = await api("/api/login", { server: $("server").value.trim(), user: $("user").value.trim(), pass: $("pass").value });
    $("pass").value = ""; onLogin(d.user);
    await loadState(); openConv("*", true);
  } catch (err) { $("loginErr").textContent = vi(err.message); }
  $("loginBtn").disabled = false; $("loginBtn").textContent = tr("Đăng nhập");
};
$("logoutBtn").onclick = async () => {
  try { await api("/api/logout", {}); } catch (_) { /* vẫn thoát giao diện */ }
  resetChat(); S.nodes.clear(); S.files.clear();
  for (const u of S.blobs.values()) URL.revokeObjectURL(u);
  S.blobs.clear(); S.rtt = []; S.cwnd = []; S.active = "*"; S.user = null; updateTitle();
  $("text").value = ""; setReply(null); closeSearch(); showLogin();
};
$("discoverBtn").onclick = async () => {
  const box = $("found"); box.textContent = tr("Đang tìm trong mạng LAN…");
  try {
    const { servers } = await api("/api/discover");
    box.replaceChildren();
    if (!servers.length) box.textContent = tr("Không thấy server nào trong LAN.");
    for (const s of servers) { const b = el("button", "", s.host + ":" + s.port); b.type = "button"; b.onclick = () => { $("server").value = s.host + ":" + s.port; }; box.appendChild(b); }
  } catch (err) { box.textContent = vi(err.message); }
};
$("backBtn").onclick = () => { S.pane = "list"; $("app").dataset.pane = "list"; };
$("filter").addEventListener("input", (e) => { S.filter = e.target.value; renderRail(); });

/* ───────────────────────── giao diện sáng / tối ───────────────────────── */
function applyTheme(t) {
  if (t) document.documentElement.dataset.theme = t; else delete document.documentElement.dataset.theme;
  const dark = (t || (matchMedia("(prefers-color-scheme:dark)").matches ? "dark" : "light")) === "dark";
  $("themeBtn").replaceChildren(icon(dark ? "sun" : "moon"));
}
$("themeBtn").onclick = () => {
  const dark = document.documentElement.dataset.theme === "dark" || (!document.documentElement.dataset.theme && matchMedia("(prefers-color-scheme:dark)").matches);
  const t = dark ? "light" : "dark"; applyTheme(t); try { localStorage.setItem("collabnet-theme", t); } catch (_) { /* bỏ qua */ }
};
document.addEventListener("visibilitychange", () => {
  if (document.hidden) return;
  if (S.unread.delete(S.active)) { S.mentions.delete(S.active); updateTitle(); schedule("rail"); }
  markSeen();
});
/* "Truy cập X phút trước" tự cập nhật mỗi phút. */
setInterval(() => { if (S.user) { schedule("rail"); schedule("head"); } }, 60000);

/* ───────────────────────── khởi động ───────────────────────── */
function renderAll(stick) { renderRail(); renderHead(); renderLog(stick); renderFiles(); }
(async function boot() {
  translateStatic();
  for (const b of document.querySelectorAll("[data-lang-toggle]")) {
    b.textContent = LANG === "en" ? "VI" : "EN";
    b.onclick = () => { setLang(LANG === "en" ? "vi" : "en"); location.reload(); };   // dựng lại mọi chuỗi động
  }
  let t = null; try { t = localStorage.getItem("collabnet-theme"); } catch (_) { /* bỏ qua */ }
  applyTheme(t); setPanel(S.panel);
  const s = await api("/api/state");
  $("server").value = s.default_server;
  connectEvents();
  if (s.user && (s.status === "online" || s.status === "reconnecting")) { onLogin(s.user); await loadState(); openConv("*", true); }
  else { showLogin(); renderAll(true); }
})();
