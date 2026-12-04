// UpLync AI — WhatsApp QR gateway core.
//
// A tiny HTTP service that holds one WhatsApp Web (multi-device) session per
// UpLync client and exposes it to the UpLync clone over a small REST API.
// The clone (PHP) calls this gateway server-to-server; browsers never talk
// to it directly. Every route requires the shared secret header
// `X-Gateway-Secret`.
//
// This module is transport-agnostic about WhatsApp itself: `server.js`
// injects the real Baileys socket factory, while the tests inject a fake
// one. Routes:
//   GET  /health                     -> { ok, service, sessions, time }
//   POST /sessions/:id/start         -> { ok, sessionId, status, phone, qr? }
//   GET  /sessions/:id/status        -> { ok, sessionId, status, phone, qr? }
//   POST /sessions/:id/send          -> { ok, messageId }        { to, text }
//   POST /sessions/:id/send-media    -> { ok, messageId }        { to, mediaUrl, caption? }
//   POST /sessions/:id/send-location -> { ok, messageId }        { to, latitude, longitude, name?, address? }
//   POST /sessions/:id/sync-history  -> { ok, chats, requested, forwarded } { chats?, count? }
//   POST /sessions/:id/logout        -> { ok, sessionId, status }
// status is one of: disconnected | qr | connecting | connected
//
// Incoming messages and connection changes are POSTed to CLONE_WEBHOOK_URL
// with the same secret header:
//   { sessionId, type: "message", from, direction, text, messageId, timestamp,
//     status: "received"|"sent", pushName, history?,
//     mediaType?, mediaData?, mediaMime?, fileName?,
//     latitude?, longitude?, name?, address? }
//   { sessionId, type: "receipt", messageId, status: "delivered"|"read", timestamp }
//   { sessionId, type: "status",  status, phone, timestamp }
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';

const SESSION_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const MAX_BODY = 1024 * 1024;
const MAX_MEDIA_BYTES = 8 * 1024 * 1024; // matches the clone's upload cap
const HISTORY_CAP = 200; // messages forwarded per history-sync event
const HISTORY_FETCH_MAX_CHATS = 50; // chats per on-demand history request
const HISTORY_FETCH_MAX_COUNT = 100; // messages requested per chat
const WEBHOOK_QUEUE_CAP = 200;
const WEBHOOK_MAX_ATTEMPTS = 20;
const MEDIA_PLACEHOLDERS = { image: '[Photo]', video: '[Video]', document: '[Document]', audio: '[Audio]', sticker: '[Sticker]' };

export function normalizePhone(input) {
  let d = String(input ?? '').replace(/[^\d]/g, '');
  if (d.startsWith('00')) d = d.slice(2);
  if (d.length === 11 && d.startsWith('0')) d = '92' + d.slice(1); // PK local 03xx -> 923xx
  return d;
}

export function isValidPhone(digits) {
  return /^\d{7,15}$/.test(digits);
}

function phoneFromJid(jid) {
  return String(jid ?? '').split('@')[0].split(':')[0].replace(/[^\d]/g, '');
}

function unwrapMessage(message) {
  // Baileys often wraps content (ephemeral / view-once); unwrap to the
  // inner message so text/media extraction sees the real payload.
  let m = message;
  for (let i = 0; i < 4 && m && typeof m === 'object'; i++) {
    const inner = m.ephemeralMessage?.message || m.viewOnceMessage?.message || m.viewOnceMessageV2?.message || m.viewOnceMessageV2Extension?.message || m.documentWithCaptionMessage?.message;
    if (!inner) break;
    m = inner;
  }
  return m;
}

function longToNumber(v) {
  if (v && typeof v === 'object' && typeof v.toNumber === 'function') return v.toNumber();
  const n = Number(v);
  return Number.isFinite(n) ? n : 0;
}

// Extract everything forwardable from a Baileys message. Returns null for
// protocol/reaction-only messages that carry no text, media or location.
function extractContent(message) {
  const m = unwrapMessage(message);
  if (!m || typeof m !== 'object') return null;
  if (typeof m.conversation === 'string' && m.conversation !== '') return { text: m.conversation };
  const ext = m.extendedTextMessage;
  if (ext && typeof ext.text === 'string' && ext.text !== '') return { text: ext.text };
  const loc = m.locationMessage || m.liveLocationMessage;
  if (loc && typeof loc.degreesLatitude === 'number' && typeof loc.degreesLongitude === 'number') {
    return {
      text: '',
      location: {
        latitude: loc.degreesLatitude, longitude: loc.degreesLongitude,
        name: String(loc.name || ''), address: String(loc.address || ''),
      },
    };
  }
  const mediaKinds = [
    ['imageMessage', 'image'], ['videoMessage', 'video'], ['documentMessage', 'document'],
    ['audioMessage', 'audio'], ['stickerMessage', 'sticker'],
  ];
  for (const [key, mediaType] of mediaKinds) {
    const part = m[key];
    if (!part) continue;
    return {
      text: typeof part.caption === 'string' ? part.caption : '',
      mediaType,
      mediaMime: String(part.mimetype || ''),
      fileName: String(part.fileName || part.title || ''),
      mediaSize: longToNumber(part.fileLength),
    };
  }
  const btn = m.buttonsMessage;
  if (btn && typeof btn.contentText === 'string' && btn.contentText !== '') return { text: btn.contentText };
  const list = m.listMessage;
  if (list && typeof list.description === 'string' && list.description !== '') return { text: list.description };
  const tpl = m.templateMessage?.hydratedTemplate;
  if (tpl && typeof tpl.hydratedContentText === 'string' && tpl.hydratedContentText !== '') return { text: tpl.hydratedContentText };
  return null;
}

// Resolve the peer's phone number. Modern WhatsApp chats may be addressed
// by LID (@lid); Baileys then carries the phone JID in remoteJidAlt.
// Returns '' for groups/broadcasts/newsletters and unmappable LIDs.
function resolvePeerPhone(m) {
  const key = m?.key || {};
  const jid = String(key.remoteJid || '');
  if (jid.endsWith('@s.whatsapp.net')) return phoneFromJid(jid);
  if (jid.endsWith('@g.us') || jid.endsWith('@broadcast') || jid.endsWith('@newsletter')) return '';
  const alt = String(key.remoteJidAlt || '');
  if (alt.endsWith('@s.whatsapp.net')) return phoneFromJid(alt);
  return '';
}

function tsToIso(ts) {
  const n = typeof ts === 'object' && ts !== null && typeof ts.toNumber === 'function' ? ts.toNumber() : Number(ts);
  if (!Number.isFinite(n) || n <= 0) return new Date().toISOString();
  return new Date(n * 1000).toISOString();
}

// InfinityFree serves a JavaScript AES challenge (aes.js / __test cookie) to
// non-browser clients. Solve it once per origin and reuse the cookie so
// webhook, auth-backup and cron calls reach the clone API.
// crypto already required above
const CLONE_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
const cloneCookies = new Map();

function solveChallengeCookie(html) {
  const m = String(html || '').match(/a=toNumbers\("([0-9a-fA-F]+)"\),b=toNumbers\("([0-9a-fA-F]+)"\),c=toNumbers\("([0-9a-fA-F]+)"\)/);
  if (!m) return null;
  try {
    const d = crypto.createDecipheriv('aes-128-cbc', Buffer.from(m[1], 'hex'), Buffer.from(m[2], 'hex'));
    d.setAutoPadding(false);
    const pt = Buffer.concat([d.update(Buffer.from(m[3], 'hex')), d.final()]);
    return '__test=' + pt.toString('hex');
  } catch { return null; }
}

async function cloneFetch(fetchImpl, url, opts = {}) {
  const origin = new URL(url).origin;
  const doFetch = (cookie) => fetchImpl(url, {
    ...opts,
    headers: { 'User-Agent': CLONE_UA, ...(opts.headers || {}), ...(cookie ? { Cookie: cookie } : {}) },
  });
  let res = await doFetch(cloneCookies.get(origin));
  const text = await res.clone().text().catch(() => '');
  if (text.includes('/aes.js') && text.includes('toNumbers')) {
    const cookie = solveChallengeCookie(text);
    if (cookie) {
      cloneCookies.set(origin, cookie);
      res = await doFetch(cookie);
    }
  }
  return res;
}

export function createGateway(deps) {
  const {
    createSocket,      // async ({ sessionId, authDir }) -> socket (Baileys-like)
    loadAuthState,     // async (authDir) -> { state, saveCreds }
    toQrDataUrl,       // async (qrString) -> data URL string
    fetchImpl = globalThis.fetch,
    downloadMediaImpl = null, // async (message, sock) -> Buffer (Baileys downloadMediaMessage)
    webhookRetryMs = 30000,   // queue flush interval (tests may shorten)
    sessionsDir,
    secret,
    webhookUrl = '',
    logger = console,
    loggedOutCode = 401,
  } = deps;

  if (!secret) throw new Error('GATEWAY_SECRET is required');
  fs.mkdirSync(sessionsDir, { recursive: true });

  const sessions = new Map(); // id -> session record

  // ---- Session backup on the clone -------------------------------------
  // Free hosts wipe the disk on restart. The gateway mirrors each
  // session's Baileys auth files to the clone (waqr-auth-save) and pulls
  // them back (waqr-auth-load) when the local auth dir is empty, so a
  // restart restores the linked session instead of demanding a new QR.
  function cloneApiUrl(route) {
    if (!webhookUrl) return '';
    try {
      const u = new URL(webhookUrl);
      u.searchParams.set('r', route);
      return u.toString();
    } catch { return ''; }
  }

  async function pullAuth(id) {
    const url = cloneApiUrl('waqr-auth-load');
    if (!url) return false;
    try {
      const u = new URL(url);
      u.searchParams.set('sessionId', id);
      const res = await cloneFetch(fetchImpl, u.toString(), { headers: { 'X-Gateway-Secret': secret } });
      if (!res || !res.ok) return false;
      const data = await res.json().catch(() => null);
      const files = data?.data?.files || data?.files || {};
      const names = Object.keys(files);
      if (names.length === 0) return false;
      const dir = authDirFor(id);
      fs.mkdirSync(dir, { recursive: true });
      for (const name of names) {
        const safe = path.basename(name);
        if (!safe) continue;
        fs.writeFileSync(path.join(dir, safe), Buffer.from(String(files[name]), 'base64'));
      }
      logger.info?.(`[wa-qr] restored ${names.length} auth files for session ${id} from clone backup`);
      return true;
    } catch (e) {
      logger.warn?.(`[wa-qr] auth pull ${id}: ${e.message}`);
      return false;
    }
  }

  const pushTimers = new Map();
  function pushAuthSoon(id) {
    if (pushTimers.has(id)) return;
    const t = setTimeout(() => { pushTimers.delete(id); pushAuth(id).catch(() => {}); }, 3000);
    if (typeof t.unref === 'function') t.unref();
    pushTimers.set(id, t);
  }

  async function pushAuth(id) {
    const url = cloneApiUrl('waqr-auth-save');
    if (!url) return;
    try {
      const dir = authDirFor(id);
      if (!fs.existsSync(dir)) return;
      const files = {};
      for (const name of fs.readdirSync(dir)) {
        const fp = path.join(dir, name);
        if (!fs.statSync(fp).isFile()) continue;
        files[name] = fs.readFileSync(fp).toString('base64');
      }
      if (Object.keys(files).length === 0) return;
      const res = await cloneFetch(fetchImpl, url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Gateway-Secret': secret },
        body: JSON.stringify({ sessionId: id, files }),
      });
      if (res && !res.ok) logger.warn?.(`[wa-qr] auth push HTTP ${res.status} for session ${id}`);
    } catch (e) {
      logger.warn?.(`[wa-qr] auth push ${id}: ${e.message}`);
    }
  }

  async function clearAuthRemote(id) {
    const url = cloneApiUrl('waqr-auth-clear');
    if (!url) return;
    try {
      await cloneFetch(fetchImpl, url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Gateway-Secret': secret },
        body: JSON.stringify({ sessionId: id }),
      });
    } catch { /* best effort */ }
  }

  function authDirFor(id) {
    return path.join(sessionsDir, id);
  }

  function getSession(id) {
    let s = sessions.get(id);
    if (!s) {
      s = {
        id, sock: null, status: 'disconnected', qr: '', phone: '',
        starting: null, reconnectAttempts: 0, reconnectTimer: null, stopped: false,
        // Chats this session has seen (jid -> { peer, oldestKey, oldestTs,
        // newestTs }). On-demand history fetch needs each chat's oldest
        // known message key; Baileys' messaging-history.set only fires on
        // a fresh pairing, so restored sessions rely on this index (plus
        // the Baileys store when server.js binds one).
        knownChats: new Map(),
        names: new Map(),
        pics: new Map(), // jid -> { url, at } profile picture cache
        forwardMessage: null,
      };
      sessions.set(id, s);
    }
    return s;
  }

  function rememberChat(s, jid, key, tsSec) {
    const chatJid = String(jid || '');
    if (!chatJid.endsWith('@s.whatsapp.net') && !chatJid.endsWith('@lid')) return;
    const ts = Number(tsSec) > 0 ? Number(tsSec) : Math.floor(Date.now() / 1000);
    let entry = s.knownChats.get(chatJid);
    if (!entry) {
      entry = { jid: chatJid, peer: phoneFromJid(chatJid), oldestKey: null, oldestTs: 0, newestTs: 0 };
      s.knownChats.set(chatJid, entry);
    }
    if (key && key.id) {
      const k = { remoteJid: chatJid, id: String(key.id), fromMe: !!key.fromMe };
      if (!entry.oldestKey || ts <= entry.oldestTs) { entry.oldestKey = k; entry.oldestTs = ts; }
    }
    if (ts > entry.newestTs) entry.newestTs = ts;
    if (!entry.oldestTs) entry.oldestTs = ts;
  }

  // Profile picture URL for a chat JID (cached 6h; misses cached 1h).
  async function fetchPic(s, jid) {
    const j = String(jid || '');
    if (!j || !s.sock || typeof s.sock.profilePictureUrl !== 'function') return '';
    const hit = s.pics.get(j);
    const now = Date.now();
    if (hit && now - hit.at < (hit.url ? 6 * 3600e3 : 3600e3)) return hit.url;
    let url = '';
    try {
      url = String(await Promise.race([
        s.sock.profilePictureUrl(j, 'image'),
        new Promise((_, rej) => setTimeout(() => rej(new Error('pic timeout')), 6000)),
      ]) || '');
    } catch { url = ''; }
    s.pics.set(j, { url, at: now });
    return url;
  }

  // All known contacts with names + profile pictures (for the clone's
  // name/avatar sync). Fetches pictures for chats that have none cached.
  async function syncContacts(id, extraPeers = []) {
    const s = sessions.get(id);
    if (!s || !s.sock || s.status !== 'connected') return { ok: false, http: 409, error: 'WhatsApp session is not connected.' };
    const peers = new Map();
    for (const entry of s.knownChats.values()) {
      if (entry.peer) peers.set(entry.peer, entry.jid);
    }
    for (const peer of s.names.keys()) {
      if (!peers.has(peer)) peers.set(peer, peer + '@s.whatsapp.net');
    }
    // Chats the in-memory store knows (history events land there first).
    for (const jid of storeChatJids(s)) {
      const peer = phoneFromJid(jid);
      if (peer && !peers.has(peer)) peers.set(peer, jid);
    }
    // Peers the clone already has conversations for (covers restarts
    // where this process has not seen the chats yet).
    for (const raw of extraPeers || []) {
      const peer = normalizePhone(raw);
      if (isValidPhone(peer) && !peers.has(peer)) peers.set(peer, peer + '@s.whatsapp.net');
    }
    const contacts = [];
    let fetched = 0;
    for (const [peer, jid] of peers) {
      let pic = (s.pics.get(jid) || {}).url || '';
      if (!pic && fetched < 120) { pic = await fetchPic(s, jid); fetched += 1; }
      contacts.push({ peer, name: s.names.get(peer) || '', profilePicUrl: pic });
    }
    return { ok: true, sessionId: id, contacts };
  }

  function toChatJid(raw) {
    const v = String(raw ?? '').trim();
    if (v.endsWith('@s.whatsapp.net') || v.endsWith('@lid')) return v;
    const digits = normalizePhone(v);
    return isValidPhone(digits) ? digits + '@s.whatsapp.net' : '';
  }

  function storeChatJids(s) {
    const out = [];
    try {
      const chats = s.sock?.store?.chats;
      const all = typeof chats?.all === 'function' ? chats.all() : [];
      for (const c of all || []) if (c?.id) out.push(String(c.id));
    } catch { /* store is best-effort */ }
    return out;
  }

  function storeOldestKey(s, jid) {
    try {
      const bucket = s.sock?.store?.messages?.[jid];
      const arr = Array.isArray(bucket?.array) ? bucket.array : (typeof bucket?.all === 'function' ? bucket.all() : []);
      let best = null;
      for (const m of arr || []) {
        if (!m?.key?.id) continue;
        const ts = longToNumber(m.messageTimestamp);
        if (!best || ts < best.ts) best = { ts, key: { remoteJid: jid, id: String(m.key.id), fromMe: !!m.key.fromMe } };
      }
      return best ? { key: best.key, ts: best.ts } : null;
    } catch { return null; }
  }

  function knownForJid(s, jid) {
    const direct = s.knownChats.get(jid);
    if (direct) return direct;
    const peer = phoneFromJid(jid);
    for (const entry of s.knownChats.values()) if (entry.peer && entry.peer === peer) return entry;
    return null;
  }

  // ---- Webhook delivery with a retry queue ----------------------------
  // A fire-and-forget POST loses inbound messages whenever the clone is
  // briefly unreachable (host challenge, sleep, deploy). Failed payloads
  // are queued and retried every webhookRetryMs; the clone dedupes by
  // messageId, so redelivery is safe.
  const webhookQueue = []; // { payload, attempts }
  const lidLogged = new Set();

  async function deliverWebhook(payload) {
    if (!webhookUrl) return true;
    try {
      const res = await cloneFetch(fetchImpl, webhookUrl, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Gateway-Secret': secret },
        body: JSON.stringify(payload),
      });
      if (res && res.ok) return true;
      logger.warn?.(`[wa-qr] webhook HTTP ${res ? res.status : '?'} for session ${payload.sessionId}`);
      return false;
    } catch (e) {
      logger.warn?.(`[wa-qr] webhook failed for session ${payload.sessionId}: ${e.message}`);
      return false;
    }
  }

  async function flushWebhookQueue() {
    if (!webhookQueue.length) return;
    const batch = webhookQueue.splice(0, webhookQueue.length);
    for (const item of batch) {
      if (await deliverWebhook(item.payload)) continue;
      item.attempts += 1;
      if (item.attempts > WEBHOOK_MAX_ATTEMPTS) {
        logger.warn?.(`[wa-qr] dropping webhook after ${WEBHOOK_MAX_ATTEMPTS} attempts (session ${item.payload.sessionId}, type ${item.payload.type})`);
      } else {
        webhookQueue.push(item);
      }
    }
  }

  const webhookTimer = setInterval(() => { flushWebhookQueue().catch(() => {}); }, webhookRetryMs);
  if (typeof webhookTimer.unref === 'function') webhookTimer.unref();

  async function postWebhook(payload) {
    if (!webhookUrl) return;
    if (await deliverWebhook(payload)) return;
    webhookQueue.push({ payload, attempts: 1 });
    while (webhookQueue.length > WEBHOOK_QUEUE_CAP) {
      const dropped = webhookQueue.shift();
      logger.warn?.(`[wa-qr] webhook queue full; dropping oldest (session ${dropped.payload.sessionId}, type ${dropped.payload.type})`);
    }
  }

  function emitStatus(s) {
    postWebhook({
      sessionId: s.id, type: 'status', status: s.status,
      phone: s.phone, timestamp: new Date().toISOString(),
    }).catch(() => {});
  }

  function scheduleReconnect(s, delayOverride = null) {
    if (s.stopped || s.reconnectTimer) return;
    // Exponential backoff 2s -> 60s cap. Restart-required closes (515)
    // pass an explicit short delay: WhatsApp expects an immediate restart
    // and they are not failures, so they do not raise the backoff.
    const delay = delayOverride !== null ? delayOverride : Math.min(60000, 2000 * Math.pow(2, s.reconnectAttempts));
    if (delayOverride === null) s.reconnectAttempts += 1;
    s.reconnectTimer = setTimeout(() => {
      s.reconnectTimer = null;
      startSession(s.id).catch((e) => {
        logger.warn?.(`[wa-qr] reconnect ${s.id}: ${e.message}`);
        scheduleReconnect(s); // a failed start must not end the retry chain
      });
    }, delay);
    if (typeof s.reconnectTimer.unref === 'function') s.reconnectTimer.unref();
  }

  async function startSession(id) {
    const s = getSession(id);
    if (s.status === 'connected' && s.sock) return s;
    if (s.starting) return s.starting;
    s.stopped = false;
    s.starting = (async () => {
      const authDir = authDirFor(id);
      fs.mkdirSync(authDir, { recursive: true });
      // Fresh disk (free-host restart): restore the session backup first.
      if (fs.readdirSync(authDir).length === 0) await pullAuth(id);
      const { state, saveCreds } = await loadAuthState(authDir);
      const sock = await createSocket({ sessionId: id, authDir, state });
      s.sock = sock;
      s.status = 'connecting';
      s.qr = '';

      sock.ev.on('creds.update', async () => { await saveCreds(); pushAuthSoon(id); });

      sock.ev.on('connection.update', async (update) => {
        try {
          // Ignore events from a stale socket replaced by a reconnect;
          // acting on them would null the live socket and flap the session.
          if (s.sock !== sock) return;
          const { connection, lastDisconnect, qr } = update || {};
          if (qr) {
            // Render first, then flip status, so a status poll never sees
            // status 'qr' without the image attached.
            const dataUrl = await toQrDataUrl(qr);
            if (s.sock !== sock) return;
            s.qr = dataUrl;
            s.status = 'qr';
            emitStatus(s);
          }
          if (connection === 'open') {
            if (s.status === 'connected') return; // duplicate open event
            s.status = 'connected';
            s.qr = '';
            s.reconnectAttempts = 0;
            s.phone = phoneFromJid(sock.user?.id || '');
            logger.info?.(`[wa-qr] session ${id} connected as ${s.phone || 'unknown'}`);
            emitStatus(s);
            pushAuthSoon(id);
            // Push names + profile pictures to the clone shortly after
            // connect (history events usually land within seconds).
            setTimeout(() => {
              syncContacts(id).then((r) => {
                if (r.ok && r.contacts.length) postWebhook({ sessionId: id, type: 'contacts', contacts: r.contacts });
              }).catch(() => {});
            }, 8000);
          }
          if (connection === 'close') {
            const code = lastDisconnect?.error?.output?.statusCode;
            logger.info?.(`[wa-qr] session ${id} connection closed (code ${code ?? 'unknown'})`);
            s.sock = null;
            s.qr = '';
            try { sock.end?.(new Error('connection closed')); } catch { /* already gone */ }
            if (code === loggedOutCode) {
              // Logged out from the phone: clear auth so the next start
              // shows a fresh QR instead of looping on dead credentials.
              // This is the ONLY close that surfaces a QR requirement;
              // every other close reconnects from saved auth.
              s.status = 'disconnected';
              s.stopped = true;
              s.phone = '';
              fs.rmSync(authDir, { recursive: true, force: true });
              clearAuthRemote(id).catch(() => {});
              logger.info?.(`[wa-qr] session ${id} logged out; auth cleared`);
              emitStatus(s);
            } else if (code === 440) {
              // Connection replaced: another linked session took over.
              // Reconnecting would fight it and flap both sessions, so
              // stop here with auth kept; an explicit start reconnects.
              s.status = 'disconnected';
              s.stopped = true;
              logger.info?.(`[wa-qr] session ${id} replaced by another session; not reconnecting`);
              emitStatus(s);
            } else if (code === 515) {
              // Restart required (normal after pairing / WA restarts):
              // reconnect immediately from saved auth, no QR needed.
              s.status = 'connecting';
              emitStatus(s);
              scheduleReconnect(s, 500);
            } else {
              s.status = 'connecting';
              emitStatus(s);
              scheduleReconnect(s);
            }
          }
        } catch (e) {
          logger.warn?.(`[wa-qr] connection.update ${id}: ${e.message}`);
        }
      });

      // Forward one WhatsApp message (live or history) to the clone.
      // Media bytes ride along when downloadable within the clone's cap;
      // otherwise the clone still records the message with a placeholder.
      async function forwardMessage(m, history) {
        const peer = resolvePeerPhone(m);
        if (!peer) {
          const jid = String(m?.key?.remoteJid || '');
          if (jid.endsWith('@lid') && !lidLogged.has(jid)) {
            lidLogged.add(jid);
            logger.info?.(`[wa-qr] session ${id}: skipping LID chat ${jid} (no phone mapping)`);
          }
          return;
        }
        const content = extractContent(m?.message);
        if (!content) return; // protocol/reaction-only: nothing to show
        rememberChat(s, String(m.key?.remoteJid || peer + '@s.whatsapp.net'), m.key, longToNumber(m.messageTimestamp));
        const fromMe = !!m.key?.fromMe;
        const pushName = String(m.pushName || '');
        if (!fromMe && pushName) s.names.set(peer, pushName);
        const payload = {
          sessionId: id, type: 'message',
          from: peer,
          direction: fromMe ? 'out' : 'in',
          text: content.text || '',
          messageId: String(m.key?.id || ''),
          timestamp: tsToIso(m.messageTimestamp),
          status: fromMe ? 'sent' : 'received',
          pushName,
          contactName: s.names.get(peer) || '',
          profilePicUrl: await fetchPic(s, String(m.key?.remoteJid || peer + '@s.whatsapp.net')),
        };
        if (history) payload.history = true;
        if (content.location) {
          payload.latitude = content.location.latitude;
          payload.longitude = content.location.longitude;
          payload.name = content.location.name;
          payload.address = content.location.address;
        }
        if (content.mediaType) {
          payload.mediaType = content.mediaType;
          payload.mediaMime = content.mediaMime || '';
          if (content.fileName) payload.fileName = content.fileName;
          let bytes = null;
          if (downloadMediaImpl && (!content.mediaSize || content.mediaSize <= MAX_MEDIA_BYTES)) {
            try {
              const buf = await downloadMediaImpl(m, sock);
              if (buf && buf.length > 0 && buf.length <= MAX_MEDIA_BYTES) bytes = buf;
            } catch (e) {
              logger.warn?.(`[wa-qr] media download ${id}/${payload.messageId}: ${e.message}`);
            }
          }
          if (bytes) payload.mediaData = Buffer.from(bytes).toString('base64');
          else if (!payload.text) payload.text = MEDIA_PLACEHOLDERS[content.mediaType] || '[Media]';
        }
        await postWebhook(payload);
      }
      s.forwardMessage = forwardMessage;

      sock.ev.on('messages.upsert', async (event) => {
        try {
          if (!event || (event.type !== 'notify' && event.type !== 'append')) return;
          for (const m of event.messages || []) await forwardMessage(m, false);
        } catch (e) {
          logger.warn?.(`[wa-qr] messages.upsert ${id}: ${e.message}`);
        }
      });

      // Old chats arrive here after a (re)link when syncFullHistory is on.
      // Forward the newest HISTORY_CAP messages oldest-first; the clone
      // dedupes by messageId and keeps the original timestamps.
      sock.ev.on('contacts.upsert', (contacts) => {
        try {
          for (const ct of contacts || []) {
            const cname = String(ct?.name || ct?.notify || '');
            const cpeer = String(ct?.id || '').replace(/@.*$/, '');
            if (cname && /^\d+$/.test(cpeer)) s.names.set(cpeer, cname);
          }
          clearTimeout(s._contactsPushT);
          s._contactsPushT = setTimeout(() => {
            syncContacts(id).then((r) => {
              if (r.ok && r.contacts.length) postWebhook({ sessionId: id, type: 'contacts', contacts: r.contacts });
            }).catch(() => {});
          }, 6000);
        } catch (e) { logger.warn?.(`[wa-qr] contacts.upsert ${id}: ${e.message}`); }
      });
      sock.ev.on('messaging-history.set', async (event) => {
        try {
          for (const chat of event?.chats || []) {
            if (chat?.id) {
              rememberChat(s, String(chat.id), null, longToNumber(chat.conversationTimestamp));
              const cname = String(chat.name || chat.notify || '');
              const cpeer = String(chat.id).replace(/@.*$/, '');
              if (cname && /^\d+$/.test(cpeer)) s.names.set(cpeer, cname);
            }
          }
          for (const ct of event?.contacts || []) {
            const cname = String(ct?.name || ct?.notify || '');
            const cpeer = String(ct?.id || '').replace(/@.*$/, '');
            if (cname && /^\d+$/.test(cpeer)) s.names.set(cpeer, cname);
          }
          const msgs = Array.isArray(event?.messages) ? event.messages.slice() : [];
          // Names just landed from history: push names + pictures to the
          // clone (debounced; history can arrive in several batches).
          clearTimeout(s._contactsPushT);
          s._contactsPushT = setTimeout(() => {
            syncContacts(id).then((r) => {
              if (r.ok && r.contacts.length) postWebhook({ sessionId: id, type: 'contacts', contacts: r.contacts });
            }).catch(() => {});
          }, 6000);
          if (!msgs.length) return;
          msgs.sort((a, b) => longToNumber(b?.messageTimestamp) - longToNumber(a?.messageTimestamp));
          const batch = msgs.slice(0, HISTORY_CAP).reverse();
          logger.info?.(`[wa-qr] session ${id}: history sync, forwarding ${batch.length} of ${msgs.length} messages`);
          for (const m of batch) await forwardMessage(m, true);
        } catch (e) {
          logger.warn?.(`[wa-qr] messaging-history.set ${id}: ${e.message}`);
        }
      });

      // Delivery/read receipts for messages this session sent.
      sock.ev.on('messages.update', async (updates) => {
        try {
          for (const u of updates || []) {
            const status = longToNumber(u?.update?.status);
            if (status < 3) continue; // 3 = delivered, 4 = read, 5 = played
            const messageId = String(u?.key?.id || '');
            if (!messageId) continue;
            await postWebhook({
              sessionId: id, type: 'receipt', messageId,
              status: status >= 4 ? 'read' : 'delivered',
              timestamp: new Date().toISOString(),
            });
          }
        } catch (e) {
          logger.warn?.(`[wa-qr] messages.update ${id}: ${e.message}`);
        }
      });

      return s;
    })();
    try {
      return await s.starting;
    } catch (e) {
      // A failed start (auth load / socket creation) must not end the
      // retry chain: stay in 'connecting' and reconnect with backoff.
      // The auth backup is re-pulled on the next attempt when the local
      // auth dir is empty, so a valid session restores without a QR.
      logger.warn?.(`[wa-qr] start ${id} failed: ${e.message}`);
      s.sock = null;
      if (!s.stopped) {
        s.status = 'connecting';
        scheduleReconnect(s);
      }
      return s;
    } finally {
      s.starting = null;
    }
  }

  function statusPayload(s) {
    const out = { ok: true, sessionId: s.id, status: s.status, phone: s.phone };
    if (s.status === 'qr' && s.qr) out.qr = s.qr;
    return out;
  }

  // A send can land while the socket is mid-reconnect (host sleep/wake,
  // WhatsApp restart-required close). Wait briefly for the connection to
  // open instead of failing instantly with "not connected".
  async function waitConnected(s, maxMs = 12000) {
    // No saved auth means the session was never linked (or was logged
    // out): a QR scan is required, so fail fast instead of waiting.
    let hasAuth = false;
    try { hasAuth = fs.readdirSync(authDirFor(s.id)).length > 0; } catch { hasAuth = false; }
    if (!hasAuth && s.status !== 'connecting') return false;
    const deadline = Date.now() + maxMs;
    while (Date.now() < deadline) {
      if (s.status === 'connected' && s.sock) return true;
      if (s.status === 'qr' || s.stopped) return false; // needs a fresh scan
      if (!s.sock && !s.starting) startSession(s.id).catch(() => {});
      await new Promise((r) => setTimeout(r, 500));
    }
    return s.status === 'connected' && !!s.sock;
  }

  async function sendText(id, to, text) {
    const s = getSession(id);
    if ((s.status !== 'connected' || !s.sock) && !(await waitConnected(s))) {
      return { ok: false, http: 409, error: 'WhatsApp session is not connected. Scan the QR code to connect first.' };
    }
    const digits = normalizePhone(to);
    if (!isValidPhone(digits)) return { ok: false, http: 400, error: 'Invalid phone number. Use international format, e.g. 923001234567.' };
    if (!text || String(text).trim() === '') return { ok: false, http: 400, error: 'Message text is required.' };
    try {
      const sent = await s.sock.sendMessage(digits + '@s.whatsapp.net', { text: String(text) });
      rememberChat(s, digits + '@s.whatsapp.net', sent?.key, Math.floor(Date.now() / 1000));
      return { ok: true, messageId: String(sent?.key?.id || '') };
    } catch (e) {
      return { ok: false, http: 502, error: 'WhatsApp send failed: ' + e.message };
    }
  }

  async function sendMedia(id, to, mediaUrl, caption) {
    const s = getSession(id);
    if ((s.status !== 'connected' || !s.sock) && !(await waitConnected(s))) {
      return { ok: false, http: 409, error: 'WhatsApp session is not connected. Scan the QR code to connect first.' };
    }
    const digits = normalizePhone(to);
    if (!isValidPhone(digits)) return { ok: false, http: 400, error: 'Invalid phone number. Use international format, e.g. 923001234567.' };
    let url;
    try { url = new URL(String(mediaUrl || '')); } catch { return { ok: false, http: 400, error: 'A valid http(s) media URL is required.' }; }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') return { ok: false, http: 400, error: 'A valid http(s) media URL is required.' };
    try {
      const href = url.toString();
      const path = url.pathname.toLowerCase();
      let content;
      if (path.endsWith('.pdf')) {
        content = { document: { url: href }, mimetype: 'application/pdf', fileName: path.split('/').pop() || 'document.pdf', caption: caption ? String(caption) : undefined };
      } else if (/\.(mp4|mov|webm)$/.test(path)) {
        content = { video: { url: href }, caption: caption ? String(caption) : undefined };
      } else {
        content = { image: { url: href }, caption: caption ? String(caption) : undefined };
      }
      const sent = await s.sock.sendMessage(digits + '@s.whatsapp.net', content);
      rememberChat(s, digits + '@s.whatsapp.net', sent?.key, Math.floor(Date.now() / 1000));
      return { ok: true, messageId: String(sent?.key?.id || '') };
    } catch (e) {
      return { ok: false, http: 502, error: 'WhatsApp media send failed: ' + e.message };
    }
  }

  async function sendLocation(id, to, latitude, longitude, name, address) {
    const s = getSession(id);
    if ((s.status !== 'connected' || !s.sock) && !(await waitConnected(s))) {
      return { ok: false, http: 409, error: 'WhatsApp session is not connected. Scan the QR code to connect first.' };
    }
    const digits = normalizePhone(to);
    if (!isValidPhone(digits)) return { ok: false, http: 400, error: 'Invalid phone number. Use international format, e.g. 923001234567.' };
    const lat = Number(latitude);
    const lng = Number(longitude);
    if (!Number.isFinite(lat) || lat < -90 || lat > 90 || !Number.isFinite(lng) || lng < -180 || lng > 180) {
      return { ok: false, http: 400, error: 'Invalid location coordinates.' };
    }
    try {
      const location = { degreesLatitude: lat, degreesLongitude: lng };
      if (name) location.name = String(name);
      if (address) location.address = String(address);
      const sent = await s.sock.sendMessage(digits + '@s.whatsapp.net', { location });
      rememberChat(s, digits + '@s.whatsapp.net', sent?.key, Math.floor(Date.now() / 1000));
      return { ok: true, messageId: String(sent?.key?.id || '') };
    } catch (e) {
      return { ok: false, http: 502, error: 'WhatsApp location send failed: ' + e.message };
    }
  }

  // On-demand history fetch. Baileys emits messaging-history.set on a
  // fresh pairing only, so a session restored from the auth backup has
  // no old chats until history is explicitly requested per chat via
  // fetchMessageHistory. WhatsApp answers through messaging-history.set
  // (handled above); when the library returns messages inline they are
  // forwarded here through the same path. The clone dedupes by
  // messageId, so overlapping deliveries are safe.
  async function syncHistory(id, body = {}) {
    const s = getSession(id);
    if ((s.status !== 'connected' || !s.sock) && !(await waitConnected(s, 5000))) {
      return { ok: false, http: 409, error: 'WhatsApp session is not connected. Scan the QR code to connect first.' };
    }
    if (typeof s.sock.fetchMessageHistory !== 'function') {
      return { ok: false, http: 502, error: 'This WhatsApp library does not support on-demand history fetch.' };
    }
    const count = Math.max(1, Math.min(HISTORY_FETCH_MAX_COUNT, Math.floor(Number(body.count) || 50)));
    const targets = [];
    const seen = new Set();
    const addTarget = (raw) => {
      const jid = toChatJid(raw);
      if (jid && !seen.has(jid)) { seen.add(jid); targets.push(jid); }
    };
    if (Array.isArray(body.chats)) body.chats.forEach(addTarget);
    if (!targets.length) {
      for (const jid of s.knownChats.keys()) addTarget(jid);
      for (const jid of storeChatJids(s)) addTarget(jid);
    }
    const capped = targets.slice(0, HISTORY_FETCH_MAX_CHATS);
    let requested = 0;
    let forwarded = 0;
    const errors = [];
    for (const jid of capped) {
      const known = knownForJid(s, jid);
      const fromStore = known?.oldestKey ? null : storeOldestKey(s, jid);
      const key = known?.oldestKey || fromStore?.key || { remoteJid: jid, id: '', fromMe: false };
      const ts = known?.oldestTs || fromStore?.ts || Math.floor(Date.now() / 1000);
      try {
        const res = await s.sock.fetchMessageHistory(count, key, ts);
        requested += 1;
        const msgs = Array.isArray(res?.messages) ? res.messages : (Array.isArray(res) ? res : []);
        if (msgs.length && s.forwardMessage) {
          const sorted = msgs.slice().sort((a, b) => longToNumber(a?.messageTimestamp) - longToNumber(b?.messageTimestamp));
          for (const m of sorted) { await s.forwardMessage(m, true); forwarded += 1; }
        }
      } catch (e) {
        errors.push({ chat: jid, error: e.message });
        logger.warn?.(`[wa-qr] sync-history ${id}/${jid}: ${e.message}`);
      }
    }
    logger.info?.(`[wa-qr] session ${id}: history requested for ${requested}/${capped.length} chat(s), forwarded ${forwarded} inline message(s)`);
    // History delivery also carries contact names; push an updated
    // contacts set shortly after so the clone list enriches itself.
    clearTimeout(s._contactsPushT);
    s._contactsPushT = setTimeout(() => {
      syncContacts(id).then((r) => {
        if (r.ok && r.contacts.length) postWebhook({ sessionId: id, type: 'contacts', contacts: r.contacts });
      }).catch(() => {});
    }, 8000);
    return { ok: true, sessionId: id, chats: capped.length, requested, forwarded, count, errors };
  }

  async function logout(id) {
    const s = getSession(id);
    s.stopped = true;
    if (s.reconnectTimer) { clearTimeout(s.reconnectTimer); s.reconnectTimer = null; }
    if (s.sock) {
      try { await s.sock.logout(); } catch { /* already gone */ }
      try { s.sock.end?.(new Error('logout')); } catch { /* ignore */ }
      s.sock = null;
    }
    s.status = 'disconnected';
    s.qr = '';
    s.phone = '';
    s.reconnectAttempts = 0;
    s.knownChats.clear();
    s.forwardMessage = null;
    fs.rmSync(authDirFor(id), { recursive: true, force: true });
    clearAuthRemote(id).catch(() => {});
    emitStatus(s);
    return s;
  }

  function secretOk(req) {
    const given = String(req.headers['x-gateway-secret'] || '');
    const a = Buffer.from(given);
    const b = Buffer.from(secret);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  }

  function sendJson(res, code, obj) {
    const body = JSON.stringify(obj);
    res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(body);
  }

  function readBody(req) {
    return new Promise((resolve, reject) => {
      let size = 0;
      const chunks = [];
      req.on('data', (c) => {
        size += c.length;
        if (size > MAX_BODY) { reject(new Error('Request body too large')); req.destroy(); return; }
        chunks.push(c);
      });
      req.on('end', () => {
        const raw = Buffer.concat(chunks).toString('utf8');
        if (raw.trim() === '') return resolve({});
        try { resolve(JSON.parse(raw)); } catch { reject(new Error('Invalid JSON body')); }
      });
      req.on('error', reject);
    });
  }

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || '/', 'http://localhost');
      const parts = url.pathname.split('/').filter(Boolean);

      // /health is public so free-host keep-alive pingers and uptime
      // checks can wake the service; it exposes no session data.
      if (req.method === 'GET' && url.pathname === '/health') {
        return sendJson(res, 200, {
          ok: true, service: 'uplync-whatsapp-qr-gateway',
          sessions: [...sessions.values()].filter((s) => s.status === 'connected').length,
          time: new Date().toISOString(),
        });
      }

      if (!secretOk(req)) return sendJson(res, 401, { ok: false, error: 'Invalid or missing X-Gateway-Secret header.' });

      if (parts[0] === 'sessions' && parts.length === 3) {
        const id = decodeURIComponent(parts[1]);
        const action = parts[2];
        if (!SESSION_ID_RE.test(id)) return sendJson(res, 400, { ok: false, error: 'Invalid session id.' });

        if (req.method === 'POST' && action === 'start') {
          const s = await startSession(id);
          return sendJson(res, 200, statusPayload(s));
        }
        if (req.method === 'GET' && action === 'status') {
          const s = getSession(id);
          // A session with saved auth but no live socket (e.g. after a
          // gateway restart) resumes on first status check; startSession
          // restores the clone backup first when the local disk is empty.
          if (!s.sock && !s.starting && !s.stopped) {
            startSession(id).catch(() => {});
            if (s.status === 'disconnected') s.status = 'connecting';
          }
          return sendJson(res, 200, statusPayload(s));
        }
        if (req.method === 'POST' && action === 'send') {
          const b = await readBody(req);
          const r = await sendText(id, b.to, b.text);
          return sendJson(res, r.ok ? 200 : r.http, r.ok ? { ok: true, messageId: r.messageId } : { ok: false, error: r.error });
        }
        if (req.method === 'POST' && action === 'send-media') {
          const b = await readBody(req);
          const r = await sendMedia(id, b.to, b.mediaUrl, b.caption);
          return sendJson(res, r.ok ? 200 : r.http, r.ok ? { ok: true, messageId: r.messageId } : { ok: false, error: r.error });
        }
        if (req.method === 'POST' && action === 'send-location') {
          const b = await readBody(req);
          const r = await sendLocation(id, b.to, b.latitude, b.longitude, b.name, b.address);
          return sendJson(res, r.ok ? 200 : r.http, r.ok ? { ok: true, messageId: r.messageId } : { ok: false, error: r.error });
        }
        if (req.method === 'POST' && action === 'sync-history') {
          const b = await readBody(req);
          const r = await syncHistory(id, b);
          return sendJson(res, r.ok ? 200 : r.http, r.ok
            ? { ok: true, sessionId: r.sessionId, chats: r.chats, requested: r.requested, forwarded: r.forwarded, count: r.count, errors: r.errors }
            : { ok: false, error: r.error });
        }
        if (req.method === 'POST' && action === 'sync-contacts') {
          const b = await readBody(req);
          const r = await syncContacts(id, Array.isArray(b.peers) ? b.peers : []);
          return sendJson(res, r.ok ? 200 : r.http, r.ok
            ? { ok: true, sessionId: r.sessionId, contacts: r.contacts }
            : { ok: false, error: r.error });
        }
        if (req.method === 'POST' && action === 'logout') {
          const s = await logout(id);
          return sendJson(res, 200, statusPayload(s));
        }
      }

      return sendJson(res, 404, { ok: false, error: 'Route not found.' });
    } catch (e) {
      logger.error?.(`[wa-qr] ${req.method} ${req.url}: ${e.message}`);
      return sendJson(res, 500, { ok: false, error: 'Gateway error: ' + e.message });
    }
  });

  return {
    cloneFetch: (url, opts) => cloneFetch(fetchImpl, url, opts),
    flushWebhookQueue,
    webhookQueue,
    server,
    sessions,
    startSession,
    syncHistory,
    syncContacts,
    // Resume every saved session (called once at boot by server.js).
    async restoreAll() {
      let ids = [];
      try { ids = fs.readdirSync(sessionsDir).filter((d) => SESSION_ID_RE.test(d)); } catch { /* none yet */ }
      for (const id of ids) {
        const dir = authDirFor(id);
        try {
          if (fs.statSync(dir).isDirectory() && fs.readdirSync(dir).length > 0) {
            logger.info?.(`[wa-qr] restoring session ${id}`);
            startSession(id).catch((e) => logger.warn?.(`[wa-qr] restore ${id}: ${e.message}`));
          }
        } catch { /* skip unreadable dirs */ }
      }
    },
  };
}
