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
//   POST /sessions/:id/logout        -> { ok, sessionId, status }
// status is one of: disconnected | qr | connecting | connected
//
// Incoming messages and connection changes are POSTed to CLONE_WEBHOOK_URL
// with the same secret header:
//   { sessionId, type: "message", from, text, messageId, timestamp, status: "received", pushName }
//   { sessionId, type: "status",  status, phone, timestamp }
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';

const SESSION_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const MAX_BODY = 1024 * 1024;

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

function extractText(message) {
  if (!message || typeof message !== 'object') return '';
  if (typeof message.conversation === 'string') return message.conversation;
  const ext = message.extendedTextMessage;
  if (ext && typeof ext.text === 'string') return ext.text;
  const img = message.imageMessage;
  if (img) return typeof img.caption === 'string' && img.caption !== '' ? img.caption : '[image]';
  const vid = message.videoMessage;
  if (vid) return typeof vid.caption === 'string' && vid.caption !== '' ? vid.caption : '[video]';
  if (message.documentMessage) return '[document]';
  if (message.audioMessage) return '[audio]';
  if (message.stickerMessage) return '[sticker]';
  const loc = message.locationMessage;
  if (loc && typeof loc.degreesLatitude === 'number' && typeof loc.degreesLongitude === 'number') {
    const label = loc.name || loc.address || 'Location';
    return '📍 ' + label + ': https://www.google.com/maps?q=' + loc.degreesLatitude + ',' + loc.degreesLongitude;
  }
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
      };
      sessions.set(id, s);
    }
    return s;
  }

  async function postWebhook(payload) {
    if (!webhookUrl) return;
    const body = JSON.stringify(payload);
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        const res = await cloneFetch(fetchImpl, webhookUrl, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-Gateway-Secret': secret },
          body,
        });
        if (res && res.ok) return;
        logger.warn?.(`[wa-qr] webhook HTTP ${res ? res.status : '?'} for session ${payload.sessionId}`);
      } catch (e) {
        logger.warn?.(`[wa-qr] webhook failed for session ${payload.sessionId}: ${e.message}`);
      }
      if (attempt === 0) await new Promise((r) => setTimeout(r, 2000));
    }
  }

  function emitStatus(s) {
    postWebhook({
      sessionId: s.id, type: 'status', status: s.status,
      phone: s.phone, timestamp: new Date().toISOString(),
    }).catch(() => {});
  }

  function scheduleReconnect(s) {
    if (s.stopped || s.reconnectTimer) return;
    const delay = Math.min(60000, 2000 * Math.pow(2, s.reconnectAttempts));
    s.reconnectAttempts += 1;
    s.reconnectTimer = setTimeout(() => {
      s.reconnectTimer = null;
      startSession(s.id).catch((e) => logger.warn?.(`[wa-qr] reconnect ${s.id}: ${e.message}`));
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
            s.status = 'qr';
            s.qr = await toQrDataUrl(qr);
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
              s.status = 'disconnected';
              s.stopped = true;
              s.phone = '';
              fs.rmSync(authDir, { recursive: true, force: true });
              clearAuthRemote(id).catch(() => {});
              logger.info?.(`[wa-qr] session ${id} logged out; auth cleared`);
              emitStatus(s);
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

      sock.ev.on('messages.upsert', async (event) => {
        try {
          if (!event || event.type !== 'notify') return;
          for (const m of event.messages || []) {
            const jid = m?.key?.remoteJid || '';
            if (!jid.endsWith('@s.whatsapp.net')) continue; // skip groups/broadcasts
            if (m.key.fromMe) continue;
            const text = extractText(m.message);
            if (text === '') continue;
            await postWebhook({
              sessionId: id, type: 'message',
              from: phoneFromJid(jid), text,
              messageId: String(m.key.id || ''),
              timestamp: tsToIso(m.messageTimestamp),
              status: 'received',
              pushName: String(m.pushName || ''),
            });
          }
        } catch (e) {
          logger.warn?.(`[wa-qr] messages.upsert ${id}: ${e.message}`);
        }
      });

      return s;
    })();
    try {
      return await s.starting;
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
      return { ok: true, messageId: String(sent?.key?.id || '') };
    } catch (e) {
      return { ok: false, http: 502, error: 'WhatsApp location send failed: ' + e.message };
    }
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
    server,
    sessions,
    startSession,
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
