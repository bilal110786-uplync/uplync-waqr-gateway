// UpLync AI — WhatsApp QR gateway entry point.
// Run:  npm install  &&  node server.js
// Configuration comes from environment variables (see .env.example / README).
import 'dotenv/config';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pino from 'pino';
import QRCode from 'qrcode';
import makeWASocket, { useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion, downloadMediaMessage } from '@whiskeysockets/baileys';
import { createGateway } from './gateway.js';

// Minimal in-memory store (makeInMemoryStore was removed from Baileys).
// Provides the surface the gateway uses: chats.all(), messages[jid],
// loadMessage(jid, id) and bind(ev).
function makeStore() {
  const chats = new Map(); // jid -> { id }
  const messages = new Map(); // jid -> array of messages (newest last, capped)
  const rememberMsg = (m) => {
    const jid = String(m?.key?.remoteJid || '');
    if (!jid || !m?.key?.id) return;
    chats.set(jid, { id: jid });
    let arr = messages.get(jid);
    if (!arr) { arr = []; messages.set(jid, arr); }
    if (!arr.some((x) => x?.key?.id === m.key.id)) arr.push(m);
    if (arr.length > 200) arr.splice(0, arr.length - 200);
  };
  return {
    chats: { all: () => [...chats.values()] },
    messages: new Proxy({}, {
      get: (_, jid) => {
        const arr = messages.get(String(jid)) || [];
        return { array: arr, all: () => arr };
      },
    }),
    loadMessage: async (jid, id) => (messages.get(String(jid)) || []).find((m) => m?.key?.id === id),
    bind(ev) {
      ev.on('messaging-history.set', ({ chats: cs = [], messages: ms = [] }) => {
        for (const c of cs) if (c?.id) chats.set(String(c.id), { id: String(c.id) });
        for (const m of ms) rememberMsg(m);
      });
      ev.on('messages.upsert', ({ messages: ms = [] }) => { for (const m of ms) rememberMsg(m); });
      ev.on('chats.upsert', (cs = []) => { for (const c of cs) if (c?.id) chats.set(String(c.id), { id: String(c.id) }); });
      ev.on('contacts.upsert', (cs = []) => { for (const c of cs) if (c?.id) chats.set(String(c.id), { id: String(c.id) }); });
    },
  };
}

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const PORT = Number(process.env.PORT || 3100);
const HOST = process.env.HOST || '0.0.0.0';
const SECRET = process.env.GATEWAY_SECRET || '';
const WEBHOOK_URL = process.env.CLONE_WEBHOOK_URL || '';
const SESSIONS_DIR = process.env.SESSIONS_DIR || path.join(__dirname, 'sessions');

if (!SECRET) {
  console.error('GATEWAY_SECRET is not set. Copy .env.example to .env, set a long random secret, and use the same secret in UpLync Settings -> WhatsApp QR.');
  process.exit(1);
}
if (!WEBHOOK_URL) {
  console.warn('CLONE_WEBHOOK_URL is not set: incoming WhatsApp messages will not reach UpLync. Set it to https://your-uplync-site/api.php?r=webhook-whatsapp-qr');
}

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });
const baileysLogger = pino({ level: 'silent' });

let waVersion;
try {
  const v = await fetchLatestBaileysVersion();
  waVersion = v.version;
  logger.info(`WhatsApp Web version ${waVersion.join('.')}`);
} catch (e) {
  logger.warn(`Could not fetch WhatsApp Web version, using library default: ${e.message}`);
}

// Baileys can surface internal promise timeouts (e.g. a pre-key upload
// query timing out with Boom 408) as unhandled rejections. Those must
// never take the whole gateway down: log and keep serving; the session
// reconnect logic recovers the affected socket.
process.on('unhandledRejection', (reason) => {
  logger.error(`Unhandled rejection (gateway kept alive): ${reason && reason.message ? reason.message : reason}`);
});
process.on('uncaughtException', (err) => {
  logger.error(`Uncaught exception (gateway kept alive): ${err && err.message ? err.message : err}`);
});

const gateway = createGateway({
  secret: SECRET,
  webhookUrl: WEBHOOK_URL,
  sessionsDir: SESSIONS_DIR,
  logger,
  loggedOutCode: DisconnectReason.loggedOut,
  loadAuthState: (dir) => useMultiFileAuthState(dir),
  // Inbound media (photos/videos/documents) is downloaded so the clone can
  // store and display it; reuploadRequest lets Baileys refresh expired
  // media URLs through the live socket.
  downloadMediaImpl: (msg, sock) => downloadMediaMessage(msg, 'buffer', {}, { logger: baileysLogger, reuploadRequest: sock?.updateMediaMessage }),
  toQrDataUrl: (qr) => QRCode.toDataURL(qr, { width: 320, margin: 2 }),
  createSocket: async ({ state }) => {
    // In-memory store: gives the gateway the chat list + oldest message
    // keys that on-demand history fetch (fetchMessageHistory) needs, and
    // lets Baileys retry media/decryption against known messages.
    const store = makeStore();
    const sock = makeWASocket({
      auth: state,
      version: waVersion,
      logger: baileysLogger,
      printQRInTerminal: false,
      browser: ['UpLync AI', 'Chrome', '1.0.0'],
      markOnlineOnConnect: false,
      // Ask WhatsApp for the full chat history on (re)link so old
      // conversations sync into UpLync instead of starting empty.
      syncFullHistory: true,
      getMessage: async (key) => {
        try {
          const m = await store.loadMessage(key.remoteJid, key.id);
          return m?.message || undefined;
        } catch { return undefined; }
      },
    });
    store.bind(sock.ev);
    sock.store = store;
    return sock;
  },
});

gateway.server.listen(PORT, HOST, () => {
  logger.info(`UpLync WhatsApp QR gateway listening on ${HOST}:${PORT}`);
  logger.info(`Sessions directory: ${SESSIONS_DIR}`);
  gateway.restoreAll().catch((e) => logger.warn(`restore: ${e.message}`));
});

// Optional: ping the clone cron endpoint every 5 minutes so scheduled
// posts go out even if an external pinger is blocked by the host.
// Enable by setting CRON_KEY (same key as UpLync Settings -> Cron jobs).
const CRON_KEY = process.env.CRON_KEY || '';
if (CRON_KEY && WEBHOOK_URL) {
  const cronUrl = WEBHOOK_URL.replace(/r=webhook-whatsapp-qr.*$/, 'r=cron') + '&key=' + encodeURIComponent(CRON_KEY);
  const pingCron = async () => {
    try {
      const res = await gateway.cloneFetch(cronUrl);
      logger.info(`Cron ping: HTTP ${res.status}`);
    } catch (e) {
      logger.warn(`Cron ping failed: ${e.message}`);
    }
  };
  pingCron();
  setInterval(pingCron, 5 * 60 * 1000);
}
