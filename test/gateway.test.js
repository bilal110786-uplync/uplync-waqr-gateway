// Gateway HTTP-layer tests with a mocked Baileys socket.
// Run: npm test   (node --test test/)
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'node:events';
import { createGateway, normalizePhone } from '../gateway.js';

const SECRET = 'test-gateway-secret';
let gateway, base, sessionsDir, fakeSock, sentMessages, webhookCalls;
let webhookFailNext = 0; // number of upcoming webhook deliveries to fail
let socketCount = 0;
let failNextSocket = 0; // number of upcoming createSocket calls to fail
let fetchHistoryCalls = [];

function makeFakeSocket() {
  const ev = new EventEmitter();
  const sock = {
    ev,
    user: undefined,
    ended: false,
    loggedOut: false,
    _historyMessages: [],
    async sendMessage(jid, content) {
      sentMessages.push({ jid, content });
      return { key: { id: 'MSG-' + sentMessages.length } };
    },
    async fetchMessageHistory(count, key, ts) {
      fetchHistoryCalls.push({ count, key, ts });
      return { messages: sock._historyMessages };
    },
    async logout() { sock.loggedOut = true; },
    end() { sock.ended = true; },
  };
  return sock;
}

async function call(method, p, body, secret = SECRET) {
  const res = await fetch(base + p, {
    method,
    headers: { 'Content-Type': 'application/json', ...(secret ? { 'X-Gateway-Secret': secret } : {}) },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const json = await res.json().catch(() => ({}));
  return { status: res.status, json };
}

const tick = () => new Promise((r) => setTimeout(r, 30));

before(async () => {
  sessionsDir = fs.mkdtempSync(path.join(os.tmpdir(), 'waqr-gateway-test-'));
  sentMessages = [];
  webhookCalls = [];
  gateway = createGateway({
    secret: SECRET,
    webhookUrl: 'https://clone.example/api.php?r=webhook-whatsapp-qr',
    sessionsDir,
    logger: { info() {}, warn() {}, error() {} },
    loadAuthState: async (dir) => {
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, 'creds.json'), '{}');
      return { state: { fake: true }, saveCreds: async () => {} };
    },
    toQrDataUrl: async (qr) => 'data:image/png;base64,FAKE-' + qr,
    createSocket: async () => {
      socketCount += 1;
      if (failNextSocket > 0) { failNextSocket -= 1; throw new Error('socket boom'); }
      fakeSock = makeFakeSocket();
      return fakeSock;
    },
    fetchImpl: async (url, opts) => {
      if (webhookFailNext > 0) { webhookFailNext -= 1; throw new Error('clone unreachable'); }
      webhookCalls.push({ url, headers: opts.headers, body: JSON.parse(opts.body) });
      return new Response('{"ok":true}', { status: 200, headers: { 'Content-Type': 'application/json' } });
    },
    downloadMediaImpl: async (msg) => {
      if (msg?.key?.id === 'MEDIA-FAIL') throw new Error('download expired');
      return Buffer.from('FAKE-MEDIA-BYTES-' + (msg?.key?.id || ''));
    },
  });
  await new Promise((r) => gateway.server.listen(0, r));
  base = 'http://127.0.0.1:' + gateway.server.address().port;
});

after(async () => {
  await new Promise((r) => gateway.server.close(r));
  fs.rmSync(sessionsDir, { recursive: true, force: true });
});

test('phone normalization', () => {
  assert.equal(normalizePhone('+92 300 1234567'), '923001234567');
  assert.equal(normalizePhone('0300-1234567'), '923001234567');
  assert.equal(normalizePhone('00923001234567'), '923001234567');
});

test('health is public (keep-alive pingers); session routes require the secret', async () => {
  const noSecret = await call('GET', '/health', undefined, '');
  assert.equal(noSecret.status, 200);
  assert.equal(noSecret.json.ok, true);
  const guarded = await call('GET', '/sessions/org-1/status', undefined, '');
  assert.equal(guarded.status, 401);
  const ok = await call('GET', '/health');
  assert.equal(ok.status, 200);
  assert.equal(ok.json.ok, true);
  assert.equal(ok.json.service, 'uplync-whatsapp-qr-gateway');
});

test('invalid session id is rejected', async () => {
  const r = await call('GET', '/sessions/bad%20id/status');
  assert.equal(r.status, 400);
});

test('start -> qr -> connected flow with status webhooks', async () => {
  const start = await call('POST', '/sessions/org-7/start', {});
  assert.equal(start.status, 200);
  assert.equal(start.json.status, 'connecting');

  fakeSock.ev.emit('connection.update', { qr: 'QRSTRING' });
  await tick();
  const st1 = await call('GET', '/sessions/org-7/status');
  assert.equal(st1.json.status, 'qr');
  assert.equal(st1.json.qr, 'data:image/png;base64,FAKE-QRSTRING');

  fakeSock.user = { id: '923001234567:12@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const st2 = await call('GET', '/sessions/org-7/status');
  assert.equal(st2.json.status, 'connected');
  assert.equal(st2.json.phone, '923001234567');
  assert.equal(st2.json.qr, undefined);

  const statusHooks = webhookCalls.filter((c) => c.body.type === 'status');
  assert.ok(statusHooks.some((c) => c.body.status === 'qr'));
  assert.ok(statusHooks.some((c) => c.body.status === 'connected' && c.body.phone === '923001234567'));
  for (const c of webhookCalls) assert.equal(c.headers['X-Gateway-Secret'], SECRET);
});

test('send text + media, validation, and message id', async () => {
  const r = await call('POST', '/sessions/org-7/send', { to: '0321 9876543', text: 'Assalam o alaikum' });
  assert.equal(r.status, 200);
  assert.equal(r.json.ok, true);
  assert.ok(r.json.messageId);
  assert.equal(sentMessages.at(-1).jid, '923219876543@s.whatsapp.net');
  assert.equal(sentMessages.at(-1).content.text, 'Assalam o alaikum');

  const bad = await call('POST', '/sessions/org-7/send', { to: '123', text: 'x' });
  assert.equal(bad.status, 400);

  const media = await call('POST', '/sessions/org-7/send-media', { to: '923001234567', mediaUrl: 'https://example.com/a.jpg', caption: 'Sale' });
  assert.equal(media.status, 200);
  assert.equal(sentMessages.at(-1).content.image.url, 'https://example.com/a.jpg');
  assert.equal(sentMessages.at(-1).content.caption, 'Sale');

  const badMedia = await call('POST', '/sessions/org-7/send-media', { to: '923001234567', mediaUrl: 'ftp://x' });
  assert.equal(badMedia.status, 400);
});

test('incoming message webhook payload shape (groups skipped, own messages echoed as out)', async () => {
  webhookCalls = [];
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'IN-1' }, message: { conversation: 'Price please' }, messageTimestamp: 1764763200, pushName: 'Ahmed' },
      { key: { remoteJid: '120363@g.us', fromMe: false, id: 'IN-2' }, message: { conversation: 'group' }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'IN-3' }, message: { conversation: 'mine' }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'IN-4' }, message: { reactionMessage: { text: '👍' } }, messageTimestamp: 1764763200 },
    ],
  });
  await tick();
  assert.equal(webhookCalls.length, 2);
  const p = webhookCalls[0].body;
  assert.equal(p.sessionId, 'org-7');
  assert.equal(p.type, 'message');
  assert.equal(p.from, '923219876543');
  assert.equal(p.direction, 'in');
  assert.equal(p.text, 'Price please');
  assert.equal(p.messageId, 'IN-1');
  assert.equal(p.status, 'received');
  assert.equal(p.pushName, 'Ahmed');
  assert.equal(p.timestamp, new Date(1764763200 * 1000).toISOString());
  const echo = webhookCalls[1].body;
  assert.equal(echo.direction, 'out');
  assert.equal(echo.status, 'sent');
  assert.equal(echo.from, '923219876543');
  assert.equal(echo.text, 'mine');
  assert.equal(echo.messageId, 'IN-3');
});

test('incoming photo without caption forwards media bytes; failed download keeps a placeholder', async () => {
  webhookCalls = [];
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'MEDIA-1' }, message: { imageMessage: { mimetype: 'image/jpeg', fileLength: 2048 } }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'MEDIA-FAIL' }, message: { videoMessage: { mimetype: 'video/mp4', fileLength: 4096, caption: 'demo' } }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'MEDIA-BIG' }, message: { documentMessage: { mimetype: 'application/pdf', fileLength: 20 * 1024 * 1024, fileName: 'big.pdf' } }, messageTimestamp: 1764763200 },
    ],
  });
  await tick();
  assert.equal(webhookCalls.length, 3);
  const img = webhookCalls[0].body;
  assert.equal(img.mediaType, 'image');
  assert.equal(img.mediaMime, 'image/jpeg');
  assert.equal(img.text, '');
  assert.equal(Buffer.from(img.mediaData, 'base64').toString(), 'FAKE-MEDIA-BYTES-MEDIA-1');
  const vid = webhookCalls[1].body;
  assert.equal(vid.mediaType, 'video');
  assert.equal(vid.mediaData, undefined);
  assert.equal(vid.text, 'demo');
  const doc = webhookCalls[2].body;
  assert.equal(doc.mediaType, 'document');
  assert.equal(doc.fileName, 'big.pdf');
  assert.equal(doc.mediaData, undefined);
  assert.equal(doc.text, '[Document]');
});

test('LID chats resolve through remoteJidAlt; unmappable LIDs are skipped', async () => {
  webhookCalls = [];
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '12345678901234@lid', remoteJidAlt: '923464476299@s.whatsapp.net', fromMe: false, id: 'LID-1' }, message: { conversation: 'salam' }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '99999999999999@lid', fromMe: false, id: 'LID-2' }, message: { conversation: 'no mapping' }, messageTimestamp: 1764763200 },
    ],
  });
  await tick();
  assert.equal(webhookCalls.length, 1);
  assert.equal(webhookCalls[0].body.from, '923464476299');
  assert.equal(webhookCalls[0].body.text, 'salam');
});

test('history sync forwards oldest-first with history flag and respects the cap', async () => {
  webhookCalls = [];
  const messages = [];
  for (let i = 0; i < 250; i++) {
    messages.push({ key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: i % 2 === 0, id: 'HIST-' + i }, message: { conversation: 'old ' + i }, messageTimestamp: 1700000000 + i * 60 });
  }
  fakeSock.ev.emit('messaging-history.set', { messages, chats: [] });
  await new Promise((r) => setTimeout(r, 120));
  assert.equal(webhookCalls.length, 200);
  assert.equal(webhookCalls[0].body.messageId, 'HIST-50'); // newest 200 kept, oldest of those first
  assert.equal(webhookCalls[0].body.history, true);
  assert.equal(webhookCalls[199].body.messageId, 'HIST-249');
  assert.equal(webhookCalls[0].body.direction, 'out'); // HIST-50 fromMe
  assert.equal(webhookCalls[0].body.timestamp, new Date((1700000000 + 50 * 60) * 1000).toISOString());
});

test('delivery/read receipts forward as receipt webhooks', async () => {
  webhookCalls = [];
  fakeSock.ev.emit('messages.update', [
    { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'MSG-1' }, update: { status: 3 } },
    { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'MSG-2' }, update: { status: 4 } },
    { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'MSG-3' }, update: { status: 2 } },
    { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'MSG-4' }, update: {} },
  ]);
  await tick();
  assert.equal(webhookCalls.length, 2);
  assert.deepEqual(
    webhookCalls.map((c) => [c.body.type, c.body.messageId, c.body.status]),
    [['receipt', 'MSG-1', 'delivered'], ['receipt', 'MSG-2', 'read']],
  );
});

test('failed webhook deliveries are queued and flushed on retry', async () => {
  webhookCalls = [];
  webhookFailNext = 1;
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'RETRY-1' }, message: { conversation: 'retry me' }, messageTimestamp: 1764763200 },
    ],
  });
  await tick();
  assert.equal(webhookCalls.length, 0); // first delivery failed
  assert.equal(gateway.webhookQueue.length, 1);
  await gateway.flushWebhookQueue();
  assert.equal(webhookCalls.length, 1);
  assert.equal(webhookCalls[0].body.messageId, 'RETRY-1');
  assert.equal(gateway.webhookQueue.length, 0);
});

test('send while disconnected returns 409; logout clears auth', async () => {
  const r = await call('POST', '/sessions/org-99/send', { to: '923001234567', text: 'hi' });
  assert.equal(r.status, 409);
  assert.match(r.json.error, /not connected/);

  const authDir = path.join(sessionsDir, 'org-7');
  assert.ok(fs.existsSync(path.join(authDir, 'creds.json')));
  const out = await call('POST', '/sessions/org-7/logout', {});
  assert.equal(out.status, 200);
  assert.equal(out.json.status, 'disconnected');
  assert.equal(fakeSock.loggedOut, true);
  assert.equal(fs.existsSync(authDir), false);

  const st = await call('GET', '/sessions/org-7/status');
  assert.equal(st.json.status, 'disconnected');
});

test('logged-out close clears auth and does not reconnect', async () => {
  await call('POST', '/sessions/org-8/start', {});
  const authDir = path.join(sessionsDir, 'org-8');
  assert.ok(fs.existsSync(path.join(authDir, 'creds.json')));
  fakeSock.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode: 401 } } } });
  await tick();
  const st = await call('GET', '/sessions/org-8/status');
  assert.equal(st.json.status, 'disconnected');
  assert.equal(fs.existsSync(authDir), false);
});

test('send during reconnect waits for the connection to reopen', async () => {
  await call('POST', '/sessions/org-9/start', {});
  const firstSock = fakeSock;
  firstSock.user = { id: '923001234567:1@s.whatsapp.net' };
  firstSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  // WhatsApp restart-required close (515): session drops to connecting and
  // a reconnect is scheduled; a send issued now must wait, not 409.
  firstSock.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode: 515 } } } });
  await tick();
  const sendPromise = call('POST', '/sessions/org-9/send', { to: '923464476299', text: 'reconnect wait test' });
  // Reconnect timer (~2s) creates a fresh socket; open it.
  await new Promise((r) => setTimeout(r, 2600));
  assert.notEqual(fakeSock, firstSock);
  // A late close event from the stale socket must not kill the new one.
  firstSock.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode: 515 } } } });
  fakeSock.user = { id: '923001234567:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  const r = await sendPromise;
  assert.equal(r.status, 200);
  assert.equal(r.json.ok, true);
  assert.equal(sentMessages[sentMessages.length - 1].jid, '923464476299@s.whatsapp.net');
});

test('duplicate open events do not re-emit connected status', async () => {
  await call('POST', '/sessions/org-10/start', {});
  fakeSock.user = { id: '923001234567:1@s.whatsapp.net' };
  const before = webhookCalls.filter((c) => c.body.sessionId === 'org-10' && c.body.type === 'status' && c.body.status === 'connected').length;
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const after = webhookCalls.filter((c) => c.body.sessionId === 'org-10' && c.body.type === 'status' && c.body.status === 'connected').length;
  assert.equal(after - before, 1);
});

test('PDF media is sent as a document, not an image', async () => {
  await call('POST', '/sessions/org-10/start', {});
  fakeSock.user = { id: '923001234567:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const r = await call('POST', '/sessions/org-10/send-media', { to: '923464476299', mediaUrl: 'https://clone.example/invoice-inv-0003.pdf', caption: 'Invoice attached' });
  assert.equal(r.status, 200);
  const last = sentMessages[sentMessages.length - 1];
  assert.equal(last.content.document.url, 'https://clone.example/invoice-inv-0003.pdf');
  assert.equal(last.content.mimetype, 'application/pdf');
  assert.equal(last.content.fileName, 'invoice-inv-0003.pdf');
  assert.equal(last.content.caption, 'Invoice attached');
});

test('send-location sends a WhatsApp location message and validates coordinates', async () => {
  await call('POST', '/sessions/org-10/start', {});
  fakeSock.user = { id: '923001234567:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const r = await call('POST', '/sessions/org-10/send-location', { to: '923464476299', latitude: 24.8608, longitude: 67.0011, name: 'UpLync Office', address: 'Karachi' });
  assert.equal(r.status, 200);
  assert.equal(r.json.ok, true);
  assert.ok(r.json.messageId);
  const last = sentMessages[sentMessages.length - 1];
  assert.equal(last.jid, '923464476299@s.whatsapp.net');
  assert.deepEqual(last.content.location, { degreesLatitude: 24.8608, degreesLongitude: 67.0011, name: 'UpLync Office', address: 'Karachi' });

  const bare = await call('POST', '/sessions/org-10/send-location', { to: '923464476299', latitude: 24.86, longitude: 67.0 });
  assert.equal(bare.status, 200);
  assert.deepEqual(sentMessages[sentMessages.length - 1].content.location, { degreesLatitude: 24.86, degreesLongitude: 67 });

  const badLat = await call('POST', '/sessions/org-10/send-location', { to: '923464476299', latitude: 91, longitude: 67 });
  assert.equal(badLat.status, 400);
  const badLng = await call('POST', '/sessions/org-10/send-location', { to: '923464476299', latitude: 24, longitude: -181 });
  assert.equal(badLng.status, 400);
  const badNum = await call('POST', '/sessions/org-10/send-location', { to: '923464476299', latitude: 'north', longitude: 67 });
  assert.equal(badNum.status, 400);
  const badPhone = await call('POST', '/sessions/org-10/send-location', { to: '123', latitude: 24, longitude: 67 });
  assert.equal(badPhone.status, 400);
});

test('sync-history fetches per chat with the oldest known key and forwards inline messages as history', async () => {
  await call('POST', '/sessions/org-11/start', {});
  fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  // A live message teaches the gateway this chat's oldest known key.
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923464476299@s.whatsapp.net', fromMe: false, id: 'OLDKEY' }, message: { conversation: 'latest known' }, messageTimestamp: 1700000000 },
    ],
  });
  await tick();
  webhookCalls = [];
  fetchHistoryCalls = [];
  fakeSock._historyMessages = [
    { key: { remoteJid: '923464476299@s.whatsapp.net', fromMe: true, id: 'HIST-B' }, message: { conversation: 'older reply' }, messageTimestamp: 1699991000 },
    { key: { remoteJid: '923464476299@s.whatsapp.net', fromMe: false, id: 'HIST-A' }, message: { conversation: 'oldest question' }, messageTimestamp: 1699990000 },
  ];
  const r = await call('POST', '/sessions/org-11/sync-history', { chats: ['923464476299'], count: 50 });
  assert.equal(r.status, 200);
  assert.equal(r.json.ok, true);
  assert.equal(r.json.chats, 1);
  assert.equal(r.json.requested, 1);
  assert.equal(r.json.forwarded, 2);
  assert.equal(fetchHistoryCalls.length, 1);
  assert.equal(fetchHistoryCalls[0].count, 50);
  assert.equal(fetchHistoryCalls[0].key.remoteJid, '923464476299@s.whatsapp.net');
  assert.equal(fetchHistoryCalls[0].key.id, 'OLDKEY');
  assert.equal(fetchHistoryCalls[0].ts, 1700000000);
  assert.equal(webhookCalls.length, 2);
  assert.equal(webhookCalls[0].body.messageId, 'HIST-A'); // oldest first
  assert.equal(webhookCalls[0].body.history, true);
  assert.equal(webhookCalls[0].body.direction, 'in');
  assert.equal(webhookCalls[0].body.timestamp, new Date(1699990000 * 1000).toISOString());
  assert.equal(webhookCalls[1].body.messageId, 'HIST-B');
  assert.equal(webhookCalls[1].body.history, true);
  assert.equal(webhookCalls[1].body.direction, 'out');
});

test('sync-history caps chats at 50 and count at 100', async () => {
  fetchHistoryCalls = [];
  fakeSock._historyMessages = [];
  const chats = [];
  for (let i = 0; i < 60; i++) chats.push('92300123' + String(i).padStart(4, '0'));
  const r = await call('POST', '/sessions/org-11/sync-history', { chats, count: 500 });
  assert.equal(r.status, 200);
  assert.equal(r.json.chats, 50);
  assert.equal(r.json.requested, 50);
  assert.equal(fetchHistoryCalls.length, 50);
  assert.ok(fetchHistoryCalls.every((c) => c.count === 100));
});

test('sync-history on a disconnected session returns a clean 409', async () => {
  const r = await call('POST', '/sessions/org-99/sync-history', { chats: ['923464476299'] });
  assert.equal(r.status, 409);
  assert.equal(r.json.ok, false);
  assert.match(r.json.error, /not connected/);
});

test('sync-history without chats falls back to known chats', async () => {
  await call('POST', '/sessions/org-12/start', {});
  fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'K1' }, message: { conversation: 'hi' }, messageTimestamp: 1700001000 },
    ],
  });
  await tick();
  fetchHistoryCalls = [];
  const r = await call('POST', '/sessions/org-12/sync-history', {});
  assert.equal(r.status, 200);
  assert.equal(r.json.chats, 1);
  assert.equal(fetchHistoryCalls[0].key.remoteJid, '923219876543@s.whatsapp.net');
  assert.equal(fetchHistoryCalls[0].key.id, 'K1');
});

test('sync-history uses Baileys store chats and oldest store key when present', async () => {
  await call('POST', '/sessions/org-13/start', {});
  fakeSock.store = {
    chats: { all: () => [{ id: '923111222333@s.whatsapp.net' }] },
    messages: {
      '923111222333@s.whatsapp.net': {
        array: [
          { key: { id: 'STORE-NEW', fromMe: false }, messageTimestamp: 1690000000 },
          { key: { id: 'STORE-OLD', fromMe: true }, messageTimestamp: 1680000000 },
        ],
      },
    },
  };
  fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  fetchHistoryCalls = [];
  const r = await call('POST', '/sessions/org-13/sync-history', {});
  assert.equal(r.status, 200);
  assert.equal(r.json.chats, 1);
  assert.equal(fetchHistoryCalls[0].key.id, 'STORE-OLD');
  assert.equal(fetchHistoryCalls[0].ts, 1680000000);
});

test('reconnect chain survives a failed socket start', async () => {
  await call('POST', '/sessions/org-14/start', {});
  fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const before = socketCount;
  failNextSocket = 1; // first reconnect attempt throws inside createSocket
  fakeSock.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode: 408 } } } });
  // 2s backoff -> failed start -> 4s backoff -> successful start.
  const deadline = Date.now() + 14000;
  let connected = false;
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 400));
    if (socketCount >= before + 2) {
      fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
      fakeSock.ev.emit('connection.update', { connection: 'open' });
      await tick();
      const st = await call('GET', '/sessions/org-14/status');
      if (st.json.status === 'connected') { connected = true; break; }
    }
  }
  assert.equal(connected, true);
  assert.ok(socketCount >= before + 2);
});

test('connection-replaced (440) stops reconnecting but keeps auth', async () => {
  await call('POST', '/sessions/org-15/start', {});
  fakeSock.user = { id: '923213488231:1@s.whatsapp.net' };
  fakeSock.ev.emit('connection.update', { connection: 'open' });
  await tick();
  const before = socketCount;
  fakeSock.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode: 440 } } } });
  await tick();
  const st = await call('GET', '/sessions/org-15/status');
  assert.equal(st.json.status, 'disconnected');
  await new Promise((r) => setTimeout(r, 2600));
  assert.equal(socketCount, before); // no reconnect fight
  assert.ok(fs.existsSync(path.join(sessionsDir, 'org-15', 'creds.json'))); // auth kept
  const restart = await call('POST', '/sessions/org-15/start', {});
  assert.equal(restart.status, 200);
  assert.equal(socketCount, before + 1); // explicit start reconnects
});
