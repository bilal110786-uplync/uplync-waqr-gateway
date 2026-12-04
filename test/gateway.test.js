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

function makeFakeSocket() {
  const ev = new EventEmitter();
  const sock = {
    ev,
    user: undefined,
    ended: false,
    loggedOut: false,
    async sendMessage(jid, content) {
      sentMessages.push({ jid, content });
      return { key: { id: 'MSG-' + sentMessages.length } };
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
    createSocket: async () => { fakeSock = makeFakeSocket(); return fakeSock; },
    fetchImpl: async (url, opts) => {
      webhookCalls.push({ url, headers: opts.headers, body: JSON.parse(opts.body) });
      return { ok: true, status: 200 };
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

test('incoming message webhook payload shape (groups and own messages skipped)', async () => {
  webhookCalls = [];
  fakeSock.ev.emit('messages.upsert', {
    type: 'notify',
    messages: [
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: false, id: 'IN-1' }, message: { conversation: 'Price please' }, messageTimestamp: 1764763200, pushName: 'Ahmed' },
      { key: { remoteJid: '120363@g.us', fromMe: false, id: 'IN-2' }, message: { conversation: 'group' }, messageTimestamp: 1764763200 },
      { key: { remoteJid: '923219876543@s.whatsapp.net', fromMe: true, id: 'IN-3' }, message: { conversation: 'mine' }, messageTimestamp: 1764763200 },
    ],
  });
  await tick();
  assert.equal(webhookCalls.length, 1);
  const p = webhookCalls[0].body;
  assert.equal(p.sessionId, 'org-7');
  assert.equal(p.type, 'message');
  assert.equal(p.from, '923219876543');
  assert.equal(p.text, 'Price please');
  assert.equal(p.messageId, 'IN-1');
  assert.equal(p.status, 'received');
  assert.equal(p.pushName, 'Ahmed');
  assert.equal(p.timestamp, new Date(1764763200 * 1000).toISOString());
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
