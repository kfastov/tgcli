// `tgcli messages watch`: the filter, the server's watch streams over the control
// API, the client that reads them and reconnects, and the sync service hook that
// feeds them. Messages are real mtcute objects; Telegram itself is never reached.

import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';

import { Long, Message, PeersIndex } from '@mtcute/core';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { openMessageWatch, ServerUnavailableError } from '../core/control-client.js';
import { CONTROL_CLIENT_VERSION_HEADER, CONTROL_TOKEN_HEADER, createControlRequestHandler } from '../core/control-server.js';
import {
  compileWatchFilter,
  readNdjson,
  toWatchMessage,
  watchMessages,
  WATCH_PATH,
  WatchRequestError,
} from '../core/message-watch.js';
import MessageSyncService from '../message-sync-service.js';
import TelegramClient from '../telegram-client.js';

const TOKEN = 'watch-test-token';
const SERVER_VERSION = '9.9.9';
const ACCESS_HASH = Long.fromNumber(1);
const FRIEND_ID = 2;
const BARE_CHANNEL_ID = 500;
const CHANNEL_ID = '-1000000000500';
const OTHER_BARE_CHANNEL_ID = 600;
const OTHER_CHANNEL_ID = '-1000000000600';

const users = [{ _: 'user', id: FRIEND_ID, firstName: 'Friend', username: 'friend', accessHash: ACCESS_HASH }];
const chats = [
  { _: 'channel', id: BARE_CHANNEL_ID, title: 'News', username: 'news', accessHash: ACCESS_HASH, broadcast: true },
  { _: 'channel', id: OTHER_BARE_CHANNEL_ID, title: 'Other', accessHash: ACCESS_HASH, megagroup: true },
];

function nowSeconds() {
  return Math.floor(Date.now() / 1000);
}

// A post in the News channel, or with channel: OTHER_BARE_CHANNEL_ID, a message from
// Friend in the Other group.
function message(id, text, { channel = BARE_CHANNEL_ID, date = nowSeconds(), scheduled = false, ...rest } = {}) {
  const raw = {
    _: 'message',
    id,
    date,
    peerId: { _: 'peerChannel', channelId: channel },
    fromId: channel === BARE_CHANNEL_ID ? undefined : { _: 'peerUser', userId: FRIEND_ID },
    post: channel === BARE_CHANNEL_ID,
    message: text,
    ...rest,
  };
  return new Message(raw, PeersIndex.from({ users, chats }), scheduled);
}

function serializer() {
  return Object.create(TelegramClient.prototype);
}

describe('compileWatchFilter', () => {
  const item = (fields) => ({ channelId: CHANNEL_ID, date: new Date().toISOString(), text: '', ...fields });

  it('passes every chat without chat ids, and only the given chats with them', () => {
    expect(compileWatchFilter()(item({ channelId: OTHER_CHANNEL_ID }))).toBe(true);
    const filter = compileWatchFilter({ channelIds: [CHANNEL_ID] });
    expect(filter(item())).toBe(true);
    expect(filter(item({ channelId: OTHER_CHANNEL_ID }))).toBe(false);
  });

  it('matches the regex case-insensitively unless told otherwise, Cyrillic included', () => {
    expect(compileWatchFilter({ regex: 'клав' })(item({ text: 'Продаю КЛАВИАТУРУ' }))).toBe(true);
    expect(compileWatchFilter({ regex: 'клав', caseInsensitive: false })(item({ text: 'Продаю КЛАВИАТУРУ' }))).toBe(false);
    expect(compileWatchFilter({ regex: 'клав' })(item({ text: 'мышь' }))).toBe(false);
  });

  it('drops messages dated before since', () => {
    const filter = compileWatchFilter({ since: '2026-12-01T10:00:00.000Z' });
    expect(filter(item({ date: '2026-12-01T09:59:59.000Z' }))).toBe(false);
    expect(filter(item({ date: '2026-12-01T10:00:00.000Z' }))).toBe(true);
  });

  it('refuses a bad regex or since as a watch request error', () => {
    expect(() => compileWatchFilter({ regex: '(' })).toThrow(WatchRequestError);
    expect(() => compileWatchFilter({ regex: '(' })).toThrow(/Invalid regex/);
    expect(() => compileWatchFilter({ since: 'yesterday' })).toThrow(WatchRequestError);
  });
});

describe('toWatchMessage', () => {
  it('shapes a channel post like a `messages list --source live` item', () => {
    const watched = toWatchMessage(serializer(), message(7, 'hello', { date: 1700000000 }));
    expect(watched).toEqual({
      channelId: CHANNEL_ID,
      peerTitle: 'News',
      username: 'news',
      messageId: 7,
      date: '2023-11-14T22:13:20.000Z',
      fromId: CHANNEL_ID,
      fromUsername: 'news',
      fromDisplayName: 'News',
      fromPeerType: 'channel',
      fromIsBot: null,
      text: 'hello',
      urls: null,
      media: null,
      topicId: null,
      source: 'live',
    });
  });

  it('names the sender of a group message', () => {
    const watched = toWatchMessage(serializer(), message(8, 'hi', { channel: OTHER_BARE_CHANNEL_ID }));
    expect(watched).toMatchObject({ channelId: OTHER_CHANNEL_ID, peerTitle: 'Other', fromId: String(FRIEND_ID), fromUsername: 'friend', fromDisplayName: 'Friend' });
  });

  it('skips a scheduled message, which arrives again once delivered', () => {
    expect(toWatchMessage(serializer(), message(9, 'later', { scheduled: true }))).toBeNull();
  });
});

describe('MessageSyncService.onNewMessage', () => {
  let storeDir;
  let service;
  let onNewMessage;

  function createEvent() {
    const handlers = new Set();
    return { add: (handler) => handlers.add(handler), remove: (handler) => handlers.delete(handler), emit: (value) => handlers.forEach((handler) => handler(value)) };
  }

  beforeEach(() => {
    storeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tgcli-watch-sync-'));
    onNewMessage = createEvent();
    const telegramClient = Object.create(TelegramClient.prototype);
    telegramClient.updateEmitter = new EventEmitter();
    telegramClient.client = {
      onNewMessage,
      onEditMessage: createEvent(),
      onDeleteMessage: createEvent(),
      onConnectionState: createEvent(),
    };
    service = new MessageSyncService(telegramClient, { dbPath: path.join(storeDir, 'messages.db'), interJobDelayMs: 0, interBatchDelayMs: 0 });
    service.startRealtimeSync();
    service.reconcileNeeded = false;
  });

  afterEach(() => {
    service.close();
    fs.rmSync(storeDir, { recursive: true, force: true });
  });

  it('hears new messages of synced chats after the archive has them, and of the rest too', () => {
    service.db.prepare('INSERT INTO channels (channel_id, peer_title, sync_enabled) VALUES (?, ?, 1)').run(CHANNEL_ID, 'News');
    service.db.prepare('INSERT INTO channels (channel_id, peer_title, sync_enabled) VALUES (?, ?, 0)').run(OTHER_CHANNEL_ID, 'Other');
    const archivedWhenHeard = [];
    const unsubscribe = service.onNewMessage((heard) => {
      archivedWhenHeard.push([heard.id, Boolean(service.getArchivedMessage({ channelId: String(heard.chat.id), messageId: heard.id }))]);
    });

    onNewMessage.emit(message(10, 'synced'));
    onNewMessage.emit(message(11, 'not synced', { channel: OTHER_BARE_CHANNEL_ID }));
    unsubscribe();
    onNewMessage.emit(message(12, 'after unsubscribe'));

    expect(archivedWhenHeard).toEqual([[10, true], [11, false]]);
  });

  it('keeps a failing listener from the others and from the archive', () => {
    service.db.prepare('INSERT INTO channels (channel_id, peer_title, sync_enabled) VALUES (?, ?, 1)').run(CHANNEL_ID, 'News');
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const heard = vi.fn();
    service.onNewMessage(() => {
      throw new Error('boom');
    });
    service.onNewMessage(heard);

    onNewMessage.emit(message(13, 'x'));
    onNewMessage.emit(message(14, 'y'));

    expect(heard).toHaveBeenCalledTimes(2);
    expect(service.getArchivedMessage({ channelId: CHANNEL_ID, messageId: 14 })).not.toBeNull();
    expect(error).toHaveBeenCalledWith(expect.stringContaining('boom'));
  });
});

// --- the server side ---

function startHttpServer(handler) {
  const server = http.createServer((req, res) => {
    void handler(req, res);
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port }));
  });
}

function closeHttpServer(server) {
  server.closeAllConnections?.();
  return new Promise((resolve) => server.close(resolve));
}

// '@news' is the one username Telegram knows here.
async function resolveChatKey(chat) {
  if (/^-?\d+$/.test(String(chat))) {
    return String(chat);
  }
  if (chat === '@news') {
    return CHANNEL_ID;
  }
  const error = new Error(`Telegram has no chat ${chat}.`);
  error.code = 'CHAT_NOT_FOUND';
  throw error;
}

function makeService() {
  const listeners = new Set();
  return {
    listeners,
    emit: (value) => listeners.forEach((listener) => listener(value)),
    onNewMessage: vi.fn((listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    }),
    resolveChatKey: vi.fn(resolveChatKey),
    findChatKeyLocally: vi.fn(async () => null),
    getJobCounts: vi.fn(() => ({ pending: 0, inProgress: 0 })),
  };
}

function postWatch(port, body, { version = SERVER_VERSION, signal } = {}) {
  return fetch(`http://127.0.0.1:${port}${WATCH_PATH}`, {
    method: 'POST',
    headers: { [CONTROL_TOKEN_HEADER]: TOKEN, [CONTROL_CLIENT_VERSION_HEADER]: version, 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  });
}

async function ping(port) {
  const res = await fetch(`http://127.0.0.1:${port}/control/ping`, { headers: { [CONTROL_TOKEN_HEADER]: TOKEN } });
  return res.json();
}

// Reads events off a watch response one at a time.
function eventReader(res) {
  const events = readNdjson(res.body);
  return { next: async () => (await events.next()).value, rest: async () => {
    const rest = [];
    for await (const event of events) {
      rest.push(event);
    }
    return rest;
  } };
}

describe('POST /control/watch', () => {
  let service;
  let handler;
  let server;
  let port;
  let ensureLogin;

  async function start(options = {}) {
    service = makeService();
    ensureLogin = vi.fn(() => Promise.resolve());
    handler = createControlRequestHandler({
      service,
      warmServices: { telegramClient: serializer(), messageSyncService: service },
      token: TOKEN,
      pid: 4242,
      version: SERVER_VERSION,
      startedAt: '2026-12-01T00:00:00.000Z',
      ensureLogin: (...args) => ensureLogin(...args),
      watchHeartbeatMs: 50,
      ...options,
    });
    ({ server, port } = await startHttpServer(handler));
  }

  beforeEach(() => {
    vi.spyOn(console, 'log').mockImplementation(() => {});
  });

  afterEach(async () => {
    handler?.closeMessageWatches('test over');
    await closeHttpServer(server);
  });

  it('answers ready with the chat ids, then streams the watched chats\' messages that match', async () => {
    await start();
    const res = await postWatch(port, { chats: ['@news'], regex: 'РОСТ' });
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toBe('application/x-ndjson');
    const reader = eventReader(res);
    expect(await reader.next()).toEqual({ type: 'ready', chats: [CHANNEL_ID], pid: 4242, version: SERVER_VERSION });

    service.emit(message(20, 'рост акций', { channel: OTHER_BARE_CHANNEL_ID }));
    service.emit(message(21, 'падение'));
    service.emit(message(22, 'Рост акций'));

    expect(await reader.next()).toMatchObject({ type: 'message', message: { channelId: CHANNEL_ID, messageId: 22, text: 'Рост акций', source: 'live' } });
  });

  it('watches every chat when given none, and sends heartbeats in between', async () => {
    await start();
    const reader = eventReader(await postWatch(port, {}));
    expect(await reader.next()).toMatchObject({ type: 'ready', chats: [] });
    service.emit(message(23, 'a', { channel: OTHER_BARE_CHANNEL_ID }));
    expect(await reader.next()).toMatchObject({ type: 'message', message: { channelId: OTHER_CHANNEL_ID, messageId: 23 } });
    expect(await reader.next()).toEqual({ type: 'heartbeat' });
  });

  it('drops messages dated before since', async () => {
    await start();
    const reader = eventReader(await postWatch(port, { since: new Date(Date.now() - 60000).toISOString() }));
    await reader.next();
    service.emit(message(24, 'old', { date: nowSeconds() - 3600 }));
    service.emit(message(25, 'new'));
    expect(await reader.next()).toMatchObject({ type: 'message', message: { messageId: 25 } });
  });

  it('passes on what arrives while the server logs in, once logged in', async () => {
    await start();
    let loggedIn;
    ensureLogin = vi.fn(() => new Promise((resolve) => {
      loggedIn = resolve;
    }));
    const response = postWatch(port, { chats: [CHANNEL_ID] });
    await vi.waitFor(() => expect(ensureLogin).toHaveBeenCalled());
    service.emit(message(26, 'missed while down'));
    service.emit(message(27, 'elsewhere', { channel: OTHER_BARE_CHANNEL_ID }));
    loggedIn();

    const reader = eventReader(await response);
    expect(await reader.next()).toMatchObject({ type: 'ready' });
    expect(await reader.next()).toMatchObject({ type: 'message', message: { messageId: 26 } });
  });

  it('answers 400 for a bad regex or a chat Telegram does not know, and keeps no watch', async () => {
    await start();
    const badRegex = await postWatch(port, { regex: '(' });
    expect(badRegex.status).toBe(400);
    expect((await badRegex.json()).error).toMatch(/Invalid regex/);

    const unknown = await postWatch(port, { chats: ['@nobody'] });
    expect(unknown.status).toBe(400);
    expect((await unknown.json()).error).toMatch(/no chat @nobody/);
    expect(handler.messageWatchCount()).toBe(0);
    expect(service.listeners.size).toBe(0);
  });

  it('answers 500 when the login fails, so the client tries again', async () => {
    await start();
    ensureLogin = vi.fn(() => Promise.reject(new Error('Telegram is out of reach')));
    const res = await postWatch(port, {});
    expect(res.status).toBe(500);
    expect((await res.json()).error).toBe('Telegram is out of reach');
    expect(handler.messageWatchCount()).toBe(0);
  });

  it('answers 501 on a server whose service cannot report new messages', async () => {
    await start({ service: { getJobCounts: () => ({}) } });
    expect((await postWatch(port, {})).status).toBe(501);
  });

  it('needs the token', async () => {
    await start();
    const res = await fetch(`http://127.0.0.1:${port}${WATCH_PATH}`, { method: 'POST', body: '{}' });
    expect(res.status).toBe(401);
  });

  it('is not a request in flight, and a CLI of the server\'s version watching keeps it in use', async () => {
    let clock = 1000;
    await start({ now: () => clock });
    const controller = new AbortController();
    const reader = eventReader(await postWatch(port, {}, { signal: controller.signal }));
    await reader.next();
    clock += 60 * 60 * 1000;

    expect(await ping(port)).toMatchObject({ inFlight: 0, messageWatches: 1, ownClientIdleMs: 0 });

    controller.abort();
    await vi.waitFor(() => expect(handler.messageWatchCount()).toBe(0));
    expect(service.listeners.size).toBe(0);
    clock += 5000;
    expect((await ping(port)).ownClientIdleMs).toBe(5000);
  });

  it('a watch by another version leaves the idle clock alone', async () => {
    let clock = 1000;
    await start({ now: () => clock });
    const reader = eventReader(await postWatch(port, {}, { version: '1.0.0' }));
    await reader.next();
    clock += 7000;
    expect(await ping(port)).toMatchObject({ messageWatches: 1, ownClientIdleMs: 7000 });
  });

  it('ends every watch with the reason on shutdown', async () => {
    await start();
    const first = eventReader(await postWatch(port, {}));
    const second = eventReader(await postWatch(port, { chats: [CHANNEL_ID] }));
    await first.next();
    await second.next();
    expect(handler.messageWatchCount()).toBe(2);

    handler.closeMessageWatches('shutting down');

    expect((await first.rest()).at(-1)).toEqual({ type: 'end', reason: 'shutting down' });
    expect((await second.rest()).at(-1)).toEqual({ type: 'end', reason: 'shutting down' });
    expect(handler.messageWatchCount()).toBe(0);
    expect(service.listeners.size).toBe(0);
  });

  it('answers 503 to a watch still waiting for the login at shutdown', async () => {
    await start();
    let loggedIn;
    ensureLogin = vi.fn(() => new Promise((resolve) => {
      loggedIn = resolve;
    }));
    const response = postWatch(port, {});
    await vi.waitFor(() => expect(handler.messageWatchCount()).toBe(1));
    handler.closeMessageWatches('shutting down');
    expect((await response).status).toBe(503);
    loggedIn();
  });
});

// --- the client side ---

describe('openMessageWatch', () => {
  let storeDir;
  let server;
  let port;

  async function serve(handler) {
    ({ server, port } = await startHttpServer(handler));
    fs.writeFileSync(path.join(storeDir, 'control.json'), JSON.stringify({ pid: 4242, port, token: TOKEN, version: SERVER_VERSION }));
  }

  beforeEach(() => {
    storeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tgcli-watch-client-'));
  });

  afterEach(async () => {
    if (server) {
      await closeHttpServer(server);
      server = null;
    }
    fs.rmSync(storeDir, { recursive: true, force: true });
  });

  it('sends the watch with the token and reads events split across chunks', async () => {
    let request;
    await serve(async (req, res) => {
      let body = '';
      for await (const chunk of req) {
        body += chunk;
      }
      request = { url: req.url, token: req.headers[CONTROL_TOKEN_HEADER], body: JSON.parse(body) };
      res.writeHead(200, { 'Content-Type': 'application/x-ndjson' });
      res.write('{"type":"ready","chats":["-1"]}\n{"type":"mes');
      setTimeout(() => res.end('sage","message":{"text":"Привет"}}\n'), 20);
    });

    const events = [];
    for await (const event of await openMessageWatch(storeDir, { chats: ['@news'], regex: 'x', caseInsensitive: true, since: 'S' })) {
      events.push(event);
    }

    expect(request).toEqual({ url: WATCH_PATH, token: TOKEN, body: { chats: ['@news'], regex: 'x', caseInsensitive: true, since: 'S' } });
    expect(events).toEqual([{ type: 'ready', chats: ['-1'] }, { type: 'message', message: { text: 'Привет' } }]);
  });

  it('says a server that answers 404 predates the watch', async () => {
    await serve((req, res) => res.writeHead(404, { 'Content-Type': 'application/json' }).end('{"error":"Not found"}'));
    const error = await openMessageWatch(storeDir, {}).catch((caught) => caught);
    expect(error).toBeInstanceOf(WatchRequestError);
    expect(error.message).toContain(`tgcli server (${SERVER_VERSION}, pid 4242) predates \`messages watch\``);
  });

  it('passes on the reason of a refused watch', async () => {
    await serve((req, res) => res.writeHead(400, { 'Content-Type': 'application/json' }).end('{"error":"Telegram has no chat @x."}'));
    await expect(openMessageWatch(storeDir, {})).rejects.toThrow(new WatchRequestError('Telegram has no chat @x.'));
  });

  it('reports a server that is not there as unavailable', async () => {
    await expect(openMessageWatch(storeDir, {})).rejects.toBeInstanceOf(ServerUnavailableError);
    await serve((req, res) => res.end());
    await closeHttpServer(server);
    server = null;
    await expect(openMessageWatch(storeDir, {})).rejects.toBeInstanceOf(ServerUnavailableError);
  });
});

// A stream of the given events that then ends, or with hang, waits for its abort.
function stream(events, { hang = false } = {}) {
  return async ({ signal }) => (async function* generate() {
    for (const event of events) {
      yield event;
    }
    if (hang) {
      await new Promise((_, reject) => {
        const aborted = () => reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
        if (signal.aborted) {
          aborted();
        }
        signal.addEventListener('abort', aborted, { once: true });
      });
    }
  })();
}

const ready = (fields = {}) => ({ type: 'ready', chats: [CHANNEL_ID], pid: 4242, ...fields });
const posted = (messageId) => ({ type: 'message', message: { channelId: CHANNEL_ID, messageId, text: `m${messageId}` } });

function runWatch({ connects, prepare = async () => {}, controller = new AbortController(), ...options }) {
  const seen = { messages: [], notices: [], ready: [], connectArgs: [], prepareArgs: [] };
  const queue = [...connects];
  const done = watchMessages({
    chats: ['@news'],
    signal: controller.signal,
    prepare: async (args) => {
      seen.prepareArgs.push(args);
      return prepare(args);
    },
    connect: async (args) => {
      seen.connectArgs.push(args);
      const next = queue.shift();
      if (!next) {
        controller.abort();
        return (async function* none() {})();
      }
      return next(args);
    },
    onMessage: (watched) => seen.messages.push(watched.messageId),
    onNotice: (line) => seen.notices.push(line),
    onReady: (event) => seen.ready.push(event),
    sleep: async () => {},
    ...options,
  });
  return { done, seen, controller };
}

describe('watchMessages', () => {
  it('passes messages on, then reconnects to the chat ids it got, once per message', async () => {
    const { done, seen } = runWatch({
      connects: [
        stream([ready(), posted(1), { type: 'heartbeat' }, posted(2), { type: 'end', reason: 'shutting down' }]),
        stream([ready({ pid: 5151, version: SERVER_VERSION }), posted(2), posted(3)]),
      ],
    });
    await done;

    expect(seen.messages).toEqual([1, 2, 3]);
    expect(seen.ready).toHaveLength(1);
    expect(seen.connectArgs.map((args) => args.chats)).toEqual([['@news'], [CHANNEL_ID], [CHANNEL_ID]]);
    expect(seen.connectArgs[0].since).toBe(seen.connectArgs[1].since);
    expect(seen.prepareArgs.map((args) => args.reconnecting)).toEqual([false, true, true]);
    expect(seen.notices.slice(0, 2)).toEqual([
      'Lost the connection to tgcli server (the server ended the stream: shutting down); reconnecting in 1s.',
      'Reconnected to tgcli server 9.9.9 (pid 5151).',
    ]);
  });

  it('keeps trying to reconnect, saying so, while the server cannot be brought up', async () => {
    let prepares = 0;
    const { done, seen } = runWatch({
      prepare: async () => {
        prepares += 1;
        if (prepares === 2 || prepares === 3) {
          throw new Error('Timed out waiting for the control server to start');
        }
      },
      connects: [stream([ready()]), stream([ready(), posted(4)])],
    });
    await done;

    expect(seen.messages).toEqual([4]);
    expect(seen.notices).toEqual([
      'Lost the connection to tgcli server (the server closed the stream); reconnecting in 1s.',
      'Could not open the watch on tgcli server (Timed out waiting for the control server to start); retrying in 2s.',
      'Could not open the watch on tgcli server (Timed out waiting for the control server to start); retrying in 5s.',
      'Reconnected to tgcli server (pid 4242).',
      'Lost the connection to tgcli server (the server closed the stream); reconnecting in 1s.',
    ]);
  });

  it('reconnects when a stream brings nothing, not even a heartbeat', async () => {
    const { done, seen } = runWatch({ stallMs: 30, connects: [stream([ready()], { hang: true }), stream([ready(), posted(5)])] });
    await done;
    expect(seen.messages).toEqual([5]);
    expect(seen.notices[0]).toMatch(/^Lost the connection to tgcli server \(no word from the server for \d+s\); reconnecting in 1s\.$/);
  });

  it('gives up on a watch the server refuses, before or after it opened', async () => {
    const refused = async () => {
      throw new WatchRequestError('Telegram has no chat @news.');
    };
    await expect(runWatch({ connects: [refused] }).done).rejects.toThrow('Telegram has no chat @news.');
    await expect(runWatch({ connects: [stream([ready()]), refused] }).done).rejects.toThrow(WatchRequestError);
  });

  it('before the first stream, fails when no server comes up, and after a few failed connects', async () => {
    await expect(runWatch({
      prepare: async () => {
        throw new Error('Timed out waiting for the control server to start');
      },
      connects: [],
    }).done).rejects.toThrow('Timed out waiting');

    const unavailable = async () => {
      throw new ServerUnavailableError('Could not reach the control server.');
    };
    const retried = runWatch({ connects: [unavailable, unavailable, stream([ready(), posted(6)])] });
    await retried.done;
    expect(retried.seen.messages).toEqual([6]);

    await expect(runWatch({ connects: [unavailable, unavailable, unavailable] }).done).rejects.toThrow('Could not reach the control server.');
  });

  it('stops at once when aborted, even while a server is still starting', async () => {
    const controller = new AbortController();
    const { done } = runWatch({ controller, prepare: () => new Promise(() => {}), connects: [] });
    setTimeout(() => controller.abort(), 10);
    await expect(done).resolves.toBeUndefined();
  });

  it('stops at once when aborted in the middle of a stream', async () => {
    const controller = new AbortController();
    const { done, seen } = runWatch({
      controller,
      onMessage: () => controller.abort(),
      connects: [stream([ready(), posted(7)], { hang: true })],
    });
    await expect(done).resolves.toBeUndefined();
    expect(seen.notices).toEqual([]);
  });
});
