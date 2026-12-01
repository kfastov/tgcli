// `tgcli messages watch`: the server streams each new message it receives to the CLI
// over the control API, one JSON object per line. Only the server holds the Telegram
// session, so a CLI cannot listen to Telegram itself.
//
// The stream (POST /control/watch) answers 200 once the server is logged in and the
// chats are resolved, then writes events:
//   { type: 'ready', chats, pid, version }  chats are ids, [] for every chat
//   { type: 'message', message }             shaped like a `messages list` item
//   { type: 'heartbeat' }                    every WATCH_HEARTBEAT_MS
//   { type: 'end', reason }                  the server is shutting down
//
// Server side, createMessageWatches() keeps the open streams, fed by
// MessageSyncService.onNewMessage. Client side, watchMessages() keeps one stream
// open and opens another when the server goes away.

import { formatLiveMessage } from './operations.js';

export const WATCH_PATH = '/control/watch';
export const WATCH_HEARTBEAT_MS = 15000;
// A stream that brings nothing, not even a heartbeat, for this long is dead.
export const WATCH_STALL_MS = 3 * WATCH_HEARTBEAT_MS;
// A message dated this long before the watch started still counts as new. Telegram
// dates messages by its own clock, and the local one can run ahead of it. A server
// that has just started hands out what it missed while it was down, which is older.
export const WATCH_SINCE_SLACK_MS = 60000;
// A watcher that stops reading is dropped once this much waits for it, so it cannot
// grow the server's memory.
const MAX_BUFFERED_BYTES = 8 * 1024 * 1024;
// What a watch keeps while the server logs in and resolves its chats.
const MAX_PENDING_MESSAGES = 1000;
// Messages a reconnected watch may get again.
const RECENT_MESSAGE_KEYS = 2000;
const RETRY_DELAYS_MS = [1000, 2000, 5000, 10000, 30000];
// Retries before the first stream opens, for a server that went away just after
// answering (an idle exit, a restart).
const FIRST_CONNECT_RETRIES = 2;

// A watch the server refuses (a bad regex, an unknown chat, a server without watch),
// which asking again does not change.
export class WatchRequestError extends Error {
  constructor(message) {
    super(message);
    this.name = 'WatchRequestError';
  }
}

// Which messages a watch passes on. channelIds are the ids resolveChatKey gives, none
// for every chat; regex matches the text, case-insensitively unless caseInsensitive is
// false, like `messages search`; since is an ISO date messages must not predate.
export function compileWatchFilter({ channelIds = [], regex = null, caseInsensitive = true, since = null } = {}) {
  let pattern = null;
  if (regex) {
    try {
      pattern = new RegExp(regex, caseInsensitive ? 'i' : '');
    } catch (error) {
      throw new WatchRequestError(`Invalid regex: ${error.message}`);
    }
  }
  let sinceMs = null;
  if (since !== null && since !== undefined) {
    sinceMs = Date.parse(since);
    if (Number.isNaN(sinceMs)) {
      throw new WatchRequestError(`Invalid since: ${since}`);
    }
  }
  const chats = new Set(channelIds.map(String));
  return (message) => {
    if (chats.size && !chats.has(String(message.channelId))) {
      return false;
    }
    if (sinceMs !== null && Date.parse(message.date ?? '') < sinceMs) {
      return false;
    }
    return !pattern || pattern.test(message.text ?? '');
  };
}

// An mtcute message as `messages list --source live` shows it, or null for one that
// is not in a chat's history (a scheduled message arrives again once delivered).
export function toWatchMessage(telegramClient, message) {
  const chat = message?.chat;
  if (!chat?.id || message.isScheduled) {
    return null;
  }
  const serialized = telegramClient._serializeMessage(message, chat);
  return {
    ...formatLiveMessage(serialized, {
      channelId: String(chat.id),
      peerTitle: chat.displayName ?? null,
      username: chat.username ?? null,
    }),
    source: 'live',
  };
}

function writeEvent(res, event) {
  if (!res.writableEnded && !res.destroyed) {
    res.write(`${JSON.stringify(event)}\n`);
  }
}

// The open watch streams of one server. subscribe(listener) hears every new message
// and returns its unsubscribe; toMessage turns one into what a watch sends, or null.
// The server listens only while a watch is open.
export function createMessageWatches({
  subscribe,
  toMessage,
  heartbeatMs = WATCH_HEARTBEAT_MS,
  maxBufferedBytes = MAX_BUFFERED_BYTES,
}) {
  const watches = new Set();
  let unsubscribe = null;

  function deliver(raw) {
    let message;
    try {
      message = toMessage(raw);
    } catch (error) {
      console.error(`[watch] Could not read message ${raw?.id} in chat ${raw?.chat?.id}: ${error?.message ?? error}`);
      return;
    }
    if (!message) {
      return;
    }
    for (const watch of watches) {
      watch.offer(message);
    }
  }

  function remove(watch) {
    if (!watches.delete(watch)) {
      return;
    }
    if (!watches.size && unsubscribe) {
      unsubscribe();
      unsubscribe = null;
    }
  }

  // Opens a watch on res that keeps what arrives until start(), so a server that has
  // just started passes on what it missed while it was down: it hands that out while
  // logging in. onClose runs once the watch is gone, whichever way.
  function open(res, { ownClient = false, onClose } = {}) {
    let filter = null;
    let pending = [];
    let closed = false;
    let heartbeat = null;

    const watch = {
      ownClient,
      offer(message) {
        if (closed) {
          return;
        }
        if (!filter) {
          if (pending.length < MAX_PENDING_MESSAGES) {
            pending.push(message);
          }
          return;
        }
        if (!filter(message)) {
          return;
        }
        if (res.writableLength > maxBufferedBytes) {
          console.error(`[watch] Dropping a watch that stopped reading (${res.writableLength} bytes waiting).`);
          res.destroy();
          return;
        }
        writeEvent(res, { type: 'message', message });
      },
      // Answers the request and sends what arrived meanwhile. False when the watch
      // is gone already.
      start(nextFilter, ready) {
        if (closed) {
          return false;
        }
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson', 'Cache-Control': 'no-store' });
        writeEvent(res, { type: 'ready', ...ready });
        filter = nextFilter;
        const missed = pending;
        pending = [];
        missed.forEach((message) => watch.offer(message));
        heartbeat = setInterval(() => writeEvent(res, { type: 'heartbeat' }), heartbeatMs);
        heartbeat.unref?.();
        return true;
      },
      // Ends a started watch with an end event; one that has not started gets 503.
      close(reason) {
        if (closed) {
          return;
        }
        if (filter) {
          writeEvent(res, { type: 'end', reason });
          res.end();
        } else if (!res.headersSent) {
          res.writeHead(503, { 'Content-Type': 'application/json' }).end(JSON.stringify({ error: `Server ${reason}` }));
        }
        finish();
      },
      // Forgets a watch that has not started, leaving res to the caller.
      cancel() {
        finish();
      },
    };

    function finish() {
      if (closed) {
        return;
      }
      closed = true;
      pending = [];
      clearInterval(heartbeat);
      remove(watch);
      onClose?.(watch);
    }

    res.on('close', finish);
    watches.add(watch);
    unsubscribe ??= subscribe(deliver);
    return watch;
  }

  return {
    open,
    size: () => watches.size,
    hasOwnClient: () => [...watches].some((watch) => watch.ownClient),
    closeAll(reason) {
      for (const watch of [...watches]) {
        watch.close(reason);
      }
    },
  };
}

// Parses a byte stream of newline-delimited JSON into objects, whatever the chunking.
export async function* readNdjson(body) {
  const decoder = new TextDecoder();
  let buffered = '';
  for await (const chunk of body) {
    buffered += decoder.decode(chunk, { stream: true });
    let newline = buffered.indexOf('\n');
    while (newline !== -1) {
      const line = buffered.slice(0, newline).trim();
      buffered = buffered.slice(newline + 1);
      if (line) {
        yield JSON.parse(line);
      }
      newline = buffered.indexOf('\n');
    }
  }
  buffered += decoder.decode();
  if (buffered.trim()) {
    yield JSON.parse(buffered);
  }
}

// Insertion-ordered set that forgets its oldest keys past capacity.
class RecentKeys {
  constructor(capacity) {
    this.capacity = capacity;
    this.keys = new Set();
  }

  // False when the key is here already.
  add(key) {
    if (this.keys.has(key)) {
      return false;
    }
    this.keys.add(key);
    if (this.keys.size > this.capacity) {
      this.keys.delete(this.keys.values().next().value);
    }
    return true;
  }
}

function abortError() {
  const error = new Error('Aborted');
  error.name = 'AbortError';
  return error;
}

// Settles with promise, or rejects as soon as signal aborts.
function untilAborted(promise, signal) {
  if (!signal) {
    return promise;
  }
  if (signal.aborted) {
    return Promise.reject(abortError());
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(abortError());
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

function sleepUnlessAborted(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(done, ms);
    function done() {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    }
    signal?.addEventListener('abort', done, { once: true });
  });
}

function describeError(error) {
  return error?.message ?? String(error);
}

function seconds(ms) {
  return `${Math.round(ms / 1000)}s`;
}

// Keeps a watch open until signal aborts, calling onMessage once per new message.
// prepare({ reconnecting }) brings a server up (ensureServer); connect(args) opens a
// stream and resolves to its events. When the stream ends, fails or brings nothing for stallMs,
// it reports that through onNotice and connects again, with growing pauses, and the
// next stream watches the chat ids the first one resolved. Before the first stream
// opens, a failure is the caller's to report: prepare() failing, a refused watch, or
// connect() failing more than FIRST_CONNECT_RETRIES times. A refused watch
// (WatchRequestError) also ends it later. Resolves once signal aborts.
export async function watchMessages({
  chats = [],
  regex = null,
  caseInsensitive = true,
  since = new Date(Date.now() - WATCH_SINCE_SLACK_MS).toISOString(),
  signal,
  prepare,
  connect,
  onMessage,
  onReady = () => {},
  onNotice = () => {},
  stallMs = WATCH_STALL_MS,
  retryDelaysMs = RETRY_DELAYS_MS,
  sleep = sleepUnlessAborted,
}) {
  const seen = new RecentKeys(RECENT_MESSAGE_KEYS);
  let watchedChats = chats;
  let connected = false;
  let streamOpen = false;
  let failures = 0;

  while (!signal?.aborted) {
    let reason = null;
    let stalled = false;
    let stallTimer = null;
    let preparing = true;
    const attempt = new AbortController();
    const abortAttempt = () => attempt.abort();
    signal?.addEventListener('abort', abortAttempt, { once: true });
    const armStall = () => {
      clearTimeout(stallTimer);
      stallTimer = setTimeout(() => {
        stalled = true;
        attempt.abort();
      }, stallMs);
    };

    try {
      await untilAborted(prepare({ reconnecting: connected }), signal);
      preparing = false;
      armStall();
      const events = await connect({ chats: watchedChats, regex, caseInsensitive, since, signal: attempt.signal });
      for await (const event of events) {
        if (signal?.aborted) {
          break;
        }
        armStall();
        if (event?.type === 'ready') {
          streamOpen = true;
          failures = 0;
          watchedChats = Array.isArray(event.chats) ? event.chats : watchedChats;
          if (connected) {
            onNotice(`Reconnected to tgcli server${event.version ? ` ${event.version}` : ''} (pid ${event.pid ?? '?'}).`);
          } else {
            onReady(event);
          }
          connected = true;
        } else if (event?.type === 'message' && event.message) {
          if (seen.add(`${event.message.channelId}:${event.message.messageId}`)) {
            onMessage(event.message);
          }
        } else if (event?.type === 'end') {
          reason = `the server ended the stream: ${event.reason ?? 'no reason given'}`;
        }
      }
      reason ??= 'the server closed the stream';
    } catch (error) {
      if (signal?.aborted) {
        break;
      }
      if (error instanceof WatchRequestError) {
        throw error;
      }
      if (stalled) {
        reason = `no word from the server for ${seconds(stallMs)}`;
      } else {
        reason = describeError(error);
      }
      if (!connected && (preparing || failures >= FIRST_CONNECT_RETRIES)) {
        throw stalled ? new Error(`tgcli server did not answer the watch: ${reason}.`) : error;
      }
    } finally {
      clearTimeout(stallTimer);
      signal?.removeEventListener('abort', abortAttempt);
    }
    if (signal?.aborted) {
      break;
    }

    const delayMs = retryDelaysMs[Math.min(failures, retryDelaysMs.length - 1)];
    failures += 1;
    onNotice(streamOpen
      ? `Lost the connection to tgcli server (${reason}); reconnecting in ${seconds(delayMs)}.`
      : `Could not open the watch on tgcli server (${reason}); retrying in ${seconds(delayMs)}.`);
    streamOpen = false;
    await sleep(delayMs, signal);
  }
}
