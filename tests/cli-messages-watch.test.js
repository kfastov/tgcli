// `tgcli messages watch` as a process: the real CLI against a stand-in control
// server in a temporary store, stopped with a signal the way a caller stops it.

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { formatWatchedMessage } from '../cli.js';
import { isIdle } from '../core/control-server.js';
import { readVersion } from '../core/version.js';

const CLI = fileURLToPath(new URL('../cli.js', import.meta.url));
const CLI_VERSION = readVersion();
const TOKEN = 'cli-watch-token';

const post = {
  channelId: '-1000000000500',
  peerTitle: 'News',
  username: 'news',
  messageId: 31,
  date: '2026-12-01T10:00:00.000Z',
  fromId: '-1000000000500',
  fromUsername: 'news',
  fromDisplayName: 'News',
  fromPeerType: 'channel',
  fromIsBot: null,
  text: 'Market\nopens',
  urls: null,
  media: null,
  topicId: null,
  source: 'live',
};

describe('formatWatchedMessage', () => {
  it('prints a channel post on one line, naming the chat once', () => {
    expect(formatWatchedMessage(post)).toBe('2026-12-01T10:00:00.000Z "News" (@news) #31: Market opens');
  });

  it('names the sender in a group, and the media of a message without text', () => {
    const groupMessage = { ...post, peerTitle: 'Chat', username: null, fromId: '2', fromDisplayName: 'Friend', text: '', media: { type: 'photo' } };
    expect(formatWatchedMessage(groupMessage)).toBe('2026-12-01T10:00:00.000Z "Chat" Friend #31: [photo]');
  });
});

describe('isIdle with message watches', () => {
  it('is not idle while a message watch is open', () => {
    const base = { jobCounts: { pending: 0, inProgress: 0 }, watchedCount: 0, lastActivityAt: 0, now: 60000, idleExitMs: 30000 };
    expect(isIdle(base)).toBe(true);
    expect(isIdle({ ...base, messageWatchCount: 1 })).toBe(false);
  });
});

describe('tgcli messages watch', () => {
  let storeDir;
  let server;
  let watchRequests;
  let child;

  beforeEach(async () => {
    storeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tgcli-cli-watch-'));
    watchRequests = [];
    server = http.createServer(async (req, res) => {
      if (req.headers['x-tgcli-control-token'] !== TOKEN) {
        res.writeHead(401).end();
        return;
      }
      if (req.url === '/control/ping') {
        res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({ ok: true, pid: process.pid, version: CLI_VERSION, jobs: {}, inFlight: 0 }));
        return;
      }
      if (req.url === '/control/watch') {
        let body = '';
        for await (const chunk of req) {
          body += chunk;
        }
        watchRequests.push(JSON.parse(body));
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson' });
        res.write(`${JSON.stringify({ type: 'ready', chats: ['-1000000000500'], pid: process.pid, version: CLI_VERSION })}\n`);
        res.write(`${JSON.stringify({ type: 'message', message: post })}\n`);
        return;
      }
      res.writeHead(404).end();
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    fs.writeFileSync(path.join(storeDir, 'control.json'), JSON.stringify({ pid: process.pid, port: server.address().port, token: TOKEN, version: CLI_VERSION, autoStarted: false }));
  });

  afterEach(async () => {
    if (child && child.exitCode === null) {
      child.kill('SIGKILL');
    }
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(storeDir, { recursive: true, force: true });
  });

  function startWatch(args) {
    child = spawn(process.execPath, [CLI, ...args], {
      env: { ...process.env, TGCLI_STORE: storeDir, TGCLI_NO_UPDATE_CHECK: '1' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const output = { stdout: '', stderr: '' };
    child.stdout.on('data', (chunk) => {
      output.stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      output.stderr += chunk;
    });
    const exited = new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal })));
    return { output, exited };
  }

  async function waitFor(check, timeoutMs = 10000) {
    const deadline = Date.now() + timeoutMs;
    while (!check()) {
      if (Date.now() > deadline) {
        throw new Error('Timed out waiting');
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }

  it.each(['SIGINT', 'SIGTERM'])('prints each message as a JSON line as it arrives and exits 0 on %s', async (signal) => {
    const { output, exited } = startWatch(['--json', 'messages', 'watch', '--chat', '@news,-1000000000600', '--regex', 'опен']);
    await waitFor(() => output.stdout.includes('\n'));

    expect(JSON.parse(output.stdout.trim())).toEqual(post);
    expect(output.stderr).toContain('Watching chat -1000000000500 for new messages');
    expect(watchRequests).toEqual([expect.objectContaining({ chats: ['@news', '-1000000000600'], regex: 'опен', caseInsensitive: true })]);

    child.kill(signal);
    expect(await exited).toEqual({ code: 0, signal: null });
  }, 20000);

  it('refuses a bad regex before it reaches the server', async () => {
    const { output, exited } = startWatch(['messages', 'watch', '--regex', '(']);
    expect((await exited).code).toBe(1);
    expect(output.stderr).toContain('Invalid regex');
    expect(watchRequests).toEqual([]);
  }, 20000);
});
