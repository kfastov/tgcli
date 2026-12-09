// Input handling of the edit/delete client methods; how their results reach the
// archive is covered against real mtcute in message-sync-service-sent-archive.test.js.
vi.mock('@mtcute/node', () => ({
  TelegramClient: vi.fn(),
}));
vi.mock('@mtcute/markdown-parser', () => ({
  md: vi.fn((text) => ({ text, entities: [{ type: 'bold' }] })),
}));

import { beforeEach, describe, expect, it, vi } from 'vitest';

import TelegramClient from '../telegram-client.js';

function createMockClient() {
  const tc = Object.create(TelegramClient.prototype);
  tc.ensureLogin = vi.fn().mockResolvedValue(undefined);
  tc.client = {
    editMessage: vi.fn().mockResolvedValue({ id: 7, chat: { id: -1000000000999 }, editDate: new Date(0) }),
    deleteMessagesById: vi.fn().mockResolvedValue(undefined),
    resolvePeer: vi.fn().mockResolvedValue({ _: 'inputPeerChannel', channelId: 999 }),
  };
  return tc;
}

describe('editTextMessage', () => {
  let tc;

  beforeEach(() => {
    tc = createMockClient();
  });

  it('passes parsed text and the no-preview flag to mtcute', async () => {
    const onEdited = vi.fn();
    const result = await tc.editTextMessage('@chat', '7', '**hi**', { parseMode: 'markdown', noPreview: true, onEdited });

    expect(tc.client.editMessage).toHaveBeenCalledWith({
      chatId: '@chat',
      message: 7,
      text: { text: '**hi**', entities: [{ type: 'bold' }] },
      disableWebPreview: true,
    });
    expect(onEdited).toHaveBeenCalledWith(expect.objectContaining({ id: 7 }));
    expect(result).toEqual({ channelId: '-1000000000999', messageId: 7, editDate: '1970-01-01T00:00:00.000Z' });
  });

  it.each([
    ['a non-positive id', 0, 'text', 'messageId must be a positive integer'],
    ['a fractional id', 1.5, 'text', 'messageId must be a positive integer'],
    ['empty text', 7, '   ', 'Message text cannot be empty.'],
  ])('rejects %s before calling Telegram', async (_label, id, text, message) => {
    await expect(tc.editTextMessage('@chat', id, text)).rejects.toThrow(message);
    expect(tc.client.editMessage).not.toHaveBeenCalled();
  });
});

describe('deleteMessages', () => {
  let tc;

  beforeEach(() => {
    tc = createMockClient();
  });

  it('dedupes ids, revokes by default and reports the marked chat id', async () => {
    const result = await tc.deleteMessages('@chat', [3, '4', 3]);

    expect(tc.client.deleteMessagesById).toHaveBeenCalledWith(
      { _: 'inputPeerChannel', channelId: 999 },
      [3, 4],
      { revoke: true },
    );
    expect(result).toEqual({ channelId: '-1000000000999', messageIds: [3, 4], revoke: true });
  });

  it('reports Saved Messages by the account\'s own user id, which the archive keys it by', async () => {
    tc.client.resolvePeer.mockResolvedValue({ _: 'inputPeerSelf' });
    tc.client.getMe = vi.fn().mockResolvedValue({ id: 6285406 });

    const result = await tc.deleteMessages('me', [3]);

    expect(result.channelId).toBe('6285406');
    expect(tc.client.getMe).toHaveBeenCalled();
  });

  it('prefers the cached self id over asking Telegram', async () => {
    tc.client.resolvePeer.mockResolvedValue({ _: 'inputPeerSelf' });
    tc.client.getMe = vi.fn();
    tc.client.storage = { self: { getCached: () => ({ userId: 42 }) } };

    const result = await tc.deleteMessages('me', [3]);

    expect(result.channelId).toBe('42');
    expect(tc.client.getMe).not.toHaveBeenCalled();
  });

  it('deletes for this account only with revoke: false', async () => {
    await tc.deleteMessages('@chat', [3], { revoke: false });
    expect(tc.client.deleteMessagesById).toHaveBeenCalledWith(expect.anything(), [3], { revoke: false });
  });

  it.each([
    ['no ids', []],
    ['a non-positive id', [3, -1]],
    ['a non-numeric id', ['abc']],
  ])('rejects %s before calling Telegram', async (_label, ids) => {
    await expect(tc.deleteMessages('@chat', ids)).rejects.toThrow('messageIds must be positive integers');
    expect(tc.client.deleteMessagesById).not.toHaveBeenCalled();
  });
});
