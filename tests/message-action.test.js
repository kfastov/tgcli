import { describe, expect, it } from 'vitest';

import { formatMessageAction, summarizeMessageAction } from '../core/message-action.js';
import { formatLiveMessage } from '../core/operations.js';

describe('summarizeMessageAction', () => {
  it('returns null for regular messages', () => {
    expect(summarizeMessageAction(null)).toBeNull();
    expect(summarizeMessageAction(undefined)).toBeNull();
    expect(summarizeMessageAction({})).toBeNull();
  });

  it('summarizes a finished outgoing call', () => {
    const action = {
      type: 'call',
      id: { high: 1, low: 2, toString: () => '4294967298' },
      isVideo: false,
      duration: 312,
      reason: { _: 'phoneCallDiscardReasonHangup' },
    };
    expect(summarizeMessageAction(action, { isOutgoing: true })).toEqual({
      type: 'call',
      direction: 'outgoing',
      isVideo: false,
      duration: 312,
      reason: 'hangup',
    });
  });

  it('summarizes a missed incoming video call', () => {
    const action = {
      type: 'call',
      isVideo: true,
      duration: 0,
      reason: { _: 'phoneCallDiscardReasonMissed' },
    };
    expect(summarizeMessageAction(action, { isOutgoing: false })).toEqual({
      type: 'call',
      direction: 'incoming',
      isVideo: true,
      duration: 0,
      reason: 'missed',
    });
  });

  it('leaves direction null when it is unknown', () => {
    const summary = summarizeMessageAction({ type: 'call', duration: 5 });
    expect(summary.direction).toBeNull();
    expect(summary.reason).toBeNull();
  });

  it('keeps plain fields of other actions and drops raw TL data', () => {
    const action = {
      type: 'title_changed',
      title: 'New title',
      raw: { _: 'messageActionChatEditTitle', title: 'New title' },
    };
    expect(summarizeMessageAction(action)).toEqual({ type: 'title_changed', title: 'New title' });
  });

  it('converts bigints and peers to strings', () => {
    const action = {
      type: 'users_added',
      users: [{ id: 42, type: 'user', displayName: 'Someone' }],
      count: 10n,
    };
    expect(summarizeMessageAction(action)).toEqual({
      type: 'users_added',
      users: ['42'],
      count: '10',
    });
  });
});

describe('formatMessageAction', () => {
  it('renders calls with duration and non-hangup reasons', () => {
    expect(formatMessageAction({ type: 'call', direction: 'outgoing', isVideo: false, duration: 312, reason: 'hangup' }))
      .toBe('[outgoing call, 5m 12s]');
    expect(formatMessageAction({ type: 'call', direction: 'incoming', isVideo: true, duration: 0, reason: 'missed' }))
      .toBe('[incoming video call, missed]');
  });

  it('renders other actions by type and nothing for regular messages', () => {
    expect(formatMessageAction({ type: 'pinned' })).toBe('[pinned]');
    expect(formatMessageAction(null)).toBe('');
  });
});

describe('formatLiveMessage action field', () => {
  const live = {
    id: 7,
    date: 1_700_000_000,
    text: '',
    from_id: '1',
    media: null,
    action: { type: 'call', direction: 'incoming', isVideo: false, duration: 60, reason: 'hangup' },
  };

  it('omits action by default', () => {
    expect(formatLiveMessage(live, { channelId: '1' })).not.toHaveProperty('action');
  });

  it('includes action when includeService is set', () => {
    expect(formatLiveMessage(live, { channelId: '1', includeService: true }).action).toEqual(live.action);
  });

  it('sets action to null for regular messages when includeService is set', () => {
    const regular = { ...live, text: 'hi', action: undefined };
    expect(formatLiveMessage(regular, { channelId: '1', includeService: true }).action).toBeNull();
  });
});
