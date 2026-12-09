// Changing messages that were already sent: editing their text and deleting them.
// mtcute keeps a client's own edits and deletes out of onEditMessage and
// onDeleteMessage (an own delete only reaches the updates manager as a pts update
// without message ids), so these operations update the archive themselves, as
// sends do through archiveSentMessage.

import { defineOperation, field } from './operation.js';
import { chatOption } from './chat-keys.js';
import { formatErrorMessage } from '../send-utils.js';

const PARSE_MODES = ['markdown', 'html', 'none'];

export const messagesEdit = defineOperation({
  name: 'messagesEdit',
  command: 'messages edit',
  summary: 'Edit the text of a message you sent',
  description: 'Edits the text of a message sent by this account and updates its archived copy.',
  annotations: { destructive: true, idempotent: true },
  input: {
    channelId: chatOption(),
    messageId: field.int('ID of the message to edit').flag('--id <msgId>', { help: 'Message id' }),
    text: field.text('New message text').flag('--message <text>', { help: 'New message text', aliases: ['--text <text>'] }),
    parseMode: field.choice(PARSE_MODES, 'Parse mode for the new text').optional()
      .flag('--parse-mode <mode>', { help: 'Parse mode: markdown|html|none' }),
    noPreview: field.bool('Disable the link preview').optional().flag('--no-preview', { help: 'Disable link preview' }),
  },
  refine(args, fail) {
    if (!args.text.trim()) {
      fail('{text} cannot be blank');
    }
  },
  async run(ctx, args) {
    let warning = null;
    // Telegram has already applied the edit when this runs, so a failing archive
    // update becomes a warning rather than an error.
    const onEdited = (message) => {
      try {
        ctx.messageSyncService.archiveEditedMessage(message);
      } catch (error) {
        const reason = formatErrorMessage(error);
        console.error(`[archive] messagesEdit in ${args.channelId}: message ${message?.id} was edited but its archived copy was not updated: ${reason}`);
        warning = `Message edited but its archived copy was not updated: ${reason}`;
      }
    };
    const result = await ctx.telegramClient.editTextMessage(args.channelId, args.messageId, args.text, {
      parseMode: args.parseMode,
      noPreview: args.noPreview,
      onEdited,
    });
    return warning ? { ...result, warning } : result;
  },
  render(payload, { print, warn }) {
    print(`Edited message ${payload.messageId} in ${payload.channelId}.`);
    if (payload.warning) {
      warn(`Warning: ${payload.warning}`);
    }
  },
});

export const messagesDelete = defineOperation({
  name: 'messagesDelete',
  command: 'messages delete',
  summary: 'Delete messages',
  description:
    'Deletes messages and removes them from the archive. Deletes for everyone unless revoke is false, '
    + 'which only applies to private chats and basic groups; channels and supergroups always delete for everyone.',
  annotations: { destructive: true, idempotent: true },
  input: {
    channelId: chatOption(),
    messageIds: field.ints('IDs of the messages to delete')
      .flag('--id <msgId>', { help: 'Message id (repeatable or comma-separated)' }),
    revoke: field.bool('Delete for everyone (false: only for this account, in private chats and basic groups)')
      .default(true)
      .flag('--for-me', { presence: false, help: 'Delete only for yourself (private chats and basic groups)' }),
  },
  refine(args, fail) {
    if (args.messageIds.some((id) => id <= 0)) {
      fail('{messageIds} must be positive integers');
    }
  },
  async run(ctx, args) {
    const result = await ctx.telegramClient.deleteMessages(args.channelId, args.messageIds, { revoke: args.revoke });
    try {
      ctx.messageSyncService.archiveDeletedMessages(result.channelId, result.messageIds);
    } catch (error) {
      const reason = formatErrorMessage(error);
      console.error(`[archive] messagesDelete in ${args.channelId}: messages were deleted but not removed from the archive: ${reason}`);
      return { ...result, warning: `Messages deleted but not removed from the archive: ${reason}` };
    }
    return result;
  },
  render(payload, { print, warn }) {
    const count = payload.messageIds.length;
    print(
      `Deleted ${count} message${count === 1 ? '' : 's'} (${payload.messageIds.join(', ')}) in ${payload.channelId}`
      + `${payload.revoke ? '' : ' for yourself only'}.`,
    );
    if (payload.warning) {
      warn(`Warning: ${payload.warning}`);
    }
  },
});

export const MESSAGE_EDIT_OPERATIONS = [messagesEdit, messagesDelete];
