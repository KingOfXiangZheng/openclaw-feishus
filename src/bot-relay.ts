/**
 * Bot-to-bot relay — when a bot's reply @-mentions another bot in the same
 * group, synthesize an inbound event and enqueue it so the mentioned bot
 * processes the message through the normal group queue.
 */

import type { ClawdbotConfig, RuntimeEnv } from "openclaw/plugin-sdk/feishu";
import type { HistoryEntry } from "openclaw/plugin-sdk/feishu";
import type { FeishuMessageEvent } from "./bot.js";
import { botOpenIds, botNames } from "./monitor.state.js";
import { getGlobalGroupQueue } from "./monitor.account.js";

/**
 * Extract all <at user_id="ou_xxx"> open IDs from a text string.
 */
function extractMentionedOpenIds(text: string): string[] {
  const ids: string[] = [];
  const re = /<at\s+user_id="([^"]+)">/gi;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    if (m[1]) ids.push(m[1]);
  }
  return ids;
}

/**
 * After a bot sends a reply in a group, check if the reply text @-mentions
 * any other bot. If so, enqueue a synthetic event for each mentioned bot.
 */
export function relayBotMentions(params: {
  chatId: string;
  senderAccountId: string;
  text: string;
  messageId?: string;
  cfg: ClawdbotConfig;
  runtime?: RuntimeEnv;
  chatHistories?: Map<string, HistoryEntry[]>;
}): void {
  const { chatId, senderAccountId, text, messageId, cfg, runtime, chatHistories } = params;
  const log = runtime?.log ?? console.log;

  const mentionedOpenIds = extractMentionedOpenIds(text);
  if (mentionedOpenIds.length === 0) return;

  // Build reverse map: openId → accountId
  const openIdToAccount = new Map<string, string>();
  for (const [accountId, openId] of botOpenIds.entries()) {
    if (openId) openIdToAccount.set(openId, accountId);
  }

  // Find which mentioned openIds belong to our bots (excluding the sender)
  const senderOpenId = botOpenIds.get(senderAccountId);
  const targetAccounts: Array<{ accountId: string; openId: string }> = [];

  for (const openId of mentionedOpenIds) {
    const targetAccountId = openIdToAccount.get(openId);
    if (!targetAccountId) continue;
    if (targetAccountId === senderAccountId) continue;
    // Avoid duplicates
    if (targetAccounts.some((t) => t.accountId === targetAccountId)) continue;
    targetAccounts.push({ accountId: targetAccountId, openId });
  }

  if (targetAccounts.length === 0) return;

  const senderName = botNames.get(senderAccountId) ?? senderAccountId;
  log(`feishu[${senderName}]: relay to ${targetAccounts.map((t) => botNames.get(t.accountId) ?? t.accountId).join(", ")}`);

  const groupQueue = getGlobalGroupQueue(log, runtime?.error ?? console.error);

  for (const target of targetAccounts) {
    // Build a synthetic FeishuMessageEvent that looks like the bot sent a group message.
    // parent_id stores the real Feishu message ID so the reply target is valid.
    const syntheticEvent: FeishuMessageEvent = {
      sender: {
        sender_id: {
          open_id: senderOpenId ?? senderAccountId,
          // Store the sender's accountId so the receiver can resolve the
          // display name directly from botNames without a cross-app open_id
          // reverse lookup (open_ids are app-scoped and won't match).
          user_id: senderAccountId,
        },
        sender_type: "app",
      },
      message: {
        message_id: `relay_${messageId ?? Date.now()}_${target.accountId}`,
        parent_id: messageId,
        chat_id: chatId,
        chat_type: "group",
        message_type: "text",
        content: JSON.stringify({ text }),
        create_time: String(Date.now()),
        mentions: [{
          key: `@_user_relay`,
          id: { open_id: target.openId },
          name: botNames.get(target.accountId) ?? target.accountId,
          tenant_key: "",
        }],
      },
    };

    // Use target accountId as merge key — same as normal user messages.
    // This way relay events and pending user messages for the same bot
    // merge together in the queue.
    groupQueue.enqueue(
      chatId,
      {
        event: syntheticEvent,
        accountId: target.accountId,
        cfg,
        runtime,
        chatHistories: chatHistories ?? new Map(),
      },
      target.accountId,
    );
  }
}
