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
 * Extract all <at user_id="ou_xxx">Name</at> pairs from a text string.
 */
function extractMentionedBots(text: string): Array<{ openId: string; name: string }> {
  const bots: Array<{ openId: string; name: string }> = [];
  const re = /<at\s+user_id="([^"]+)">([^<]*)<\/at>/gi;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    if (m[1] && m[2]) bots.push({ openId: m[1], name: m[2].trim() });
  }
  return bots;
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

  const mentionedBots = extractMentionedBots(text);
  if (mentionedBots.length === 0) return;

  log(`feishu[relay]: botNames.size=${botNames.size}, botOpenIds.size=${botOpenIds.size}`);
  for (const [id, name] of botNames.entries()) {
    log(`feishu[relay]:   botNames: ${id} → "${name}"`);
  }
  for (const [id, openId] of botOpenIds.entries()) {
    log(`feishu[relay]:   botOpenIds: ${id} → ${openId}`);
  }

  // Build name → accountId maps for matching.
  // open_ids are app-scoped (each Feishu app sees different open_ids for the
  // same entity), so we primarily match by display name.
  // We collect both the runtime botNames and config-level names for robustness.
  const nameToAccount = new Map<string, string>();
  const allBotNames = new Map<string, string[]>(); // accountId → [name variants]
  for (const [accountId, name] of botNames.entries()) {
    if (name) {
      nameToAccount.set(name.toLowerCase(), accountId);
      const variants = allBotNames.get(accountId) ?? [];
      variants.push(name.toLowerCase());
      allBotNames.set(accountId, variants);
    }
  }

  // Also try open_id reverse map as fallback
  const openIdToAccount = new Map<string, string>();
  for (const [accountId, openId] of botOpenIds.entries()) {
    if (openId) openIdToAccount.set(openId, accountId);
  }

  const resolveAccountByMention = (mentioned: { openId: string; name: string }): string | undefined => {
    const mentionName = mentioned.name.toLowerCase();
    // 1. Exact name match
    const exact = nameToAccount.get(mentionName);
    if (exact) {
      log(`feishu[relay]: matched "${mentioned.name}" → ${exact} (exact name)`);
      return exact;
    }
    // 2. Contains match: mention name contains bot name or vice versa
    for (const [accountId, variants] of allBotNames.entries()) {
      for (const variant of variants) {
        if (mentionName.includes(variant) || variant.includes(mentionName)) {
          log(`feishu[relay]: matched "${mentioned.name}" → ${accountId} (contains: "${variant}")`);
          return accountId;
        }
      }
    }
    // 3. open_id fallback (works when sender and target share the same app)
    const byOpenId = openIdToAccount.get(mentioned.openId);
    if (byOpenId) {
      log(`feishu[relay]: matched "${mentioned.name}" (${mentioned.openId}) → ${byOpenId} (open_id fallback)`);
    } else {
      log(`feishu[relay]: no match for "${mentioned.name}" (${mentioned.openId}), known names: ${[...nameToAccount.keys()].join(", ")}`);
    }
    return byOpenId;
  };

  // Find which mentioned names belong to our bots (excluding the sender)
  const senderOpenId = botOpenIds.get(senderAccountId);
  const targetAccounts: Array<{ accountId: string; openId: string }> = [];

  for (const mentioned of mentionedBots) {
    const targetAccountId = resolveAccountByMention(mentioned);
    if (!targetAccountId) continue;
    if (targetAccountId === senderAccountId) continue;
    // Avoid duplicates
    if (targetAccounts.some((t) => t.accountId === targetAccountId)) continue;
    const targetOwnOpenId = botOpenIds.get(targetAccountId) ?? mentioned.openId;
    targetAccounts.push({ accountId: targetAccountId, openId: targetOwnOpenId });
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
