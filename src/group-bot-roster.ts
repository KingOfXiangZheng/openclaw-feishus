/**
 * Group bot roster — tracks which bots are present in each group.
 *
 * When a bot receives an event in a group, it registers itself here.
 * This builds a runtime map of chatId → Set<accountId>, allowing any
 * bot to discover what other bots are in the same group.
 *
 * Combined with the accounts config (which has name/specialty), this
 * gives each bot full awareness of its peers.
 */

import type { ClawdbotConfig } from "openclaw/plugin-sdk/feishu";

// chatId → Set<accountId>
const roster = new Map<string, Set<string>>();

/** Register a bot as present in a group. */
export function registerBotInGroup(chatId: string, accountId: string): void {
  let bots = roster.get(chatId);
  if (!bots) {
    bots = new Set();
    roster.set(chatId, bots);
  }
  bots.add(accountId);
}

/** Get all accountIds known to be in a group. */
export function getBotsInGroup(chatId: string): string[] {
  const bots = roster.get(chatId);
  return bots ? [...bots] : [];
}

export type BotInfo = {
  accountId: string;
  name?: string;
  specialty?: string;
};

/**
 * Get bot info for all bots in a group, resolved from config.
 * Optionally exclude a specific accountId (e.g. the current bot itself).
 */
export function getGroupBotInfos(params: {
  chatId: string;
  cfg: ClawdbotConfig;
  excludeAccountId?: string;
}): BotInfo[] {
  const { chatId, cfg, excludeAccountId } = params;
  const accountIds = getBotsInGroup(chatId);
  const accountsCfg = (cfg.channels?.feishu as Record<string, unknown>)?.accounts as
    | Record<string, { name?: string; specialty?: string } | undefined>
    | undefined;

  const infos: BotInfo[] = [];
  for (const aid of accountIds) {
    if (excludeAccountId && aid === excludeAccountId) continue;
    const acfg = accountsCfg?.[aid];
    infos.push({
      accountId: aid,
      name: typeof acfg?.name === "string" ? acfg.name.trim() || undefined : undefined,
      specialty: typeof acfg?.specialty === "string" ? acfg.specialty.trim() || undefined : undefined,
    });
  }
  return infos;
}

/**
 * Format a summary of peer bots for inclusion in agent context.
 * Returns empty string if no peers found.
 */
export function formatGroupBotRoster(params: {
  chatId: string;
  cfg: ClawdbotConfig;
  excludeAccountId?: string;
}): string {
  const peers = getGroupBotInfos(params);
  if (peers.length === 0) return "";

  const lines = peers.map((b) => {
    const parts = [b.name ?? b.accountId];
    if (b.specialty) parts.push(`(${b.specialty})`);
    return `- ${parts.join(" ")}`;
  });

  return `[群内其他机器人]\n${lines.join("\n")}\n[/群内其他机器人]`;
}
