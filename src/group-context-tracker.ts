/**
 * Per-bot group context tracker.
 *
 * Each bot (accountId) in each group (chatId) maintains a cursor — the
 * timestamp of the last message it has consumed. When the bot is about to
 * handle a new message, this module reads the on-disk chat history (.jsonl)
 * from that cursor forward, filters out the bot's own messages, and returns
 * the remaining entries as context so the bot knows what happened in the
 * group while it wasn't being addressed.
 *
 * Cursors are persisted to ~/.openclaw/feishu-group-history/.cursors.json
 * so they survive process restarts.
 */

import { createReadStream, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";
import { getChatHistoryDir, type ChatHistoryEntry } from "./chat-history-logger.js";

// --- Persistent cursor storage ---

// In-memory cache: Map<"chatId:accountId", ISO timestamp string>
const cursors = new Map<string, string>();
let loaded = false;
let dirty = false;
let flushTimer: ReturnType<typeof setTimeout> | undefined;

/** Debounce interval for writing cursors to disk. */
const FLUSH_DELAY_MS = 2_000;

function cursorKey(chatId: string, accountId: string): string {
  return `${chatId}:${accountId}`;
}

function cursorsFilePath(): string {
  return join(getChatHistoryDir(), ".cursors.json");
}

/** Load cursors from disk into memory (once). */
function ensureLoaded(): void {
  if (loaded) return;
  loaded = true;
  const fp = cursorsFilePath();
  if (!existsSync(fp)) return;
  try {
    const raw = readFileSync(fp, "utf-8");
    const obj = JSON.parse(raw) as Record<string, string>;
    for (const [k, v] of Object.entries(obj)) {
      if (typeof v === "string") cursors.set(k, v);
    }
  } catch {
    // Corrupted file — start fresh
  }
}

/** Schedule a debounced write of cursors to disk. */
function schedulePersist(): void {
  dirty = true;
  if (flushTimer) return;
  flushTimer = setTimeout(() => {
    flushTimer = undefined;
    if (!dirty) return;
    dirty = false;
    const fp = cursorsFilePath();
    const dir = getChatHistoryDir();
    if (!existsSync(dir)) mkdirSync(dir, { recursive: true });
    const obj: Record<string, string> = {};
    for (const [k, v] of cursors) obj[k] = v;
    try {
      writeFileSync(fp, JSON.stringify(obj, null, 2) + "\n", "utf-8");
    } catch {
      // Best-effort persistence
    }
  }, FLUSH_DELAY_MS);
}

/** Get the current cursor for a bot in a group. */
export function getCursor(chatId: string, accountId: string): string | undefined {
  ensureLoaded();
  return cursors.get(cursorKey(chatId, accountId));
}

/** Set cursor and persist to disk. */
export function setCursor(chatId: string, accountId: string, timestamp: string): void {
  ensureLoaded();
  cursors.set(cursorKey(chatId, accountId), timestamp);
  schedulePersist();
}

// --- History reading ---

async function readHistorySince(
  chatId: string,
  since?: string,
): Promise<ChatHistoryEntry[]> {
  const filePath = join(getChatHistoryDir(), `${chatId}.jsonl`);
  if (!existsSync(filePath)) return [];

  const entries: ChatHistoryEntry[] = [];
  const stream = createReadStream(filePath, { encoding: "utf-8" });
  const rl = createInterface({ input: stream, crlfDelay: Infinity });

  try {
    for await (const line of rl) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        const entry = JSON.parse(trimmed) as ChatHistoryEntry;
        if (!since || entry.timestamp > since) {
          entries.push(entry);
        }
      } catch {
        // Skip malformed lines
      }
    }
  } catch {
    // Read error — return what we have
  }

  return entries;
}

// --- Public API ---

export type GroupContextResult = {
  entries: ChatHistoryEntry[];
  contextText: string;
};

/**
 * Build missed-context for a bot in a group.
 *
 * Reads on-disk chat history from the bot's cursor forward, filters out
 * messages sent by this bot, returns them as entries + formatted text.
 */
export async function buildMissedGroupContext(params: {
  chatId: string;
  accountId: string;
  botOpenId?: string;
  /** Map<accountId, displayName> for resolving bot names in history. */
  botNameMap?: Map<string, string>;
  limit?: number;
}): Promise<GroupContextResult> {
  const { chatId, accountId, botOpenId, botNameMap, limit = 50 } = params;
  const since = getCursor(chatId, accountId);

  const allEntries = await readHistorySince(chatId, since);

  // Filter out the bot's own messages.
  // History records bot replies with senderId = accountId (e.g. "cli_xxx"),
  // while botOpenId is the Feishu open_id (e.g. "ou_xxx"). Match both.
  const selfIds = new Set<string>();
  if (accountId) selfIds.add(accountId);
  if (botOpenId) selfIds.add(botOpenId);

  const filtered = allEntries.filter((e) => {
    if (e.senderType === "bot" && selfIds.has(e.senderId)) return false;
    return true;
  });

  const trimmed = filtered.length > limit ? filtered.slice(-limit) : filtered;

  const lines = trimmed.map((e) => {
    let name = e.senderName || e.senderId;
    // Bot history stores accountId as senderName/senderId — resolve to display name
    if (e.senderType === "bot" && botNameMap) {
      name = botNameMap.get(e.senderId) ?? botNameMap.get(e.senderName ?? "") ?? name;
    }
    const tag = e.senderType === "bot" ? "[bot]" : "[user]";
    const ts = e.timestamp ? `[${e.timestamp}] ` : "";
    return `${ts}${name}${tag}: ${e.content}`;
  });

  const contextText =
    lines.length > 0
      ? `[群聊历史记录 (${lines.length}条未读消息, ${trimmed[0].timestamp} ~ ${trimmed[trimmed.length - 1].timestamp})]\n${lines.join("\n")}\n[/群聊历史记录]`
      : "";

  return { entries: trimmed, contextText };
}

/**
 * Advance cursor to the latest entry's timestamp.
 */
export function advanceCursor(
  chatId: string,
  accountId: string,
  entries: ChatHistoryEntry[],
): void {
  if (entries.length === 0) return;
  const latest = entries[entries.length - 1];
  setCursor(chatId, accountId, latest.timestamp);
}

/**
 * Advance cursor to "now". Call after bot finishes its turn.
 */
export function advanceCursorToNow(chatId: string, accountId: string): void {
  setCursor(chatId, accountId, new Date().toISOString());
}
