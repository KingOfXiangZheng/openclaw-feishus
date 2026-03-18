import { existsSync, mkdirSync } from "node:fs";
import { appendFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";

export type ChatHistoryEntry = {
  messageId: string;
  timestamp: string;
  content: string;
  senderId: string;
  senderName?: string;
  senderType: "human" | "bot";
  chatId: string;
  chatType: string;
  contentType: string;
};

const DEFAULT_HISTORY_DIR = join(homedir(), ".openclaw", "feishu-group-history");

let historyDir = DEFAULT_HISTORY_DIR;

export function setChatHistoryDir(dir: string): void {
  historyDir = dir;
}

export function getChatHistoryDir(): string {
  return historyDir;
}

function ensureDir(dir: string): void {
  if (!existsSync(dir)) {
    mkdirSync(dir, { recursive: true });
  }
}

function formatEntry(entry: ChatHistoryEntry): string {
  return JSON.stringify(entry) + "\n";
}

/**
 * Append a message entry to the chat history file for the given group.
 * File path: {historyDir}/{chatId}.jsonl
 */
export async function appendChatHistory(entry: ChatHistoryEntry): Promise<void> {
  ensureDir(historyDir);
  const filePath = join(historyDir, `${entry.chatId}.jsonl`);
  await appendFile(filePath, formatEntry(entry), "utf-8");
}
