/**
 * Per-group message queue with a dedicated consumer loop.
 *
 * Messages are enqueued immediately on arrival and consumed sequentially
 * by a background loop keyed by chatId. All bots in the same group share
 * one queue, so messages are processed strictly in arrival order regardless
 * of which bot received them.
 *
 * When a new message arrives for a bot (mergeKey) that already has a pending
 * item in the queue, the new event is merged into the existing item instead
 * of creating a separate entry. This prevents one bot from blocking others
 * by occupying multiple queue slots.
 */

export type QueuedMessage<T> = {
  /** All events merged under this queue slot (same mergeKey). */
  events: T[];
  enqueuedAt: number;
  mergeKey?: string;
};

export type GroupMessageQueueOptions<T> = {
  /** Called for each message when it's consumed from the queue. */
  consume: (item: QueuedMessage<T>) => Promise<void>;
  /** Called when a consumer encounters an error. */
  onError?: (chatId: string, err: unknown) => void;
  /** Optional logger. */
  log?: (msg: string) => void;
};

type GroupState<T> = {
  queue: QueuedMessage<T>[];
  consuming: boolean;
  /** Map mergeKey → index in queue for fast lookup. */
  mergeIndex: Map<string, number>;
};

export class GroupMessageQueue<T> {
  private groups = new Map<string, GroupState<T>>();
  private opts: GroupMessageQueueOptions<T>;

  constructor(opts: GroupMessageQueueOptions<T>) {
    this.opts = opts;
  }

  /**
   * Push a message into the group's queue. Starts the consumer if idle.
   *
   * If mergeKey is provided and a pending item with the same key exists,
   * the event is appended to that item's events array instead of creating
   * a new queue entry.
   */
  enqueue(chatId: string, event: T, mergeKey?: string): void {
    let state = this.groups.get(chatId);
    if (!state) {
      state = { queue: [], consuming: false, mergeIndex: new Map() };
      this.groups.set(chatId, state);
    }

    // Try to merge into an existing queue item
    if (mergeKey) {
      const existingIdx = state.mergeIndex.get(mergeKey);
      if (existingIdx !== undefined && existingIdx < state.queue.length) {
        const existing = state.queue[existingIdx];
        if (existing.mergeKey === mergeKey) {
          existing.events.push(event);
          this.opts.log?.(
            `group-queue[${chatId}]: merged into existing slot (key=${mergeKey}, events=${existing.events.length})`,
          );
          return;
        }
      }
    }

    // New queue entry
    const idx = state.queue.length;
    state.queue.push({ events: [event], enqueuedAt: Date.now(), mergeKey });
    if (mergeKey) {
      state.mergeIndex.set(mergeKey, idx);
    }
    this.opts.log?.(`group-queue[${chatId}]: enqueued (key=${mergeKey ?? "none"}, depth=${state.queue.length})`);

    if (!state.consuming) {
      this.startConsumer(chatId, state);
    }
  }

  /** Returns current queue depth for a group. */
  depth(chatId: string): number {
    return this.groups.get(chatId)?.queue.length ?? 0;
  }

  private startConsumer(chatId: string, state: GroupState<T>): void {
    state.consuming = true;
    this.opts.log?.(`group-queue[${chatId}]: consumer started`);
    let seq = 0;

    const loop = async () => {
      while (state.queue.length > 0) {
        seq++;
        const remaining = state.queue.length;
        const item = state.queue.shift()!;
        // Remove merge index entry and shift remaining indices down
        if (item.mergeKey) {
          state.mergeIndex.delete(item.mergeKey);
        }
        for (const [key, idx] of state.mergeIndex) {
          if (idx > 0) state.mergeIndex.set(key, idx - 1);
        }
        const waitMs = Date.now() - item.enqueuedAt;
        this.opts.log?.(
          `group-queue[${chatId}]: consuming #${seq} (waited ${waitMs}ms, events=${item.events.length}, remaining=${remaining - 1})`,
        );
        try {
          const start = Date.now();
          await this.opts.consume(item);
          const elapsed = Date.now() - start;
          this.opts.log?.(
            `group-queue[${chatId}]: finished #${seq} in ${elapsed}ms`,
          );
        } catch (err) {
          this.opts.onError?.(chatId, err);
        }
      }
      state.consuming = false;
      this.opts.log?.(`group-queue[${chatId}]: consumer idle, processed ${seq} message(s)`);
      // Clean up empty groups to avoid memory leak
      if (state.queue.length === 0) {
        this.groups.delete(chatId);
      }
    };

    void loop();
  }
}
