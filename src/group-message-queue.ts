/**
 * Per-group message queue with a dedicated consumer loop.
 *
 * Messages are enqueued immediately on arrival and consumed sequentially
 * by a background loop keyed by chatId. All bots in the same group share
 * one queue, so messages are processed strictly in arrival order regardless
 * of which bot received them.
 */

export type QueuedMessage<T> = {
  event: T;
  enqueuedAt: number;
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
};

export class GroupMessageQueue<T> {
  private groups = new Map<string, GroupState<T>>();
  private opts: GroupMessageQueueOptions<T>;

  constructor(opts: GroupMessageQueueOptions<T>) {
    this.opts = opts;
  }

  /** Push a message into the group's queue. Starts the consumer if idle. */
  enqueue(chatId: string, event: T): void {
    let state = this.groups.get(chatId);
    if (!state) {
      state = { queue: [], consuming: false };
      this.groups.set(chatId, state);
    }
    state.queue.push({ event, enqueuedAt: Date.now() });
    this.opts.log?.(`group-queue[${chatId}]: enqueued, depth=${state.queue.length}`);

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
        const waitMs = Date.now() - item.enqueuedAt;
        this.opts.log?.(
          `group-queue[${chatId}]: consuming #${seq} (waited ${waitMs}ms, remaining=${remaining - 1})`,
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
