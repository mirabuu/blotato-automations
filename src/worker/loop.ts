/**
 * The scheduling mechanics, and nothing about the domain: given "for queue X,
 * call this function", call it whenever X may have work, forever. Read once;
 * `worker.ts` says what the queues are.
 *
 * Three words, each for one thing. A *queue* is a name with work behind it: it
 * is LISTENed to, polled, and served one batch per round while it has work;
 * to this file a queue is just a string key. A *signal* is one NOTIFY
 * arriving on a LISTENed name: a signal on a queue marks the queue for the next
 * round, and a *bare signal* (`onSignal`, e.g. `automations`) is a name with no
 * queue behind it, whose handler runs once per NOTIFY and which is never polled
 * or served. The Postgres *channel* (`q_outbox_dm`) is the string LISTEN and
 * NOTIFY actually use; only db/notify.ts sees it, and this file never does.
 *
 * Four mechanisms:
 *   - a signal marks its queue (fast path);
 *   - when the loop is idle, a poll every `pollMs` marks every queue (safety net: a missed NOTIFY
 *     costs at most one poll);
 *   - when the loop is busy, every `fullCheckEveryRounds` rounds marks every queue, so a queue
 *     whose work came due without a signal (a timer, a retry after backoff, the end of a pause)
 *     is still looked at while another queue keeps the loop from going idle;
 *   - each round serves one batch from every marked queue, in turn; a queue that
 *     found work stays marked for the next round, one that found nothing drops off
 *     until a signal or the poll marks it again. So a queue that never empties
 *     gets one batch per round like the others and cannot keep them waiting.
 * Plus periodic tasks (the stuck-run sweep, the release of dead workers' batch slots), each run when its interval
 * has passed.
 */
import { listen } from "../db/notify.js";
import type { Logger } from "../log.js";

/** Serve one batch. Returns how much work was found; 0 means "nothing due here right now, move on". */
export type ServeOneBatch = () => Promise<number>;

type LoopOptions = {
  /** LISTEN needs a connection of its own. */
  connectionString: string;
  /** Queue → how to serve one batch of it. Queues are LISTENed to, polled, and served one batch per round. */
  serveByQueue: Readonly<Record<string, ServeOneBatch>>;
  /** Bare signals: LISTEN names with no queue behind them. The handler runs once per NOTIFY; never polled or served. */
  onSignal?: Readonly<Record<string, () => void>>;
  /** Run every `everyMs`, between rounds. */
  periodicTasks?: ReadonlyArray<{ name: string; everyMs: number; execute: () => Promise<void> }>;
  pollMs: number;
  /** While busy, mark every queue once per this many rounds. Default 100. */
  fullCheckEveryRounds?: number;
  /** How to LISTEN; defaults to Postgres (db/notify.ts). A test passes a stand-in to run the loop without a database. */
  listen?: typeof listen;
  log: Logger;
};

/**
 * Start the loop. Returns a stop function: stops claiming, lets the batch in
 * flight finish, closes the LISTEN connection.
 */
export const startLoop = async (options: LoopOptions): Promise<() => Promise<void>> => {
  const { serveByQueue, log, pollMs } = options;
  const fullCheckEveryRounds = options.fullCheckEveryRounds ?? 100;
  const queues = Object.keys(serveByQueue);
  const onSignal = options.onSignal ?? {};

  let stopped = false;
  const queuesToCheck = new QueuesToCheck();
  queuesToCheck.markAll(queues); // look everywhere once at startup

  const stopListening = await (options.listen ?? listen)(options.connectionString, [...queues, ...Object.keys(onSignal)], (name) => {
    // `name` is a queue or a bare signal; notify.ts has already translated the Postgres channel back.
    if (name in onSignal) onSignal[name]!();
    else if (name in serveByQueue) queuesToCheck.mark(name);
  }, {
    log,
    // Back after a lost connection: every signal sent meanwhile was missed, so act as if each had arrived.
    onReconnect: () => {
      for (const handler of Object.values(onSignal)) handler();
      for (const queue of queues) queuesToCheck.mark(queue);
    },
  });

  /** One batch of one queue. A failure is logged and counts as "nothing found": the poll looks again. */
  const serveOneBatchSafely = async (queue: string): Promise<number> => {
    try {
      return await serveByQueue[queue]!();
    } catch (error) {
      log.error({ queue, err: String(error) }, "serving the queue failed");
      return 0;
    }
  };

  /**
   * One round: one batch from each queue to check, in turn. A queue that found
   * work may have more, so it goes back on the list for the next round; a queue
   * that found nothing is left off until a signal or the poll marks it.
   * Returns how much work the round served.
   */
  const serveOneRound = async (): Promise<number> => {
    let served = 0;
    for (const queue of queuesToCheck.take()) {
      if (stopped) break;
      const found = await serveOneBatchSafely(queue);
      if (found > 0) queuesToCheck.mark(queue);
      served += found;
    }
    return served;
  };

  const lastRunAt = new Map<string, number>();
  const runPeriodicIfDue = async (): Promise<void> => {
    for (const task of options.periodicTasks ?? []) {
      if (Date.now() - (lastRunAt.get(task.name) ?? 0) < task.everyMs) continue;
      lastRunAt.set(task.name, Date.now());
      try {
        await task.execute();
      } catch (error) {
        log.error({ task: task.name, err: String(error) }, "periodic task failed");
      }
    }
  };

  const loop = (async () => {
    let roundsSinceFullCheck = 0;
    while (!stopped) {
      // Busy for a while: look at every queue once, not only the ones that keep finding work.
      if (roundsSinceFullCheck >= fullCheckEveryRounds) {
        queuesToCheck.markAll(queues);
        roundsSinceFullCheck = 0;
      }

      const served = await serveOneRound();
      roundsSinceFullCheck += 1;
      await runPeriodicIfDue();

      if (served === 0 && !stopped) {
        // Nothing anywhere: sleep until a NOTIFY arrives or the poll interval passes, then look at every queue once.
        // A signal that arrived during the round has already marked its queue: no sleep then.
        await queuesToCheck.sleepUntilSignal(pollMs);
        queuesToCheck.markAll(queues);
        roundsSinceFullCheck = 0;
      }
    }
  })();

  return async () => {
    stopped = true;
    queuesToCheck.endSleep();
    await loop;
    await stopListening();
  };
};

/**
 * The queues to look at on the next round, whatever marked them: a signal (NOTIFY
 * from the transaction that inserted work) or the poll (every queue, once per
 * `pollMs`). Plus the sleep between rounds, which a signal cuts short.
 */
class QueuesToCheck {
  private readonly queues = new Set<string>();
  private endCurrentSleep: (() => void) | undefined;

  mark(queue: string): void {
    this.queues.add(queue);
    this.endSleep();
  }

  markAll(queues: readonly string[]): void {
    for (const queue of queues) this.queues.add(queue);
  }

  /** Hand over the marked queues and start a fresh list. */
  take(): string[] {
    const list = [...this.queues];
    this.queues.clear();
    return list;
  }

  /** Resolves when `mark` or `endSleep` is called, or after `ms`; at once if a queue is already marked. */
  sleepUntilSignal(ms: number): Promise<void> {
    if (this.queues.size > 0) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const timer = setTimeout(finish, ms);
      this.endCurrentSleep = finish;
      function finish() {
        clearTimeout(timer);
        resolve();
      }
    }).then(() => {
      this.endCurrentSleep = undefined;
    });
  }

  endSleep(): void {
    this.endCurrentSleep?.();
  }
}
