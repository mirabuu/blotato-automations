import type { Logger } from "../log.js";
import type { ServeOneBatch } from "./loop.js";

/**
 * Up to `limit` batches of one queue in flight at once, in one process.
 *
 * Claims go one after another: two claims at the same instant would skip each other's locked account row, and one
 * would find nothing. The batches then run side by side, and a finished one frees its place for the next claim.
 * Each place has its own lease owner (`worker#n`): the slot release counts live owners per account, and two
 * batches of one account held by this process are two owners.
 *
 * What `serve` tells the loop: how many batches it claimed (new work: serve the other queues, then come back); 0
 * when nothing is due and nothing is in flight; and when every place is taken, or nothing more can be claimed
 * while batches are running, it waits for one of them to end and answers 1, so the loop comes back to refill.
 * `drain` resolves when every batch in flight has ended: a worker stops claiming first, then drains.
 */
export const inFlightBatches = <Batch>(options: {
  limit: number;
  workerId: string;
  claim: (leaseOwner: string) => Promise<Batch | undefined>;
  perform: (batch: Batch) => Promise<unknown>;
  log: Pick<Logger, "error">;
}): { serve: ServeOneBatch; drain: () => Promise<void> } => {
  const { limit, workerId, claim, perform, log } = options;
  const places: Array<Promise<void> | undefined> = Array.from({ length: limit }, () => undefined);
  const busy = (): Array<Promise<void>> => places.filter((place): place is Promise<void> => place !== undefined);

  const serve = async (): Promise<number> => {
    let claimed = 0;
    for (let place = places.indexOf(undefined); place !== -1; place = places.indexOf(undefined)) {
      const batch = await claim(`${workerId}#${place}`);
      if (batch === undefined) break;
      claimed += 1;
      places[place] = perform(batch)
        .catch((error: unknown) => { log.error({ err: String(error) }, "serving a batch failed"); })
        .then(() => { places[place] = undefined; });
    }
    if (claimed > 0) return claimed;
    if (busy().length === 0) return 0;
    await Promise.race(busy());
    return 1;
  };
  return { serve, drain: async () => { await Promise.all(busy()); } };
};
