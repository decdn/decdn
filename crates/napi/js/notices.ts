// What a download or a reader tells the package, as warnings of the process.

import type * as addon from "./native.js";

/**
 * Warns the process of each notice of `what`, such as "the download of
 * decdn:…". A pool of the key that is replaced has the code `POOL_REPLACED`:
 * the closed pool may still hold USDC to reclaim. A fault that does not end
 * `what` by itself has no code: `what` can still fail later, as its result
 * says.
 */
export function notices(what: string): (notice: addon.Notice) => void {
  return (notice) => {
    switch (notice.type) {
      case "PoolReplaced":
        process.emitWarning(
          `${what} replaced pool ${notice.closed} of its key, which no longer takes deposits, with pool ${notice.opened}`,
          {
            type: "DecdnWarning",
            code: "POOL_REPLACED",
            detail: `pool ${notice.closed} may still hold USDC to reclaim once its dispute window ends`,
          },
        );
        break;
      case "Warning":
        process.emitWarning(`${what} met a fault: ${notice.message}`, {
          type: "DecdnWarning",
        });
        break;
      default: {
        // An addon of another version can tell more. A throw here would end
        // the process.
        const unknown: never = notice;
        process.emitWarning(`${what} tells ${JSON.stringify(unknown)}`, {
          type: "DecdnWarning",
        });
      }
    }
  };
}
