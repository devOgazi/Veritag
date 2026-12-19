import { rpc } from "@stellar/stellar-sdk";
import {
  decodeContractEvent,
  type ContractKind,
  type RawSorobanEvent,
} from "./decoder.js";
import type { IndexerWriter } from "./writer.js";

export interface EventPageResponse {
  latestLedger: number;
  cursor: string;
  events: RawSorobanEvent[];
}

export interface SorobanEventsProvider {
  fetchEvents(params: {
    contractId?: string;
    contractIds?: string[];
    cursor?: string;
    startLedger?: number;
    limit?: number;
  }): Promise<EventPageResponse>;
}

export class RpcEventsProvider implements SorobanEventsProvider {
  private readonly server: rpc.Server;

  constructor(rpcUrl: string) {
    this.server = new rpc.Server(rpcUrl, { allowHttp: rpcUrl.startsWith("http://") });
  }

  async fetchEvents(params: {
    contractId?: string;
    contractIds?: string[];
    cursor?: string;
    startLedger?: number;
    limit?: number;
  }): Promise<EventPageResponse> {
    const ids =
      params.contractIds && params.contractIds.length > 0
        ? params.contractIds
        : params.contractId
          ? [params.contractId]
          : [];
    const limit = params.limit ?? 100;
    const filters: rpc.Api.EventFilter[] = [{ type: "contract", contractIds: ids }];
    let requestParams: rpc.Server.GetEventsRequest;
    if (params.cursor) {
      requestParams = { cursor: params.cursor, filters, limit };
    } else if (params.startLedger !== undefined) {
      requestParams = { startLedger: params.startLedger, filters, limit };
    } else {
      const latest = await this.server.getLatestLedger();
      requestParams = {
        startLedger: Math.max(1, latest.sequence - 1000),
        filters,
        limit,
      };
    }

    const res = await this.server.getEvents(requestParams);
    const events: RawSorobanEvent[] = res.events.map((ev) => ({
      id: ev.id,
      ledger: ev.ledger,
      txHash: ev.txHash,
      ...(ev.contractId ? { contractId: String(ev.contractId) } : {}),
      ledgerClosedAt: ev.ledgerClosedAt,
      topic: ev.topic,
      value: ev.value,
    }));

    return {
      latestLedger: res.latestLedger,
      cursor: res.cursor ?? events[events.length - 1]?.id ?? params.cursor ?? "",
      events,
    };
  }
}

export interface LedgerGap {
  fromLedger: number;
  toLedger: number;
  reason: string;
}

export function isCursorOrRetentionError(err: unknown): boolean {
  const msg = (err instanceof Error ? err.message : String(err)).toLowerCase();
  if (
    msg.includes("cursor") &&
    (msg.includes("expir") ||
      msg.includes("invalid") ||
      msg.includes("not found") ||
      msg.includes("retention") ||
      msg.includes("old") ||
      msg.includes("range"))
  ) {
    return true;
  }
  if (
    msg.includes("retention") ||
    msg.includes("out of range") ||
    msg.includes("too old") ||
    msg.includes("startledger") ||
    msg.includes("start_ledger") ||
    msg.includes("start ledger")
  ) {
    return true;
  }
  return false;
}

export interface IndexerPollerOptions {
  contractId?: string;
  contractIds?: string[];
  contractKinds?: Record<string, ContractKind> | ReadonlyMap<string, ContractKind>;
  provider: SorobanEventsProvider;
  writer: IndexerWriter;
  confirmationLedgers?: number;
  batchLimit?: number;
  onLedgerGap?: (gap: LedgerGap) => void | Promise<void>;
}

export interface IndexerHealthStatus {
  status: "healthy" | "lagging";
  lag: number;
  latestLedger: number | null;
  currentLedger: number;
}

export class IndexerPoller {
  private readonly watchedContracts: Set<string>;
  private readonly contractKinds: Map<string, ContractKind>;
  private readonly provider: SorobanEventsProvider;
  private readonly writer: IndexerWriter;
  private readonly confirmationLedgers: number;
  private readonly batchLimit: number;
  private readonly onLedgerGap?: (gap: LedgerGap) => void | Promise<void>;
  private readonly unfinalizedByLedger = new Map<number, Map<string, string>>();
  private latestNetworkLedger: number | null = null;
  private currentLedger = 0;
  private lastPollError: string | null = null;

  constructor(options: IndexerPollerOptions) {
    const initialIds =
      options.contractIds && options.contractIds.length > 0
        ? options.contractIds
        : options.contractId
          ? [options.contractId]
          : [];
    this.watchedContracts = new Set(initialIds.filter(Boolean));
    this.contractKinds =
      options.contractKinds instanceof Map
        ? new Map(options.contractKinds)
        : new Map(Object.entries(options.contractKinds ?? {}));
    this.provider = options.provider;
    this.writer = options.writer;
    this.confirmationLedgers = options.confirmationLedgers ?? 2;
    this.batchLimit = options.batchLimit ?? 100;
    this.onLedgerGap = options.onLedgerGap;
  }

  getWatchedContractIds(): string[] {
    return Array.from(this.watchedContracts);
  }

  addWatchedContractId(contractId: string, kind?: ContractKind): void {
    if (!contractId) return;
    this.watchedContracts.add(contractId);
    if (kind) {
      this.contractKinds.set(contractId, kind);
    }
  }

  /**
   * Returns current ledger ingestion lag and container health status.
   */
  getHealthStatus(maxAllowedLag = 50): IndexerHealthStatus {
    const lag =
      this.latestNetworkLedger === null
        ? 0
        : Math.max(0, this.latestNetworkLedger - this.currentLedger);
    const lagging = this.lastPollError !== null || lag > maxAllowedLag;
    return {
      status: lagging ? "lagging" : "healthy",
      lag,
      latestLedger: this.latestNetworkLedger,
      currentLedger: this.currentLedger,
    };
  }

  private async fetchWithRetentionRecovery(
    contractIds: string[],
    cursor?: string,
    startLedger?: number,
  ): Promise<{ page: EventPageResponse; usedStartLedger?: number }> {
    try {
      const page = await this.provider.fetchEvents({
        contractId: contractIds[0],
        contractIds,
        cursor: cursor || undefined,
        startLedger: cursor ? undefined : startLedger,
        limit: this.batchLimit,
      });
      return { page, usedStartLedger: cursor ? undefined : startLedger };
    } catch (err) {
      if (!isCursorOrRetentionError(err)) {
        throw err;
      }

      if (cursor && startLedger !== undefined) {
        try {
          const fallbackPage = await this.provider.fetchEvents({
            contractId: contractIds[0],
            contractIds,
            startLedger,
            limit: this.batchLimit,
          });
          return { page: fallbackPage, usedStartLedger: startLedger };
        } catch (fallbackErr) {
          if (!isCursorOrRetentionError(fallbackErr)) {
            throw fallbackErr;
          }
        }
      }

      const recoveredPage = await this.provider.fetchEvents({
        contractId: contractIds[0],
        contractIds,
        limit: this.batchLimit,
      });
      if (this.onLedgerGap && startLedger !== undefined) {
        const resumedLedger = recoveredPage.events[0]?.ledger ?? recoveredPage.latestLedger;
        const toLedger = Math.max(startLedger, resumedLedger - 1);
        await this.onLedgerGap({
          fromLedger: startLedger,
          toLedger,
          reason: err instanceof Error ? err.message : String(err),
        });
      }
      return { page: recoveredPage, usedStartLedger: undefined };
    }
  }

  private detectReorgLedger(
    pages: EventPageResponse[],
    usedStartLedger?: number,
  ): number | null {
    if (this.unfinalizedByLedger.size === 0 || pages.length === 0) {
      return null;
    }

    const latestPage = pages[pages.length - 1]!;
    if (
      this.latestNetworkLedger !== null &&
      latestPage.latestLedger < this.latestNetworkLedger
    ) {
      return latestPage.latestLedger;
    }

    const allEvents = pages.flatMap((p) => p.events);
    const eventsByLedger = new Map<number, Map<string, string>>();
    let minPageLedger = Infinity;
    let maxPageLedger = -Infinity;

    for (const ev of allEvents) {
      minPageLedger = Math.min(minPageLedger, ev.ledger);
      maxPageLedger = Math.max(maxPageLedger, ev.ledger);
      let map = eventsByLedger.get(ev.ledger);
      if (!map) {
        map = new Map();
        eventsByLedger.set(ev.ledger, map);
      }
      map.set(ev.id, ev.txHash);
    }

    let earliestDivergence: number | null = null;
    const checkStart = usedStartLedger ?? minPageLedger;

    for (const [ledger, expected] of this.unfinalizedByLedger.entries()) {
      const seen = eventsByLedger.get(ledger);
      if (usedStartLedger !== undefined && ledger >= usedStartLedger && ledger <= latestPage.latestLedger) {
        if (!seen) {
          earliestDivergence =
            earliestDivergence === null ? ledger : Math.min(earliestDivergence, ledger);
          continue;
        }
      } else if (!seen) {
        continue;
      }

      if (ledger < checkStart) continue;

      for (const [evId, expectedHash] of expected.entries()) {
        const actualHash = seen.get(evId);
        const canDetectMissing = usedStartLedger !== undefined || ledger > minPageLedger;
        if (actualHash === undefined) {
          if (canDetectMissing) {
            earliestDivergence =
              earliestDivergence === null ? ledger : Math.min(earliestDivergence, ledger);
            break;
          }
        } else if (actualHash !== expectedHash) {
          earliestDivergence =
            earliestDivergence === null ? ledger : Math.min(earliestDivergence, ledger);
          break;
        }
      }
    }

    return earliestDivergence;
  }

  private recordUnfinalizedEvent(ev: RawSorobanEvent, confirmedCutoff: number): void {
    if (ev.ledger <= confirmedCutoff) return;
    let map = this.unfinalizedByLedger.get(ev.ledger);
    if (!map) {
      map = new Map();
      this.unfinalizedByLedger.set(ev.ledger, map);
    }
    map.set(ev.id, ev.txHash);
  }

  private pruneFinalizedTracking(confirmedCutoff: number): void {
    for (const ledger of this.unfinalizedByLedger.keys()) {
      if (ledger <= confirmedCutoff) {
        this.unfinalizedByLedger.delete(ledger);
      }
    }
  }

  private async drainPages(
    contractIds: string[],
    initialCursor?: string,
    initialStartLedger?: number,
  ): Promise<{ pages: EventPageResponse[]; usedStartLedger?: number }> {
    const first = await this.fetchWithRetentionRecovery(
      contractIds,
      initialCursor,
      initialStartLedger,
    );
    const pages: EventPageResponse[] = [first.page];
    let current = first.page;
    let prevCursor = initialCursor;

    while (
      current.events.length === this.batchLimit &&
      current.cursor &&
      current.cursor !== prevCursor
    ) {
      prevCursor = current.cursor;
      current = await this.provider.fetchEvents({
        contractId: contractIds[0],
        contractIds,
        cursor: current.cursor,
        limit: this.batchLimit,
      });
      pages.push(current);
    }

    return { pages, usedStartLedger: first.usedStartLedger };
  }

  /**
   * Executes one idempotent poll cycle, decoding events, updating database projections,
   * detecting unfinalized reorgs, advancing the saved cursor, and promoting confirmed events to finalized.
   */
  async pollOnce(): Promise<{ fetched: number; applied: number; finalized: number }> {
    try {
      const cursorState = await this.writer.getCursor();
      this.currentLedger = cursorState.lastLedger;

      const contractIds = this.getWatchedContractIds();
      const initialStart = Math.max(1, cursorState.lastLedger);
      let { pages, usedStartLedger } = await this.drainPages(
        contractIds,
        cursorState.lastCursor || undefined,
        initialStart,
      );

      const reorgLedger = this.detectReorgLedger(pages, usedStartLedger);
      if (reorgLedger !== null) {
        await this.writer.rollbackUnfinalizedFrom(reorgLedger);
        for (const ledger of this.unfinalizedByLedger.keys()) {
          if (ledger >= reorgLedger) {
            this.unfinalizedByLedger.delete(ledger);
          }
        }
        if (usedStartLedger === undefined || usedStartLedger > reorgLedger) {
          const refetched = await this.drainPages(contractIds, undefined, reorgLedger);
          pages = refetched.pages;
          usedStartLedger = refetched.usedStartLedger;
        }
      }

      const lastPage = pages[pages.length - 1]!;
      this.latestNetworkLedger = lastPage.latestLedger;
      const confirmedCutoff = lastPage.latestLedger - this.confirmationLedgers;
      let totalFetched = 0;
      let appliedCount = 0;
      let highestLedger = reorgLedger !== null ? reorgLedger - 1 : cursorState.lastLedger;

      for (const page of pages) {
        for (const rawEv of page.events) {
          totalFetched++;
          highestLedger = Math.max(highestLedger, rawEv.ledger);
          this.recordUnfinalizedEvent(rawEv, confirmedCutoff);

          const decoded = decodeContractEvent(rawEv, this.contractKinds);
          if (!decoded) continue;

          if (decoded.type === "account_deployed") {
            this.addWatchedContractId(decoded.account, "passkey_account");
          }

          const isFinalized = decoded.ledger <= confirmedCutoff;
          const { applied } = await this.writer.applyEvent(decoded, isFinalized);
          if (applied) {
            appliedCount++;
          }
        }
      }

      const newlyFinalized = await this.writer.finalizeEventsUpTo(confirmedCutoff);
      this.pruneFinalizedTracking(confirmedCutoff);

      const nextLedger = Math.max(highestLedger, lastPage.latestLedger);
      if (totalFetched > 0 || lastPage.cursor || reorgLedger !== null) {
        await this.writer.saveCursor({
          lastLedger: nextLedger,
          lastCursor: lastPage.cursor || cursorState.lastCursor,
        });
      }
      this.currentLedger = nextLedger;
      this.lastPollError = null;

      return {
        fetched: totalFetched,
        applied: appliedCount,
        finalized: newlyFinalized,
      };
    } catch (err) {
      this.lastPollError = err instanceof Error ? err.message : String(err);
      throw err;
    }
  }

  /**
   * Backfills contract events across a historical ledger range `[fromLedger, toLedger]`,
   * paginating by cursor until `toLedger` is reached.
   */
  async backfillRange(
    fromLedger: number,
    toLedger: number,
  ): Promise<{ pages: number; fetched: number; applied: number }> {
    if (fromLedger <= 0 || toLedger < fromLedger) {
      throw new Error("Invalid backfill ledger range");
    }

    let cursor: string | undefined;
    let currentStart = fromLedger;
    let pages = 0;
    let totalFetched = 0;
    let totalApplied = 0;

    while (currentStart <= toLedger) {
      const contractIds = this.getWatchedContractIds();
      const page = await this.provider.fetchEvents({
        contractId: contractIds[0],
        contractIds,
        cursor,
        startLedger: cursor ? undefined : currentStart,
        limit: this.batchLimit,
      });
      pages++;

      if (page.events.length === 0) {
        break;
      }

      const confirmedCutoff = page.latestLedger - this.confirmationLedgers;
      let maxEventLedger = currentStart;

      for (const rawEv of page.events) {
        maxEventLedger = Math.max(maxEventLedger, rawEv.ledger);
        if (rawEv.ledger > toLedger) continue;
        totalFetched++;

        const decoded = decodeContractEvent(rawEv, this.contractKinds);
        if (!decoded) continue;

        if (decoded.type === "account_deployed") {
          this.addWatchedContractId(decoded.account, "passkey_account");
        }

        const isFinalized = decoded.ledger <= confirmedCutoff;
        const { applied } = await this.writer.applyEvent(decoded, isFinalized);
        if (applied) {
          totalApplied++;
        }
      }

      await this.writer.saveCursor({
        lastLedger: Math.min(maxEventLedger, toLedger),
        lastCursor: page.cursor || cursor || "",
      });

      if (maxEventLedger >= toLedger || !page.cursor || page.cursor === cursor) {
        break;
      }
      cursor = page.cursor;
      currentStart = maxEventLedger;
    }

    return { pages, fetched: totalFetched, applied: totalApplied };
  }
}
