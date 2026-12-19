import { Address, Keypair, nativeToScVal, xdr } from "@stellar/stellar-sdk";
import { sha256 } from "@veritag/sdk";
import type pg from "pg";
import { describe, expect, it, vi, beforeEach, afterEach } from "vitest";
import { AlertService } from "../src/alerts.js";
import { decodeRegistryEvent, type RawSorobanEvent } from "../src/decoder.js";
import { createHealthServer, parseCliArgs } from "../src/index.js";
import { IndexerPoller, RpcEventsProvider, type LedgerGap, type SorobanEventsProvider } from "../src/poller.js";
import { InMemoryIndexerWriter, PostgresIndexerWriter } from "../src/writer.js";

function scSym(s: string): xdr.ScVal {
  return xdr.ScVal.scvSymbol(s);
}

function scAddr(pub: string): xdr.ScVal {
  return nativeToScVal(Address.fromString(pub), { type: "address" });
}

function scBytes32(buf: Buffer): xdr.ScVal {
  return xdr.ScVal.scvBytes(buf);
}

function scMap(entries: Array<[string, xdr.ScVal]>): xdr.ScVal {
  const sorted = [...entries].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return xdr.ScVal.scvMap(
    sorted.map(([k, val]) => new xdr.ScMapEntry({ key: scSym(k), val })),
  );
}

describe("@veritag/indexer XDR decoder, poller, and idempotent writer", () => {
  it("decodes base64 XDR Soroban contract events and projects full unit lifecycle idempotently", async () => {
    const brand = Keypair.random().publicKey();
    const serviceCenter = Keypair.random().publicKey();
    const alice = Keypair.random().publicKey();
    const bob = Keypair.random().publicKey();

    const batchId = sha256("BATCH-INDEXER-01");
    const root = sha256("MERKLE-ROOT-01");
    const unitId = sha256("UNIT-01");
    const reportHash = sha256("REPORT-01");
    const recallReason = sha256("RECALL-01");

    const rawEvents: RawSorobanEvent[] = [
      {
        id: "000100-1",
        ledger: 100,
        txHash: "tx1",
        topic: [scSym("brand_registered").toXDR("base64"), scAddr(brand).toXDR("base64")],
        value: scMap([["domain", xdr.ScVal.scvString("nordic-med.eu")]]).toXDR("base64"),
      },
      {
        id: "000101-1",
        ledger: 101,
        txHash: "tx2",
        topic: [scSym("brand_verified"), scAddr(brand)],
        value: scMap([]),
      },
      {
        id: "000102-1",
        ledger: 102,
        txHash: "tx3",
        topic: [scSym("batch_committed"), scAddr(brand), scBytes32(batchId)],
        value: scMap([
          ["root", scBytes32(root)],
          ["warranty_months", nativeToScVal(12, { type: "u32" })],
          ["unit_count", nativeToScVal(500n, { type: "u64" })],
        ]),
      },
      {
        id: "000103-1",
        ledger: 103,
        txHash: "tx4",
        topic: [scSym("unit_activated"), scBytes32(unitId)],
        value: scMap([
          ["brand", scAddr(brand)],
          ["batch_id", scBytes32(batchId)],
          ["owner", scAddr(alice)],
          ["warranty_expiry", nativeToScVal(1_800_000_000n, { type: "u64" })],
        ]),
      },
      {
        id: "000104-1",
        ledger: 104,
        txHash: "tx5",
        topic: [scSym("duplicate_attempt"), scBytes32(unitId)],
        value: scMap([["caller", scAddr(bob)]]),
      },
      {
        id: "000105-1",
        ledger: 105,
        txHash: "tx6",
        topic: [scSym("unit_transferred"), scBytes32(unitId)],
        value: scMap([
          ["from", scAddr(alice)],
          ["to", scAddr(bob)],
        ]),
      },
      {
        id: "000106-1",
        ledger: 106,
        txHash: "tx7",
        topic: [scSym("claim_filed"), scBytes32(unitId)],
        value: scMap([
          ["claim_id", nativeToScVal(1, { type: "u32" })],
          ["service_center", scAddr(serviceCenter)],
        ]),
      },
      {
        id: "000107-1",
        ledger: 107,
        txHash: "tx8",
        topic: [scSym("claim_resolved"), scBytes32(unitId)],
        value: scMap([
          ["claim_id", nativeToScVal(1, { type: "u32" })],
          ["outcome", nativeToScVal(3, { type: "u32" })], // Repaired = 3
          ["report_hash", scBytes32(reportHash)],
        ]),
      },
      {
        id: "000108-1",
        ledger: 108,
        txHash: "tx9",
        topic: [scSym("batch_recalled"), scAddr(brand), scBytes32(batchId)],
        value: scMap([["reason_hash", scBytes32(recallReason)]]),
      },
    ];

    // Quick sanity check on decoder directly
    const firstDecoded = decodeRegistryEvent(rawEvents[0]!);
    expect(firstDecoded?.type).toBe("brand_registered");

    const writer = new InMemoryIndexerWriter();
    let latestChainLedger = 108;
    let pollCalls = 0;

    const mockProvider: SorobanEventsProvider = {
      async fetchEvents(params) {
        pollCalls++;
        if (pollCalls === 1) {
          expect(params.cursor).toBeUndefined();
          return {
            latestLedger: latestChainLedger,
            cursor: "000108-1",
            events: rawEvents,
          };
        }
        // Second call replays last event + advances latestLedger to 112 so unconfirmed events finalize
        expect(params.cursor).toBe("000108-1");
        return {
          latestLedger: latestChainLedger,
          cursor: "000108-1",
          events: rawEvents.slice(-1),
        };
      },
    };

    const poller = new IndexerPoller({
      contractId: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
      provider: mockProvider,
      writer,
      confirmationLedgers: 2,
    });

    const cycle1 = await poller.pollOnce();
    expect(cycle1.fetched).toBe(9);
    expect(cycle1.applied).toBe(9);

    // Events at ledgers 107 and 108 are within 2 ledgers of 108, so not yet finalized
    expect(writer.events.get("000106-1")?.finalized).toBe(true);
    expect(writer.events.get("000107-1")?.finalized).toBe(false);
    expect(writer.events.get("000108-1")?.finalized).toBe(false);

    // Advance chain head & replay -> zero duplicate state mutations, all pending events finalized!
    latestChainLedger = 112;
    const cycle2 = await poller.pollOnce();
    expect(cycle2.fetched).toBe(1);
    expect(cycle2.applied).toBe(0);
    expect(cycle2.finalized).toBe(1);
    expect(writer.events.get("000107-1")?.finalized).toBe(true);
    expect(writer.events.get("000108-1")?.finalized).toBe(true);

    const unitHex = unitId.toString("hex");
    const projectedUnit = writer.units.get(unitHex)!;
    expect(projectedUnit.owner).toBe(bob);
    expect(projectedUnit.duplicateAttempts).toBe(1);
    expect(projectedUnit.claimsUsed).toBe(1);
    expect(projectedUnit.status).toBe("Recalled");

    const projectedClaim = writer.claims.get(`${unitHex}:1`)!;
    expect(projectedClaim.outcome).toBe("Repaired");
    expect(projectedClaim.reportHash).toBe(reportHash.toString("hex"));
  });

  it("backfills ledger ranges across pages and executes PostgresIndexerWriter SQL transactions", async () => {
    expect(parseCliArgs(["--backfill", "--from", "50", "--to", "150"])).toEqual({
      backfill: true,
      fromLedger: 50,
      toLedger: 150,
    });

    const brand = Keypair.random().publicKey();
    const rawPage1: RawSorobanEvent[] = [
      {
        id: "000050-1",
        ledger: 50,
        txHash: "tx50",
        topic: [scSym("brand_registered"), scAddr(brand)],
        value: scMap([["domain", xdr.ScVal.scvString("helvetia.ch")]]),
      },
    ];
    const rawPage2: RawSorobanEvent[] = [
      {
        id: "000080-1",
        ledger: 80,
        txHash: "tx80",
        topic: [scSym("brand_verified"), scAddr(brand)],
        value: scMap([]),
      },
    ];

    const seenIds = new Set<string>();
    const executedSql: string[] = [];

    const mockClient = {
      query: async (sql: string, params: unknown[] = []) => {
        executedSql.push(sql.trim());
        if (sql.includes("INSERT INTO unit_events")) {
          const evId = String(params[0]);
          if (seenIds.has(evId)) {
            return { rowCount: 0, rows: [] };
          }
          seenIds.add(evId);
          return { rowCount: 1, rows: [{ id: evId }] };
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };

    const mockPool = {
      connect: async () => mockClient,
      query: async (sql: string) => {
        executedSql.push(sql.trim());
        return { rowCount: 0, rows: [] };
      },
      end: async () => {},
    } as unknown as pg.Pool;

    const pgWriter = new PostgresIndexerWriter(mockPool);
    let pageCall = 0;
    const provider: SorobanEventsProvider = {
      async fetchEvents() {
        pageCall++;
        if (pageCall === 1) {
          return { latestLedger: 120, cursor: "c1", events: rawPage1 };
        }
        return { latestLedger: 120, cursor: "c2", events: rawPage2 };
      },
    };

    const poller = new IndexerPoller({
      contractId: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
      provider,
      writer: pgWriter,
    });

    const summary = await poller.backfillRange(50, 80);
    expect(summary).toEqual({ pages: 2, fetched: 2, applied: 2 });
    expect(executedSql.some((s) => s.includes("INSERT INTO brands"))).toBe(true);
    expect(executedSql.some((s) => s.includes("UPDATE brands SET verified = TRUE"))).toBe(true);

    // Re-applying an already-seen event is idempotently ignored
    const duplicateDecoded = decodeRegistryEvent(rawPage1[0]!)!;
    const dupRes = await pgWriter.applyEvent(duplicateDecoded, true);
    expect(dupRes.applied).toBe(false);
  });

  it("materializes provenance edges across activation, multiple transfers, and retirement", async () => {
    const brand = Keypair.random().publicKey();
    const distributor = Keypair.random().publicKey();
    const retailer = Keypair.random().publicKey();
    const consumer = Keypair.random().publicKey();
    const batchId = sha256("BATCH-PROV-01");
    const unitId = sha256("UNIT-PROV-01");
    const reportHash = sha256("REPORT-PROV-01");

    const rawEvents: RawSorobanEvent[] = [
      {
        id: "000200-1",
        ledger: 200,
        txHash: "tx-act",
        ledgerClosedAt: "2026-01-01T00:00:00.000Z",
        topic: [scSym("unit_activated"), scBytes32(unitId)],
        value: scMap([
          ["brand", scAddr(brand)],
          ["batch_id", scBytes32(batchId)],
          ["owner", scAddr(distributor)],
          ["warranty_expiry", nativeToScVal(1_900_000_000n, { type: "u64" })],
        ]),
      },
      {
        id: "000201-1",
        ledger: 201,
        txHash: "tx-xfer-1",
        ledgerClosedAt: "2026-01-02T00:00:00.000Z",
        topic: [scSym("unit_transferred"), scBytes32(unitId)],
        value: scMap([
          ["from", scAddr(distributor)],
          ["to", scAddr(retailer)],
        ]),
      },
      {
        id: "000202-1",
        ledger: 202,
        txHash: "tx-xfer-2",
        ledgerClosedAt: "2026-01-03T00:00:00.000Z",
        topic: [scSym("unit_transferred"), scBytes32(unitId)],
        value: scMap([
          ["from", scAddr(retailer)],
          ["to", scAddr(consumer)],
        ]),
      },
      {
        id: "000203-1",
        ledger: 203,
        txHash: "tx-retire",
        ledgerClosedAt: "2026-01-04T00:00:00.000Z",
        topic: [scSym("claim_resolved"), scBytes32(unitId)],
        value: scMap([
          ["claim_id", nativeToScVal(1, { type: "u32" })],
          ["outcome", nativeToScVal(4, { type: "u32" })], // Replaced = 4 -> Retired
          ["report_hash", scBytes32(reportHash)],
        ]),
      },
    ];

    const writer = new InMemoryIndexerWriter();
    for (const raw of rawEvents) {
      const decoded = decodeRegistryEvent(raw)!;
      await writer.applyEvent(decoded, true);
    }

    const unitHex = unitId.toString("hex");
    const unitEdges = writer.provenanceEdges.filter((e) => e.unitId === unitHex);
    expect(unitEdges).toHaveLength(4);
    expect(unitEdges.map((e) => [e.fromNode, e.toNode, e.transitionType])).toEqual([
      [brand, distributor, "UnitActivated"],
      [distributor, retailer, "UnitTransferred"],
      [retailer, consumer, "UnitTransferred"],
      [consumer, "RETIRED", "UnitRetired"],
    ]);

    const executedSql: string[] = [];
    const mockClient = {
      query: async (sql: string) => {
        executedSql.push(sql.trim());
        return { rowCount: 1, rows: [{ id: "ok" }] };
      },
      release: () => {},
    };
    const mockPool = {
      connect: async () => mockClient,
      query: async () => ({ rowCount: 0, rows: [] }),
      end: async () => {},
    } as unknown as pg.Pool;

    const pgWriter = new PostgresIndexerWriter(mockPool);
    for (const raw of rawEvents) {
      await pgWriter.applyEvent(decodeRegistryEvent(raw)!, true);
    }
    expect(
      executedSql.filter((s) => s.includes("INSERT INTO unit_provenance_edges")).length,
    ).toBe(4);
  });

  it("reports healthy or lagging status via IndexerPoller and /healthz HTTP server", async () => {
    const writer = new InMemoryIndexerWriter();
    let shouldFail = false;
    const provider: SorobanEventsProvider = {
      async fetchEvents() {
        if (shouldFail) {
          throw new Error("RPC connection stalled");
        }
        return { latestLedger: 500, cursor: "c-500", events: [] };
      },
    };
    const poller = new IndexerPoller({
      contractId: "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABSC4",
      provider,
      writer,
    });

    await poller.pollOnce();
    expect(poller.getHealthStatus(50)).toEqual({
      status: "healthy",
      lag: 0,
      latestLedger: 500,
      currentLedger: 500,
    });

    shouldFail = true;
    await expect(poller.pollOnce()).rejects.toThrow("RPC connection stalled");
    expect(poller.getHealthStatus(50).status).toBe("lagging");

    const server = createHealthServer(poller, 50);
    await new Promise<void>((resolve) => server.listen(0, resolve));
    try {
      const addr = server.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      const res = await fetch(`http://127.0.0.1:${port}/healthz`);
      expect(res.status).toBe(503);
      const body = (await res.json()) as { status: string; lag: number };
      expect(body.status).toBe("lagging");
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

describe("@veritag/indexer AlertService webhook dispatcher", () => {
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    fetchMock = vi.fn().mockResolvedValue({ ok: true, status: 200 });
    vi.stubGlobal("fetch", fetchMock);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("dispatches BatchRecalled alerts to Discord and Slack with formatted markdown", async () => {
    const discordUrl = "https://discord.example/webhook";
    const slackUrl = "https://slack.example/webhook";
    const contractId = "CCONTRACT123";

    const alerts = new AlertService({
      discordUrl,
      slackUrl,
      contractId,
      network: "testnet",
    });

    const event = {
      type: "batch_recalled" as const,
      id: "alert-recall-001",
      ledger: 500,
      txHash: "tx-recall-hash-001",
      createdAt: "2026-01-15T10:00:00Z",
      brand: "GBRANDADDRESS001",
      batchId: "batch-id-abc",
      reasonHash: "reason-hash-abc",
    };

    await alerts.dispatchAlert(event, { brandDomain: "nordic-med.eu" });

    expect(fetchMock).toHaveBeenCalledTimes(2);

    const discordCall = fetchMock.mock.calls[0]!;
    expect(discordCall[0]).toBe(discordUrl);
    const discordBody = JSON.parse(discordCall[1].body as string);
    expect(discordBody.content).toContain("Batch Recalled");
    expect(discordBody.content).toContain("nordic-med.eu");
    expect(discordBody.content).toContain("batch-id-abc");
    expect(discordBody.content).toContain("CCONTRACT123");
    expect(discordBody.content).toContain("stellar.expert/explorer/testnet/tx/tx-recall-hash-001");

    const slackCall = fetchMock.mock.calls[1]!;
    expect(slackCall[0]).toBe(slackUrl);
    const slackBody = JSON.parse(slackCall[1].body as string);
    expect(slackBody.text).toContain("Batch Recalled");
    expect(slackBody.text).toContain("nordic-med.eu");
  });

  it("dispatches UnitFlagged alerts with severity and contract ID", async () => {
    const alerts = new AlertService({
      discordUrl: "https://discord.example/webhook",
      contractId: "CCONTRACT456",
      network: "testnet",
    });

    const event = {
      type: "unit_flagged" as const,
      id: "alert-flag-001",
      ledger: 501,
      txHash: "tx-flag-hash-001",
      createdAt: "2026-01-15T11:00:00Z",
      unitId: "unit-id-xyz",
      reasonHash: "flag-reason-hash",
    };

    await alerts.dispatchAlert(event, { brandDomain: "helvetia.ch" });

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const call = fetchMock.mock.calls[0]!;
    const body = JSON.parse(call[1].body as string);
    expect(body.content).toContain("Unit Flagged");
    expect(body.content).toContain("helvetia.ch");
    expect(body.content).toContain("unit-id-xyz");
    expect(body.content).toContain("CCONTRACT456");
    expect(body.content).toContain("stellar.expert/explorer/testnet/tx/tx-flag-hash-001");
  });

  it("handles webhook delivery failures gracefully without throwing", async () => {
    fetchMock = vi.fn().mockRejectedValue(new Error("Connection refused"));
    vi.stubGlobal("fetch", fetchMock);

    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const alerts = new AlertService({
      discordUrl: "https://discord.example/webhook",
      slackUrl: "https://slack.example/webhook",
    });

    const event = {
      type: "batch_recalled" as const,
      id: "alert-fail-001",
      ledger: 600,
      txHash: "tx-fail-001",
      createdAt: "2026-01-15T12:00:00Z",
      brand: "GBRAND002",
      batchId: "batch-fail",
      reasonHash: "reason-fail",
    };

    // Should not throw
    await expect(alerts.dispatchAlert(event)).resolves.toBeUndefined();
    expect(errorSpy).toHaveBeenCalled();
    errorSpy.mockRestore();
  });

  it("InMemoryIndexerWriter dispatches alerts when processing BatchRecalled and UnitFlagged events", async () => {
    const brand = Keypair.random().publicKey();
    const batchId = sha256("ALERT-BATCH-01").toString("hex");
    const unitId = sha256("ALERT-UNIT-01").toString("hex");

    const alerts = new AlertService({
      discordUrl: "https://discord.example/webhook",
      slackUrl: "https://slack.example/webhook",
      contractId: "CCONTRACT789",
      network: "testnet",
    });

    const writer = new InMemoryIndexerWriter(alerts);

    // Register brand so the writer has domain context for alerts
    await writer.applyEvent(
      {
        type: "brand_registered",
        id: "brand-reg-01",
        ledger: 100,
        txHash: "tx-brand-reg",
        createdAt: "2026-01-10T08:00:00Z",
        brand,
        domain: "chronos-watches.swiss",
      },
      true,
    );

    await writer.applyEvent(
      {
        type: "batch_committed",
        id: "batch-com-01",
        ledger: 101,
        txHash: "tx-batch-com",
        createdAt: "2026-01-10T09:00:00Z",
        brand,
        batchId,
        root: sha256("ROOT").toString("hex"),
        warrantyMonths: 24,
        unitCount: 100,
      },
      true,
    );

    await writer.applyEvent(
      {
        type: "unit_activated",
        id: "unit-act-01",
        ledger: 102,
        txHash: "tx-unit-act",
        createdAt: "2026-01-10T10:00:00Z",
        unitId,
        brand,
        batchId,
        owner: Keypair.random().publicKey(),
        warrantyExpiry: 1_900_000_000,
      },
      true,
    );

    fetchMock.mockClear();

    // BatchRecalled → should trigger alert with brand domain
    await writer.applyEvent(
      {
        type: "batch_recalled",
        id: "batch-recall-01",
        ledger: 103,
        txHash: "tx-recall-final",
        createdAt: "2026-01-15T10:00:00Z",
        brand,
        batchId,
        reasonHash: "recall-reason-hash",
      },
      true,
    );

    expect(fetchMock).toHaveBeenCalledTimes(2);
    const recallBody = JSON.parse(fetchMock.mock.calls[0]![1].body as string);
    expect(recallBody.content).toContain("chronos-watches.swiss");
    expect(recallBody.content).toContain("Batch Recalled");

    fetchMock.mockClear();

    // UnitFlagged → should trigger alert with brand domain looked up from unit
    await writer.applyEvent(
      {
        type: "unit_flagged",
        id: "unit-flag-01",
        ledger: 104,
        txHash: "tx-flag-final",
        createdAt: "2026-01-15T11:00:00Z",
        unitId,
        reasonHash: "flag-reason-hash",
      },
      true,
    );

    expect(fetchMock).toHaveBeenCalledTimes(2);
    const flagBody = JSON.parse(fetchMock.mock.calls[0]![1].body as string);
    expect(flagBody.content).toContain("Unit Flagged");
    expect(flagBody.content).toContain("chronos-watches.swiss");

    // Duplicate event should NOT re-trigger alert (idempotent)
    fetchMock.mockClear();
    await writer.applyEvent(
      {
        type: "batch_recalled",
        id: "batch-recall-01",
        ledger: 103,
        txHash: "tx-recall-final",
        createdAt: "2026-01-15T10:00:00Z",
        brand,
        batchId,
        reasonHash: "recall-reason-hash",
      },
      true,
    );
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("maps BatchRecalled severity levels (1=Critical, 2=High/Functional, 3=Low/Cosmetic) in AlertService", async () => {
    const alerts = new AlertService({
      discordUrl: "https://discord.example/webhook",
      contractId: "CCONTRACT-SEV",
      network: "testnet",
    });

    for (const [severity, expectedLabel] of [
      [1, "Critical"],
      [2, "High (Functional)"],
      [3, "Low (Cosmetic)"],
    ] as const) {
      fetchMock.mockClear();
      await alerts.dispatchAlert({
        type: "batch_recalled",
        id: `recall-sev-${severity}`,
        ledger: 700 + severity,
        txHash: `tx-sev-${severity}`,
        createdAt: "2026-02-01T00:00:00Z",
        brand: "GBRAND-SEV",
        batchId: "batch-sev",
        reasonHash: "reason-sev",
        severity,
        noticeHash: "notice-sev",
      });

      expect(fetchMock).toHaveBeenCalledTimes(1);
      const body = JSON.parse(fetchMock.mock.calls[0]![1].body as string);
      expect(body.content).toContain(`**Severity:** ${expectedLabel}`);
      expect(body.content).toContain("notice-sev");
    }
  });
});

describe("@veritag/indexer #267 governance & service-center events", () => {
  it("decodes and idempotently projects brand_action_proposed, brand_action_executed, service_center_revoked, and service_center_tier_updated", async () => {
    const brand = Keypair.random().publicKey();
    const caller = Keypair.random().publicKey();
    const approver = Keypair.random().publicKey();
    const sc = Keypair.random().publicKey();
    const batchId = sha256("GOV-BATCH-01");

    const freezeAction = xdr.ScVal.scvVec([scSym("FreezeBatch"), scBytes32(batchId)]);

    const rawEvents: RawSorobanEvent[] = [
      {
        id: "000300-1",
        ledger: 300,
        txHash: "tx-sc-reg",
        topic: [scSym("service_center_registered"), scAddr(brand), scAddr(sc)],
        value: scMap([["authorized", xdr.ScVal.scvBool(true)]]),
      },
      {
        id: "000301-1",
        ledger: 301,
        txHash: "tx-sc-tier",
        topic: [scSym("service_center_tier_updated"), scAddr(brand), scAddr(sc)],
        value: scMap([["new_tier", nativeToScVal(3, { type: "u32" })]]),
      },
      {
        id: "000302-1",
        ledger: 302,
        txHash: "tx-sc-rev",
        topic: [scSym("service_center_revoked"), scAddr(brand), scAddr(sc)],
        value: scMap([]),
      },
      {
        id: "000303-1",
        ledger: 303,
        txHash: "tx-prop",
        topic: [
          scSym("brand_action_proposed"),
          scAddr(brand),
          nativeToScVal(7, { type: "u32" }),
        ],
        value: scMap([
          ["caller", scAddr(caller)],
          ["action", freezeAction],
        ]),
      },
      {
        id: "000304-1",
        ledger: 304,
        txHash: "tx-exec",
        topic: [
          scSym("brand_action_executed"),
          scAddr(brand),
          nativeToScVal(7, { type: "u32" }),
        ],
        value: scMap([
          ["action", freezeAction],
          ["approvals", xdr.ScVal.scvVec([scAddr(caller), scAddr(approver)])],
        ]),
      },
    ];

    const decoded = rawEvents.map((e) => decodeRegistryEvent(e)!);
    expect(decoded.map((d) => d.type)).toEqual([
      "service_center_registered",
      "service_center_tier_updated",
      "service_center_revoked",
      "brand_action_proposed",
      "brand_action_executed",
    ]);

    const memWriter = new InMemoryIndexerWriter();
    for (const ev of decoded) {
      const res = await memWriter.applyEvent(ev, true);
      expect(res.applied).toBe(true);
      // Idempotent replay
      const dup = await memWriter.applyEvent(ev, true);
      expect(dup.applied).toBe(false);
    }

    const scState = memWriter.serviceCenters.get(`${brand}:${sc}`);
    expect(scState).toEqual({
      brand,
      serviceCenter: sc,
      authorized: false,
      tier: 3,
    });

    const proposal = memWriter.brandProposals.get(`${brand}:7`);
    expect(proposal?.executed).toBe(true);
    expect(proposal?.caller).toBe(caller);
    expect(proposal?.approvals).toEqual([caller, approver]);
    expect(proposal?.action).toEqual(["FreezeBatch", batchId.toString("hex")]);

    const executedSql: string[] = [];
    const mockClient = {
      query: async (sql: string) => {
        executedSql.push(sql.trim());
        return { rowCount: 1, rows: [{ id: "ok" }] };
      },
      release: () => {},
    };
    const mockPool = {
      connect: async () => mockClient,
      query: async () => ({ rowCount: 0, rows: [] }),
      end: async () => {},
    } as unknown as pg.Pool;

    const pgWriter = new PostgresIndexerWriter(mockPool);
    for (const ev of decoded) {
      await pgWriter.applyEvent(ev, true);
    }
    expect(executedSql.some((s) => s.includes("SET authorized = FALSE"))).toBe(true);
    expect(executedSql.some((s) => s.includes("SET tier = EXCLUDED.tier"))).toBe(true);
    expect(executedSql.filter((s) => s.includes("INSERT INTO brand_proposals")).length).toBe(2);
  });
});

describe("@veritag/indexer #266 lifecycle events & missing event fields", () => {
  it("decodes warranty_extended, unit_retired, batch_frozen, batch_unfrozen, batch_transfer_limit_updated, and optional fields", async () => {
    const brand = Keypair.random().publicKey();
    const owner = Keypair.random().publicKey();
    const nextOwner = Keypair.random().publicKey();
    const batchId = sha256("BATCH-266");
    const root = sha256("ROOT-266");
    const metadataCid = sha256("CID-266");
    const unitId = sha256("UNIT-266");
    const certHash = sha256("CERT-266");
    const noticeHash = sha256("NOTICE-266");

    const rawEvents: RawSorobanEvent[] = [
      {
        id: "000400-1",
        ledger: 400,
        txHash: "tx-batch",
        topic: [scSym("batch_committed"), scAddr(brand), scBytes32(batchId)],
        value: scMap([
          ["root", scBytes32(root)],
          ["warranty_months", nativeToScVal(12, { type: "u32" })],
          ["unit_count", nativeToScVal(100n, { type: "u64" })],
          ["metadata_cid", scBytes32(metadataCid)],
        ]),
      },
      {
        id: "000401-1",
        ledger: 401,
        txHash: "tx-freeze",
        topic: [scSym("batch_frozen"), scAddr(brand), scBytes32(batchId)],
        value: scMap([]),
      },
      {
        id: "000402-1",
        ledger: 402,
        txHash: "tx-unfreeze",
        topic: [scSym("batch_unfrozen"), scAddr(brand), scBytes32(batchId)],
        value: scMap([]),
      },
      {
        id: "000403-1",
        ledger: 403,
        txHash: "tx-limit-some",
        topic: [scSym("batch_transfer_limit_updated"), scAddr(brand), scBytes32(batchId)],
        value: scMap([["max_transfers", nativeToScVal(0, { type: "u32" })]]),
      },
      {
        id: "000404-1",
        ledger: 404,
        txHash: "tx-limit-none",
        topic: [scSym("batch_transfer_limit_updated"), scAddr(brand), scBytes32(batchId)],
        value: scMap([["max_transfers", xdr.ScVal.scvVoid()]]),
      },
      {
        id: "000405-1",
        ledger: 405,
        txHash: "tx-act",
        topic: [scSym("unit_activated"), scBytes32(unitId)],
        value: scMap([
          ["brand", scAddr(brand)],
          ["batch_id", scBytes32(batchId)],
          ["owner", scAddr(owner)],
          ["warranty_expiry", nativeToScVal(1_800_000_000n, { type: "u64" })],
        ]),
      },
      {
        id: "000406-1",
        ledger: 406,
        txHash: "tx-ext",
        topic: [scSym("warranty_extended"), scBytes32(unitId)],
        value: scMap([
          ["added_months", nativeToScVal(6, { type: "u32" })],
          ["new_warranty_end", nativeToScVal(1_815_552_000n, { type: "u64" })],
        ]),
      },
      {
        id: "000407-1",
        ledger: 407,
        txHash: "tx-xfer",
        topic: [scSym("unit_transferred"), scBytes32(unitId)],
        value: scMap([
          ["from", scAddr(owner)],
          ["to", scAddr(nextOwner)],
          ["transfer_count", nativeToScVal(1, { type: "u32" })],
        ]),
      },
      {
        id: "000408-1",
        ledger: 408,
        txHash: "tx-retire",
        topic: [scSym("unit_retired"), scBytes32(unitId)],
        value: scMap([
          ["caller", scAddr(nextOwner)],
          ["reason_code", nativeToScVal(2, { type: "u32" })],
          ["cert_hash", scBytes32(certHash)],
        ]),
      },
      {
        id: "000409-1",
        ledger: 409,
        txHash: "tx-recall",
        topic: [scSym("batch_recalled"), scAddr(brand), scBytes32(batchId)],
        value: scMap([
          ["severity", nativeToScVal(2, { type: "u32" })],
          ["notice_hash", scBytes32(noticeHash)],
          ["reason_hash", scBytes32(noticeHash)],
        ]),
      },
    ];

    const decoded = rawEvents.map((e) => decodeRegistryEvent(e)!);
    expect(decoded[0]).toMatchObject({
      type: "batch_committed",
      metadataCid: metadataCid.toString("hex"),
    });
    expect(decoded[3]).toMatchObject({
      type: "batch_transfer_limit_updated",
      maxTransfers: 0,
    });
    expect(decoded[4]).toMatchObject({
      type: "batch_transfer_limit_updated",
      maxTransfers: null,
    });
    expect(decoded[6]).toMatchObject({
      type: "warranty_extended",
      addedMonths: 6,
      newWarrantyEnd: 1_815_552_000,
    });
    expect(decoded[7]).toMatchObject({
      type: "unit_transferred",
      transferCount: 1,
    });
    expect(decoded[8]).toMatchObject({
      type: "unit_retired",
      caller: nextOwner,
      reasonCode: 2,
      certHash: certHash.toString("hex"),
    });
    expect(decoded[9]).toMatchObject({
      type: "batch_recalled",
      severity: 2,
      noticeHash: noticeHash.toString("hex"),
    });

    const memWriter = new InMemoryIndexerWriter();
    for (const ev of decoded) {
      await memWriter.applyEvent(ev, true);
    }

    const batch = memWriter.batches.get(`${brand}:${batchId.toString("hex")}`)!;
    expect(batch.metadataCid).toBe(metadataCid.toString("hex"));
    expect(batch.frozen).toBe(false);
    expect(batch.maxTransfers).toBeNull();
    expect(batch.recalled).toBe(true);
    expect(batch.recallSeverity).toBe(2);
    expect(batch.noticeHash).toBe(noticeHash.toString("hex"));

    const unit = memWriter.units.get(unitId.toString("hex"))!;
    expect(unit.warrantyExpiry).toBe(1_815_552_000);
    expect(unit.transferCount).toBe(1);
    expect(unit.status).toBe("Retired");

    const retireEdge = memWriter.provenanceEdges.find((e) => e.transitionType === "UnitRetired");
    expect(retireEdge?.fromNode).toBe(nextOwner);
    expect(retireEdge?.toNode).toBe("RETIRED");
  });
});

describe("@veritag/indexer #269 RPC optimization, gap detection & pagination drain", () => {
  it("only calls getLatestLedger() in RpcEventsProvider when neither cursor nor startLedger is provided", async () => {
    const provider = new RpcEventsProvider("https://soroban-testnet.stellar.org");
    const server = (provider as unknown as {
      server: {
        getLatestLedger: () => Promise<{ sequence: number }>;
        getEvents: () => Promise<{ latestLedger: number; cursor: string; events: never[] }>;
      };
    }).server;

    const getLatestSpy = vi.spyOn(server, "getLatestLedger").mockResolvedValue({ sequence: 2000 });
    const getEventsSpy = vi.spyOn(server, "getEvents").mockResolvedValue({
      latestLedger: 2000,
      cursor: "c-2000",
      events: [],
    });

    await provider.fetchEvents({ contractId: "C1", cursor: "c-100" });
    await provider.fetchEvents({ contractId: "C1", startLedger: 1500 });
    expect(getLatestSpy).not.toHaveBeenCalled();

    await provider.fetchEvents({ contractId: "C1" });
    expect(getLatestSpy).toHaveBeenCalledTimes(1);
    expect(getEventsSpy).toHaveBeenCalledTimes(3);
  });

  it("distinguishes retention/cursor errors from transient errors, emits onLedgerGap, and drains full pages immediately", async () => {
    const brand = Keypair.random().publicKey();
    const makeBrandEv = (ledger: number): RawSorobanEvent => ({
      id: `000${ledger}-1`,
      ledger,
      txHash: `tx-${ledger}`,
      topic: [scSym("brand_verified"), scAddr(brand)],
      value: scMap([]),
    });

    // 1) Transient error should NOT fall back or emit gap
    const gaps: LedgerGap[] = [];
    const writer1 = new InMemoryIndexerWriter();
    await writer1.saveCursor({ lastLedger: 10, lastCursor: "c-10" });
    const transientProvider: SorobanEventsProvider = {
      fetchEvents: vi.fn().mockRejectedValue(new Error("ECONNRESET transient failure")),
    };
    const poller1 = new IndexerPoller({
      contractId: "C1",
      provider: transientProvider,
      writer: writer1,
      onLedgerGap: (gap) => {
        gaps.push(gap);
      },
    });
    await expect(poller1.pollOnce()).rejects.toThrow("ECONNRESET");
    expect(transientProvider.fetchEvents).toHaveBeenCalledTimes(1);
    expect(gaps).toHaveLength(0);

    // 2) Cursor expired + startLedger out of retention -> emits gap & recovers
    const writer2 = new InMemoryIndexerWriter();
    await writer2.saveCursor({ lastLedger: 50, lastCursor: "c-50" });
    let callNum = 0;
    const retentionProvider: SorobanEventsProvider = {
      async fetchEvents(params) {
        callNum++;
        if (params.cursor === "c-50") {
          throw new Error("cursor expired");
        }
        if (params.startLedger === 50) {
          throw new Error("startLedger is outside retention window");
        }
        return {
          latestLedger: 200,
          cursor: "c-180",
          events: [makeBrandEv(180)],
        };
      },
    };
    const poller2 = new IndexerPoller({
      contractId: "C1",
      provider: retentionProvider,
      writer: writer2,
      onLedgerGap: (gap) => {
        gaps.push(gap);
      },
    });
    const res2 = await poller2.pollOnce();
    expect(callNum).toBe(3);
    expect(res2.fetched).toBe(1);
    expect(gaps).toEqual([
      { fromLedger: 50, toLedger: 179, reason: "cursor expired" },
    ]);

    // 3) Immediate pagination drain when page.events.length === batchLimit
    const writer3 = new InMemoryIndexerWriter();
    let pageCalls = 0;
    const drainProvider: SorobanEventsProvider = {
      async fetchEvents(params) {
        pageCalls++;
        if (pageCalls === 1) {
          expect(params.cursor).toBeUndefined();
          return {
            latestLedger: 305,
            cursor: "c-page1",
            events: [makeBrandEv(301), makeBrandEv(302)],
          };
        }
        expect(params.cursor).toBe("c-page1");
        return {
          latestLedger: 305,
          cursor: "c-page2",
          events: [makeBrandEv(303)],
        };
      },
    };
    const poller3 = new IndexerPoller({
      contractId: "C1",
      provider: drainProvider,
      writer: writer3,
      batchLimit: 2,
    });
    const drainRes = await poller3.pollOnce();
    expect(pageCalls).toBe(2);
    expect(drainRes.fetched).toBe(3);
  });
});

describe("@veritag/indexer #268 unfinalized reorg detection and rollback", () => {
  it("rolls back disappeared unfinalized events and reconciles projections before advancing finality", async () => {
    const brand = Keypair.random().publicKey();
    const alice = Keypair.random().publicKey();
    const bob = Keypair.random().publicKey();
    const carol = Keypair.random().publicKey();
    const batchId = sha256("REORG-BATCH");
    const unitId = sha256("REORG-UNIT");

    const activateEv: RawSorobanEvent = {
      id: "000100-1",
      ledger: 100,
      txHash: "tx-act",
      topic: [scSym("unit_activated"), scBytes32(unitId)],
      value: scMap([
        ["brand", scAddr(brand)],
        ["batch_id", scBytes32(batchId)],
        ["owner", scAddr(alice)],
        ["warranty_expiry", nativeToScVal(1_900_000_000n, { type: "u64" })],
      ]),
    };

    const orphanedTransferEv: RawSorobanEvent = {
      id: "000107-1",
      ledger: 107,
      txHash: "tx-orphan",
      topic: [scSym("unit_transferred"), scBytes32(unitId)],
      value: scMap([
        ["from", scAddr(alice)],
        ["to", scAddr(bob)],
      ]),
    };

    const canonicalTransferEv: RawSorobanEvent = {
      id: "000107-2",
      ledger: 107,
      txHash: "tx-canonical",
      topic: [scSym("unit_transferred"), scBytes32(unitId)],
      value: scMap([
        ["from", scAddr(alice)],
        ["to", scAddr(carol)],
      ]),
    };

    const writer = new InMemoryIndexerWriter();
    const rollbackSpy = vi.spyOn(writer, "rollbackUnfinalizedFrom");
    let poll = 0;

    const provider: SorobanEventsProvider = {
      async fetchEvents(params) {
        poll++;
        if (poll === 1) {
          return {
            latestLedger: 108,
            cursor: "c-108",
            events: [activateEv, orphanedTransferEv],
          };
        }
        if (poll === 2) {
          // Reorg: head regressed / canonical chain at ledger 107 replaced orphanedTransferEv
          return {
            latestLedger: 107,
            cursor: "c-107",
            events: [canonicalTransferEv],
          };
        }
        // Re-index fetch from startLedger = 107
        expect(params.startLedger).toBe(107);
        return {
          latestLedger: 110,
          cursor: "c-110",
          events: [canonicalTransferEv],
        };
      },
    };

    const poller = new IndexerPoller({
      contractId: "C1",
      provider,
      writer,
      confirmationLedgers: 2,
    });

    await poller.pollOnce();
    const unitHex = unitId.toString("hex");
    expect(writer.units.get(unitHex)?.owner).toBe(bob);
    expect(writer.events.get("000107-1")?.finalized).toBe(false);

    await poller.pollOnce();
    expect(rollbackSpy).toHaveBeenCalledWith(107);
    expect(writer.events.has("000107-1")).toBe(false);
    expect(writer.events.get("000107-2")?.finalized).toBe(true);
    expect(writer.units.get(unitHex)?.owner).toBe(carol);
    expect(
      writer.provenanceEdges.filter((e) => e.transitionType === "UnitTransferred").map((e) => e.toNode),
    ).toEqual([carol]);
  });

  it("executes transactional rollback and reconciliation SQL in PostgresIndexerWriter.rollbackUnfinalizedFrom", async () => {
    const executedSql: string[] = [];
    const mockClient = {
      query: async (sql: string) => {
        executedSql.push(sql.trim());
        if (sql.includes("FROM unit_events") && sql.includes("finalized = FALSE")) {
          return {
            rowCount: 1,
            rows: [{ id: "000107-1", unit_id: "u1", brand: "b1", batch_id: "ba1" }],
          };
        }
        if (sql.includes("SELECT data FROM unit_events")) {
          return { rowCount: 0, rows: [] };
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };
    const mockPool = {
      connect: async () => mockClient,
      query: async () => ({ rowCount: 0, rows: [] }),
      end: async () => {},
    } as unknown as pg.Pool;

    const pgWriter = new PostgresIndexerWriter(mockPool);
    const rolledBack = await pgWriter.rollbackUnfinalizedFrom(107);
    expect(rolledBack).toBe(1);
    expect(executedSql.some((s) => s.includes("DELETE FROM raw_events WHERE finalized = FALSE"))).toBe(true);
    expect(executedSql.some((s) => s.includes("DELETE FROM unit_events WHERE finalized = FALSE"))).toBe(true);
    expect(executedSql.some((s) => s.includes("DELETE FROM unit_provenance_edges"))).toBe(true);
    expect(executedSql.some((s) => s.includes("DELETE FROM units WHERE unit_id"))).toBe(true);
  });
});
