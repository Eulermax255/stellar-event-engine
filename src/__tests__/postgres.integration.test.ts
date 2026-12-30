import { Pool } from "pg";
import { PostgresRepository } from "../db/postgres";

const describePg = process.env.DATABASE_URL ? describe : describe.skip;

describePg("PostgresRepository integration", () => {
  let pool: Pool;
  let repo: PostgresRepository;

  beforeAll(async () => {
    pool = new Pool({ connectionString: process.env.DATABASE_URL });
    repo = new PostgresRepository(pool);
    await repo.migrate();
  });

  beforeEach(async () => {
    await pool.query("TRUNCATE delivery_outbox, events, cursors, subscriptions CASCADE");
  });

  afterAll(async () => {
    await repo.close();
  });

  it("executes full CRUD, atomic outbox claiming, DLQ, and advisory poll locking", async () => {
    expect(await repo.ping()).toBe(true);

    const sub = await repo.createSubscription({
      name: "pg-int-sub",
      network: "testnet",
      filter: { topicPattern: ["transfer", "**"] },
      sinkType: "webhook",
      sinkConfig: { url: "https://example.com/hook" },
    });
    expect((await repo.getSubscription(sub.id))?.name).toBe("pg-int-sub");

    const updated = await repo.updateSubscription(sub.id, { enabled: false });
    expect(updated?.enabled).toBe(false);

    const cursor = await repo.setCursor("testnet", 1234, "tok-1234");
    expect(cursor.lastLedger).toBe(1234);
    expect((await repo.getCursor("testnet"))?.pagingToken).toBe("tok-1234");

    const event = {
      id: "pg-ev-1",
      network: "testnet" as const,
      ledger: 1234,
      ledgerClosedAt: "2026-12-30T00:00:00.000Z",
      type: "contract" as const,
      contractId: "C123",
      txHash: "tx-1",
      topics: ["transfer", "G1", "G2"],
      topicsXdr: [],
      data: "100",
      dataXdr: "",
      inSuccessfulContractCall: true,
      enriched: {
        standard: "sep41" as const,
        eventName: "transfer",
        fields: { from: "G1", to: "G2", amount: "100" },
      },
    };
    expect(await repo.saveEvent(event)).toBe(true);
    expect(await repo.saveEvent(event)).toBe(false);
    const stored = await repo.listEvents({
      network: "testnet",
      startLedger: 1234,
      endLedger: 1234,
    });
    expect(stored).toHaveLength(1);
    expect(stored[0]?.enriched?.eventName).toBe("transfer");

    const entry = await repo.enqueueDelivery({
      subscriptionId: sub.id,
      eventId: event.id,
      payload: event,
      maxRetries: 2,
    });
    expect(entry).not.toBeNull();
    // Idempotency key prevents duplicate enqueue
    expect(
      await repo.enqueueDelivery({
        subscriptionId: sub.id,
        eventId: event.id,
        payload: event,
        maxRetries: 2,
      }),
    ).toBeNull();

    // Claiming leases the row so a concurrent worker receives nothing
    const claimed = await repo.claimDueDeliveries(10, 60_000);
    expect(claimed).toHaveLength(1);
    expect(await repo.claimDueDeliveries(10, 60_000)).toEqual([]);

    await repo.markDeliveryFailure(claimed[0]!.id, "502", 0, true);
    expect(await repo.listDeadLetterDeliveries()).toHaveLength(1);

    const retried = await repo.retryDeadLetterDelivery(claimed[0]!.id);
    expect(retried?.status).toBe("pending");
    await repo.markDelivered(claimed[0]!.id);
    expect(await repo.listDeadLetterDeliveries()).toEqual([]);

    // Advisory lock prevents concurrent pollers from running simultaneously
    const lockResult = await repo.withPollLock(async () => {
      const concurrent = await repo.withPollLock(async () => "should-not-run");
      expect(concurrent).toBeNull();
      return "ran";
    });
    expect(lockResult).toBe("ran");

    expect(await repo.deleteSubscription(sub.id)).toBe(true);
  });
});
