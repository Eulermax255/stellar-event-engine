import { POSTGRES_MIGRATION_SQL, PostgresRepository, type PgPoolLike } from "../db/postgres";

describe("PostgresRepository", () => {
  it("runs DDL migrations and executes parameterized CRUD, outbox, and DLQ operations", async () => {
    const now = "2026-12-30T00:00:00.000Z";
    const subRow = {
      id: "sub-1",
      name: "pg-sub",
      network: "testnet",
      filter_json: { topicPattern: ["transfer", "**"] },
      sink_type: "webhook",
      sink_config_json: { url: "https://example.com" },
      enabled: true,
      created_at: now,
      updated_at: now,
    };
    const outboxRow = {
      id: "out-1",
      subscription_id: "sub-1",
      event_id: "ev-1",
      idempotency_key: "sub-1:ev-1",
      payload_json: {
        id: "ev-1",
        network: "testnet" as const,
        ledger: 500,
        ledgerClosedAt: now,
        type: "contract" as const,
        contractId: "C123",
        txHash: "tx-1",
        topics: ["transfer"],
        topicsXdr: [],
        data: "10",
        dataXdr: "",
        inSuccessfulContractCall: true,
      },
      status: "pending",
      attempts: 0,
      max_retries: 5,
      last_error: null,
      next_retry_at: now,
      created_at: now,
      updated_at: now,
    };

    const query = jest.fn(async (text: string) => {
      if (text.includes("SELECT 1 AS ok")) return { rows: [{ ok: 1 }], rowCount: 1 };
      if (text.includes("SELECT * FROM subscriptions WHERE id"))
        return { rows: [subRow], rowCount: 1 };
      if (text.includes("UPDATE subscriptions SET")) return { rows: [subRow], rowCount: 1 };
      if (text.includes("SELECT * FROM cursors"))
        return {
          rows: [
            { network: "testnet", last_ledger: 500, paging_token: "tok-500", updated_at: now },
          ],
          rowCount: 1,
        };
      if (text.includes("INSERT INTO delivery_outbox")) return { rows: [outboxRow], rowCount: 1 };
      if (text.includes("UPDATE delivery_outbox") && text.includes("RETURNING *"))
        return { rows: [outboxRow], rowCount: 1 };
      if (text.includes("SELECT pg_try_advisory_lock"))
        return { rows: [{ locked: true }], rowCount: 1 };
      if (text.includes("SELECT pg_advisory_unlock")) return { rows: [], rowCount: 1 };
      if (text.includes("SELECT * FROM delivery_outbox")) return { rows: [outboxRow], rowCount: 1 };
      if (text.includes("SELECT COUNT(*) AS cnt FROM events"))
        return { rows: [{ cnt: "120" }], rowCount: 1 };
      return { rows: [], rowCount: 1 };
    });
    const end = jest.fn(async () => undefined);
    const repo = new PostgresRepository({ query: query as PgPoolLike["query"], end });

    await repo.migrate();
    expect(query).toHaveBeenCalledWith(POSTGRES_MIGRATION_SQL);
    expect(await repo.ping()).toBe(true);

    const sub = await repo.createSubscription({
      name: "pg-sub",
      network: "testnet",
      filter: { topicPattern: ["transfer", "**"] },
      sinkType: "webhook",
      sinkConfig: { url: "https://example.com" },
    });
    expect(sub.name).toBe("pg-sub");
    expect((await repo.getSubscription("sub-1"))?.id).toBe("sub-1");
    expect((await repo.updateSubscription("sub-1", { enabled: false }))?.id).toBe("sub-1");
    expect(await repo.deleteSubscription("sub-1")).toBe(true);

    const cursor = await repo.setCursor("testnet", 500, "tok-500");
    expect(cursor.lastLedger).toBe(500);
    expect((await repo.getCursor("testnet"))?.pagingToken).toBe("tok-500");
    expect(await repo.listCursors()).toHaveLength(1);

    expect(await repo.saveEvent(outboxRow.payload_json)).toBe(true);
    expect(await repo.pruneEvents(100)).toBe(1);

    const enqueued = await repo.enqueueDelivery({
      subscriptionId: "sub-1",
      eventId: "ev-1",
      payload: outboxRow.payload_json,
      maxRetries: 5,
    });
    expect(enqueued?.idempotencyKey).toBe("sub-1:ev-1");
    expect(await repo.listDueDeliveries()).toHaveLength(1);
    expect(await repo.claimDueDeliveries()).toHaveLength(1);
    expect(await repo.withPollLock(async () => "ok")).toBe("ok");
    await repo.markDelivered("out-1");
    await repo.markDeliveryFailure("out-1", "timeout", 1000, false);
    expect(await repo.listDeadLetterDeliveries()).toHaveLength(1);
    expect((await repo.retryDeadLetterDelivery("out-1"))?.id).toBe("out-1");

    await repo.close();
    expect(end).toHaveBeenCalledTimes(1);
  });
});
