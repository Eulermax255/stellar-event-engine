import { POSTGRES_MIGRATION_SQL, PostgresRepository, type PgPoolLike } from "../db/postgres";

describe("PostgresRepository", () => {
  it("runs DDL migrations and executes parameterized operations", async () => {
    const query = jest.fn(async (text: string) => {
      if (text.includes("SELECT 1 AS ok")) return { rows: [{ ok: 1 }], rowCount: 1 };
      return { rows: [], rowCount: 1 };
    });
    const end = jest.fn(async () => undefined);
    const repo = new PostgresRepository({ query: query as PgPoolLike["query"], end });

    await repo.migrate();
    expect(query).toHaveBeenCalledWith(POSTGRES_MIGRATION_SQL);
    expect(await repo.ping()).toBe(true);

    const cursor = await repo.setCursor("testnet", 500, "tok-500");
    expect(cursor.lastLedger).toBe(500);

    await repo.close();
    expect(end).toHaveBeenCalledTimes(1);
  });
});
