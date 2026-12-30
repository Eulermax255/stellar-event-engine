import { parseArgs } from "node:util";
import { loadEnv } from "../src/config/env";
import { getRpcUrlsForNetwork } from "../src/config/networks";
import { SqliteRepository } from "../src/db/sqlite";
import { EventEnricher } from "../src/decoder/enricher";
import { RpcPool } from "../src/rpc/pool";
import { EventStreamHub } from "../src/stream/hub";
import { EventPoller } from "../src/worker/poller";

const { values } = parseArgs({
  options: {
    "duration-sec": { type: "string", default: "20" },
    "interval-ms": { type: "string", default: "5000" },
  },
});

async function main(): Promise<void> {
  const durationSec = Math.max(5, Number(values["duration-sec"]) || 20);
  const intervalMs = Math.max(1000, Number(values["interval-ms"]) || 5000);
  const config = loadEnv();

  const repo = new SqliteRepository(":memory:");
  const rpcPool = new RpcPool({
    testnet: [],
    mainnet: getRpcUrlsForNetwork("mainnet", config),
    futurenet: [],
  });
  const hub = new EventStreamHub();
  const enricher = new EventEnricher(rpcPool, {
    enableContractSpec: config.ENABLE_CONTRACT_SPEC_DECODING,
  });

  let sep41Count = 0;
  let specCount = 0;
  const unsubscribe = hub.subscribe(
    (ev) => {
      if (ev.enriched?.standard === "sep41") sep41Count += 1;
      else if (ev.enriched?.standard === "contract_spec") specCount += 1;
    },
    { network: "mainnet" },
  );

  // Start slightly behind latest ledger so we exercise real Mainnet event ingestion & pagination.
  const latestLedger = await rpcPool.execute(
    "mainnet",
    async (server) => (await server.getLatestLedger()).sequence,
  );
  await repo.setCursor("mainnet", Math.max(1, latestLedger - 10), null);

  const poller = new EventPoller(repo, rpcPool, hub, {
    intervalMs,
    maxEventsPerPoll: config.MAX_EVENTS_PER_POLL,
    maxPagesPerPoll: config.MAX_PAGES_PER_POLL,
    historyLimit: 10_000,
    enricher,
  });

  let totalIngested = 0;
  let totalPages = 0;
  let totalCursorResets = 0;
  let totalErrors = 0;

  const deadline = Date.now() + durationSec * 1000;
  console.log(
    `Starting Mainnet soak test from ledger ${latestLedger - 10} for ${durationSec}s...`,
  );

  while (Date.now() < deadline) {
    const summary = await poller.runOnce();
    totalIngested += summary.ingested;
    totalPages += summary.pages;
    totalCursorResets += summary.cursorResets;
    totalErrors += summary.errors.length;
    console.log(
      JSON.stringify({
        ranAt: summary.ranAt,
        ingested: summary.ingested,
        pages: summary.pages,
        cursorResets: summary.cursorResets,
        errors: summary.errors,
        rssMb: Math.round(process.memoryUsage().rss / (1024 * 1024)),
      }),
    );
    if (Date.now() + intervalMs < deadline) {
      await new Promise((r) => setTimeout(r, intervalMs));
    } else {
      break;
    }
  }

  unsubscribe();
  await repo.close();

  console.log(
    JSON.stringify(
      {
        status: totalErrors === 0 ? "PASS" : "WARN",
        totalIngested,
        totalPages,
        totalCursorResets,
        sep41Enriched: sep41Count,
        contractSpecEnriched: specCount,
        totalErrors,
      },
      null,
      2,
    ),
  );
  if (totalErrors > 0) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error("Mainnet soak test failed:", err);
  process.exit(1);
});
