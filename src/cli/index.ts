#!/usr/bin/env node
import { parseArgs } from "node:util";

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    url: { type: "string", default: process.env.EVENT_ENGINE_URL ?? "http://localhost:3020" },
    "api-key": { type: "string", default: process.env.EVENT_ENGINE_API_KEY ?? "" },
    network: { type: "string" },
    contract: { type: "string" },
    limit: { type: "string" },
    subscription: { type: "string" },
    "start-ledger": { type: "string" },
    "end-ledger": { type: "string" },
    source: { type: "string" },
    help: { type: "boolean", short: "h", default: false },
  },
});

const command = positionals[0];

function usage(): void {
  console.log(`Usage: event-engine <command> [options]

Commands:
  health                 Check /api/v1/health/ready
  cursors                Inspect per-network polling cursors
  subscriptions          List event subscriptions (optional --network)
  events                 Query stored events (optional --network, --contract, --limit)
  replay                 Replay events (--subscription, --network, --start-ledger, [--end-ledger], [--source local|rpc|archive])
  backfill               Backfill ledger range from RPC or archive (--network, --start-ledger, --end-ledger, [--subscription], [--contract], [--source rpc|archive])
  poll                   Trigger POST /api/v1/polls/run
  dlq                    List dead-lettered deliveries

Options:
  --url <url>            Service base URL (default: http://localhost:3020)
  --api-key <key>        API key header value (or EVENT_ENGINE_API_KEY)
  -h, --help             Show this help`);
}

async function apiRequest(path: string, init: RequestInit = {}): Promise<unknown> {
  const baseUrl = String(values.url).replace(/\/+$/, "");
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (values["api-key"]) {
    headers["x-api-key"] = String(values["api-key"]);
  }
  const res = await fetch(`${baseUrl}${path}`, { ...init, headers });
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}: ${text}`);
  }
  return text ? JSON.parse(text) : null;
}

async function main(): Promise<void> {
  if (values.help || !command) {
    usage();
    return;
  }

  let output: unknown;
  switch (command) {
    case "health":
      output = await apiRequest("/api/v1/health/ready");
      break;
    case "cursors":
      output = await apiRequest("/api/v1/cursors");
      break;
    case "subscriptions": {
      const qs = values.network ? `?network=${encodeURIComponent(values.network)}` : "";
      output = await apiRequest(`/api/v1/subscriptions${qs}`);
      break;
    }
    case "events": {
      const params = new URLSearchParams();
      if (values.network) params.set("network", values.network);
      if (values.contract) params.set("contractId", values.contract);
      if (values.limit) params.set("limit", values.limit);
      const qs = params.toString();
      output = await apiRequest(`/api/v1/events${qs ? `?${qs}` : ""}`);
      break;
    }
    case "replay": {
      if (!values.subscription || !values.network || !values["start-ledger"]) {
        throw new Error("replay requires --subscription, --network, and --start-ledger");
      }
      const payload: Record<string, unknown> = {
        subscriptionId: values.subscription,
        network: values.network,
        startLedger: Number(values["start-ledger"]),
      };
      if (values["end-ledger"]) {
        payload.endLedger = Number(values["end-ledger"]);
      }
      if (values.source) {
        payload.source = values.source;
      }
      output = await apiRequest("/api/v1/replays", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      break;
    }
    case "backfill": {
      if (!values.network || !values["start-ledger"] || !values["end-ledger"]) {
        throw new Error("backfill requires --network, --start-ledger, and --end-ledger");
      }
      const payload: Record<string, unknown> = {
        network: values.network,
        startLedger: Number(values["start-ledger"]),
        endLedger: Number(values["end-ledger"]),
        source: values.source ?? "rpc",
      };
      if (values.subscription) payload.subscriptionId = values.subscription;
      if (values.contract) payload.contractIds = [values.contract];
      if (values.limit) payload.limit = Number(values.limit);
      output = await apiRequest("/api/v1/backfills", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      break;
    }
    case "poll":
      output = await apiRequest("/api/v1/polls/run", { method: "POST" });
      break;
    case "dlq":
      output = await apiRequest("/api/v1/deliveries/dlq");
      break;
    default:
      usage();
      process.exitCode = 1;
      return;
  }

  console.log(JSON.stringify(output, null, 2));
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
