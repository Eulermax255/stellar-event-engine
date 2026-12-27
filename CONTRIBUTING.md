# Contributing to `stellar-event-engine`

Thanks for helping make Soroban event streaming and webhooks simple, reliable, and self-hostable!

Please read our [Code of Conduct](CODE_OF_CONDUCT.md) and report security issues privately via [SECURITY.md](SECURITY.md).

## Prerequisites

- **Node.js** `>= 22.12.0`
- **pnpm** `10+`
- **Python** `3.9+` (for `packages/python-sdk`)
- **Helm** `3.14+` (for `charts/stellar-event-engine`)

## Local Setup

```bash
git clone https://github.com/Eulermax255/stellar-event-engine.git
cd stellar-event-engine
cp .env.example .env
pnpm install
pnpm run dev
```

Verify the server:

```bash
curl http://localhost:3020/api/v1/health/ready
```

## Before Opening a PR

```bash
pnpm run format:check
pnpm run lint --max-warnings=0
pnpm run typecheck && pnpm run typecheck:test
pnpm test
pnpm run build
pnpm exec tsc -p packages/sdk/tsconfig.json --noEmit
pnpm exec tsc -p packages/sdk/tsconfig.json
node --test packages/sdk/test/sdk.test.js
python3 -m compileall -q packages/python-sdk/stellar_event_engine
PYTHONPATH=packages/python-sdk python3 -m unittest discover -s packages/python-sdk/tests
```
