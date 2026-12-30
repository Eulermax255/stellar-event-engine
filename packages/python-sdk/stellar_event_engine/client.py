"""Python client and webhook HMAC verifier for stellar-event-engine."""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Any

import httpx


def verify_webhook_signature(
    payload: str | bytes,
    secret: str,
    timestamp: str,
    signature_header: str,
    max_age_seconds: int = 300,
) -> bool:
    """Timing-safe verification of ``X-Event-Signature`` (``sha256=<hex>``)."""
    try:
        ts = float(timestamp)
    except ValueError:
        return False

    if max_age_seconds > 0 and abs(time.time() - ts) > max_age_seconds:
        return False

    raw = payload.decode("utf-8") if isinstance(payload, bytes) else payload
    provided = (
        signature_header[len("sha256=") :]
        if signature_header.startswith("sha256=")
        else signature_header
    )
    expected = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.{raw}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(provided, expected)


class StellarEventEngineClient:
    """Synchronous client for managing subscriptions, querying events, and triggering replays."""

    def __init__(
        self,
        base_url: str = "http://localhost:3020",
        api_key: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if api_key:
            headers["x-api-key"] = api_key
        self._client = httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout, headers=headers)

    def __enter__(self) -> StellarEventEngineClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _unwrap(self, resp: httpx.Response) -> Any:
        resp.raise_for_status()
        body = resp.json()
        if isinstance(body, dict) and "data" in body:
            return body["data"]
        return body

    def list_subscriptions(self, network: str | None = None) -> list[dict[str, Any]]:
        params = {"network": network} if network else {}
        return self._unwrap(self._client.get("/api/v1/subscriptions", params=params))  # type: ignore[no-any-return]

    def create_subscription(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._unwrap(self._client.post("/api/v1/subscriptions", json=payload))  # type: ignore[no-any-return]

    def list_events(
        self,
        network: str | None = None,
        contract_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if network:
            params["network"] = network
        if contract_id:
            params["contractId"] = contract_id
        return self._unwrap(self._client.get("/api/v1/events", params=params))  # type: ignore[no-any-return]

    def replay(
        self,
        subscription_id: str,
        network: str,
        start_ledger: int,
        end_ledger: int | None = None,
        source: str = "local",
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "subscriptionId": subscription_id,
            "network": network,
            "startLedger": start_ledger,
            "source": source,
        }
        if end_ledger is not None:
            payload["endLedger"] = end_ledger
        return self._unwrap(self._client.post("/api/v1/replays", json=payload))  # type: ignore[no-any-return]

    def backfill(
        self,
        network: str,
        start_ledger: int,
        end_ledger: int,
        subscription_id: str | None = None,
        contract_ids: list[str] | None = None,
        source: str = "rpc",
        limit: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "network": network,
            "startLedger": start_ledger,
            "endLedger": end_ledger,
            "source": source,
        }
        if subscription_id is not None:
            payload["subscriptionId"] = subscription_id
        if contract_ids is not None:
            payload["contractIds"] = contract_ids
        if limit is not None:
            payload["limit"] = limit
        return self._unwrap(self._client.post("/api/v1/backfills", json=payload))  # type: ignore[no-any-return]
