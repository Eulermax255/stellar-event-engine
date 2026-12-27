import hashlib
import hmac
import time
import unittest

from stellar_event_engine import verify_webhook_signature


class TestWebhookSignature(unittest.TestCase):
    def test_valid_and_invalid_signatures(self) -> None:
        payload = '{"event":"transfer"}'
        secret = "whsec_py_test"
        ts = str(int(time.time()))
        digest = hmac.new(
            secret.encode("utf-8"),
            f"{ts}.{payload}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        sig = f"sha256={digest}"

        self.assertTrue(verify_webhook_signature(payload, secret, ts, sig))
        self.assertFalse(verify_webhook_signature('{"event":"bad"}', secret, ts, sig))

        old_ts = str(int(time.time()) - 600)
        old_digest = hmac.new(
            secret.encode("utf-8"),
            f"{old_ts}.{payload}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        self.assertFalse(
            verify_webhook_signature(payload, secret, old_ts, f"sha256={old_digest}", 300)
        )


if __name__ == "__main__":
    unittest.main()
