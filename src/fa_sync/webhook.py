"""Optional non-fatal webhook notification after upload completion."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from typing import Any

from . import __version__

log = logging.getLogger("fa_sync.webhook")


def send_webhook(url: str, payload: dict[str, Any], timeout_sec: float = 10.0) -> bool:
    """POST completion summary JSON to webhook URL. Returns True on 2xx."""
    if not url:
        return False
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "User-Agent": f"flight-sync/{__version__}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            status = getattr(resp, "status", 200)
            return 200 <= status < 300
    except (urllib.error.URLError, OSError, ValueError) as exc:
        log.warning("webhook delivery failed", extra={"error": str(exc)})
        return False
