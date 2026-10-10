"""Docker HEALTHCHECK: `python -m newsagent.common.healthcheck`."""

import os
import sys
import urllib.request


def main() -> int:
    port = os.environ.get("HEALTH_PORT", "8080")
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3) as r:
            return 0 if r.status == 200 else 1
    except Exception:  # noqa: BLE001
        return 1


if __name__ == "__main__":
    sys.exit(main())
