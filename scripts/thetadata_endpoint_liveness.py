"""TCP-only watchdog liveness; never an MDDS readiness or entitlement check."""
import socket
from urllib.parse import urlsplit


def endpoint_liveness(base_url, *, connector=socket.create_connection):
    """Return 0 if reachable, 1 for absent default local, otherwise 2.

    Only a missing default local listener permits the shell's existing startup
    path. A remote, custom-port or invalid configuration must not create a
    second local terminal. No HTTP bytes or source authentication are sent.
    """
    try:
        endpoint = urlsplit(base_url)
        if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
            return 2
        port = endpoint.port or (443 if endpoint.scheme == "https" else 80)
    except (TypeError, ValueError, AttributeError):
        return 2
    default_local = endpoint.hostname in ("127.0.0.1", "localhost", "::1") and port == 25503
    try:
        with connector((endpoint.hostname, port), timeout=2):
            return 0
    except OSError:
        return 1 if default_local else 2


def main():
    try:
        from data_providers.providers.thetadata import configured_base_url

        base_url = configured_base_url()
    except Exception:
        # Unknown configuration is never permission to start another terminal.
        return 2
    return endpoint_liveness(base_url)


if __name__ == "__main__":
    raise SystemExit(main())
