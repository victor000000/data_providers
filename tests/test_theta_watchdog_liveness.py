"""A periodic watchdog must not touch a paused upstream source session."""
import importlib.util
from pathlib import Path
import socket
import threading

import pytest

from data_providers.providers import thetadata


spec = importlib.util.spec_from_file_location(
    "theta_endpoint_liveness", Path(__file__).parents[1] / "scripts/thetadata_endpoint_liveness.py"
)
liveness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(liveness)


def test_live_listener_receives_no_http_or_authentication():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        received = []

        def read_connection():
            peer, _ = server.accept()
            with peer:
                peer.settimeout(2)
                received.append(peer.recv(1))

        worker = threading.Thread(target=read_connection)
        worker.start()
        assert liveness.endpoint_liveness(f"http://127.0.0.1:{server.getsockname()[1]}/v3") == 0
        worker.join(3)
        assert not worker.is_alive()
        assert received == [b""]


@pytest.mark.parametrize(
    "endpoint,expected",
    [("http://127.0.0.1:25503/v3", 1), ("http://localhost:25503/v3", 1),
     ("http://[::1]:25503/v3", 1), ("http://127.0.0.1:25510/v3", 2),
     ("http://example.invalid:25503/v3", 2), ("ftp://127.0.0.1:25503", 2),
     ("http://localhost:invalid", 2), (None, 2)],
)
def test_only_default_local_failure_permits_startup(endpoint, expected):
    def unavailable(*args, **kwargs):
        raise ConnectionRefusedError()

    assert liveness.endpoint_liveness(endpoint, connector=unavailable) == expected


def test_configuration_resolution_never_loads_credentials(monkeypatch):
    monkeypatch.delenv("THETADATA_BASE_URL", raising=False)
    monkeypatch.setattr(thetadata, "_settings", lambda: {"base_url": "http://remote.invalid:25503/v3/"})

    def forbidden():
        raise AssertionError("Liveness must not load credentials or create a client")

    monkeypatch.setattr(thetadata, "load_api_key", forbidden)
    monkeypatch.setattr(thetadata, "get_client", forbidden)
    assert thetadata.configured_base_url() == "http://remote.invalid:25503/v3"
    monkeypatch.setenv("THETADATA_BASE_URL", "http://127.0.0.1:25510/v3/")
    assert thetadata.configured_base_url() == "http://127.0.0.1:25510/v3"


def test_missing_configuration_never_permits_local_fallback(monkeypatch):
    def invalid():
        raise ValueError("invalid configuration")

    monkeypatch.setattr(thetadata, "configured_base_url", invalid)
    assert liveness.main() == 2


def test_missing_configuration_api_never_permits_local_fallback(monkeypatch):
    monkeypatch.delattr(thetadata, "configured_base_url")
    assert liveness.main() == 2


def test_shell_uses_only_tcp_helper_before_existing_startup():
    script = (Path(__file__).parents[1] / "scripts/ensure_thetadata.sh").read_text()
    assert '"$PYTHON" "$CODE_HOME/scripts/thetadata_endpoint_liveness.py"' in script
    assert "/terminal/mdds/status" not in script
    assert "client.session.get" not in script
