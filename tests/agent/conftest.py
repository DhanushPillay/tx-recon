from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from src.agent.snapshot import load_snapshot
from src.agent.tools import ReconTools
from src.agent.workspace import make_server

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "recon_cases.yaml"
SEED_PATH = REPO_ROOT / "console" / "seed" / "transactions.json"


@pytest.fixture(scope="session")
def fixture_snapshot():
    return load_snapshot(FIXTURE_PATH)


@pytest.fixture(scope="session")
def seed_snapshot():
    return load_snapshot(SEED_PATH)


@pytest.fixture
def fixture_tools(fixture_snapshot):
    return ReconTools(fixture_snapshot)


@pytest.fixture
def live_server(fixture_snapshot):
    server = make_server(port=0, snapshot=fixture_snapshot)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    # serve_forever only returns after shutdown(); wait until the socket answers.
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            import socket

            with socket.create_connection((host, port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.02)
    yield server
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
