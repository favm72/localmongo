"""pytest fixtures for testing against LocalMongo. Copy this file into your own project.

* `localmongo` (once per test run, or once per worker with `pytest -n 4`): starts a throwaway,
  in-memory LocalMongo server on a free port and connects a client to it.
* `db` (once per test): a brand-new, empty database on that server, dropped afterwards.
* `seed` (optional): loads seed/<name>/<collection>.json files into the test's database.

These tests never use your persistent development instance (port 27017): they start their own
server, and they ignore MONGODB_URI on purpose, so no development data can leak into a test.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import uuid
from pathlib import Path

import pytest
from bson import json_util
from pymongo import MongoClient

SEED_DIR = Path(__file__).resolve().parent.parent / "seed"


def find_executable() -> str:
    """LOCALMONGO_EXE, the newest build in a parent folder's target/, or `localmongo` on the PATH."""
    if exe := os.environ.get("LOCALMONGO_EXE"):
        return exe
    name = "localmongo.exe" if os.name == "nt" else "localmongo"
    for parent in Path(__file__).resolve().parents:
        found = [c for c in (parent / "target" / p / name for p in ("debug", "release")) if c.exists()]
        if found:
            return str(max(found, key=lambda c: c.stat().st_mtime))
    if exe := shutil.which("localmongo"):
        return exe
    raise RuntimeError("localmongo executable not found: run `cargo build`, put it on the PATH or set LOCALMONGO_EXE")


@pytest.fixture(scope="session")
def localmongo():
    proc = subprocess.Popen(
        [find_executable(), "serve", "--in-memory", "--port", "0", "--exit-with-parent", "--log-level", "warn"],
        stdin=subprocess.PIPE,  # --exit-with-parent: the server stops when this pipe closes, even if we crash
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    try:
        line = proc.stdout.readline()  # {"uri": "mongodb://127.0.0.1:61234/", "persistent": false, ...}
        if not line:
            raise RuntimeError("localmongo exited before reporting its port")
        ready = json.loads(line)
        assert ready["persistent"] is False, "tests must run on an in-memory server"
        client = MongoClient(ready["uri"])
    except BaseException:
        proc.kill()
        raise
    try:
        yield client
    finally:
        # Stop the server first, then close the client: the OS resets the connections, so no
        # sockets are left waiting in TIME_WAIT (this matters in very large suites).
        proc.kill()
        proc.wait()
        client.close()


@pytest.fixture
def db(localmongo):
    name = f"t_{uuid.uuid4().hex[:12]}"
    yield localmongo[name]
    localmongo.drop_database(name)


def load_documents(path: Path) -> list[dict]:
    """Reads an Extended JSON file: either a JSON array or one document per line."""
    text = path.read_text(encoding="utf-8").strip()
    if text.startswith("["):
        return json_util.loads(text)
    return [json_util.loads(line) for line in text.splitlines() if line.strip()]


@pytest.fixture
def seed(db):
    """`seed("shop")` loads every seed/shop/<collection>.json file into the test's database."""

    def load(source: str) -> None:
        for file in sorted((SEED_DIR / source).glob("*.json")):
            db[file.stem].insert_many(load_documents(file))

    return load
