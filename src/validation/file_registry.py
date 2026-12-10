import hashlib
import json
import logging
import os
import time

logger = logging.getLogger(__name__)

REGISTRY_NAME = ".processed_files.json"


def file_hash(path: str, chunk_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def _registry_path(data_dir: str) -> str:
    return os.path.join(data_dir, REGISTRY_NAME)


def load_registry(data_dir: str) -> dict:
    try:
        with open(_registry_path(data_dir), encoding="utf-8") as fh:
            reg = json.load(fh)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        logger.warning(
            f"file registry unreadable ({exc}); starting fresh — redelivery history lost"
        )
        return {}
    if not isinstance(reg, dict):
        logger.warning(
            "file registry is not a JSON object; starting fresh — redelivery history lost"
        )
        return {}
    return reg


def record_file(data_dir: str, path: str, batch_date: str | None) -> dict:
    digest = file_hash(path)
    reg = load_registry(data_dir)
    prior = reg.get(digest)
    seen_before = prior is not None
    first_seen_name = prior.get("name") if isinstance(prior, dict) else None
    reg[digest] = {
        "name": os.path.basename(path),
        "batch_date": batch_date,
        "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    tmp_path = _registry_path(data_dir) + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(reg, fh, indent=2)
        os.replace(tmp_path, _registry_path(data_dir))
    except OSError as exc:
        logger.warning(f"file registry write skipped: {exc}")
    if seen_before:
        logger.warning(
            f"redelivery: {os.path.basename(path)} matches known sha256 "
            f"(first seen as {first_seen_name}) — idempotent re-merge"
        )
    return {"sha256": digest, "seen_before": seen_before}
