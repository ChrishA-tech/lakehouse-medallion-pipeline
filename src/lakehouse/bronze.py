"""Bronze layer: immutable landing of raw live payloads.

Each payload is stored once under its SHA-256 hash with a manifest
recording the source URL, ingestion timestamp and schema version.
Re-landing identical bytes is a no-op. Reading a payload verifies the
hash, so a corrupted or edited bronze file is detected, not trusted.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .errors import BronzeCorruptionError


@dataclass(frozen=True)
class BronzeRecord:
    source: str
    source_url: str
    payload_hash: str
    ingested_at: str
    schema_version: str
    byte_count: int
    payload_path: str
    already_landed: bool

    def as_dict(self):
        return {
            "source": self.source,
            "source_url": self.source_url,
            "payload_hash": self.payload_hash,
            "ingested_at": self.ingested_at,
            "schema_version": self.schema_version,
            "byte_count": self.byte_count,
            "payload_path": self.payload_path,
            "already_landed": self.already_landed,
        }


def payload_hash(body):
    return hashlib.sha256(body).hexdigest()


def land_bronze(body, source, source_url, root, schema_version, ingested_at=None):
    """Land raw bytes immutably and return their BronzeRecord."""
    if not body:
        raise ValueError("refusing to land an empty bronze payload")
    moment = ingested_at or datetime.now(timezone.utc)
    ingested_text = moment.astimezone(timezone.utc).isoformat()
    digest = payload_hash(body)
    folder = (
        Path(root) / "bronze" / f"source={source}"
        / f"ingested_date={moment.astimezone(timezone.utc).date().isoformat()}"
    )
    folder.mkdir(parents=True, exist_ok=True)
    payload_path = folder / f"{digest}.json"
    manifest_path = folder / f"{digest}.meta.json"
    already = payload_path.exists()
    if already:
        verify_bronze(payload_path, digest)
    else:
        payload_path.write_bytes(body)
        manifest = {
            "source": source,
            "source_url": source_url,
            "payload_hash": digest,
            "ingested_at": ingested_text,
            "schema_version": schema_version,
            "byte_count": len(body),
        }
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return BronzeRecord(
        source=source,
        source_url=source_url,
        payload_hash=digest,
        ingested_at=ingested_text,
        schema_version=schema_version,
        byte_count=len(body),
        payload_path=str(payload_path),
        already_landed=already,
    )


def verify_bronze(payload_path, expected_hash):
    """Raise BronzeCorruptionError if stored bytes fail the hash check."""
    path = Path(payload_path)
    if not path.exists():
        raise BronzeCorruptionError(f"bronze payload missing: {path}")
    actual = payload_hash(path.read_bytes())
    if actual != expected_hash:
        raise BronzeCorruptionError(
            f"bronze payload hash mismatch for {path}: "
            f"expected {expected_hash}, found {actual}"
        )
    return True
