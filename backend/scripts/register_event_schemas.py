"""Validate and publish the versioned event contracts to Schema Registry.

The script uses the Confluent-compatible JSON Schema API implemented by the
local registry.  It is safe to run repeatedly: registering an identical schema
returns its existing ID, while incompatible changes are rejected by the
registry instead of being silently accepted by a worker.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = ROOT / "proto" / "events"


def _subject(path: Path) -> str:
    return path.name.removesuffix(".schema.json")


def _post(url: str, payload: dict[str, object]) -> dict[str, object]:
    request = Request(
        url,
        data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        method="POST",
    )
    with urlopen(request, timeout=15) as response:  # nosec B310 -- endpoint is explicit local/runtime config
        return json.loads(response.read().decode("utf-8"))


def validate(paths: list[Path]) -> None:
    from jsonschema import Draft202012Validator

    for path in paths:
        document = json.loads(path.read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(document)
        if path.name != "event-envelope.v1.schema.json":
            if document.get("allOf") != [{"$ref": "event-envelope.v1.schema.json"}]:
                raise ValueError(f"{path.name} must compose the immutable v1 envelope")
            event_type = document.get("properties", {}).get("event_type", {}).get("const")
            if not isinstance(event_type, str) or not event_type.endswith(".v1"):
                raise ValueError(f"{path.name} must pin an event_type ending in .v1")


def publish(base_url: str, paths: list[Path]) -> list[tuple[str, int]]:
    results: list[tuple[str, int]] = []
    for path in paths:
        document = json.loads(path.read_text(encoding="utf-8"))
        body: dict[str, object] = {"schema": json.dumps(document, separators=(",", ":")), "schemaType": "JSON"}
        if path.name != "event-envelope.v1.schema.json":
            body["references"] = [{"name": "event-envelope.v1.schema.json", "subject": "event-envelope.v1", "version": 1}]
        try:
            response = _post(f"{base_url.rstrip('/')}/subjects/{_subject(path)}/versions", body)
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Schema Registry rejected {_subject(path)}: {detail}") from exc
        results.append((_subject(path), int(response["id"])))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate or publish XunTradeAgent Kafka JSON schemas")
    parser.add_argument("--publish", action="store_true", help="publish after local validation")
    parser.add_argument("--url", default=os.getenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"))
    args = parser.parse_args()
    paths = sorted(SCHEMA_DIR.glob("*.schema.json"), key=lambda path: (path.name != "event-envelope.v1.schema.json", path.name))
    validate(paths)
    if not args.publish:
        print(f"validated {len(paths)} event schemas")
        return
    for subject, schema_id in publish(args.url, paths):
        print(f"published {subject} id={schema_id}")


if __name__ == "__main__":
    main()
