"""Reading and checking inputs: telemetry.raw.v1 records and POST /v1/predict bodies. No Kafka, no model.

The prediction itself comes from scorer.Scorer (the one scoring path of the consumer and the endpoint,
FR-DET-05); `handle_predict` receives it as a function, so this module stays a pure contract check.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

RAW_SCHEMA = "schemas/telemetry-raw-event.1.0.json"
SCORED_SCHEMA = "schemas/telemetry-scored-event.1.0.json"


class PoisonRecord(Exception):
    """A record that can never be processed (not JSON, or not a telemetry.raw.v1 record). Goes to the DLQ."""


def load_validator(contracts_dir: Path, schema: str) -> Draft202012Validator:
    path = contracts_dir / schema
    with path.open(encoding="utf-8") as f:
        return Draft202012Validator(json.load(f), format_checker=FormatChecker())


def parse_raw(value: bytes | None, validator: Draft202012Validator) -> dict[str, Any]:
    """Decode and check one telemetry.raw.v1 value. Raises PoisonRecord with a short reason."""
    if value is None:
        raise PoisonRecord("empty record value")
    try:
        record = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as err:
        raise PoisonRecord(f"not UTF-8 JSON: {err}") from None
    errors = sorted(validator.iter_errors(record), key=lambda e: list(e.absolute_path))
    if errors:
        first = errors[0]
        where = "/" + "/".join(str(p) for p in first.absolute_path)
        raise PoisonRecord(f"not a telemetry-raw-event 1.0 record: {where}: {first.message}"[:500])
    return record


# ------------------------------------------------------------ POST /v1/predict (openapi/detection-api.yaml)
BATCH_SCHEMA = "schemas/telemetry-batch.1.0.json"
MAX_PREDICT_BYTES = 256 * 1024
MAX_PREDICT_EVENTS = 100


def load_predict_validator(contracts_dir: Path) -> Draft202012Validator:
    """PredictRequest of the OpenAPI contract: 1-100 events of the ingest contract's event shape."""
    with (contracts_dir / BATCH_SCHEMA).open(encoding="utf-8") as f:
        batch = json.load(f)
    schema = {
        "type": "object",
        "additionalProperties": False,
        "required": ["events"],
        "properties": {
            "events": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_PREDICT_EVENTS,
                "items": {"$ref": "#/$defs/event"},
            }
        },
        "$defs": batch["$defs"],
    }
    return Draft202012Validator(schema, format_checker=FormatChecker())


# events (each of the ingest contract's event shape) -> one `prediction` object per event, in order
Predictor = Callable[[list[dict[str, Any]]], list[dict[str, Any]]]


def handle_predict(
    body: bytes, validator: Draft202012Validator, predict: Predictor, now: Callable[[], datetime]
) -> tuple[int, dict[str, Any]]:
    """(HTTP status, JSON body) for one POST /v1/predict. Errors are RFC 9457 problem details."""
    checked = check_predict(body, validator)
    if isinstance(checked, tuple):
        return checked
    return predict_answer(checked, predict(checked), now)


def check_predict(body: bytes, validator: Draft202012Validator) -> list[dict[str, Any]] | tuple[int, dict]:
    """The events of a valid request, or the (status, problem details) to answer."""
    if len(body) > MAX_PREDICT_BYTES:
        return 413, _problem(413, "Payload Too Large", f"body larger than {MAX_PREDICT_BYTES} bytes")
    try:
        request = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return 400, _problem(400, "Bad Request", "body is not UTF-8 JSON")
    errors = sorted(validator.iter_errors(request), key=lambda e: list(e.absolute_path))
    if errors:
        where = "/" + "/".join(str(p) for p in errors[0].absolute_path)
        return 400, _problem(400, "Bad Request", f"{where}: {errors[0].message}"[:500])
    events: list[dict[str, Any]] = request["events"]
    return events


def predict_answer(
    events: list[dict[str, Any]], predictions: list[dict[str, Any]], now: Callable[[], datetime]
) -> tuple[int, dict[str, Any]]:
    return 200, {
        "scoredAt": iso_ms(now()),
        "predictions": [
            {"eventId": e["eventId"], "prediction": p} for e, p in zip(events, predictions, strict=True)
        ],
    }


def _problem(status: int, title: str, detail: str) -> dict[str, Any]:
    return {"status": status, "title": title, "detail": detail}


def iso_ms(moment: datetime) -> str:
    """2026-10-14T13:24:14.458Z, the timestamp style used across the platform."""
    moment = moment.astimezone(UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"
