import base64
import binascii
import json

MAX_BYTES = 2_000_000
MAX_ROWS = 2500


def inputs(payload):
    if not isinstance(payload, dict):
        raise ValueError("Expected an input object")
    sources = []
    text = payload.get("text", "")
    if not isinstance(text, str) or len(text.encode("utf-8")) > MAX_BYTES:
        raise ValueError("Pasted text must be UTF-8 and no larger than 2 MB")
    if text.strip():
        sources.append(("pasted", text))
    files = payload.get("files", [])
    if not isinstance(files, list) or len(files) > 8:
        raise ValueError("Upload up to 8 files")
    total = len(text.encode("utf-8"))
    for item in files:
        if not isinstance(item, dict):
            raise ValueError("Invalid upload")
        name, data = item.get("name"), item.get("base64")
        if not isinstance(name, str) or len(name) > 255 or not isinstance(data, str) or len(data) > 2_666_668:
            raise ValueError("Invalid or oversized upload (2 MB per file)")
        try:
            raw = base64.b64decode(data, validate=True)
            total += len(raw)
            if len(raw) > MAX_BYTES or total > 4_000_000:
                raise ValueError("Uploads exceed 4 MB total or 2 MB per file")
            sources.append((name, raw.decode("utf-8-sig")))
        except (binascii.Error, UnicodeError) as error:
            raise ValueError("Uploads must be base64-encoded UTF-8 text") from error
    if not sources:
        raise ValueError("Paste input or upload at least one file")
    options = payload.get("options", {})
    if not isinstance(options, dict):
        raise ValueError("Expected an options object")
    return sources, options


def read_document(text):
    try:
        return json.loads(text)
    except (ValueError, RecursionError) as error:
        raise ValueError("Input does not contain valid JSON") from error


def obj(value, label):
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be an object")
    return value


def rows(value, label):
    if not isinstance(value, list) or len(value) > MAX_ROWS:
        raise ValueError(f"{label} must contain at most {MAX_ROWS} records")
    return value


def string(value, label, maximum=160):
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise ValueError(f"{label} must be a nonempty string up to {maximum} characters")
    return value


def integer(value, label, low, high):
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) < 24:
        value = int(value)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label} must be an integer from {low} to {high}")
    return value


def cli():
    import argparse
    from pathlib import Path
    parser = argparse.ArgumentParser(description=INFO["description"])
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument("--options", default="{}", help="JSON options object")
    args = parser.parse_args()
    uploads = []
    for path in args.files:
        with path.open("rb") as stream:
            raw = stream.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            parser.error("Each input file must be no larger than 2 MB")
        uploads.append({"name": path.name, "base64": base64.b64encode(raw).decode("ascii")})
    try:
        result = run({"files": uploads, "options": read_document(args.options)})
    except ValueError as error:
        parser.error(str(error))
    print(json.dumps(result, indent=2, allow_nan=False))

from collections import defaultdict
import time

INFO = {
    "title": "Queue Retry and Replay Planner",
    "description": "Turn exported queue jobs and failure history into a rate-limited, reviewable replay manifest.",
    "input_help": "Paste or upload AWS SQS Lambda Records, AWS CLI Messages JSON, or a JSON object containing jobs and failures. No job bodies are emitted or executed.",
    "source": "https://devpost.com/software/smart-meeting-assistant",
    "example": "queue-export.json",
}


def run(payload):
    sources, options = inputs(payload)
    now = integer(options.get("now_epoch_s", int(time.time())), "Now", 0, 4_102_444_800)
    base = integer(options.get("base_delay_s", 30), "Base delay", 1, 3600)
    cap = integer(options.get("max_delay_s", 3600), "Maximum delay", base, 86400)
    limit = integer(options.get("max_attempts", 5), "Maximum attempts", 1, 32)
    per_minute = integer(options.get("replays_per_minute", 15), "Per-minute cap", 1, 1000)
    jobs, history, reviews = {}, {}, []
    duplicates, total = 0, 0
    for _, raw in sources:
        data = obj(read_document(raw), "Queue export")
        if not ({"Records", "Messages", "jobs", "failures"} & data.keys()):
            raise ValueError("Expected Records, Messages, jobs, or failures")
        for kind in ("Records", "Messages", "jobs", "failures"):
            for item in rows(data.get(kind, []), kind):
                total += 1
                if total > MAX_ROWS:
                    raise ValueError(f"Use at most {MAX_ROWS} jobs and history entries")
                row = obj(item, "Queue entry")
                if kind == "failures":
                    ident = string(row.get("id"), "Job ID")
                    status = row.get("status")
                    if status not in ("retryable", "terminal", "completed"):
                        raise ValueError("Failure status must be retryable, terminal, or completed")
                    timestamp = integer(row.get("at_epoch_s"), "Failure time", 0, now)
                    attempts = integer(row.get("attempts", 1), "Attempts", 0, 1_000_000)
                    record = (timestamp, status, attempts)
                    history.setdefault(ident, set()).add(record)
                    continue
                if kind == "Records":
                    if row.get("eventSource") != "aws:sqs":
                        raise ValueError("Expected AWS SQS Lambda event Records")
                    ident, attributes = row.get("messageId"), row.get("attributes", {})
                    source = row.get("eventSourceARN", "lambda-sqs-export")
                elif kind == "Messages":
                    ident, attributes = row.get("MessageId"), row.get("Attributes", {})
                    source = "sqs-receive-message-export"
                else:
                    ident, attributes = row.get("id"), {"ApproximateReceiveCount": row.get("attempts", 0)}
                    source = row.get("queue", "job-export")
                ident = string(ident, "Job ID")
                source = string(source, "Queue reference", 1024)
                attributes = obj(attributes, "Message attributes")
                attempts = integer(attributes.get("ApproximateReceiveCount", 0),
                                   "Receive count", 0, 1_000_000)
                fifo = source.endswith(".fifo") or bool(attributes.get("MessageGroupId"))
                existing = jobs.get(ident)
                if existing is not None:
                    duplicates += 1
                    if existing[0] != source or existing[2] != fifo:
                        raise ValueError("Same job ID occurs in different queue references")
                    attempts = max(attempts, existing[1])
                jobs[ident] = (source, attempts, fifo)
    if not jobs:
        raise ValueError("Upload at least one queue job")
    candidates = []
    for ident, (source, attempts, fifo) in sorted(jobs.items()):
        records = history.get(ident, set())
        try_count = max([attempts, *(a for _, _, a in records)])
        latest = max((at for at, _, _ in records), default=now)
        statuses = {status for at, status, _ in records if at == latest}
        stopped = {s for _, s, _ in records} & {"completed", "terminal"}
        if fifo:
            reason = "fifo-order-needs-review"
        elif len(statuses) > 1 or (statuses == {"retryable"} and stopped):
            reason = "conflicting-history"
        elif statuses == {"completed"}:
            reason = "already-completed"
        elif statuses == {"terminal"}:
            reason = "terminal-failure"
        elif try_count >= limit:
            reason = "attempt-cap-reached"
        elif not records:
            reason = "no-failure-confirmation"
        else:
            due = max(now, latest + min(cap, base * 2 ** max(0, try_count - 1)))
            candidates.append((due, ident, source, try_count))
            continue
        reviews.append({"job_id": ident, "queue": source, "reason": reason})
    plan = []
    slots = defaultdict(int)
    for due, ident, source, attempts in sorted(candidates):
        minute = due // 60
        while slots[minute] >= per_minute:
            minute += 1
        slots[minute] += 1
        plan.append({"job_id": ident, "queue": source, "earliest_epoch_s": max(due, minute * 60),
                     "next_attempt": attempts + 1})
    plan.sort(key=lambda x: (x["earliest_epoch_s"], x["job_id"]))
    return {"mode": "plan-only", "as_of_epoch_s": now, "duplicate_job_records": duplicates,
            "orphan_history_ids": sorted(history.keys() - jobs.keys()),
            "replay_manifest": plan, "hold_for_review": reviews}


if __name__ == "__main__":
    cli()
