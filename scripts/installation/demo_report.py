"""Verify the two destinations against the same source snapshot and Core run."""

import json
import re
import shutil
from html import escape

from .demo import ASSETS, STATE

ASSET_NAMES = ("settlement-review.css", "settlement-review.js", "index.html", "page.js", "page.css")
WRITE_TABLES = {
    "write-comparisons": ("comparisons", "comparison rows", "comparison row"),
    "write-totals": ("totals", "batch totals", "batch total row"),
}
STEP_KINDS = {"compare-lines": "query", "write-comparisons": "sink", "write-totals": "sink"}
RUN_ID = re.compile(r"review-[A-Za-z0-9_-]{1,40}")
LOCAL_NEXT_STEP = (
    "Check the launcher output for this attempt. Run python3 -m scripts.installation.demo again to "
    "replace this report with a new run, or run python3 -m scripts.installation.demo reset to restore "
    "the sample inputs and replace both reports."
)


def _copy_assets():
    results = STATE / "results"
    results.mkdir(parents=True, exist_ok=True)
    for name in ASSET_NAMES:
        shutil.copyfile(ASSETS / name, results / name)
    return results


def _write_report(model):
    pending = STATE / "next.json"
    pending.write_text(json.dumps(model))
    pending.replace(STATE / "results" / "report.json")


def _write_run_page(record, version_hash, run_id, meta, lineage):
    run_label = escape(run_id)
    edges = "".join(f"<li>{escape(edge)}</li>" for edge in lineage)
    status = escape(str(meta["status"]))
    duration = escape(str(meta.get("duration_ms", 0)))
    (STATE / "results" / f"{run_id}.html").write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Run {run_label}</title><link rel="stylesheet" href="page.css">
<main><a href="./">Latest settlement</a><h1>Run {run_label}</h1>
<p>Settlement Review · dev · {status} · {duration} ms</p>
<p>Version <code>{escape(version_hash)}</code></p>
<h2 id="lineage">Run lineage</h2><p>PostgreSQL · settlement</p><ul>{edges}</ul>
<h2>Core run record</h2><pre>{escape(json.dumps(record, indent=2))}</pre></main></html>""")


def progress_model(run_id=None):
    if run_id is None:
        detail = "Settlement Review is starting. This page will update when results are ready."
    else:
        if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
            raise ValueError("invalid run id")
        detail = f"Run {run_id} is in progress. This page will update when the run finishes."
    return {"state": "loading", "detail": detail}


def unavailable_model(detail="Verified settlement reports are unavailable for this attempt."):
    return {"state": "unavailable", "detail": detail, "nextStep": LOCAL_NEXT_STEP}


def _current_state():
    try:
        model = json.loads((STATE / "results" / "report.json").read_text())
    except (OSError, ValueError):
        return None
    return model.get("state") if isinstance(model, dict) else None


def publish_progress(demo, run_id=None):
    _copy_assets()
    _write_report(progress_model(run_id))


def publish_unavailable(demo, preserve=True):
    if preserve and _current_state() in ("partial", "error", "unavailable"):
        return
    _copy_assets()
    _write_report(unavailable_model())


def read_counts(demo, run_id):
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise ValueError("invalid run id")
    data = json.loads(
        demo.sql(f"""
        SELECT json_build_object(
            'comparisons', (SELECT count(*) FROM settlement_comparisons WHERE run_id = '{run_id}'),
            'totals', (SELECT count(*) FROM settlement_totals WHERE run_id = '{run_id}'));
    """)
    )
    if not isinstance(data, dict) or set(data) != {value[0] for value in WRITE_TABLES.values()}:
        raise ValueError("missing destination counts")
    counts = {}
    for key in ("comparisons", "totals"):
        value = data[key]
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError("invalid destination count")
        counts[key] = value
    return counts


def _verified_count(value):
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError("invalid write evidence")
    return value


def verify_failed(record, version, counts, run_id, version_hash):
    if not isinstance(run_id, str) or not RUN_ID.fullmatch(run_id):
        raise ValueError("invalid run id")
    if not isinstance(record, dict) or not isinstance(version, dict):
        raise ValueError("missing failure evidence")
    meta, timeline = record.get("metadata"), record.get("timeline")
    if not isinstance(meta, dict) or not isinstance(timeline, dict):
        raise ValueError("missing failure evidence")
    if (
        meta.get("status") != "failed"
        or meta.get("run_slug") != run_id
        or meta.get("pipeline_slug") != "settlement"
        or meta.get("environment_slug") != "dev"
        or meta.get("pipeline_version_spec_hash") != version_hash
        or version.get("spec_hash") != version_hash
        or timeline.get("status") != "failed"
        or timeline.get("run_slug") not in (None, run_id)
    ):
        raise ValueError("failure does not belong to this attempt")
    spec = version.get("spec")
    steps = spec.get("steps") if isinstance(spec, dict) else None
    if not isinstance(steps, list) or len(steps) != len(STEP_KINDS):
        raise ValueError("unexpected pipeline version")
    configured = {}
    for step in steps:
        if (
            not isinstance(step, dict)
            or step.get("slug") not in STEP_KINDS
            or step.get("kind") != STEP_KINDS[step["slug"]]
            or step["slug"] in configured
        ):
            raise ValueError("unexpected pipeline version")
        configured[step["slug"]] = step
    if set(configured) != set(STEP_KINDS):
        raise ValueError("unexpected pipeline version")
    failure = timeline.get("failure")
    if not isinstance(failure, dict):
        raise ValueError("missing failure step")
    failed_step = failure.get("step")
    if (
        failed_step not in STEP_KINDS
        or meta.get("failed_step") not in (None, failed_step)
    ):
        raise ValueError("unverified failure step")
    snapshots = timeline.get("snapshots")
    if not isinstance(snapshots, list):
        raise ValueError("missing run snapshots")
    seen = {}
    for snapshot in snapshots:
        if not isinstance(snapshot, dict):
            raise ValueError("invalid run snapshot")
        name = snapshot.get("step")
        if name not in STEP_KINDS or name in seen or snapshot.get("kind") != STEP_KINDS[name]:
            raise ValueError("unexpected run snapshot")
        source = snapshot.get("input")
        if (
            not isinstance(source, dict)
            or source.get("operation_ref") != name
            or source.get("data_source_slug") != "settlement"
        ):
            raise ValueError("unexpected run snapshot")
        seen[name] = snapshot
    query_rows = None
    if "compare-lines" in seen:
        output = seen["compare-lines"].get("output")
        details = output.get("details") if isinstance(output, dict) else None
        if isinstance(details, dict) and "row_count" in details:
            query_rows = _verified_count(details["row_count"])
        elif failed_step != "compare-lines":
            raise ValueError("unexpected query snapshot")
    if not isinstance(counts, dict) or set(counts) != {value[0] for value in WRITE_TABLES.values()}:
        raise ValueError("missing destination counts")
    normalized = {key: _verified_count(counts[key]) for key in ("comparisons", "totals")}
    writes = {}
    for name, (key, _plural, _singular) in WRITE_TABLES.items():
        rows = normalized[key]
        snapshot = seen.get(name)
        if snapshot is None:
            if rows != 0:
                raise ValueError("write evidence is inconsistent")
            writes[name] = (False, 0, False)
            continue
        outcome = snapshot["input"].get("sink_delivery_outcome")
        if name == failed_step and outcome == "confirmed":
            raise ValueError("a failed step cannot be confirmed")
        if outcome == "confirmed":
            output = snapshot.get("output")
            details = output.get("details") if isinstance(output, dict) else None
            row_count = _verified_count(details.get("row_count")) if isinstance(details, dict) else None
            if row_count is None or row_count != rows:
                raise ValueError("write evidence is inconsistent")
            writes[name] = (True, rows, True)
        elif outcome in ("failed", "unknown", "no_op"):
            if rows != 0:
                raise ValueError("write evidence is inconsistent")
            writes[name] = (False, 0, True)
        else:
            raise ValueError("unverified write outcome")
    if writes["write-comparisons"][0] and query_rows is not None and writes["write-comparisons"][1] != query_rows:
        raise ValueError("write evidence is inconsistent")
    confirmed = [name for name in WRITE_TABLES if writes[name][0]]
    partial_delivery = bool(confirmed) and len(confirmed) < len(WRITE_TABLES)
    state = "partial" if partial_delivery else "error"
    fragments = []
    for name, (_key, plural, singular) in WRITE_TABLES.items():
        is_confirmed, rows, has_snapshot = writes[name]
        if is_confirmed:
            unit = singular if rows == 1 else plural
            fragments.append(f"{name} wrote {rows} {unit}")
        elif has_snapshot or name == failed_step:
            fragments.append(f"{name} wrote no {plural}")
    if fragments:
        detail = f"Run failed at {failed_step}. " + "; ".join(fragments) + "."
    else:
        detail = f"Run failed at {failed_step}. No settlement rows were written for this attempt."
    if partial_delivery:
        next_step = (
            "After fixing the cause, run python3 -m scripts.installation.demo again to replace these "
            "partial writes and reports, or run python3 -m scripts.installation.demo reset to restore "
            "the sample inputs and replace both reports."
        )
    else:
        next_step = (
            "After fixing the cause, run python3 -m scripts.installation.demo again to replace this "
            "report with a new run, or run python3 -m scripts.installation.demo reset to restore the "
            "sample inputs and replace both reports."
        )
    lineage = []
    for name in WRITE_TABLES:
        is_confirmed, rows, _has_snapshot = writes[name]
        if is_confirmed:
            lineage.append(f"compare-lines → {name} · {rows} {'row' if rows == 1 else 'rows'} confirmed")
    lineage.append(f"{failed_step} · failed")
    model = {
        "state": state,
        "detail": detail,
        "nextStep": next_step,
        "runUrl": f"{run_id}.html",
        "lineageUrl": f"{run_id}.html#lineage",
    }
    return model, lineage


def publish_failure(demo, record, version, run_id, version_hash):
    try:
        counts = read_counts(demo, run_id)
        model, lineage = verify_failed(record, version, counts, run_id, version_hash)
    except (AttributeError, KeyError, TypeError, ValueError):
        publish_unavailable(demo, preserve=False)
        return
    _copy_assets()
    _write_run_page(record, version_hash, run_id, record["metadata"], lineage)
    _write_report(model)


def verify(record, version, data):
    meta = record["metadata"]
    run_id = meta["run_slug"]
    rows, totals = data["comparisons"], data["totals"]
    if (
        meta["status"] != "succeeded"
        or meta["pipeline_slug"] != "settlement"
        or meta["environment_slug"] != "dev"
        or meta["pipeline_version_spec_hash"] != version["spec_hash"]
        or not rows
        or not totals
        or len(totals) != 1
    ):
        raise ValueError("missing or inconsistent settlement evidence")
    batch = totals[0]
    ledger = {(r["provider_event_id"], r["event_type"], r["currency"]): r for r in data["ledger"]}
    comparisons = []
    matched = []
    for line, row in zip(data["lines"], rows, strict=True):
        entry = ledger.get((line["provider_event_id"], line["event_type"], line["currency"]))
        amount = entry["ledger_gross"] if entry else None
        expected = dict(
            line,
            ledger_gross=amount,
            ledger_order_id=entry["order_id"] if entry else None,
            difference=line["reported_gross"] - amount if entry else None,
            unmatched=int(entry is None),
            run_id=run_id,
        )
        if (
            row != expected
            or any(line[k] != batch[k] for k in ("evaluation_id", "batch_id", "currency"))
            or row["reported_net"] != row["reported_gross"] - row["reported_fee"]
        ):
            raise ValueError("comparison disagrees with this run's settlement or ledger")
        if entry:
            matched.append(row)
        comparisons.append(
            {
                "reference": row["provider_event_id"],
                "kind": row["event_type"],
                "gross": row["reported_gross"],
                "expected": row["ledger_gross"],
            }
        )
    amounts = {key: sum(row[key] for row in rows) for key in ("reported_gross", "reported_fee", "reported_net")}
    if batch != dict(
        evaluation_id=rows[0]["evaluation_id"],
        batch_id=rows[0]["batch_id"],
        currency=rows[0]["currency"],
        run_id=run_id,
        line_count=len(rows),
        matched_count=len(matched),
        unmatched_count=len(rows) - len(matched),
        matched_ledger_gross=sum(r["ledger_gross"] for r in matched) if matched else None,
        matched_difference=sum(r["difference"] for r in matched) if matched else None,
        **amounts,
    ):
        raise ValueError("batch totals disagree with this run's comparisons")
    snapshots = record["timeline"]["snapshots"]
    steps = {step["slug"]: step for step in version["spec"]["steps"]}
    counts = {"compare-lines": len(rows), "write-comparisons": len(rows), "write-totals": 1}
    if (
        len(snapshots) != len(counts)
        or {s["step"] for s in snapshots} != counts.keys()
        or steps.keys() != counts.keys()
    ):
        raise ValueError("incomplete run snapshots")
    lineage = []
    for snapshot in snapshots:
        name = snapshot["step"]
        step = steps[name]
        source = snapshot["input"]
        output = snapshot["output"]["details"]
        if (
            source["operation_ref"] != name
            or source["data_source_slug"] != "settlement"
            or output["row_count"] != counts[name]
            or snapshot["kind"] != step["kind"]
        ):
            raise ValueError("unexpected step evidence")
        if step["kind"] == "sink":
            if source["sink_delivery_outcome"] != "confirmed" or step["sink"]["input"] != "compare-lines":
                raise ValueError("unconfirmed delivery")
            lineage.append(f"{step['sink']['input']} → {name} · {output['row_count']} rows confirmed")
    model = {
        "state": "ready",
        "currency": batch["currency"],
        "net": batch["reported_net"],
        "fees": batch["reported_fee"],
        "comparisons": comparisons,
        "runUrl": f"{run_id}.html",
        "lineageUrl": f"{run_id}.html#lineage",
    }
    return model, lineage


def publish(demo, record, version):
    data = json.loads(
        demo.sql("""
        SELECT json_build_object(
            'lines', (SELECT json_agg(l ORDER BY line_id) FROM settlement_demo_lines l),
            'ledger', COALESCE((SELECT json_agg(b) FROM settlement_demo_ledger b), '[]'),
            'comparisons', (SELECT json_agg(c ORDER BY line_id) FROM settlement_comparisons c),
            'totals', (SELECT json_agg(t) FROM settlement_totals t));
    """)
    )
    model, lineage = verify(record, version, data)
    _copy_assets()
    meta = record["metadata"]
    _write_run_page(record, version["spec_hash"], meta["run_slug"], meta, lineage)
    _write_report(model)
    return f"http://127.0.0.1:{demo.port(8080)}/"
