"""Verify the two destinations against the same source snapshot and Core run."""

import json
import shutil
from html import escape

from .demo import ASSETS, STATE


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
    results = STATE / "results"
    for name in ("settlement-review.css", "settlement-review.js", "index.html", "page.js", "page.css"):
        shutil.copyfile(ASSETS / name, results / name)
    meta = record["metadata"]
    run_id = escape(meta["run_slug"])
    edges = "".join(f"<li>{escape(edge)}</li>" for edge in lineage)
    (results / model["runUrl"]).write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Run {run_id}</title><link rel="stylesheet" href="page.css">
<main><a href="./">Latest settlement</a><h1>Run {run_id}</h1>
<p>Settlement Review · dev · {escape(meta["status"])} · {meta["duration_ms"]} ms</p>
<p>Version <code>{escape(version["spec_hash"])}</code></p>
<h2 id="lineage">Run lineage</h2><p>PostgreSQL · settlement</p><ul>{edges}</ul>
<h2>Core run record</h2><pre>{escape(json.dumps(record, indent=2))}</pre></main></html>""")
    pending = STATE / "next.json"
    pending.write_text(json.dumps(model))
    pending.replace(results / "report.json")
    return f"http://127.0.0.1:{demo.port(8080)}/"
