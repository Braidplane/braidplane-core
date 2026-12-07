#!/usr/bin/env python3
"""Summarize query creation failures without printing raw runtime logs."""

from collections import deque
import json
import re
import sys


ROUTE = "/api/organizations/:slug/data-sources/:ds_slug/queries"
ERROR_FIELDS = ("error.type", "error.kind", "error.category")
CLASSIFICATION = re.compile(r"[A-Za-z0-9_]{1,64}")
TRACE_ID = re.compile(r"[0-9a-f]{32}")
SQL_STATE = re.compile(r"[0-9A-Z]{5}")
METHODS = {
    "service/queriessvc.Service.Create",
    "service/datasourcessvc.Service.FindBySlug",
    "postgres/queries.Repository.Create",
}


def diagnostics(lines):
    related = {}
    failures = deque(maxlen=5)
    for line in lines:
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(event, dict):
            continue
        trace = event.get("trace_id")
        details = {
            key: event[key] for key in ERROR_FIELDS
            if isinstance(event.get(key), str) and CLASSIFICATION.fullmatch(event[key])
        }
        sql_state = event.get("error.sqlstate")
        if isinstance(sql_state, str) and SQL_STATE.fullmatch(sql_state):
            details["error.sqlstate"] = sql_state
        method = event.get("braidplane.method")
        if (isinstance(trace, str) and TRACE_ID.fullmatch(trace)
                and isinstance(method, str) and method in METHODS and details):
            related.setdefault(trace, deque(maxlen=8)).append({"method": method, **details})
        status = event.get("http.status_code")
        if (event.get("braidplane.event") == "http.request.completed"
                and event.get("http.method") == "POST" and event.get("http.route") == ROUTE
                and type(status) is int and 500 <= status <= 599):
            causes = list(related.pop(trace, ())) if isinstance(trace, str) else []
            failures.append({"operation": "createQuery", "status": status, **details, "methods": causes})
    return failures


if __name__ == "__main__":
    for failure in diagnostics(sys.stdin):
        print("Bruno query creation failure:", json.dumps(failure))
