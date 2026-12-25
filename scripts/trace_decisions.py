"""Read-only decisions over trace auto and dispatch/resume JSON."""

from collections import Counter
from typing import Literal


FieldAction = Literal["review", "blocked", "partition", "selection", "equal", "observed"]
ReceiptAction = Literal["done", "reused", "failed", "fetch", "reconcile", "wait"]


def field_action(field: dict) -> FieldAction:
    state = field.get("state")
    if field.get("handoff") or state == "handoff":
        return "review"
    if field.get("blocked") or state == "blocked":
        return "blocked"
    if state not in ("confirmed_partition", "confirmed_selection"):
        return "equal" if state == "equal" else "observed"
    extent = "partition" if state == "confirmed_partition" else "selection"
    first, proofs = field.get("first"), field.get("findings")
    if field.get("extent") != extent or not isinstance(first, str) or not first.strip():
        return "review"
    if not isinstance(proofs, list) or not proofs:
        return "review"
    for proof in proofs:
        if not isinstance(proof, dict) or proof.get("first") != first or proof.get("extent") != extent:
            return "review"
        path = proof.get("evidence_branches")
        if not isinstance(path, list) or not path or not all(isinstance(k, str) and k.strip() for k in path):
            return "review"
    return extent


def query_ids(field: dict) -> list:
    return list(dict.fromkeys(qid for event in field.get("evidence", [])
                              for side in ("left", "right")
                              if (qid := event.get("query_ids", {}).get(side)) not in (None, "")))


def receipt_action(receipt: dict) -> ReceiptAction:
    if receipt.get("success") is False:
        return "failed"
    if receipt.get("success") is True:
        return "reused" if receipt["mode"] in ("inflight", "exact-cache", "detail-cache") else "done"
    if receipt.get("queryId"):
        return "fetch"
    return "reconcile" if receipt["phase"] == "unknown" else "wait"


def attempt_keys(receipt: dict) -> set[tuple[str, int]]:
    env = receipt["env"]
    keys = {(env, a["execution"]) for a in receipt.get("attempts", [])}
    if receipt.get("success") is None and receipt.get("execution") is not None:
        keys.add((env, receipt["execution"]))
    return keys


def preview(data: dict) -> dict:
    if not isinstance(data, dict) or ("fields" in data) == ("receipts" in data):
        raise ValueError("Expected one fields or receipts array")
    key, decide = ("fields", field_action) if "fields" in data else ("receipts", receipt_action)
    rows = data[key]
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("Expected an array of objects")
    result = {"actions": dict(Counter(map(decide, rows)))}
    if key == "receipts":
        result["physical_attempts"] = len({key for row in rows for key in attempt_keys(row)})
    return result
