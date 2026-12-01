"""Canonical resource log frames and deterministic checkpoint reconstruction."""

import json

from .engine import digest, integer, require, rows, text


def genesis(resource):
    return digest(["resource_genesis", resource])


def identity(edit):
    """Logical field an edit applies to: its recorded identity, else its spelling."""
    return edit.get("field", edit["key"])


def edits(value):
    require(isinstance(value, list) and 0 < len(value) <= 64, "invalid_edits")
    keys, fields, normalized = set(), set(), []
    for edit in value:
        require(isinstance(edit, dict), "invalid_edit")
        key = text(edit["key"])
        if "field" in edit:
            text(edit["field"])
        field = identity(edit)
        # Spellings and resolved identities share one edit-conflict domain.
        require(key not in keys and field not in fields, "duplicate_edit_key", key=key)
        keys.add(key)
        fields.add(field)
        op = edit["action"]
        allowed = {"key", "action"}
        if op == "put":
            allowed.add("value")
        else:
            require(op == "remove", "unknown_edit_action")
        require(allowed <= edit.keys() <= allowed | {"expect", "field"}, "invalid_edit_fields")
        if "expect" in edit:
            expectation = edit["expect"]
            require(isinstance(expectation, dict) and (set(expectation) == {"value"} or
                    (set(expectation) == {"absent"} and expectation["absent"] is True)),
                    "invalid_expectation", key=key)
        normalized.append(edit)
    return sorted(normalized, key=lambda item: item["key"])


def change(state, operations):
    from .engine import encode

    result = dict(state)
    for edit in operations:
        field = identity(edit)
        if "expect" in edit:
            expectation = edit["expect"]
            matches = (field not in state if "absent" in expectation else
                       field in state and encode(state[field]) == encode(expectation["value"]))
            require(matches, "edit_precondition_failed", key=edit["key"])
        if edit["action"] == "put":
            result[field] = edit["value"]
        else:
            result.pop(field, None)
    return result


def frame(resource, index, parent, term, proposal, operations):
    return {"resource": resource, "index": index, "parent": parent,
            "term": term, "proposal": proposal, "edits": operations}


def parse_frame(value, resource, index, parent, floor):
    require(isinstance(value, dict) and value.keys() == {"resource", "index", "parent", "term", "proposal", "edits"},
            "invalid_branch_frame")
    require(value["resource"] == resource and integer(value["index"], 1) == index and value["parent"] == parent,
            "branch_not_contiguous", index=index)
    term = integer(value["term"], 1)
    require(term >= floor, "branch_epoch_regressed", index=index)
    return frame(resource, index, parent, term, text(value["proposal"]), edits(value["edits"]))


def canonical(db, resource):
    return rows(db, "SELECT * FROM committed_frames WHERE resource=? ORDER BY idx", (resource,))


def state_at(commits, index):
    state = {}
    for entry in commits[:index]:
        state = change(state, json.loads(entry["frame"])["edits"])
    return state


def tip(resource, commits, index=None):
    end = len(commits) if index is None else index
    return (end, commits[end - 1]["hash"] if end else genesis(resource))
