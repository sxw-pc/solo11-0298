"""Canonical resource log frames and deterministic checkpoint reconstruction."""

import json

from .engine import digest, integer, require, rows, text


def genesis(resource):
    return digest(["resource_genesis", resource])


def edits(value):
    require(isinstance(value, list) and 0 < len(value) <= 64, "invalid_edits")
    seen, normalized = set(), []
    for edit in value:
        require(isinstance(edit, dict), "invalid_edit")
        key = text(edit["key"])
        require(key not in seen, "duplicate_edit_key", key=key)
        seen.add(key)
        op = edit["action"]
        keys = {"key", "action"}
        if op == "put":
            keys.add("value")
        else:
            require(op == "remove", "unknown_edit_action")
        require(keys <= edit.keys() <= keys | {"expect"}, "invalid_edit_fields")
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
        key = edit["key"]
        if "expect" in edit:
            expectation = edit["expect"]
            matches = (key not in state if "absent" in expectation else
                       key in state and encode(state[key]) == encode(expectation["value"]))
            require(matches, "edit_precondition_failed", key=key)
        if edit["action"] == "put":
            result[key] = edit["value"]
        else:
            result.pop(key, None)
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
