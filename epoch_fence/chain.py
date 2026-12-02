"""Canonical resource log frames and deterministic checkpoint reconstruction."""

import json

from .engine import Refused, digest, encode, integer, require, rows, text


FRAME_KEYS = {"resource", "index", "parent", "term", "proposal", "edits"}
COMPOUND_FRAME_KEYS = {"resource", "index", "parent", "term", "proposal", "kind", "orders"}

# A work order may label its business purpose under any of these spellings; the
# canonical frame always records it as ``purpose``.
PURPOSE_KEYS = ("purpose", "tag", "group", "category", "label")
ORDER_ID_KEYS = ("id", "receipt", "order_id", "ticket", "name")
ORDER_EDITS_KEYS = ("edits", "ops", "actions", "changes")
ORDER_ALLOWED_KEYS = {"id", "edits", "expect", *PURPOSE_KEYS, *ORDER_ID_KEYS, *ORDER_EDITS_KEYS}


def genesis(resource):
    return digest(["resource_genesis", resource])


def expectation_target(edit, expectation):
    """The logical key an expectation compares.

    Legacy expectations name the edit's own key. A compound work order may guard
    on a different field (e.g. ``x == 1``) while writing another (``y = 7``),
    so an expectation may explicitly carry ``"key"``.
    """
    target = expectation.get("key", edit["key"]) if isinstance(expectation, dict) else edit["key"]
    return text(target)


def expectation_matches(state, key, expectation):
    if "absent" in expectation:
        return key not in state
    return key in state and encode(state[key]) == encode(expectation["value"])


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
            require(isinstance(expectation, dict) and expectation, "invalid_expectation", key=key)
            has_absent = "absent" in expectation
            has_value = "value" in expectation
            require(set(expectation) <= {"key", "value", "absent"}
                    and has_absent != has_value
                    and (not has_absent or expectation["absent"] is True)
                    and (("key" not in expectation) or isinstance(expectation["key"], str)
                         and bool(expectation["key"].strip())),
                    "invalid_expectation", key=key)
        normalized.append(edit)
    return sorted(normalized, key=lambda item: item["key"])


def change(state, operations):
    """Apply one atomic frame: every expect compares the frame's entry mirror."""
    result = dict(state)
    for edit in operations:
        key = edit["key"]
        if "expect" in edit:
            expectation = edit["expect"]
            target = expectation_target(edit, expectation)
            matches = expectation_matches(state, target, expectation)
            require(matches, "edit_precondition_failed", key=target)
        if edit["action"] == "put":
            result[key] = edit["value"]
        else:
            result.pop(key, None)
    return result


def apply_sequential(state, edit, *, order_id=None, position=None):
    """Apply one edit whose expect is checked against the current intermediate mirror."""
    result = dict(state)
    key = edit["key"]
    if "expect" in edit:
        expectation = edit["expect"]
        target = expectation_target(edit, expectation)
        if not expectation_matches(result, target, expectation):
            details = {"key": target}
            if order_id is not None:
                details["order"] = order_id
            if position is not None:
                details["position"] = position
            require(False, "edit_precondition_failed", **details)
    if edit["action"] == "put":
        result[key] = edit["value"]
    else:
        result.pop(key, None)
    return result


def work_order(value, position):
    """Normalize one named conditional work order inside a compound frame."""
    if isinstance(value, list):
        value = {"id": f"order-{position + 1}", "edits": value}
    require(isinstance(value, dict), "invalid_work_order", position=position)
    oid = None
    for key in ORDER_ID_KEYS:
        if key in value:
            oid = text(value[key])
            break
    require(oid is not None, "invalid_work_order", position=position)
    raw_edits = None
    for key in ORDER_EDITS_KEYS:
        if key in value:
            raw_edits = value[key]
            break
    require(raw_edits is not None, "invalid_work_order_edits", id=oid)
    operations = edits(raw_edits)
    require(set(value) <= ORDER_ALLOWED_KEYS, "invalid_work_order_fields", id=oid)
    order = {"id": oid, "edits": operations}
    for key in PURPOSE_KEYS:
        if key in value:
            order["purpose"] = text(value[key])
            break
    if "expect" in value:
        expectation = value["expect"]
        require(isinstance(expectation, dict) and expectation
                and "key" in expectation and isinstance(expectation["key"], str)
                and bool(expectation["key"].strip())
                and set(expectation) <= {"key", "value", "absent"}
                and (("absent" in expectation) != ("value" in expectation))
                and ("absent" not in expectation or expectation["absent"] is True),
                "invalid_work_order_expectation", id=oid)
        order["expect"] = expectation
    return order


def compound_orders(value):
    require(isinstance(value, list) and 0 < len(value) <= 64, "invalid_compound_orders")
    seen, normalized = set(), []
    for position, item in enumerate(value):
        order = work_order(item, position)
        require(order["id"] not in seen, "duplicate_work_order", id=order["id"])
        seen.add(order["id"])
        normalized.append(order)
    return normalized


def _check_order_gate(state, order):
    """Evaluate an optional order-level precondition against the entering mirror."""
    expectation = order.get("expect")
    if expectation is None:
        return state
    target = text(expectation["key"])
    if not expectation_matches(state, target, expectation):
        require(False, "edit_precondition_failed", key=target, order=order["id"])
    return state


def compound_trace(state, orders):
    """Run an ordered group of work orders against real intermediate mirrors.

    Returns the final state and one trace step per order with the exact before/after
    mirrors, so replay can prove A-then-B and re-fetch intermediate receipts.
    """
    current = dict(state)
    steps = []
    for position, order in enumerate(orders):
        before = dict(current)
        _check_order_gate(current, order)
        for edit in order["edits"]:
            current = apply_sequential(current, edit, order_id=order["id"], position=position)
        step = {"position": position, "id": order["id"], "before": before, "after": dict(current)}
        if "purpose" in order:
            step["purpose"] = order["purpose"]
        if "expect" in order:
            step["expect"] = order["expect"]
        steps.append(step)
    return {"state": current, "steps": steps}


def compound_change(state, orders):
    return compound_trace(state, orders)["state"]


def apply_frame(state, frame):
    """Replay any canonical frame; compound frames use intermediate-state semantics."""
    if frame.get("kind") == "compound":
        return compound_change(state, frame["orders"])
    return change(state, frame["edits"])


def frame(resource, index, parent, term, proposal, operations):
    return {"resource": resource, "index": index, "parent": parent,
            "term": term, "proposal": proposal, "edits": operations}


def compound_frame(resource, index, parent, term, proposal, orders):
    return {"resource": resource, "index": index, "parent": parent, "term": term,
            "proposal": proposal, "kind": "compound", "orders": orders}


def parse_frame(value, resource, index, parent, floor):
    require(isinstance(value, dict), "invalid_branch_frame")
    keys = set(value)
    if keys == FRAME_KEYS:
        require(value["resource"] == resource and integer(value["index"], 1) == index
                and value["parent"] == parent, "branch_not_contiguous", index=index)
        term = integer(value["term"], 1)
        require(term >= floor, "branch_epoch_regressed", index=index)
        return frame(resource, index, parent, term, text(value["proposal"]), edits(value["edits"]))
    require(keys == COMPOUND_FRAME_KEYS and value.get("kind") == "compound", "invalid_branch_frame")
    require(value["resource"] == resource and integer(value["index"], 1) == index
            and value["parent"] == parent, "branch_not_contiguous", index=index)
    term = integer(value["term"], 1)
    require(term >= floor, "branch_epoch_regressed", index=index)
    return compound_frame(resource, index, parent, term, text(value["proposal"]),
                          compound_orders(value["orders"]))


def canonical(db, resource):
    return rows(db, "SELECT * FROM committed_frames WHERE resource=? ORDER BY idx", (resource,))


def state_at(commits, index):
    state = {}
    for entry in commits[:index]:
        state = apply_frame(state, json.loads(entry["frame"]))
    return state


def tip(resource, commits, index=None):
    end = len(commits) if index is None else index
    return (end, commits[end - 1]["hash"] if end else genesis(resource))


def _chain_summary(orders, seq, state, steps):
    selected = [orders[i] for i in seq]
    return {
        "ids": [order["id"] for order in selected],
        "orders": selected,
        "purposes": sorted({order["purpose"] for order in selected if "purpose" in order}),
        "state": dict(state),
        "image": dict(state),
        "image_digest": digest(state),
        # Copy the trace list: the DFS reuses and rewinds its working list.
        "steps": [dict(step) for step in steps],
    }


def feasible_chains(state, orders, *, node_budget=50000):
    """Enumerate every ordered subset of ``orders`` that serializes from ``state``.

    Each DFS node records the chain reached so far (every feasible prefix is itself a
    legal compound group). Conditional failures prune the branch.
    """
    orders = compound_orders(orders)
    chains = []
    nodes = 0

    def dfs(current, used, seq, steps):
        nonlocal nodes
        nodes += 1
        require(nodes <= node_budget, "compound_plan_too_large", candidates=len(orders))
        chains.append(_chain_summary(orders, seq, current, steps))
        for i, order in enumerate(orders):
            if i in used:
                continue
            try:
                traced = compound_trace(current, [order])
            except Refused:
                continue
            used.add(i)
            seq.append(i)
            steps.append(traced["steps"][0])
            dfs(traced["state"], used, seq, steps)
            steps.pop()
            seq.pop()
            used.remove(i)

    dfs(dict(state), set(), [], [])
    return chains


def plan_compound(state, orders):
    """Analyze a pending batch: feasible serializable groups, non-dominated choices, conflicts."""
    orders = compound_orders(orders)
    chains = feasible_chains(state, orders)
    id_sequences = [tuple(chain["ids"]) for chain in chains]

    # Maximal groups: no other feasible chain extends this exact sequence as a prefix.
    options = []
    for chain, ids in zip(chains, id_sequences):
        if not ids:
            continue
        extended = any(len(other) > len(ids) and other[:len(ids)] == ids for other in id_sequences)
        if not extended:
            options.append(chain)

    all_ids = [order["id"] for order in orders]
    joint_feasible = any(set(all_ids) <= set(chain["ids"]) for chain in chains)

    # Orders that can be the first step against the real current mirror.
    first_steps = []
    for order in orders:
        try:
            compound_trace(dict(state), [order])
        except Refused:
            continue
        first_steps.append(order["id"])

    # Pairwise incompatibility: the two orders never co-occur in any feasible chain.
    conflicts = []
    for i in range(len(orders)):
        for j in range(i + 1, len(orders)):
            a, b = orders[i]["id"], orders[j]["id"]
            if any(a in chain["ids"] and b in chain["ids"] for chain in chains):
                continue
            directions = {}
            for label, pair in (("ab", (orders[i], orders[j])), ("ba", (orders[j], orders[i]))):
                try:
                    compound_trace(dict(state), list(pair))
                    directions[label] = {"serializable": True}
                except Refused as error:
                    directions[label] = {"serializable": False, "code": error.code,
                                         "details": error.details}
            conflicts.append({"orders": [a, b], "reason": "no_serializable_ordering",
                              "directions": directions})

    purpose_options = {}
    for chain in options:
        for purpose in chain["purposes"]:
            purpose_options.setdefault(purpose, []).append(
                {"ids": chain["ids"], "image_digest": chain["image_digest"], "state": chain["state"]})

    return {
        "chains": chains,
        "options": options,
        "non_dominated": options,
        "purpose_options": purpose_options,
        "first_steps": first_steps,
        "conflicts": conflicts,
        "joint_feasible": joint_feasible,
        "candidate_ids": all_ids,
    }
