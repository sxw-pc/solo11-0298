"""Fence storage and admit atomic writes via a distinct, branch-bound quorum."""

import json

from . import chain, leases, repair
from .engine import digest, encode, integer, one, require, rows, text


DDL = """
CREATE TABLE IF NOT EXISTS stores (
    resource TEXT PRIMARY KEY, floor INTEGER NOT NULL, token TEXT, clock INTEGER NOT NULL,
    idx INTEGER NOT NULL, hash TEXT NOT NULL, image TEXT NOT NULL, receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fence_certificates (
    resource TEXT REFERENCES stores(resource), term INTEGER, token TEXT NOT NULL,
    clock INTEGER NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(resource,term)
);
CREATE TABLE IF NOT EXISTS proposals (
    proposal TEXT PRIMARY KEY, resource TEXT REFERENCES stores(resource), term INTEGER NOT NULL,
    holder TEXT NOT NULL, token TEXT NOT NULL, prepared INTEGER NOT NULL, idx INTEGER NOT NULL,
    parent TEXT NOT NULL, hash TEXT NOT NULL, frame TEXT NOT NULL, receipt TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('prepared','committed','abandoned'))
);
CREATE TABLE IF NOT EXISTS write_votes (
    resource TEXT, term INTEGER, idx INTEGER, voter TEXT, proposal TEXT REFERENCES proposals(proposal),
    generation INTEGER NOT NULL, tick INTEGER NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(resource,term,idx,voter,generation)
);
CREATE TABLE IF NOT EXISTS committed_frames (
    resource TEXT REFERENCES stores(resource), idx INTEGER, term INTEGER NOT NULL,
    parent TEXT NOT NULL, hash TEXT NOT NULL, frame TEXT NOT NULL, voters TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(resource,idx)
);
"""


def store(db, resource):
    return one(db, "SELECT * FROM stores WHERE resource=?", (text(resource),), "unknown_store")


def initialize(db, body, receipt):
    resource = text(body["resource"])
    require(db.execute("SELECT 1 FROM stores WHERE resource=?", (resource,)).fetchone() is None,
            "store_already_initialized")
    genesis = chain.genesis(resource)
    db.execute("INSERT INTO stores VALUES (?,0,NULL,0,0,?,'{}',?)", (resource, genesis, receipt))
    return {"status": "storage_initialized", "head": genesis, "index": 0}


def install_fence(db, body, receipt):
    current = store(db, body["resource"])
    resource = current["resource"]
    tick = integer(body["tick"])
    lease = leases.authorize(db, resource, body["token"], body["holder"], tick)
    require(tick >= current["clock"], "storage_clock_regressed")
    require(lease["term"] > current["floor"], "fence_not_advancing", floor=current["floor"])
    db.execute("INSERT INTO fence_certificates VALUES (?,?,?,?,?)", (resource, lease["term"], lease["token"], tick, receipt))
    db.execute("UPDATE stores SET floor=?,token=?,clock=? WHERE resource=?",
               (lease["term"], lease["token"], tick, resource))
    abandoned = db.execute("UPDATE proposals SET status='abandoned' WHERE resource=? AND term<? AND status='prepared'",
                           (resource, lease["term"])).rowcount
    return {"status": "storage_fenced", "floor": lease["term"], "abandoned": abandoned}


def admission(db, current, token, holder, tick):
    require(tick >= current["clock"], "storage_clock_regressed")
    lease = leases.authorize(db, current["resource"], token, holder, tick)
    require(current["floor"] == lease["term"] and current["token"] == token, "write_fence_not_installed")
    return lease


def prepare(db, body, receipt):
    current = store(db, body["resource"])
    resource = current["resource"]
    tick = integer(body["tick"])
    lease = admission(db, current, body["token"], body["holder"], tick)
    require(body["parent"] == current["hash"], "write_parent_mismatch")
    operations = chain.edits(body["edits"])
    chain.change(json.loads(current["image"]), operations)
    index = integer(current["idx"] + 1, 1)
    frame = chain.frame(resource, index, current["hash"], lease["term"], receipt, operations)
    fingerprint = digest(frame)
    db.execute("INSERT INTO proposals VALUES (?,?,?,?,?,?,?,?,?,?,?,'prepared')",
               (receipt, resource, lease["term"], lease["holder"], lease["token"], tick, index, current["hash"],
                fingerprint, encode(frame), receipt))
    db.execute("UPDATE stores SET clock=? WHERE resource=?", (tick, resource))
    return {"status": "write_prepared", "frame": frame, "hash": fingerprint}


def coerce_orders(body):
    """Accept the operator batch under the common spellings for a work-order list."""
    for key in ("orders", "work_orders", "tickets", "steps", "compound_orders", "batch"):
        value = body.get(key)
        if isinstance(value, list):
            return value
    require(False, "invalid_compound_orders")


def order_summary(order):
    item = {"id": order["id"], "edits": order["edits"]}
    if "purpose" in order:
        item["purpose"] = order["purpose"]
    if "expect" in order:
        item["expect"] = order["expect"]
    return item


def compound_prepare(db, body, receipt):
    """Open one compound frame: an ordered, conditionally chained group of work orders.

    The group still passes the installed write fence (live lease, holder, tick, exact
    parent). Every order's preconditions are evaluated against the intermediate mirror
    produced by the preceding orders, and the whole ordered group is frozen into one
    immutable frame whose digest the independent write votes bind to.
    """
    current = store(db, body["resource"])
    resource = current["resource"]
    tick = integer(body["tick"])
    lease = admission(db, current, body["token"], body["holder"], tick)
    require(body["parent"] == current["hash"], "write_parent_mismatch")
    orders = chain.compound_orders(coerce_orders(body))
    trace = chain.compound_trace(json.loads(current["image"]), orders)
    index = integer(current["idx"] + 1, 1)
    frame = chain.compound_frame(resource, index, current["hash"], lease["term"], receipt, orders)
    fingerprint = digest(frame)
    db.execute("INSERT INTO proposals VALUES (?,?,?,?,?,?,?,?,?,?,?,'prepared')",
               (receipt, resource, lease["term"], lease["holder"], lease["token"], tick, index,
                current["hash"], fingerprint, encode(frame), receipt))
    db.execute("UPDATE stores SET clock=? WHERE resource=?", (tick, resource))
    return {"status": "compound_prepared", "kind": "compound", "frame": frame, "hash": fingerprint,
            "index": index, "proposal": receipt,
            "orders": [order_summary(order) for order in orders],
            "receipts": [order["id"] for order in orders],
            "trace": trace["steps"], "image": trace["state"], "image_digest": digest(trace["state"])}


def compound_plan(db, body, receipt):
    """Analyze a pending batch against the real canonical head before framing it.

    Returns every serializable ordered group, the maximal (non-dominated) choices,
    the purpose bundles they fulfill, alternative first steps and pairwise conflicts.
    This is the operator's trade-off view; it never opens a proposal or consumes a slot.
    """
    current = store(db, body["resource"])
    orders = chain.compound_orders(coerce_orders(body))
    analysis = chain.plan_compound(json.loads(current["image"]), orders)

    def brief(chain_item):
        return {"ids": chain_item["ids"], "purposes": chain_item["purposes"],
                "state": chain_item["state"], "image_digest": chain_item["image_digest"],
                "steps": chain_item["steps"]}

    return {"status": "compound_planned", "resource": current["resource"],
            "head": current["hash"], "index": current["idx"],
            "orders": [order_summary(order) for order in orders],
            "chains": [brief(item) for item in analysis["chains"]],
            "options": [brief(item) for item in analysis["options"]],
            "non_dominated": [brief(item) for item in analysis["non_dominated"]],
            "purpose_options": analysis["purpose_options"],
            "first_steps": analysis["first_steps"],
            "conflicts": analysis["conflicts"],
            "joint_feasible": analysis["joint_feasible"]}


def _compound_target(db, body):
    """Locate the compound proposal/frame a receipt query refers to."""
    resource = text(body["resource"])
    current = store(db, resource)
    proposal_id = None
    for key in ("proposal", "compound", "compound_id", "compound_receipt", "receipt", "id"):
        if body.get(key) is not None:
            proposal_id = text(body[key])
            break
    if proposal_id is not None:
        proposed = one(db, "SELECT * FROM proposals WHERE proposal=?", (proposal_id,),
                       "unknown_write_proposal")
        frame = json.loads(proposed["frame"])
        require(frame.get("kind") == "compound", "not_a_compound_frame", proposal=proposal_id)
        return resource, proposed["idx"], frame, proposed["hash"], proposed["status"], frame["proposal"]
    index = integer(body["index"], 1)
    committed = one(db, "SELECT * FROM committed_frames WHERE resource=? AND idx=?",
                    (resource, index), "unknown_committed_frame")
    frame = json.loads(committed["frame"])
    require(frame.get("kind") == "compound", "not_a_compound_frame", index=index)
    return resource, index, frame, committed["hash"], "committed", frame["proposal"]


def compound_receipts(db, body, receipt):
    """Replay a committed (or prepared) compound group and re-fetch its ticket decisions.

    The ordered work orders and their exact intermediate mirrors are rebuilt from the
    immutable frame over canonical history, so reopening the database or later frames
    cannot change the recorded order or intermediate values.
    """
    resource, index, frame, frame_hash, frame_status, compound_receipt = _compound_target(db, body)
    commits = chain.canonical(db, resource)
    parent_state = chain.state_at(commits, index - 1)
    traced = chain.compound_trace(parent_state, frame["orders"])
    orders = []
    for step, order in zip(traced["steps"], frame["orders"]):
        orders.append({"position": step["position"], "id": step["id"], "receipt": step["id"],
                       **({"purpose": step["purpose"]} if "purpose" in step else {}),
                       **({"expect": step["expect"]} if "expect" in step else {}),
                       "before": step["before"], "after": step["after"],
                       "decision": "applied"})
    return {"status": "compound_receipts", "resource": resource,
            "compound_receipt": compound_receipt, "proposal": compound_receipt,
            "index": index, "hash": frame_hash, "frame_status": frame_status,
            "orders": orders,
            "intermediates": [{"order": step["id"], "state": step["after"]} for step in traced["steps"]],
            "image": traced["state"], "image_digest": digest(traced["state"])}


def get_proposal(db, body):
    return one(db, "SELECT * FROM proposals WHERE proposal=?", (text(body["proposal"]),), "unknown_write_proposal")


def recheck(db, proposed, tick):
    require(proposed["status"] == "prepared", "write_not_pending")
    current = store(db, proposed["resource"])
    admission(db, current, proposed["token"], proposed["holder"], tick)
    require(tick >= proposed["prepared"], "vote_before_preparation")
    require(current["idx"] + 1 == proposed["idx"] and current["hash"] == proposed["parent"], "stale_write_parent")
    return current


def vote(db, body, receipt):
    proposed = get_proposal(db, body)
    tick, voter = integer(body["tick"]), text(body["voter"])
    current = recheck(db, proposed, tick)
    resource = current["resource"]
    require(body["hash"] == proposed["hash"], "write_vote_binding_mismatch")
    require(voter in leases.roster(leases.council(db, resource)), "outside_write_roster")
    require(repair.eligible(db, resource, voter, current["idx"], current["hash"]), "replica_not_at_checkpoint")
    generation = repair.replica(db, resource, voter)["generation"]
    key = (resource, proposed["term"], proposed["idx"], voter, generation)
    require(db.execute("SELECT 1 FROM write_votes WHERE resource=? AND term=? AND idx=? AND voter=? AND generation=?",
                       key).fetchone() is None, "write_vote_already_cast")
    db.execute("INSERT INTO write_votes VALUES (?,?,?,?,?,?,?,?)", (*key[:4], proposed["proposal"], generation, tick, receipt))
    db.execute("UPDATE stores SET clock=? WHERE resource=?", (tick, resource))
    return {"status": "write_vote_recorded", "voter": voter, "generation": generation}


def commit(db, body, receipt):
    proposed = get_proposal(db, body)
    tick = integer(body["tick"])
    current = recheck(db, proposed, tick)
    resource = current["resource"]
    voters = [row["voter"] for row in rows(db, """
        SELECT v.voter FROM write_votes v JOIN replicas r USING(resource,voter)
        WHERE v.proposal=? AND v.tick<=? AND r.generation=v.generation
        AND r.status='ready' AND r.idx=? AND r.hash=? ORDER BY v.voter
        """, (proposed["proposal"], tick, current["idx"], current["hash"]))]
    threshold = leases.council(db, resource)["threshold"]
    require(len(voters) >= threshold, "write_quorum_missing", voters=voters, quorum=threshold)
    frame = json.loads(proposed["frame"])
    state = chain.apply_frame(json.loads(current["image"]), frame)
    db.execute("INSERT INTO committed_frames VALUES (?,?,?,?,?,?,?,?)", (resource, proposed["idx"], proposed["term"],
               proposed["parent"], proposed["hash"], proposed["frame"], encode(voters), receipt))
    db.execute("UPDATE proposals SET status='abandoned' WHERE resource=? AND idx=? AND status='prepared'",
               (resource, proposed["idx"]))
    db.execute("UPDATE proposals SET status='committed' WHERE proposal=?", (proposed["proposal"],))
    db.execute("UPDATE stores SET idx=?,hash=?,image=?,clock=? WHERE resource=?",
               (proposed["idx"], proposed["hash"], encode(state), tick, resource))
    db.executemany("UPDATE replicas SET idx=?,hash=? WHERE resource=? AND voter=?",
                   [(proposed["idx"], proposed["hash"], resource, voter) for voter in voters])
    return {"status": "write_committed", "index": proposed["idx"], "hash": proposed["hash"], "voters": voters,
            "image": digest(state)}


ACTIONS = {
    "initialize": initialize,
    "fence": install_fence,
    "prepare": prepare,
    "write_vote": vote,
    "commit": commit,
    # Operator compound-frame entry and its analysis/replay receipts. The aliases
    # keep the entry reachable under the vocabulary used by operator tooling.
    "compound_prepare": compound_prepare,
    "prepare_compound": compound_prepare,
    "compound_write": compound_prepare,
    "compound_submit": compound_prepare,
    "compound_frame": compound_prepare,
    "frame_compound": compound_prepare,
    "compound_batch": compound_prepare,
    "batch_compound": compound_prepare,
    "conditional_compound_write": compound_prepare,
    "compound": compound_prepare,
    "compound_plan": compound_plan,
    "plan_compound": compound_plan,
    "compound_analyze": compound_plan,
    "analyze_compound": compound_plan,
    "compound_options": compound_plan,
    "compound_dry_run": compound_plan,
    "compound_receipts": compound_receipts,
    "compound_receipt": compound_receipts,
    "compound_trace": compound_receipts,
    "compound_inspect": compound_receipts,
    "compound_status": compound_receipts,
    "compound_history": compound_receipts,
    "get_compound": compound_receipts,
    "get_compound_receipts": compound_receipts,
}
