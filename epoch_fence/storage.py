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
CREATE TABLE IF NOT EXISTS field_names (
    resource TEXT REFERENCES stores(resource), name TEXT, field TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(resource,name)
);
"""


def store(db, resource):
    return one(db, "SELECT * FROM stores WHERE resource=?", (text(resource),), "unknown_store")


def resolve(db, resource, name):
    row = db.execute("SELECT field FROM field_names WHERE resource=? AND name=?",
                     (resource, name)).fetchone()
    # A name never handed over still denotes the field born under that spelling.
    return row["field"] if row is not None else name


def resolve_edits(db, resource, value):
    """Bind each edit's spelling to its logical field at preparation time.

    The resolved identity is frozen into the frame as `field` whenever it differs
    from the spelling, so votes, commits and later replays never re-resolve names.
    """
    if not isinstance(value, list):
        return value
    resolved = []
    for edit in value:
        if isinstance(edit, dict) and isinstance(edit.get("key"), str):
            require("field" not in edit, "invalid_edit_fields")
            field = resolve(db, resource, edit["key"])
            if field != edit["key"]:
                edit = {**edit, "field": field}
        resolved.append(edit)
    return resolved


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


def handoff(db, body, receipt):
    """Hand a field name over: bind `to` to the field currently named `from`.

    mode "compatible" keeps the old spelling bound to the same field, so both
    panels address one logical field; mode "reclaim" immediately rebinds the old
    spelling to a fresh logical field named by `field`. Already prepared or
    committed frames keep the identities frozen into them.
    """
    current = store(db, body["resource"])
    resource = current["resource"]
    tick = integer(body["tick"])
    admission(db, current, body["token"], body["holder"], tick)
    old, new = text(body["from"]), text(body["to"])
    mode = text(body["mode"])
    require(mode in ("compatible", "reclaim"), "invalid_handoff_mode", mode=mode)
    require(old != new, "invalid_handoff", name=old)
    identity = resolve(db, resource, old)
    require(db.execute("SELECT 1 FROM field_names WHERE resource=? AND name=?",
                       (resource, new)).fetchone() is None, "handoff_name_conflict", name=new)
    field = None
    if mode == "reclaim":
        field = text(body["field"])
        taken = db.execute("SELECT 1 FROM field_names WHERE resource=? AND (name=? OR field=?)",
                           (resource, field, field)).fetchone()
        require(field != identity and field != new and taken is None, "handoff_field_conflict", field=field)
    else:
        require("field" not in body, "invalid_handoff_fields")
    db.execute("INSERT INTO field_names VALUES (?,?,?,?)", (resource, new, identity, receipt))
    if field is not None:
        db.execute("INSERT OR REPLACE INTO field_names VALUES (?,?,?,?)", (resource, old, field, receipt))
    db.execute("UPDATE stores SET clock=? WHERE resource=?", (tick, resource))
    result = {"status": "field_handoff_recorded", "mode": mode, "from": old, "to": new, "field": identity}
    if field is not None:
        result["released"] = {"name": old, "field": field}
    return result


def prepare(db, body, receipt):
    current = store(db, body["resource"])
    resource = current["resource"]
    tick = integer(body["tick"])
    lease = admission(db, current, body["token"], body["holder"], tick)
    require(body["parent"] == current["hash"], "write_parent_mismatch")
    operations = chain.edits(resolve_edits(db, resource, body["edits"]))
    chain.change(json.loads(current["image"]), operations)
    index = integer(current["idx"] + 1, 1)
    frame = chain.frame(resource, index, current["hash"], lease["term"], receipt, operations)
    fingerprint = digest(frame)
    db.execute("INSERT INTO proposals VALUES (?,?,?,?,?,?,?,?,?,?,?,'prepared')",
               (receipt, resource, lease["term"], lease["holder"], lease["token"], tick, index, current["hash"],
                fingerprint, encode(frame), receipt))
    db.execute("UPDATE stores SET clock=? WHERE resource=?", (tick, resource))
    return {"status": "write_prepared", "frame": frame, "hash": fingerprint}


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
    state = chain.change(json.loads(current["image"]), json.loads(proposed["frame"])["edits"])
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


ACTIONS = {"initialize": initialize, "fence": install_fence, "handoff": handoff,
           "prepare": prepare, "write_vote": vote, "commit": commit}
