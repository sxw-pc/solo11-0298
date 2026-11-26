"""Quarantine an observed replica branch and repair it to an exact canonical head."""

import json

from . import chain
from .engine import digest, encode, integer, one, require, text


DDL = """
CREATE TABLE IF NOT EXISTS replicas (
    resource TEXT, voter TEXT, generation INTEGER NOT NULL, idx INTEGER NOT NULL, hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('ready','quarantined')), receipt TEXT NOT NULL,
    PRIMARY KEY(resource,voter)
);
CREATE TABLE IF NOT EXISTS observations (
    observation TEXT PRIMARY KEY, resource TEXT NOT NULL, voter TEXT NOT NULL, generation INTEGER NOT NULL,
    anchor INTEGER NOT NULL, common INTEGER NOT NULL, branch TEXT NOT NULL, observed_tip TEXT NOT NULL,
    classification TEXT NOT NULL, receipt TEXT NOT NULL,
    FOREIGN KEY(resource,voter) REFERENCES replicas(resource,voter)
);
CREATE TABLE IF NOT EXISTS repair_plans (
    plan TEXT PRIMARY KEY, observation TEXT REFERENCES observations(observation), target_idx INTEGER NOT NULL,
    target_hash TEXT NOT NULL, common_idx INTEGER NOT NULL, common_hash TEXT NOT NULL,
    discard TEXT NOT NULL, replay TEXT NOT NULL, image TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('planned','installed')), receipt TEXT NOT NULL, installed_by TEXT
);
"""


def replica(db, resource, voter):
    return one(db, "SELECT * FROM replicas WHERE resource=? AND voter=?", (resource, voter), "unknown_replica")


def eligible(db, resource, voter, index, parent):
    row = db.execute("SELECT * FROM replicas WHERE resource=? AND voter=?", (resource, voter)).fetchone()
    return (row is not None and row["status"] == "ready" and row["idx"] == index and row["hash"] == parent)


def enroll(db, body, receipt):
    resource, voter = text(body["resource"]), text(body["voter"])
    require(db.execute("SELECT 1 FROM replicas WHERE resource=? AND voter=?", (resource, voter)).fetchone()
            is None, "replica_already_enrolled")
    ready = not chain.canonical(db, resource)
    status = "ready" if ready else "quarantined"
    db.execute("INSERT INTO replicas VALUES (?,?,0,0,?,?,?)", (resource, voter, chain.genesis(resource), status, receipt))
    return {"status": status, "voter": voter, "head": chain.genesis(resource)}


def observe(db, body, receipt):
    resource, voter = text(body["resource"]), text(body["voter"])
    row = replica(db, resource, voter)
    generation = integer(body["generation"], 1)
    require(generation > row["generation"], "stale_replica_generation")
    anchor = integer(body["anchor"])
    entries = body["suffix"]
    require(isinstance(entries, list) and len(entries) <= 512, "invalid_branch_suffix")
    canonical = chain.canonical(db, resource)
    require(anchor <= len(canonical), "unproven_branch_anchor")
    _, parent = chain.tip(resource, canonical, anchor)
    require(parent == body["anchor_hash"], "branch_anchor_digest_mismatch")
    prior_term = canonical[anchor - 1]["term"] if anchor else 0
    state, common = chain.state_at(canonical, anchor), anchor
    branch = []
    for index, candidate in enumerate(entries, anchor + 1):
        frame = chain.parse_frame(candidate, resource, index, parent, prior_term)
        state = chain.change(state, frame["edits"])
        parent, prior_term = digest(frame), frame["term"]
        branch.append({"frame": frame, "hash": parent})
        if common == index - 1 and index <= len(canonical) and canonical[index - 1]["hash"] == parent:
            common = index
    divergent = common < anchor + len(entries)
    status = "diverged" if divergent else ("lagging" if common < len(canonical) else "current")
    db.execute("INSERT INTO observations VALUES (?,?,?,?,?,?,?,?,?,?)", (receipt, resource, voter, generation, anchor,
               common, encode(branch), parent, status, receipt))
    db.execute("UPDATE replicas SET generation=?, status='quarantined' WHERE resource=? AND voter=?",
               (generation, resource, voter))
    return {"status": status, "common": common, "observation": receipt, "observed_tip": parent}


def get_observation(db, identifier):
    return one(db, "SELECT * FROM observations WHERE observation=?", (text(identifier),), "unknown_observation")


def require_current(db, observation):
    node = replica(db, observation["resource"], observation["voter"])
    require(node["generation"] == observation["generation"] and node["status"] == "quarantined",
            "stale_repair_generation")


def plan(db, body, receipt):
    observed = get_observation(db, body["observation"])
    require_current(db, observed)
    resource = observed["resource"]
    commits = chain.canonical(db, resource)
    target_idx, target_hash = chain.tip(resource, commits)
    common_idx, common_hash = chain.tip(resource, commits, observed["common"])
    discard = [item["hash"] for item in json.loads(observed["branch"])[common_idx - observed["anchor"]:]]
    replay = [{"frame": json.loads(item["frame"]), "hash": item["hash"]} for item in commits[common_idx:]]
    image = digest(chain.state_at(commits, target_idx))
    db.execute("INSERT INTO repair_plans VALUES (?,?,?,?,?,?,?,?,?,'planned',?,NULL)",
               (receipt, observed["observation"], target_idx, target_hash, common_idx, common_hash, encode(discard),
                encode(replay), image, receipt))
    return {"status": "repair_planned", "plan": receipt, "discard": discard, "replay": replay,
            "common": {"index": common_idx, "hash": common_hash},
            "target": {"index": target_idx, "hash": target_hash, "image": image}}


def install(db, body, receipt):
    planned = one(db, "SELECT * FROM repair_plans WHERE plan=?", (text(body["plan"]),), "unknown_repair_plan")
    require(planned["status"] == "planned", "repair_already_installed")
    observed = get_observation(db, planned["observation"])
    require(text(body["voter"]) == observed["voter"], "wrong_repair_replica")
    require_current(db, observed)
    resource = observed["resource"]
    index, head = chain.tip(resource, chain.canonical(db, resource))
    require((index, head) == (planned["target_idx"], planned["target_hash"]), "checkpoint_advanced")
    require(body["hash"] == head and digest(body["image"]) == planned["image"]
            and body["discarded"] == json.loads(planned["discard"]), "repair_proof_mismatch")
    db.execute("UPDATE repair_plans SET status='installed',installed_by=? WHERE plan=?", (receipt, planned["plan"]))
    db.execute("UPDATE replicas SET idx=?,hash=?,status='ready' WHERE resource=? AND voter=?",
               (index, head, resource, observed["voter"]))
    return {"status": "replica_rejoined", "voter": observed["voter"], "index": index, "head": head}


ACTIONS = {"enroll": enroll, "observe": observe, "plan_repair": plan, "install_repair": install}
