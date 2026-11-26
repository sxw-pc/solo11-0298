"""Per-resource lease issuance from time-bounded, non-equivocating voter grants."""

import json

from .engine import digest, encode, integer, one, require, rows, text


DDL = """
CREATE TABLE IF NOT EXISTS councils (
    resource TEXT PRIMARY KEY, roster TEXT NOT NULL, threshold INTEGER NOT NULL,
    horizon INTEGER NOT NULL, receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS nominations (
    resource TEXT REFERENCES councils(resource), term INTEGER, holder TEXT NOT NULL,
    start INTEGER NOT NULL, stop INTEGER NOT NULL, fingerprint TEXT NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(resource,term)
);
CREATE TABLE IF NOT EXISTS promises (
    resource TEXT, term INTEGER, voter TEXT, tick INTEGER NOT NULL, receipt TEXT NOT NULL,
    FOREIGN KEY(resource,term) REFERENCES nominations(resource,term), PRIMARY KEY(resource,term,voter)
);
CREATE TABLE IF NOT EXISTS leases (
    resource TEXT, term INTEGER, token TEXT UNIQUE NOT NULL, issued INTEGER NOT NULL,
    voters TEXT NOT NULL, receipt TEXT NOT NULL,
    FOREIGN KEY(resource,term) REFERENCES nominations(resource,term), PRIMARY KEY(resource,term)
);
"""


def council(db, resource):
    return one(db, "SELECT * FROM councils WHERE resource=?", (text(resource),), "unknown_resource")


def roster(configuration):
    return set(json.loads(configuration["roster"]))


def configure(db, body, receipt):
    resource = text(body["resource"])
    members = body["voters"]
    require(isinstance(members, list) and 3 <= len(members) <= 31, "invalid_voter_roster")
    voters = sorted({text(item) for item in members})
    require(len(voters) == len(members), "duplicate_voter")
    require(db.execute("SELECT 1 FROM councils WHERE resource=?", (resource,)).fetchone() is None,
            "council_already_configured")
    horizon = integer(body["max_lease"], 1)
    threshold = len(voters) // 2 + 1
    db.execute("INSERT INTO councils VALUES (?,?,?,?,?)", (resource, encode(voters), threshold, horizon, receipt))
    return {"status": "council_configured", "resource": resource, "quorum": threshold}


def nomination(db, resource, term):
    return one(db, "SELECT * FROM nominations WHERE resource=? AND term=?",
               (text(resource), integer(term, 1)), "unknown_nomination")


def nominate(db, body, receipt):
    resource = text(body["resource"])
    configuration = council(db, resource)
    term, holder = integer(body["term"], 1), text(body["holder"])
    start, stop = integer(body["start"]), integer(body["stop"])
    require(0 < stop - start <= configuration["horizon"], "invalid_lease_interval")
    require(db.execute("SELECT 1 FROM nominations WHERE resource=? AND term=?", (resource, term)).fetchone()
            is None, "term_already_nominated")
    highest = db.execute("SELECT MAX(term) FROM leases WHERE resource=?", (resource,)).fetchone()[0]
    require(highest is None or term > highest, "issued_term_floor", highest=highest)
    fingerprint = digest([resource, term, holder, start, stop, configuration["roster"]])
    db.execute("INSERT INTO nominations VALUES (?,?,?,?,?,?,?)", (resource, term, holder, start, stop,
               fingerprint, receipt))
    return {"status": "nominated", "fingerprint": fingerprint}


def promise(db, body, receipt):
    proposed = nomination(db, body["resource"], body["term"])
    resource, term = proposed["resource"], proposed["term"]
    configuration = council(db, resource)
    voter, tick = text(body["voter"]), integer(body["tick"])
    require(voter in roster(configuration), "outside_lease_roster")
    require(body["fingerprint"] == proposed["fingerprint"], "nomination_binding_mismatch")
    require(tick < proposed["stop"], "expired_nomination")
    previous = db.execute("SELECT * FROM promises WHERE resource=? AND voter=? ORDER BY term DESC LIMIT 1",
                          (resource, voter)).fetchone()
    require(previous is None or (term > previous["term"] and tick >= previous["tick"]), "voter_promise_floor")
    db.execute("INSERT INTO promises VALUES (?,?,?,?,?)", (resource, term, voter, tick, receipt))
    return {"status": "promised", "term": term, "voter": voter}


def latest(db, resource):
    return db.execute("SELECT l.*,n.holder,n.start,n.stop FROM leases l JOIN nominations n USING(resource,term) "
                      "WHERE l.resource=? ORDER BY l.term DESC LIMIT 1", (resource,)).fetchone()


def issue(db, body, receipt):
    proposed = nomination(db, body["resource"], body["term"])
    resource, term = proposed["resource"], proposed["term"]
    tick = integer(body["tick"])
    require(proposed["start"] <= tick < proposed["stop"], "outside_lease_issuance_interval")
    store = db.execute("SELECT clock FROM stores WHERE resource=?", (resource,)).fetchone()
    require(store is None or tick >= store["clock"], "issuance_before_storage_frontier")
    previous = latest(db, resource)
    require(previous is None or (term > previous["term"] and tick >= previous["issued"]), "issued_term_floor")
    # Each voter contributes its last visible promise. Future-stamped receipts do not count yet.
    voters = [row["voter"] for row in rows(db, """
        SELECT p.voter FROM promises p WHERE p.resource=? AND p.term=? AND p.tick<=?
        AND NOT EXISTS (SELECT 1 FROM promises x WHERE x.resource=p.resource AND x.voter=p.voter
                        AND x.term>p.term AND x.tick<=?) ORDER BY p.voter
        """, (resource, term, tick, tick))]
    needed = council(db, resource)["threshold"]
    require(len(voters) >= needed, "lease_quorum_missing", voters=voters, quorum=needed)
    token = digest([proposed["fingerprint"], tick, voters])
    db.execute("INSERT INTO leases VALUES (?,?,?,?,?,?)", (resource, term, token, tick, encode(voters), receipt))
    return {"status": "lease_issued", "resource": resource, "term": term, "token": token, "voters": voters}


def authorize(db, resource, token, holder, tick):
    lease = latest(db, resource)
    require(lease is not None and lease["token"] == token, "superseded_or_unknown_token")
    require(lease["holder"] == holder, "wrong_lease_holder")
    require(lease["issued"] <= tick < lease["stop"], "outside_live_lease")
    return lease


ACTIONS = {"configure": configure, "nominate": nominate, "promise": promise, "issue": issue}
