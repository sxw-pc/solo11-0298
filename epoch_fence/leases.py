"""Per-resource lease issuance from time-bounded, non-equivocating voter grants."""

import json
from itertools import combinations, permutations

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
CREATE TABLE IF NOT EXISTS duty_boards (
    shift_id TEXT PRIMARY KEY, holder TEXT NOT NULL, receipt TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS duty_shifts (
    board TEXT REFERENCES duty_boards(shift_id), ordinal INTEGER NOT NULL,
    resource TEXT NOT NULL, term INTEGER NOT NULL, duty_group TEXT NOT NULL,
    lease_receipt TEXT, token TEXT, receipt TEXT NOT NULL,
    PRIMARY KEY(board,ordinal), UNIQUE(board,resource,term)
);
CREATE TABLE IF NOT EXISTS duty_demands (
    board TEXT REFERENCES duty_boards(shift_id), ordinal INTEGER NOT NULL,
    resource TEXT NOT NULL, duty_group TEXT NOT NULL,
    start INTEGER NOT NULL, stop INTEGER NOT NULL, receipt TEXT NOT NULL,
    PRIMARY KEY(board,ordinal)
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


def visible_voters(db, resource, term, tick):
    # Each voter contributes its last visible promise. Future-stamped receipts do not count yet.
    return [row["voter"] for row in rows(db, """
        SELECT p.voter FROM promises p WHERE p.resource=? AND p.term=? AND p.tick<=?
        AND NOT EXISTS (SELECT 1 FROM promises x WHERE x.resource=p.resource AND x.voter=p.voter
                        AND x.term>p.term AND x.tick<=?) ORDER BY p.voter
        """, (resource, term, tick, tick))]


def storage_clock(db, resource):
    store = db.execute("SELECT clock FROM stores WHERE resource=?", (resource,)).fetchone()
    return None if store is None else store["clock"]


def earliest_quorum(db, resource, term, start, stop, needed):
    # Smallest visible tick at which a strict majority already supports this exact term.
    ticks = sorted({row["tick"] for row in rows(db,
                    "SELECT tick FROM promises WHERE resource=? AND term=? AND tick<? ORDER BY tick",
                    (resource, term, stop))})
    for tick in ticks:
        if tick >= start and len(visible_voters(db, resource, term, tick)) >= needed:
            return tick
    return None


def issue(db, body, receipt):
    proposed = nomination(db, body["resource"], body["term"])
    resource, term = proposed["resource"], proposed["term"]
    tick = integer(body["tick"])
    require(proposed["start"] <= tick < proposed["stop"], "outside_lease_issuance_interval")
    clock = storage_clock(db, resource)
    require(clock is None or tick >= clock, "issuance_before_storage_frontier")
    previous = latest(db, resource)
    require(previous is None or (term > previous["term"] and tick >= previous["issued"]), "issued_term_floor")
    voters = visible_voters(db, resource, term, tick)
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


def _holder_leases(db, holder):
    return rows(db, "SELECT l.resource,l.term,l.issued,l.token,l.receipt,n.start,n.stop "
                    "FROM leases l JOIN nominations n USING(resource,term) WHERE n.holder=? "
                    "ORDER BY l.issued,l.term", (holder,))


def _overlaps(start, stop, other):
    return start < other["stop"] and other["start"] < stop


def _earliest_tick(candidate, occupied):
    # Greedy slot: push the issuance past every live lease of the same holder. A lease is live on
    # the half-open interval [issued, stop), so starting exactly at an interval's stop is free.
    tick = candidate["low"]
    while tick < candidate["stop"]:
        clash = next((item for item in occupied if _overlaps(tick, candidate["stop"], item)), None)
        if clash is None:
            return tick
        tick = max(tick, clash["stop"])
    return None


def _covers(demand, intervals):
    cursor = demand["start"]
    for item in sorted((item for item in intervals if item["resource"] == demand["resource"]),
                       key=lambda item: item["start"]):
        if item["stop"] <= cursor:
            continue
        if item["start"] > cursor:
            return False
        cursor = max(cursor, item["stop"])
        if cursor >= demand["stop"]:
            return True
    return False


def duty_board(db, body, receipt):
    """Coordinate one shared holder's nominated shifts against explicit business demand windows.

    The board only plans tickets that the real ``issue`` path can mint and the real storage fence
    can admit: per-resource nomination windows, storage clocks, quorum visibility and term floors
    are all preflighted, and every chosen shift is actually issued inside this transaction. A
    demand counts as covered only when some set of live holder leases spans the whole window; a
    lease that merely touches part of the window never completes the duty.
    """
    shift_id, holder = text(body["shift"]), text(body["holder"])
    raw_shifts, raw_demands = body["shifts"], body["demands"]
    require(isinstance(raw_shifts, list) and 1 <= len(raw_shifts) <= 3, "invalid_duty_shift_set")
    require(isinstance(raw_demands, list) and 1 <= len(raw_demands) <= 3, "invalid_duty_demand_set")

    demands = []
    for ordinal, entry in enumerate(raw_demands):
        require(isinstance(entry, dict), "invalid_duty_demand")
        demands.append({"ordinal": ordinal, "resource": text(entry["resource"]),
                        "group": text(entry["group"]),
                        "start": integer(entry["start"]), "stop": integer(entry["stop"])})
        require(demands[-1]["start"] < demands[-1]["stop"], "invalid_duty_window")
    groups = sorted({item["group"] for item in demands})

    # Every live lease this holder already owns occupies the terminal, on any resource.
    occupied = [{"resource": row["resource"], "term": row["term"], "start": row["issued"],
                 "stop": row["stop"]} for row in _holder_leases(db, holder)]
    # The real issue path also floors term and tick per resource across every holder.
    floor = {row["resource"]: (row["term"], row["issued"]) for row in rows(db,
             "SELECT l.resource,l.term,l.issued FROM leases l JOIN "
             "(SELECT resource,MAX(term) AS term FROM leases GROUP BY resource) m "
             "USING(resource,term)")}

    candidates, realized, blockers = [], [], {}
    for ordinal, entry in enumerate(raw_shifts):
        require(isinstance(entry, dict), "invalid_duty_shift")
        resource, term = text(entry["resource"]), integer(entry["term"], 1)
        group = text(entry["group"])
        proposed = nomination(db, resource, term)
        require(proposed["holder"] == holder, "duty_holder_mismatch", resource=resource, term=term)
        existing = db.execute("SELECT * FROM leases WHERE resource=? AND term=?", (resource, term)).fetchone()
        if existing is not None:
            # A previously realized ticket (including before a reopen) is retained, never re-issued.
            realized.append({"ordinal": ordinal, "resource": resource, "term": term, "group": group,
                             "token": existing["token"], "issued": existing["issued"],
                             "receipt": existing["receipt"], "retained": True})
            continue
        configuration = council(db, resource)
        quorum_at = earliest_quorum(db, resource, term, proposed["start"], proposed["stop"],
                                    configuration["threshold"])
        if quorum_at is None:
            blockers.setdefault(resource, []).append("lease_quorum_missing")
            continue
        issued_floor_term, issued_floor_tick = floor.get(resource, (0, -1))
        if term <= issued_floor_term:
            blockers.setdefault(resource, []).append("issued_term_floor")
            continue
        clock = storage_clock(db, resource)
        low = max(proposed["start"], quorum_at, clock if clock is not None else 0, issued_floor_tick)
        if low >= proposed["stop"]:
            # A storage clock already past the nomination window is exactly the condition the real
            # issue path rejects with issuance_before_storage_frontier; otherwise the window is gone.
            if clock is not None and clock >= proposed["stop"]:
                reason = "issuance_before_storage_frontier"
            else:
                reason = "outside_lease_issuance_interval"
            blockers.setdefault(resource, []).append(reason)
            continue
        candidates.append({"ordinal": ordinal, "resource": resource, "term": term, "group": group,
                           "start": proposed["start"], "stop": proposed["stop"], "low": low})

    # Enumerate every ordering of every feasible subset. Same-resource terms must stay ascending,
    # and the holder may only hold one live lease at a tick, so clashing orders are discarded.
    best = None
    for size in range(len(candidates), -1, -1):
        for subset in combinations(candidates, size):
            for order in permutations(subset):
                local_occupied = list(occupied)
                local_terms = {key: value[0] for key, value in floor.items()}
                placed = {}
                for candidate in order:
                    if candidate["term"] <= local_terms.get(candidate["resource"], 0):
                        placed = None
                        break
                    tick = _earliest_tick(candidate, local_occupied)
                    if tick is None:
                        placed = None
                        break
                    placed[candidate["ordinal"]] = tick
                    local_occupied.append({"resource": candidate["resource"], "term": candidate["term"],
                                           "start": tick, "stop": candidate["stop"]})
                    local_terms[candidate["resource"]] = candidate["term"]
                if placed is None:
                    continue
                intervals = list(occupied) + [
                    {"resource": candidate["resource"], "start": placed[candidate["ordinal"]],
                     "stop": candidate["stop"]} for candidate in order]
                covered_demand = tuple(1 if _covers(demand, intervals) else 0 for demand in demands)
                # Coverage is ranked in the supervisors' shift-input order: the group named first
                # by an equally executable arrangement wins the deterministic tie-break. A shift
                # counts as satisfied only when every demand on its resource is fully spanned, so
                # non-dominated schedules decide by which group they serve, never by partial hits.
                covered = tuple(
                    1 if all(_covers(demand, intervals) for demand in demands
                             if demand["resource"] == candidate["resource"])
                    else 0 for candidate in candidates)
                # Slots and order keys are aligned to this plan's subset so differently sized
                # plans compare fairly; earlier deterministic ticks break remaining ties.
                slots = tuple(-placed[candidate["ordinal"]] for candidate in order)
                order_key = tuple(-candidate["ordinal"] for candidate in order)
                key = (covered, slots, order_key, covered_demand)
                if best is None or key > best[0]:
                    best = (key, placed)
    chosen = best[1] if best is not None else {}

    # Mint the chosen tickets through the original lease issuance path inside this transaction.
    # Only intervals that actually span a covered demand are minted: a ticket that merely touches
    # part of an unfulfilled window is never treated as an operable shift.
    plan_intervals = list(occupied) + [
        {"resource": candidate["resource"], "start": chosen[candidate["ordinal"]],
         "stop": candidate["stop"]}
        for candidate in candidates if candidate["ordinal"] in chosen]
    contributing = set()
    for demand in demands:
        if _covers(demand, plan_intervals):
            for candidate in candidates:
                if candidate["ordinal"] not in chosen or candidate["resource"] != demand["resource"]:
                    continue
                interval = {"start": chosen[candidate["ordinal"]], "stop": candidate["stop"]}
                if interval["start"] < demand["stop"] and demand["start"] < interval["stop"]:
                    contributing.add(candidate["ordinal"])
    issued = []
    for candidate in sorted((c for c in candidates if c["ordinal"] in contributing),
                            key=lambda c: chosen[c["ordinal"]]):
        ticket_receipt = f"{receipt}:issue:{candidate['resource']}:{candidate['term']}"
        result = issue(db, {"resource": candidate["resource"], "term": candidate["term"],
                            "tick": chosen[candidate["ordinal"]]}, ticket_receipt)
        issued.append({"resource": candidate["resource"], "term": candidate["term"],
                       "group": candidate["group"], "issued": chosen[candidate["ordinal"]],
                       "token": result["token"], "receipt": ticket_receipt})
        realized.append({"ordinal": candidate["ordinal"], "resource": candidate["resource"],
                         "term": candidate["term"], "group": candidate["group"],
                         "token": result["token"], "issued": chosen[candidate["ordinal"]],
                         "receipt": ticket_receipt, "retained": False})

    live_intervals = [{"resource": row["resource"], "start": row["issued"], "stop": row["stop"]}
                      for row in _holder_leases(db, holder)]
    covered_demands, uncovered = [], []
    candidate_resources = {candidate["resource"] for candidate in candidates}
    for demand in demands:
        if _covers(demand, live_intervals):
            covered_demands.append(demand)
            continue
        reasons = blockers.get(demand["resource"])
        if reasons:
            # A hard preflight barrier (storage frontier, quorum, term floor) makes the duty
            # inoperable; surface the original lease-path code rather than a generic gap.
            reason = reasons[0]
        elif demand["resource"] not in candidate_resources:
            reason = "duty_no_shift_for_demand"
        else:
            clock = storage_clock(db, demand["resource"])
            if clock is not None and demand["start"] < clock:
                # A live shift cannot begin before the storage frontier, so the crossed prefix of
                # the demand window can never be re-signed after a reopen.
                reason = "issuance_before_storage_frontier"
            else:
                reason = "duty_window_not_spanable"
        uncovered.append({**{k: demand[k] for k in ("resource", "group", "start", "stop")},
                          "reason": reason})

    db.execute("INSERT INTO duty_boards VALUES (?,?,?) ON CONFLICT(shift_id) DO UPDATE SET "
               "holder=excluded.holder, receipt=excluded.receipt", (shift_id, holder, receipt))
    db.execute("DELETE FROM duty_shifts WHERE board=?", (shift_id,))
    db.execute("DELETE FROM duty_demands WHERE board=?", (shift_id,))
    for item in realized:
        db.execute("INSERT INTO duty_shifts VALUES (?,?,?,?,?,?,?,?)",
                   (shift_id, item["ordinal"], item["resource"], item["term"], item["group"],
                    item["receipt"], item["token"], receipt))
    for demand in demands:
        db.execute("INSERT INTO duty_demands VALUES (?,?,?,?,?,?,?)",
                   (shift_id, demand["ordinal"], demand["resource"], demand["group"],
                    demand["start"], demand["stop"], receipt))

    group_report = {group: {
        "covered": all(_covers(demand, live_intervals) for demand in demands if demand["group"] == group),
        "demands": [[d["start"], d["stop"]] for d in demands if d["group"] == group]}
        for group in groups}
    return {"status": "duty_board_arranged", "shift": shift_id, "holder": holder,
            "issued": sorted(issued, key=lambda item: (item["issued"], item["resource"], item["term"])),
            "realized": sorted(({k: item[k] for k in ("ordinal", "resource", "term", "group", "issued",
                                                      "token", "receipt", "retained")} for item in realized),
                               key=lambda item: item["ordinal"]),
            "covered": [{"resource": d["resource"], "group": d["group"], "start": d["start"],
                         "stop": d["stop"]} for d in covered_demands],
            "uncovered": uncovered, "groups": group_report}


ACTIONS = {"configure": configure, "nominate": nominate, "promise": promise, "issue": issue,
           "duty_board": duty_board}
