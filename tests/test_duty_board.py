"""On-site duty board: one holder, at most three nominated shifts, explicit demand windows.

The coordinator must never pretend that touching part of a business window covers it. A duty is
complete only when tickets that the original lease path really issued (and the storage fence can
really admit) span the entire required interval, while the shared holder never holds two live
leases at one tick.
"""

from epoch_fence.__main__ import open_engine
from epoch_fence.engine import digest

from tests.test_engine import Scenario


HOLDER = "terminal-1"
VOTERS = ("north", "south", "west")


class DutyBoardScenario(Scenario):
    def council(self, resource, *, max_lease=20):
        return self.put(f"{resource}_council", "configure", resource=resource,
                        voters=list(VOTERS), max_lease=max_lease)

    def shift(self, resource, term, start, stop, *, holder=HOLDER, promise_tick=None):
        promise_tick = start if promise_tick is None else promise_tick
        fingerprint = self.put(f"{resource}_nom_{term}", "nominate", resource=resource, term=term,
                               holder=holder, start=start, stop=stop)["fingerprint"]
        for voter in ("north", "south"):
            self.put(f"{resource}_p_{term}_{voter}", "promise", resource=resource, term=term,
                     voter=voter, tick=promise_tick, fingerprint=fingerprint)
        return fingerprint

    def store(self, resource):
        return self.put(f"{resource}_store", "initialize", resource=resource)["head"]

    def board(self, receipt, shifts, demands, *, holder=HOLDER, shift_id="board"):
        return self.put(receipt, "duty_board", shift=shift_id, holder=holder,
                        shifts=shifts, demands=demands)

    def grant(self, resource, term, tick, *, holder=HOLDER, tag=""):
        suffix = f"_{tag}" if tag else ""
        return self.put(f"{resource}_grant_{term}{suffix}", "issue", resource=resource, term=term,
                        tick=tick)

    def write_through(self, resource, token, head, tick, *, holder=HOLDER, key="mode", value="heat",
                      tag=""):
        prefix = f"{resource}_{tag}" if tag else resource
        edits = [{"action": "put", "key": key, "value": value}]
        self.put(f"{prefix}_fence_{tick}", "fence", resource=resource, holder=holder,
                 token=token, tick=tick)
        prepared = self.put(f"{prefix}_prepare_{tick}", "prepare", resource=resource, holder=holder,
                            token=token, tick=tick, parent=head, edits=edits)
        for voter in ("north", "south"):
            self.put(f"{prefix}_vote_{tick}_{voter}", "write_vote", proposal=prepared["receipt"],
                     hash=prepared["hash"], voter=voter, tick=tick)
        committed = self.put(f"{prefix}_commit_{tick}", "commit", proposal=prepared["receipt"], tick=tick)
        return committed

    def leases(self, resource=None):
        rows = self.engine.snapshot()["leases"]
        return sorted((row for row in rows if resource is None or row["resource"] == resource),
                      key=lambda row: (row["resource"], row["term"]))

    def find(self, result, resource, term):
        return next(item for item in result["realized"]
                    if item["resource"] == resource and item["term"] == term)


class PartialWindowTests(DutyBoardScenario):
    def test_holder_on_kiln_a_cannot_count_partial_kiln_b_tickets_as_full_window(self):
        # The holder already holds kiln-A live on [2,5). Two B nominations touch the [4,7) duty:
        # term 1 could only be issued inside [4,5), term 2 only from 5. Neither spans the window.
        for resource in ("kiln-A", "kiln-B"):
            self.council(resource)
        self.shift("kiln-A", 1, 2, 5)
        self.shift("kiln-B", 1, 2, 5)
        self.shift("kiln-B", 2, 4, 8)
        a_token = self.grant("kiln-A", 1, 2)["token"]
        result = self.board("duty1", [
            {"resource": "kiln-B", "term": 1, "group": "B"},
            {"resource": "kiln-B", "term": 2, "group": "B"},
        ], [{"resource": "kiln-B", "group": "B", "start": 4, "stop": 7}])

        # The duty is not complete: no B ticket covers the whole [4,7) window.
        self.assertEqual(result["covered"], [])
        self.assertEqual(len(result["uncovered"]), 1)
        self.assertEqual(result["uncovered"][0]["reason"], "duty_window_not_spanable")
        self.assertFalse(result["groups"]["B"]["covered"])
        # A real ticket for B at tick 4 is impossible while A is live; nothing was minted on B,
        # and in particular the two touching half-leases were not both treated as operable.
        self.assertEqual(self.leases("kiln-B"), [])
        realized_resources = {(item["resource"], item["term"]) for item in result["realized"]}
        self.assertNotIn(("kiln-B", 1), realized_resources)
        self.assertNotIn(("kiln-B", 2), realized_resources)

        # A genuinely spanable nomination (the board can issue at tick 5, once A has ended)
        # completes a duty whose window starts at the freed tick, through the real issue path.
        self.shift("kiln-B", 3, 3, 9, promise_tick=5)
        full = self.board("duty2", [
            {"resource": "kiln-B", "term": 3, "group": "B"},
        ], [{"resource": "kiln-B", "group": "B", "start": 5, "stop": 7}], shift_id="board2")
        ticket = self.find(full, "kiln-B", 3)
        self.assertEqual(ticket["issued"], 5)  # pushed past A's stop, half-open boundary is free
        self.assertTrue(full["groups"]["B"]["covered"])
        self.assertEqual(full["uncovered"], [])
        # The retained A authorization and the new B ticket both exist as ordinary lease rows.
        self.assertEqual({(r["resource"], r["term"]) for r in self.leases()},
                         {("kiln-A", 1), ("kiln-B", 3)})
        self.assertEqual(self.leases("kiln-A")[0]["token"], a_token)


class ReopenFrontierTests(DutyBoardScenario):
    def build_fulfilled_b(self):
        for resource in ("kiln-B", "kiln-C"):
            self.council(resource)
            self.store(resource)
            for voter in VOTERS:
                self.put(f"{resource}_enroll_{voter}", "enroll", resource=resource, voter=voter)
        head_b = next(row for row in self.engine.snapshot()["stores"]
                      if row["resource"] == "kiln-B")["hash"]
        self.shift("kiln-B", 1, 1, 5)
        first = self.board("first_board", [
            {"resource": "kiln-B", "term": 1, "group": "B"},
        ], [{"resource": "kiln-B", "group": "B", "start": 1, "stop": 5}])
        token = self.find(first, "kiln-B", 1)["token"]
        new_head = self.write_through("kiln-B", token, head_b, 2, key="mode", value="heat", tag="b")["hash"]
        self.assertEqual(next(row for row in self.engine.snapshot()["stores"]
                             if row["resource"] == "kiln-B")["clock"], 2)
        return token, new_head

    def test_reopen_keeps_fulfilled_window_and_never_reselects_crossed_c_tick(self):
        token_b, _ = self.build_fulfilled_b()

        # C's previous holder legitimately advances C's storage clock to tick 6 during the reopen.
        self.shift("kiln-C", 1, 1, 10, holder="old-hand")
        c_head = next(row for row in self.engine.snapshot()["stores"]
                      if row["resource"] == "kiln-C")["hash"]
        c_token = self.grant("kiln-C", 1, 1, holder="old-hand", tag="old")["token"]
        self.write_through("kiln-C", c_token, c_head, 6, holder="old-hand", key="mode",
                           value="cool", tag="oldc")
        self.assertEqual(next(row for row in self.engine.snapshot()["stores"]
                              if row["resource"] == "kiln-C")["clock"], 6)

        # The shared holder's own C nomination window starts before the frontier.
        self.shift("kiln-C", 2, 2, 9)
        self.reopen()

        result = self.board("second_board", [
            {"resource": "kiln-C", "term": 2, "group": "C"},
        ], [{"resource": "kiln-C", "group": "C", "start": 2, "stop": 7}])

        # The B realization and its authorization receipt survived the reopen untouched.
        b_rows = self.leases("kiln-B")
        self.assertEqual(len(b_rows), 1)
        self.assertEqual(b_rows[0]["token"], token_b)
        self.assertEqual(b_rows[0]["receipt"], "first_board:issue:kiln-B:1")

        # C's demand [2,7) starts behind the frontier (2 < clock 6): no live lease can ever cover
        # the crossed prefix, so the board reports the original lease-path frontier condition.
        self.assertEqual(result["covered"], [])
        self.assertEqual(result["uncovered"][0]["reason"], "issuance_before_storage_frontier")
        # No ticket was minted before the storage clock, so no crossed tick was re-selected:
        # the shared holder's C term-2 nomination stays unissued while old-hand's term-1 remains.
        self.assertEqual([row for row in self.leases("kiln-C") if row["term"] == 2], [])
        # Directly backdating an issue is refused by the original path with the same code.
        self.refused("issuance_before_storage_frontier", "backdate_c", "issue",
                     resource="kiln-C", term=2, tick=2)
        # A wholly in-frontier demand is still blocked for the same reason, never silently re-ticked.
        blocked = self.engine.apply({
            "id": "frontier_board", "op": "duty_board",
            "data": {"shift": "front", "holder": HOLDER,
                     "shifts": [{"resource": "kiln-C", "term": 2, "group": "C"}],
                     "demands": [{"resource": "kiln-C", "group": "C", "start": 2, "stop": 4}]}})
        self.assertTrue(blocked["ok"], blocked)
        self.assertEqual(blocked["uncovered"][0]["reason"], "issuance_before_storage_frontier")
        self.assertEqual([row for row in self.leases("kiln-C") if row["term"] == 2], [])

        # A demand wholly at/after the frontier is executable and issues at the frontier tick.
        viable = self.board("third_board", [
            {"resource": "kiln-C", "term": 2, "group": "C"},
        ], [{"resource": "kiln-C", "group": "C", "start": 6, "stop": 8}], shift_id="board3")
        ticket = self.find(viable, "kiln-C", 2)
        self.assertEqual(ticket["issued"], 6)
        self.assertTrue(viable["groups"]["C"]["covered"])
        # The retained B window and old-hand's C ticket persist alongside the new shared-holder C.
        self.assertEqual({(r["resource"], r["term"]) for r in self.leases()},
                         {("kiln-B", 1), ("kiln-C", 1), ("kiln-C", 2)})
        # The newly issued C ticket really passes the storage fence and write admission.
        c_head_now = next(row for row in self.engine.snapshot()["stores"]
                          if row["resource"] == "kiln-C")["hash"]
        self.write_through("kiln-C", ticket["token"], c_head_now, 7, key="mode", value="warm",
                           tag="newc")
        self.assertTrue(self.engine.audit()["verified"])


class ParetoDutyTests(DutyBoardScenario):
    def setup_conflict(self):
        # Red needs the terminal throughout [2,6); blue needs [2,4) and [5,7). A single live
        # lease per tick means no arrangement can satisfy both groups.
        for resource, stop in (("red", 7), ("blue-b1", 5), ("blue-b2", 9)):
            self.council(resource)
        self.shift("red", 1, 1, 7)
        self.shift("blue-b1", 1, 1, 5)
        self.shift("blue-b2", 2, 4, 9)
        demands = [
            {"resource": "red", "group": "red", "start": 2, "stop": 6},
            {"resource": "blue-b1", "group": "blue", "start": 2, "stop": 4},
            {"resource": "blue-b2", "group": "blue", "start": 5, "stop": 7},
        ]
        shifts = [
            {"resource": "red", "term": 1, "group": "red"},
            {"resource": "blue-b1", "term": 1, "group": "blue"},
            {"resource": "blue-b2", "term": 2, "group": "blue"},
        ]
        return shifts, demands

    def test_supervisor_takes_red_first_and_real_write_goes_through_fence(self):
        shifts, demands = self.setup_conflict()
        self.store("red")
        for voter in VOTERS:
            self.put(f"red_enroll_{voter}", "enroll", resource="red", voter=voter)
        head = next(row for row in self.engine.snapshot()["stores"] if row["resource"] == "red")["hash"]

        result = self.board("red_plan", shifts, demands)
        # Red's whole window is signed; blue gets no issuance. The lexicographically first
        # non-dominated arrangement is chosen deterministically.
        self.assertTrue(result["groups"]["red"]["covered"])
        self.assertFalse(result["groups"]["blue"]["covered"])
        self.assertEqual({(item["resource"], item["term"]) for item in result["issued"]},
                         {("red", 1)})
        red_ticket = self.find(result, "red", 1)
        self.assertEqual(red_ticket["issued"], 1)
        self.assertEqual(self.leases("blue-b1"), [])
        self.assertEqual(self.leases("blue-b2"), [])
        # The holder now writes red inside the real window through fence + quorum admission.
        committed = self.write_through("red", red_ticket["token"], head, 3, key="setpoint",
                                       value=900, tag="red")
        self.assertEqual(committed["image"], digest({"setpoint": 900}))

    def test_blue_chain_requires_b1_realized_before_b2_formal_shift_starts(self):
        shifts, demands = self.setup_conflict()
        # Put blue first in the input so the deterministic tie-break realizes the blue chain.
        blue_first = [shifts[1], shifts[2], shifts[0]]
        result = self.board("blue_plan", blue_first, demands, shift_id="blue_board")

        self.assertTrue(result["groups"]["blue"]["covered"])
        self.assertFalse(result["groups"]["red"]["covered"])
        b1 = self.find(result, "blue-b1", 1)
        b2 = self.find(result, "blue-b2", 2)
        # B2 may only begin once B1's live lease has ended (no two live tickets at one tick).
        self.assertEqual(b1["issued"], 1)
        self.assertEqual(b2["issued"], 5)
        self.assertGreaterEqual(b2["issued"], 5)  # B1's stop; the cutpoint itself is free
        self.assertEqual(self.leases("red"), [])
        # B2's realized live interval [5,9) must span the whole remaining blue window [5,7),
        # not merely touch its cutpoint — verify against the persisted lease row.
        b2_row = next(row for row in self.leases("blue-b2") if row["term"] == 2)
        nomination = self.engine.db.execute(
            "SELECT * FROM nominations WHERE resource='blue-b2' AND term=2").fetchone()
        self.assertEqual(b2_row["issued"], 5)
        self.assertLessEqual(b2_row["issued"], 5)
        self.assertGreaterEqual(nomination["stop"], 7)

    def test_neither_arrangement_is_strictly_dominated_and_next_holder_keeps_full_remainder(self):
        shifts, demands = self.setup_conflict()

        # The two optima must be exercised on independent engines: one shared holder cannot carry
        # both arrangements. Each covers exactly one business group, so neither strictly dominates.
        def run(engine, order, board_id):
            return engine.actions["duty_board"](engine.db, {
                "shift": board_id, "holder": HOLDER, "shifts": order, "demands": demands}, board_id)

        red_run = run(self.engine, shifts, "r")
        blue_input = [shifts[1], shifts[2], shifts[0]]
        with open_engine(":memory:") as other:
            for resource, stop in (("red", 7), ("blue-b1", 5), ("blue-b2", 9)):
                other.actions["configure"](other.db, {
                    "resource": resource, "voters": list(VOTERS), "max_lease": 20}, f"c_{resource}")
            for resource, term, start, stop in (
                    ("red", 1, 1, 7), ("blue-b1", 1, 1, 5), ("blue-b2", 2, 4, 9)):
                fp = other.actions["nominate"](other.db, {
                    "resource": resource, "term": term, "holder": HOLDER,
                    "start": start, "stop": stop}, f"n_{resource}_{term}")["fingerprint"]
                for voter in ("north", "south"):
                    other.actions["promise"](other.db, {
                        "resource": resource, "term": term, "voter": voter, "tick": start,
                        "fingerprint": fp}, f"p_{resource}_{term}_{voter}")
            blue_run = run(other, blue_input, "b")
            blue_groups = {name: report["covered"] for name, report in blue_run["groups"].items()}

        red_groups = {name: report["covered"] for name, report in red_run["groups"].items()}
        self.assertEqual(red_groups, {"blue": False, "red": True})
        self.assertEqual(blue_groups, {"blue": True, "red": False})
        # Neither strictly dominates: each covers a group the other cannot.
        self.assertFalse(all(red_groups[g] >= blue_groups[g] for g in red_groups)
                         and red_groups != blue_groups)
        self.assertFalse(all(blue_groups[g] >= red_groups[g] for g in red_groups)
                         and red_groups != blue_groups)

        # A successor holder must still receive a lease spanning the entire remaining segment.
        self.shift("blue-b2", 3, 5, 11, holder="terminal-2")
        successor = self.engine.apply({
            "id": "successor_board", "op": "duty_board",
            "data": {"shift": "succ", "holder": "terminal-2",
                     "shifts": [{"resource": "blue-b2", "term": 3, "group": "blue"}],
                     "demands": [{"resource": "blue-b2", "group": "blue", "start": 5, "stop": 10}]}})
        self.assertTrue(successor["ok"], successor)
        ticket = next(item for item in successor["realized"] if item["term"] == 3)
        self.assertEqual(ticket["issued"], 5)
        self.assertTrue(successor["groups"]["blue"]["covered"])


class BoardValidationTests(DutyBoardScenario):
    def test_refuses_more_than_three_shifts_or_demands_and_wrong_holder(self):
        self.council("kiln")
        for term in range(1, 5):
            self.shift("kiln", term, 1, 10)
        shifts = [{"resource": "kiln", "term": term, "group": "g"} for term in range(1, 5)]
        self.refused("invalid_duty_shift_set", "too_many", "duty_board", shift="x", holder=HOLDER,
                     shifts=shifts, demands=[{"resource": "kiln", "group": "g", "start": 1, "stop": 2}])
        good = shifts[:3]
        many_demands = [{"resource": "kiln", "group": "g", "start": t, "stop": t + 1} for t in range(4)]
        self.refused("invalid_duty_demand_set", "too_many_demands", "duty_board", shift="x",
                     holder=HOLDER, shifts=good, demands=many_demands)
        self.refused("duty_holder_mismatch", "wrong_holder", "duty_board", shift="x",
                     holder="intruder", shifts=good[:1],
                     demands=[{"resource": "kiln", "group": "g", "start": 1, "stop": 2}])

    def test_shift_without_quorum_is_deferred_not_silently_issued(self):
        self.council("kiln")
        fingerprint = self.put("nom_only", "nominate", resource="kiln", term=1, holder=HOLDER,
                               start=1, stop=8)["fingerprint"]
        self.put("one_promise", "promise", resource="kiln", term=1, voter="north", tick=1,
                 fingerprint=fingerprint)
        result = self.command("quorum_board", "duty_board", shift="q", holder=HOLDER,
                              shifts=[{"resource": "kiln", "term": 1, "group": "g"}],
                              demands=[{"resource": "kiln", "group": "g", "start": 1, "stop": 4}])
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["uncovered"][0]["reason"], "lease_quorum_missing")
        self.assertEqual(self.leases("kiln"), [])
        self.assertEqual(result["issued"], [])

    def test_replay_is_deterministic_and_audit_rebuilds_the_board(self):
        self.council("kiln")
        self.shift("kiln", 1, 1, 6)
        result = self.board("audit_board", [
            {"resource": "kiln", "term": 1, "group": "g"},
        ], [{"resource": "kiln", "group": "g", "start": 2, "stop": 5}])
        token = self.find(result, "kiln", 1)["token"]
        self.reopen()
        again = self.engine.apply({
            "id": "audit_board", "op": "duty_board",
            "data": {"shift": "board", "holder": HOLDER,
                     "shifts": [{"resource": "kiln", "term": 1, "group": "g"}],
                     "demands": [{"resource": "kiln", "group": "g", "start": 2, "stop": 5}]}})
        self.assertEqual(again["ok"], True)
        self.assertEqual(again["realized"][0]["token"], token)
        self.assertTrue(self.engine.audit()["verified"])
