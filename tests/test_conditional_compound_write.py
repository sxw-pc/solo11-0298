"""Regression for conditional compound writes (合帧).

One canonical frame may now carry an ordered group of independent work orders whose
preconditions are evaluated against the real intermediate mirrors produced by the
earlier orders. The group still enters through the installed write fence and is sealed
by the same proposal-bound, independent write votes.

The scenario tickets from the task are:

* A: ``x`` absent -> put ``x = 1`` (calibration first step)
* B: ``x == 1``    -> put ``y = 7`` (calibration second step; cross-field guard)
* C: ``x`` absent  -> put ``x = 2`` (emergency alternative)

A then B is a serializable group over genuine intermediate state; A and C are both
valid first steps on the empty head but can never be accepted into one compound frame.
The two purpose bundles (calibration A+B vs emergency C) are non-dominated choices
with a real trade-off; either one may really land in a canonical frame.
"""

import json

from epoch_fence import chain
from epoch_fence.engine import Refused, digest

from tests.test_domain import RESOURCE, ResourceScenario
from tests.test_engine import event


def edit(key, value=None, *, action="put", expect=None):
    """Build one edit; ``expect`` may guard another key via ``{"key": ...}``."""
    item = {"action": action, "key": key}
    if action == "put":
        item["value"] = value
    if expect is not None:
        item["expect"] = expect
    return item


def work_order(oid, edits, *, purpose=None, expect=None):
    item = {"id": oid, "edits": edits}
    if purpose is not None:
        item["purpose"] = purpose
    if expect is not None:
        item["expect"] = expect
    return item


def order_a(purpose=None):
    return work_order("A", [edit("x", 1, expect={"absent": True})], purpose=purpose)


def order_b(purpose=None):
    # B's precondition reads the intermediate x produced by A; its own write targets y.
    return work_order("B", [edit("y", 7, expect={"key": "x", "value": 1})], purpose=purpose)


def order_c(purpose=None):
    return work_order("C", [edit("x", 2, expect={"absent": True})], purpose=purpose)


def batch(*, calibration=True, emergency=True):
    orders = []
    if calibration:
        orders.extend([order_a("calibration"), order_b("calibration")])
    if emergency:
        orders.append(order_c("emergency"))
    return orders


class CompoundScenario(ResourceScenario):
    """A fenced kiln with three enrolled replicas and a live term-1 lease, empty head."""

    def setUp(self):
        super().setUp()
        self.put("council", "configure", resource=RESOURCE,
                 voters=["north", "south", "west"], max_lease=20)
        self.genesis = self.put("store_init", "initialize", resource=RESOURCE)["head"]
        for voter in ("north", "south", "west"):
            self.put(f"enroll_{voter}", "enroll", resource=RESOURCE, voter=voter)
        self.token = self.grant(1, 1)
        self.put("fence1", "fence", resource=RESOURCE, holder="lineA",
                 token=self.token, tick=1)
        self.head = self.genesis

    def compound_prepare(self, receipt, orders, *, tick=2, parent=None, token=None,
                         holder="lineA", op="compound_prepare", **extra):
        return self.put(receipt, op, resource=RESOURCE, holder=holder,
                        token=token or self.token, tick=tick,
                        parent=parent or self.head, orders=orders, **extra)

    def seal_compound(self, receipt, prepared, *, tick=2, voters=("north", "south")):
        for voter in voters:
            self.vote(f"{receipt}_vote_{voter}", prepared, voter, tick)
        return self.put(receipt, "commit", proposal=prepared["receipt"], tick=tick)

    def receipts(self, receipt, *, proposal=None, index=None, op="compound_receipts"):
        data = {"resource": RESOURCE}
        if proposal is not None:
            data["proposal"] = proposal
        if index is not None:
            data["index"] = index
        return self.put(receipt, op, **data)

    def plan_batch(self, receipt="plan_batch", orders=None, op="compound_plan"):
        return self.put(receipt, op, resource=RESOURCE,
                        orders=orders if orders is not None else batch())

    def image(self):
        return json.loads(self.engine.snapshot()["stores"][0]["image"])

    def frames(self):
        return chain.canonical(self.engine.db, RESOURCE)

    def option(self, plan, ids):
        return next(item for item in plan["options"] if item["ids"] == ids)


class SerialChainTests(CompoundScenario):
    def test_a_then_b_is_a_real_intermediate_chain(self):
        trace = chain.compound_trace({}, [order_a(), order_b()])
        self.assertEqual([step["id"] for step in trace["steps"]], ["A", "B"])
        self.assertEqual(trace["steps"][0]["before"], {})
        self.assertEqual(trace["steps"][0]["after"], {"x": 1})
        self.assertEqual(trace["steps"][1]["before"], {"x": 1})
        self.assertEqual(trace["steps"][1]["after"], {"x": 1, "y": 7})
        self.assertEqual(trace["state"], {"x": 1, "y": 7})

        # The old one-frame evaluator checks every expect against the frame-start
        # mirror, so B's cross-field guard on x cannot see A's intermediate write.
        with self.assertRaises(Refused) as caught:
            chain.change({}, [order_a()["edits"][0], order_b()["edits"][0]])
        self.assertEqual(caught.exception.code, "edit_precondition_failed")

    def test_planner_proves_ab_group_and_refuses_to_join_a_with_c(self):
        plan = self.plan_batch(orders=batch())
        self.assertEqual([item["ids"] for item in plan["options"]], [["A", "B"], ["C"]])
        self.assertFalse(plan["joint_feasible"])
        # A and C are both legal first steps against the same missing-x head; B is not.
        self.assertEqual(plan["first_steps"], ["A", "C"])
        conflict_pairs = {tuple(item["orders"]) for item in plan["conflicts"]}
        self.assertIn(("A", "C"), conflict_pairs)
        # No feasible chain anywhere contains both mutex tickets.
        for item in plan["chains"]:
            self.assertFalse({"A", "C"} <= set(item["ids"]), item["ids"])

        calibration = self.option(plan, ["A", "B"])
        self.assertEqual(calibration["state"], {"x": 1, "y": 7})
        self.assertEqual([step["after"] for step in calibration["steps"]],
                         [{"x": 1}, {"x": 1, "y": 7}])
        emergency = self.option(plan, ["C"])
        self.assertEqual(emergency["state"], {"x": 2})

    def test_no_permutation_of_all_three_serializes(self):
        import itertools

        orders = [order_a(), order_b(), order_c()]
        for permutation in itertools.permutations(orders):
            with self.assertRaises(Refused) as caught:
                chain.compound_trace({}, list(permutation))
            self.assertEqual(caught.exception.code, "edit_precondition_failed",
                             [item["id"] for item in permutation])

    def test_explicit_joint_frames_are_rejected_with_the_failing_order(self):
        triple = self.refused("edit_precondition_failed", "triple_abc", "compound_prepare",
                              resource=RESOURCE, holder="lineA", token=self.token, tick=2,
                              parent=self.genesis,
                              orders=[order_a(), order_b(), order_c()])
        self.assertEqual(triple["order"], "C")

        ac = self.engine.apply(event(
            "pair_ac", "compound_prepare", resource=RESOURCE, holder="lineA",
            token=self.token, tick=2, parent=self.genesis, orders=[order_a(), order_c()]))
        self.assertFalse(ac["ok"])
        self.assertEqual(ac["code"], "edit_precondition_failed")
        self.assertEqual(ac["order"], "C")
        self.assertEqual(len(self.frames()), 0)
        self.assertEqual(self.image(), {})

    def test_order_level_gate_also_expresses_the_cross_field_precondition(self):
        # B's guard may live on the work order itself while its edit only writes y.
        b_gated = work_order("B", [edit("y", 7)], expect={"key": "x", "value": 1})
        trace = chain.compound_trace({"x": 1}, [b_gated])
        self.assertEqual(trace["state"], {"x": 1, "y": 7})
        with self.assertRaises(Refused) as caught:
            chain.compound_trace({}, [b_gated])
        self.assertEqual(caught.exception.code, "edit_precondition_failed")

        prepared = self.compound_prepare("cmp_gate", [order_a(), b_gated], tick=2)
        committed = self.seal_compound("commit_gate", prepared, tick=2)
        self.assertEqual(committed["image"], digest({"x": 1, "y": 7}))
        rc = self.receipts("rc_gate", proposal="cmp_gate")
        self.assertEqual([(item["id"], item["after"]) for item in rc["orders"]],
                         [("A", {"x": 1}), ("B", {"x": 1, "y": 7})])
        self.assertTrue(self.engine.audit()["verified"])

    def test_ab_compound_prepares_votes_and_commits_one_canonical_frame(self):
        prepared = self.compound_prepare("cmp_ab", [order_a(), order_b()], tick=2)
        self.assertEqual(prepared["status"], "compound_prepared")
        self.assertEqual(prepared["kind"], "compound")
        self.assertEqual(prepared["hash"], digest(prepared["frame"]))
        self.assertEqual([item["id"] for item in prepared["frame"]["orders"]], ["A", "B"])
        self.assertEqual([step["id"] for step in prepared["trace"]], ["A", "B"])
        committed = self.seal_compound("commit_ab", prepared, tick=2)
        self.assertEqual(committed["status"], "write_committed")
        self.assertEqual(committed["index"], 1)
        self.assertEqual(committed["voters"], ["north", "south"])
        self.assertEqual(committed["image"], digest({"x": 1, "y": 7}))
        self.assertEqual(self.image(), {"x": 1, "y": 7})
        frames = self.frames()
        self.assertEqual(len(frames), 1)
        stored = json.loads(frames[0]["frame"])
        self.assertEqual(stored["kind"], "compound")
        self.assertEqual([item["id"] for item in stored["orders"]], ["A", "B"])
        self.assertEqual(frames[0]["hash"], committed["hash"])
        self.assertEqual(frames[0]["hash"], prepared["hash"])
        self.assertEqual(json.loads(frames[0]["voters"]), ["north", "south"])
        self.assertTrue(self.engine.audit()["verified"])


class ReceiptReplayRetryTests(CompoundScenario):
    persistent = True

    def test_receipts_keep_order_and_intermediates_after_later_x2_frame_and_reopen(self):
        a, b = order_a("calibration"), order_b("calibration")
        prepared = self.compound_prepare("cmp_ab", [a, b], tick=2)
        vote_north = self.vote("cmp_ab_vote_north", prepared, "north", 2)
        vote_south = self.vote("cmp_ab_vote_south", prepared, "south", 2)
        committed = self.put("commit_ab", "commit", proposal="cmp_ab", tick=2)
        cmp_hash = committed["hash"]

        # A subsequent ordinary legal frame changes x from 1 to 2 through the fence.
        x2 = self.write("frame_x2", cmp_hash, self.token, tick=3,
                        edits=[edit("x", 2, expect={"value": 1})])
        self.vote("frame_x2_vote_north", x2, "north", 3)
        self.vote("frame_x2_vote_south", x2, "south", 3)
        x2_committed = self.put("commit_frame_x2", "commit", proposal="frame_x2", tick=3)
        self.assertEqual(x2_committed["image"], digest({"x": 2, "y": 7}))

        def assert_group_receipts(receipt_id):
            rc = self.receipts(receipt_id, proposal="cmp_ab")
            self.assertEqual(rc["status"], "compound_receipts")
            self.assertEqual(rc["index"], 1)
            self.assertEqual(rc["hash"], cmp_hash)
            self.assertEqual([item["id"] for item in rc["orders"]], ["A", "B"])
            self.assertEqual([item["receipt"] for item in rc["orders"]], ["A", "B"])
            self.assertEqual(rc["orders"][0]["before"], {})
            self.assertEqual(rc["orders"][0]["after"], {"x": 1})
            self.assertEqual(rc["orders"][1]["before"], {"x": 1})
            self.assertEqual(rc["orders"][1]["after"], {"x": 1, "y": 7})
            self.assertEqual(rc["intermediates"],
                             [{"order": "A", "state": {"x": 1}},
                              {"order": "B", "state": {"x": 1, "y": 7}}])
            self.assertEqual(rc["image"], {"x": 1, "y": 7})
            self.assertEqual(rc["image_digest"], digest({"x": 1, "y": 7}))
            return rc

        assert_group_receipts("rc_before_reopen")
        commits = self.frames()
        self.assertEqual(len(commits), 2)
        self.assertEqual(chain.state_at(commits, 1), {"x": 1, "y": 7})
        self.assertEqual(chain.state_at(commits, 2), {"x": 2, "y": 7})

        # Reopen the real file database; the group decisions must replay unchanged.
        self.reopen()
        self.assertTrue(self.engine.audit()["verified"])
        assert_group_receipts("rc_after_reopen")
        commits = self.frames()
        self.assertEqual(len(commits), 2)
        self.assertEqual(chain.state_at(commits, 1), {"x": 1, "y": 7})
        self.assertEqual(chain.state_at(commits, 2), {"x": 2, "y": 7})

        # Retrying the exact group events returns the original receipts and neither
        # consumes another canonical slot nor rewrites any business table.
        before = self.engine.snapshot()
        retry_events = [
            event("cmp_ab", "compound_prepare", resource=RESOURCE, holder="lineA",
                  token=self.token, tick=2, parent=self.genesis, orders=[a, b]),
            event("cmp_ab_vote_north", "write_vote", proposal="cmp_ab",
                  hash=prepared["hash"], voter="north", tick=2),
            event("cmp_ab_vote_south", "write_vote", proposal="cmp_ab",
                  hash=prepared["hash"], voter="south", tick=2),
            event("commit_ab", "commit", proposal="cmp_ab", tick=2),
        ]
        retry_results = [self.engine.apply(entry) for entry in retry_events]
        self.assertEqual(retry_results[0], prepared)
        self.assertEqual(retry_results[1], vote_north)
        self.assertEqual(retry_results[2], vote_south)
        self.assertEqual(retry_results[3], committed)
        after = self.engine.snapshot()
        self.assertEqual(len(after["committed_frames"]), 2)
        self.assertEqual(len(after["proposals"]), 2)
        self.assertEqual(len(after["write_votes"]), 4)
        for table in ("stores", "proposals", "write_votes", "committed_frames", "replicas"):
            self.assertEqual(before[table], after[table], table)
        self.assertTrue(self.engine.audit()["verified"])


class TradeoffTests(CompoundScenario):
    def test_calibration_first_delivers_full_ab_bundle_into_a_canonical_frame(self):
        a, b, c = order_a("calibration"), order_b("calibration"), order_c("emergency")
        plan = self.plan_batch("plan_calibration", [a, b, c])
        # The batch has exactly two maximal, mutually non-dominated legal outcomes.
        self.assertEqual(sorted(item["ids"] for item in plan["options"]),
                         [["A", "B"], ["C"]])
        self.assertFalse(plan["joint_feasible"])
        self.assertEqual(plan["purpose_options"]["calibration"],
                         [{"ids": ["A", "B"], "image_digest": digest({"x": 1, "y": 7}),
                           "state": {"x": 1, "y": 7}}])
        self.assertEqual(plan["purpose_options"]["emergency"],
                         [{"ids": ["C"], "image_digest": digest({"x": 2}),
                           "state": {"x": 2}}])

        chosen = self.option(plan, ["A", "B"])
        prepared = self.compound_prepare("calib_ab", [a, b], tick=2)
        committed = self.seal_compound("commit_calib", prepared, tick=2)
        # The delivered frame realizes the whole chosen bundle, not a strictly worse
        # partial effect (A alone would stop at x=1 without the calibration y=7).
        self.assertEqual(committed["image"], chosen["image_digest"])
        self.assertEqual(self.image(), chosen["state"])
        self.assertEqual(self.image(), {"x": 1, "y": 7})
        stored = json.loads(self.frames()[0]["frame"])
        self.assertEqual([item["id"] for item in stored["orders"]], ["A", "B"])
        self.assertTrue(self.engine.audit()["verified"])

    def test_emergency_first_delivers_c_only_and_excludes_calibration_by_preconditions(self):
        a, b, c = order_a("calibration"), order_b("calibration"), order_c("emergency")
        plan = self.plan_batch("plan_emergency", [a, b, c])
        chosen = self.option(plan, ["C"])
        prepared = self.compound_prepare("emg_c", [c], tick=2)
        committed = self.seal_compound("commit_emg", prepared, tick=2)
        # The C-only legal compound frame must really write 2 (not a degraded value).
        self.assertEqual(committed["image"], digest({"x": 2}))
        self.assertEqual(committed["image"], chosen["image_digest"])
        self.assertEqual(self.image(), {"x": 2})
        stored = json.loads(self.frames()[0]["frame"])
        self.assertEqual(stored["kind"], "compound")
        self.assertEqual([item["id"] for item in stored["orders"]], ["C"])

        # With C's intermediate mirror installed, A's absent-x guard (and therefore
        # the calibration A->B chain) is repelled by the real preconditions.
        refused = self.refused(
            "edit_precondition_failed", "cal_after_emg", "compound_prepare",
            resource=RESOURCE, holder="lineA", token=self.token, tick=3,
            parent=committed["hash"], orders=[a, b])
        self.assertEqual(refused["order"], "A")
        # Re-planning the same pending batch against the chosen head offers no joint
        # calibration extension; the delivered C frame remains the non-dominated result.
        follow_up = self.plan_batch("plan_after_emg", [a, b, c])
        self.assertEqual(follow_up["options"], [])
        self.assertFalse(follow_up["joint_feasible"])
        self.assertTrue(self.engine.audit()["verified"])


class RepairReplayTests(CompoundScenario):
    def test_repair_replay_reconstructs_compound_mirror(self):
        a, b = order_a(), order_b()
        prepared = self.compound_prepare("cmp_ab", [a, b], tick=2)
        committed = self.seal_compound("commit_ab", prepared, tick=2)
        cmp_hash = committed["hash"]

        # West never participated: it still sits at the genesis checkpoint, ready.
        west = next(row for row in self.engine.snapshot()["replicas"] if row["voter"] == "west")
        self.assertEqual((west["idx"], west["hash"], west["status"]),
                         (0, self.genesis, "ready"))

        # An empty suffix observation reports west at the common genesis checkpoint.
        observed = self.put("west_observe", "observe", resource=RESOURCE, voter="west",
                            generation=1, anchor=0, anchor_hash=self.genesis, suffix=[])
        self.assertEqual(observed["status"], "lagging")
        self.assertEqual(observed["common"], 0)
        plan = self.put("west_plan", "plan_repair", observation="west_observe")
        self.assertEqual(plan["target"]["index"], 1)
        self.assertEqual(plan["target"]["hash"], cmp_hash)
        self.assertEqual(plan["target"]["image"], digest({"x": 1, "y": 7}))
        # The canonical replay sequence carries the compound frame itself.
        self.assertEqual(len(plan["replay"]), 1)
        self.assertEqual(plan["replay"][0]["hash"], cmp_hash)
        self.assertEqual(plan["replay"][0]["frame"]["kind"], "compound")
        self.assertEqual([item["id"] for item in plan["replay"][0]["frame"]["orders"]], ["A", "B"])

        installed = self.put("west_install", "install_repair", plan="west_plan", voter="west",
                             hash=cmp_hash, image={"x": 1, "y": 7}, discarded=[])
        self.assertEqual(installed["status"], "replica_rejoined")
        self.assertEqual(installed["head"], cmp_hash)
        west = next(row for row in self.engine.snapshot()["replicas"] if row["voter"] == "west")
        self.assertEqual((west["idx"], west["hash"], west["status"], west["generation"]),
                         (1, cmp_hash, "ready", 1))
        # Repair replay produced the same mirror: direct chain replay agrees.
        self.assertEqual(chain.state_at(self.frames(), 1), {"x": 1, "y": 7})

        # The rejoined replica can cast an independent vote on the next frame whose
        # parent is the compound head.
        nxt = self.write("frame_y8", cmp_hash, self.token, tick=3,
                         edits=[edit("y", 8, expect={"value": 7})])
        self.vote("frame_y8_vote_west", nxt, "west", 3)
        self.vote("frame_y8_vote_north", nxt, "north", 3)
        done = self.put("commit_y8", "commit", proposal="frame_y8", tick=3)
        self.assertEqual(done["voters"], ["north", "west"])
        self.assertEqual(done["image"], digest({"x": 1, "y": 8}))
        self.assertTrue(self.engine.audit()["verified"])

    def test_compound_frame_in_observed_suffix_replays_to_its_own_hash(self):
        prepared = self.compound_prepare("cmp_c", [order_c()], tick=2)
        committed = self.seal_compound("commit_c", prepared, tick=2)
        frame = json.loads(self.frames()[0]["frame"])
        observed = self.put("east_observe", "observe", resource=RESOURCE, voter="west",
                            generation=1, anchor=0, anchor_hash=self.genesis, suffix=[frame])
        # Supplying the immutable compound frame as the branch suffix replays the
        # intermediate chain and matches the canonical hash exactly.
        self.assertEqual(observed["status"], "current")
        self.assertEqual(observed["common"], 1)
        self.assertEqual(observed["observed_tip"], committed["hash"])
        self.assertTrue(self.engine.audit()["verified"])


class VoteBindingTests(CompoundScenario):
    def test_old_single_frame_votes_never_count_for_a_compound_frame(self):
        # An ordinary single-edit frame is committed first with north/south votes.
        old = self.write("old_single", self.genesis, self.token, tick=2,
                         edits=[edit("mode", "dry")])
        self.vote("old_vote_north", old, "north", 2)
        self.vote("old_vote_south", old, "south", 2)
        old_committed = self.put("commit_old", "commit", proposal="old_single", tick=2)
        old_hash = old_committed["hash"]
        self.assertEqual(self.image(), {"mode": "dry"})

        # The compound group builds on the old canonical head.
        prepared = self.compound_prepare("cmp_ab", [order_a(), order_b()], tick=3,
                                         parent=old_hash)
        cmp_hash = prepared["hash"]
        self.assertNotEqual(cmp_hash, old_hash)

        # No compound-bound votes yet: the old frame's votes belong to old_single and
        # the commit counts only votes bound to the new proposal.
        missing = self.refused("write_quorum_missing", "commit_compound_empty", "commit",
                               proposal="cmp_ab", tick=3)
        self.assertEqual(missing["voters"], [])

        # A vote carrying the old frame hash against the new proposal is a binding mismatch.
        self.refused("write_vote_binding_mismatch", "vote_with_old_hash", "write_vote",
                     proposal="cmp_ab", hash=old_hash, voter="north", tick=3)

        # The old vote rows remain bound to the old proposal only.
        votes = self.engine.snapshot()["write_votes"]
        self.assertEqual({row["proposal"] for row in votes}, {"old_single"})

        # Independent votes explicitly bound to the compound frame's immutable hash.
        self.vote("cmp_vote_north", prepared, "north", 3)
        self.vote("cmp_vote_south", prepared, "south", 3)
        committed = self.put("commit_compound", "commit", proposal="cmp_ab", tick=3)
        self.assertEqual(committed["index"], 2)
        self.assertEqual(committed["hash"], cmp_hash)
        self.assertEqual(committed["voters"], ["north", "south"])
        self.assertEqual(committed["image"], digest({"mode": "dry", "x": 1, "y": 7}))

        votes = self.engine.snapshot()["write_votes"]
        compound_votes = [row for row in votes if row["proposal"] == "cmp_ab"]
        self.assertEqual(sorted(row["voter"] for row in compound_votes), ["north", "south"])
        # The old canonical frame is untouched and still sealed by its own voters.
        old_row = next(row for row in self.frames() if row["idx"] == 1)
        self.assertEqual(old_row["hash"], old_hash)
        self.assertEqual(json.loads(old_row["voters"]), ["north", "south"])
        self.assertTrue(self.engine.audit()["verified"])


class AdmissionAndAliasTests(CompoundScenario):
    def test_compound_entry_still_requires_live_fence_exact_parent_and_valid_orders(self):
        a, b = order_a(), order_b()
        bad_token = self.engine.apply(event(
            "bad_token", "compound_prepare", resource=RESOURCE, holder="lineA",
            token="bogus", tick=2, parent=self.genesis, orders=[a, b]))
        self.assertFalse(bad_token["ok"])
        self.assertEqual(bad_token["code"], "superseded_or_unknown_token")

        self.refused("write_parent_mismatch", "wrong_parent", "compound_prepare",
                     resource=RESOURCE, holder="lineA", token=self.token, tick=2,
                     parent=chain.genesis("another-slot"), orders=[a, b])
        self.refused("duplicate_work_order", "duplicate_order_id", "compound_prepare",
                     resource=RESOURCE, holder="lineA", token=self.token, tick=2,
                     parent=self.genesis,
                     orders=[work_order("A", [edit("x", 1)]),
                             work_order("A", [edit("y", 2)])])
        self.refused("invalid_expectation", "malformed_expect", "compound_prepare",
                     resource=RESOURCE, holder="lineA", token=self.token, tick=2,
                     parent=self.genesis,
                     orders=[order_a(), work_order("B", [edit("y", 7, expect={"key": "x"})])])
        self.refused("invalid_compound_orders", "empty_group", "compound_prepare",
                     resource=RESOURCE, holder="lineA", token=self.token, tick=2,
                     parent=self.genesis, orders=[])
        self.assertEqual(len(self.frames()), 0)
        self.assertEqual(self.image(), {})

    def test_operator_alias_entry_and_trace_alias_drive_the_same_pipeline(self):
        # The operator tooling may address the entry as ``compound_write`` and the
        # receipt replay as ``compound_trace``; both are the same fenced pipeline.
        prepared = self.compound_prepare("alias_c", [order_c()], tick=2, op="compound_write")
        self.assertEqual(prepared["status"], "compound_prepared")
        for voter in ("north", "south"):
            self.vote(f"alias_vote_{voter}", prepared, voter, 2)
        committed = self.put("alias_commit", "commit", proposal=prepared["receipt"], tick=2)
        self.assertEqual(committed["image"], digest({"x": 2}))
        traced = self.receipts("alias_trace", proposal="alias_c", op="compound_trace")
        self.assertEqual([item["id"] for item in traced["orders"]], ["C"])
        self.assertEqual(traced["orders"][0]["after"], {"x": 2})
        self.assertTrue(self.engine.audit()["verified"])
