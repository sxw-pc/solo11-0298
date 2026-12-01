import json

from epoch_fence import chain

from tests.test_domain import ResourceScenario, RESOURCE


class HandoffScenario(ResourceScenario):
    """Both handoff authorizations are accepted against this same original case."""

    def original_case(self):
        self.put("council", "configure", resource=RESOURCE, voters=["north", "south", "west"], max_lease=20)
        self.head = self.put("storage", "initialize", resource=RESOURCE)["head"]
        for voter in ("north", "south", "west"):
            self.put(f"enroll_{voter}", "enroll", resource=RESOURCE, voter=voter)
        self.token = self.grant(1, 1)
        self.put("fence1", "fence", resource=RESOURCE, holder="lineA", token=self.token, tick=1)
        order = self.write("order_heat30", self.head, self.token, tick=2,
                           edits=[{"action": "put", "key": "heat", "value": 30}])
        self.head = self.seal("commit_heat30", order, 2)["hash"]
        return order

    def seal(self, receipt, write, tick):
        self.vote(f"{receipt}_north", write, "north", tick)
        self.vote(f"{receipt}_south", write, "south", tick)
        return self.put(receipt, "commit", proposal=write["receipt"], tick=tick)

    def handoff(self, receipt="handoff1", *, mode, tick, field=None):
        data = {"from": "heat", "to": "target", "mode": mode}
        if field is not None:
            data["field"] = field
        return self.put(receipt, "handoff", resource=RESOURCE, holder="lineA", token=self.token,
                        tick=tick, **data)

    def image(self):
        return json.loads(self.engine.snapshot()["stores"][0]["image"])

    def names(self):
        return {row["name"]: row["field"] for row in self.engine.snapshot()["field_names"]}


class CompatibleHandoffTests(HandoffScenario):
    def test_spellings_share_preconditions_conflicts_and_one_majority_slot(self):
        order = self.original_case()
        result = self.handoff(mode="compatible", tick=3)
        self.assertEqual(result["field"], "heat")
        self.assertEqual(self.names(), {"target": "heat"})
        # Both spellings check the same precondition against H's image entry.
        self.refused("edit_precondition_failed", "bad_expect", "prepare", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=4, parent=self.head,
                     edits=[{"action": "put", "key": "target", "value": 40, "expect": {"value": 31}}])
        old_panel = self.write("order_old", self.head, self.token, tick=4,
                               edits=[{"action": "put", "key": "heat", "value": 40, "expect": {"value": 30}}])
        self.assertEqual(old_panel["frame"]["edits"],
                         [{"action": "put", "key": "heat", "value": 40, "expect": {"value": 30}}])
        new_panel = self.write("order_new", self.head, self.token, tick=4,
                               edits=[{"action": "put", "key": "target", "value": 40, "expect": {"value": 30}}])
        self.assertEqual(new_panel["frame"]["edits"][0]["field"], "heat")
        # One batch cannot address the field through both spellings.
        self.refused("duplicate_edit_key", "order_both", "prepare", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=4, parent=self.head,
                     edits=[{"action": "put", "key": "heat", "value": 41},
                            {"action": "put", "key": "target", "value": 42}])
        # Only one majority write of H lands; the twin proposal dies with the slot.
        committed = self.seal("commit_new", new_panel, 4)
        self.assertEqual(self.image(), {"heat": 40})
        self.refused("write_not_pending", "commit_old", "commit", proposal="order_old", tick=4)
        # Removal through the new spelling resolves to the same field as well.
        gone = self.write("order_remove", committed["hash"], self.token, tick=5,
                          edits=[{"action": "remove", "key": "target"}])
        self.assertEqual(gone["frame"]["edits"][0]["field"], "heat")
        self.seal("commit_remove", gone, 5)
        self.assertEqual(self.image(), {})
        # The original order still replays as H after reopening the canonical store.
        self.reopen()
        commits = chain.canonical(self.engine.db, RESOURCE)
        self.assertEqual(json.loads(commits[0]["frame"])["edits"], order["frame"]["edits"])
        self.assertEqual(chain.state_at(commits, 1), {"heat": 30})
        self.assertTrue(self.engine.audit()["verified"])


class ReclaimHandoffTests(HandoffScenario):
    def test_released_name_writes_new_field_without_merging_same_values(self):
        self.original_case()
        result = self.handoff(mode="reclaim", field="C", tick=3)
        self.assertEqual(result["released"], {"name": "heat", "field": "C"})
        self.assertEqual(self.names(), {"target": "heat", "heat": "C"})
        # The new panel truly writes C under the released name, even with H's value.
        seed = self.write("order_c30", self.head, self.token, tick=4,
                          edits=[{"action": "put", "key": "heat", "value": 30}])
        self.assertEqual(seed["frame"]["edits"],
                         [{"action": "put", "key": "heat", "value": 30, "field": "C"}])
        committed = self.seal("commit_c30", seed, 4)
        self.assertEqual(self.image(), {"heat": 30, "C": 30})
        # A legitimate expect-write from the new panel advances only C.
        advance = self.write("order_c45", committed["hash"], self.token, tick=5,
                             edits=[{"action": "put", "key": "heat", "value": 45, "expect": {"value": 30}}])
        head = self.seal("commit_c45", advance, 5)["hash"]
        self.assertEqual(self.image(), {"heat": 30, "C": 45})
        # Same values never merge the two fields: C's 45 is not H's precondition.
        self.refused("edit_precondition_failed", "wrong_field", "prepare", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=6, parent=head,
                     edits=[{"action": "put", "key": "target", "value": 50, "expect": {"value": 45}}])
        self.assertTrue(self.engine.audit()["verified"])

    def test_confirmed_order_keeps_identity_and_votes_across_reopen(self):
        self.original_case()
        votes_before = [row for row in self.engine.snapshot()["write_votes"]
                        if row["proposal"] == "order_heat30"]
        self.assertEqual([row["voter"] for row in votes_before], ["north", "south"])
        self.handoff(mode="reclaim", field="C", tick=3)
        seed = self.write("order_c31", self.head, self.token, tick=4,
                          edits=[{"action": "put", "key": "heat", "value": 31}])
        self.seal("commit_c31", seed, 4)
        self.reopen()
        commits = chain.canonical(self.engine.db, RESOURCE)
        # The confirmed order still names H; today's roster cannot recompute it as C.
        self.assertEqual(json.loads(commits[0]["frame"])["edits"],
                         [{"action": "put", "key": "heat", "value": 30}])
        self.assertEqual(chain.state_at(commits, 1), {"heat": 30})
        self.assertEqual(chain.state_at(commits, 2), {"heat": 30, "C": 31})
        self.assertEqual([row for row in self.engine.snapshot()["write_votes"]
                          if row["proposal"] == "order_heat30"], votes_before)
        self.assertTrue(self.engine.audit()["verified"])

    def test_pending_unmigrated_proposal_keeps_target_across_handoff(self):
        self.original_case()
        pending = self.write("order_pending", self.head, self.token, tick=3,
                             edits=[{"action": "put", "key": "heat", "value": 45}])
        self.assertNotIn("field", pending["frame"]["edits"][0])
        self.vote("pending_north", pending, "north", 3)
        # Handoff lands while the old proposal is prepared but has no majority.
        self.handoff(mode="reclaim", field="C", tick=4)
        # Votes and the original permission after the handoff still edit H.
        self.vote("pending_south", pending, "south", 5)
        committed = self.put("commit_pending", "commit", proposal="order_pending", tick=5)
        self.assertEqual(self.image(), {"heat": 45})
        # Only a fresh work order under the old spelling addresses C.
        fresh = self.write("order_fresh", committed["hash"], self.token, tick=6,
                           edits=[{"action": "put", "key": "heat", "value": 30}])
        self.assertEqual(fresh["frame"]["edits"][0]["field"], "C")
        self.seal("commit_fresh", fresh, 6)
        self.assertEqual(self.image(), {"heat": 45, "C": 30})
        self.assertTrue(self.engine.audit()["verified"])


class HandoffValidationTests(HandoffScenario):
    def test_handoff_requires_live_fence_and_consistent_request(self):
        self.original_case()
        self.refused("superseded_or_unknown_token", "bad_token", "handoff", resource=RESOURCE, holder="lineA",
                     token="bogus", tick=3, **{"from": "heat", "to": "target", "mode": "compatible"})
        self.refused("invalid_handoff_mode", "bad_mode", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=3, **{"from": "heat", "to": "target", "mode": "hybrid"})
        self.refused("invalid_handoff", "same_name", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=3, **{"from": "heat", "to": "heat", "mode": "compatible"})
        self.refused("invalid_handoff_fields", "compat_with_field", "handoff", resource=RESOURCE,
                     holder="lineA", token=self.token, tick=3,
                     **{"from": "heat", "to": "target", "mode": "compatible", "field": "C"})
        self.refused("missing_input", "reclaim_without_field", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=3, **{"from": "heat", "to": "target", "mode": "reclaim"})
        self.assertEqual(self.names(), {})

    def test_conflicting_names_and_identities_are_refused(self):
        self.original_case()
        self.handoff(mode="compatible", tick=3)
        self.refused("handoff_name_conflict", "taken", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=4, **{"from": "heat", "to": "target", "mode": "compatible"})
        self.refused("handoff_field_conflict", "self_field", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=4, **{"from": "heat", "to": "aim", "mode": "reclaim", "field": "heat"})
        self.refused("handoff_field_conflict", "bound_name", "handoff", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=4, **{"from": "heat", "to": "aim", "mode": "reclaim", "field": "target"})
        # A later reclaim on the same old name is a separate, valid decision.
        result = self.put("handoff2", "handoff", resource=RESOURCE, holder="lineA", token=self.token, tick=4,
                          **{"from": "heat", "to": "aim", "mode": "reclaim", "field": "C"})
        self.assertEqual(result["released"], {"name": "heat", "field": "C"})
        self.assertEqual(self.names(), {"target": "heat", "aim": "heat", "heat": "C"})
        for spelling, field in (("target", "heat"), ("aim", "heat"), ("heat", "C")):
            write = self.write(f"probe_{spelling}", self.head, self.token, tick=5,
                               edits=[{"action": "put", "key": spelling, "value": 1}])
            self.assertEqual(write["frame"]["edits"][0].get("field", spelling), field)
        self.assertTrue(self.engine.audit()["verified"])

    def test_prepare_rejects_client_supplied_field_identity(self):
        self.original_case()
        self.refused("invalid_edit_fields", "forged_field", "prepare", resource=RESOURCE, holder="lineA",
                     token=self.token, tick=3, parent=self.head,
                     edits=[{"action": "put", "key": "heat", "value": 31, "field": "C"}])
        self.assertEqual(self.image(), {"heat": 30})
