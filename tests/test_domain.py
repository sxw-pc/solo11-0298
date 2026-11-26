from epoch_fence import chain
from epoch_fence.engine import digest

from tests.test_engine import Scenario, fixture


RESOURCE = "kiln"


class ResourceScenario(Scenario):
    def nomination(self, term, *, start=1, stop=12, resource=RESOURCE, holder="lineA"):
        return self.put(f"{resource}_nom_{term}", "nominate", resource=resource, term=term, holder=holder,
                        start=start, stop=stop)["fingerprint"]

    def grant(self, term, tick, resource=RESOURCE, holder="lineA"):
        fingerprint = self.nomination(term, start=tick, stop=tick + 10, resource=resource, holder=holder)
        for voter in ("north", "south"):
            self.put(f"{resource}_{term}_{voter}", "promise", resource=resource, term=term, voter=voter,
                     tick=tick, fingerprint=fingerprint)
        return self.put(f"{resource}_grant_{term}", "issue", resource=resource, term=term, tick=tick)["token"]

    def write(self, receipt, head, token, *, holder="lineA", tick=3, edits=None):
        return self.put(receipt, "prepare", resource=RESOURCE, holder=holder, token=token, tick=tick, parent=head,
                        edits=edits or [{"action": "put", "key": "temp", "value": 30}])

    def vote(self, receipt, write, voter, tick):
        return self.put(receipt, "write_vote", proposal=write["receipt"], hash=write["hash"], voter=voter, tick=tick)


class LeaseTests(ResourceScenario):
    def test_quorum_is_bound_to_resource_proposal_and_visible_ballots(self):
        self.before("nom1")
        self.put("other", "configure", resource="dryer", voters=["north", "south", "west"], max_lease=20)
        kiln = self.nomination(1)
        dryer = self.nomination(1, resource="dryer")
        self.refused("nomination_binding_mismatch", "cross", "promise", resource=RESOURCE, term=1, voter="south",
                     tick=2, fingerprint=dryer)
        self.put("north_visible", "promise", resource=RESOURCE, term=1, voter="north", tick=2, fingerprint=kiln)
        self.put("south_future", "promise", resource=RESOURCE, term=1, voter="south", tick=7, fingerprint=kiln)
        failure = self.refused("lease_quorum_missing", "early", "issue", resource=RESOURCE, term=1, tick=6)
        self.assertEqual(failure["voters"], ["north"])
        self.reopen()
        result = self.put("at_ballot", "issue", resource=RESOURCE, term=1, tick=7)
        self.assertEqual(result["voters"], ["north", "south"])
        self.assertEqual(len(self.engine.snapshot()["leases"]), 1)

    def test_higher_visible_promise_removes_old_ballot_and_blocks_equivocation(self):
        self.before("nom1")
        first, second = self.nomination(1), self.nomination(2)
        for voter in ["north", "south"]:
            self.put(f"term1_{voter}", "promise", resource=RESOURCE, term=1, voter=voter, tick=1, fingerprint=first)
        self.put("term2_north", "promise", resource=RESOURCE, term=2, voter="north", tick=2, fingerprint=second)
        failure = self.refused("lease_quorum_missing", "old_quorum", "issue", resource=RESOURCE, term=1, tick=2)
        self.assertEqual(failure["voters"], ["south"])
        self.refused("voter_promise_floor", "equivocate", "promise", resource=RESOURCE, term=1, voter="north",
                     tick=3, fingerprint=first)
        self.put("term2_south", "promise", resource=RESOURCE, term=2, voter="south", tick=3, fingerprint=second)
        self.put("new_quorum", "issue", resource=RESOURCE, term=2, tick=3)

    def test_lease_intervals_are_half_open_and_voter_roster_is_fixed(self):
        self.before("nom1")
        fingerprint = self.nomination(1, start=2, stop=4)
        self.refused("outside_lease_roster", "visitor", "promise", resource=RESOURCE, term=1, voter="visitor",
                     tick=2, fingerprint=fingerprint)
        self.refused("expired_nomination", "expired", "promise", resource=RESOURCE, term=1, voter="north",
                     tick=4, fingerprint=fingerprint)
        self.refused("outside_lease_issuance_interval", "end", "issue", resource=RESOURCE, term=1, tick=4)
        self.refused("council_already_configured", "rewrite_roster", "configure", resource=RESOURCE,
                     voters=["north", "south", "visiting"], max_lease=20)

    def test_majority_is_strict_for_even_roster(self):
        result = self.put("configure", "configure", resource=RESOURCE, max_lease=10,
                          voters=["north", "south", "west", "east"])
        self.assertEqual(result["quorum"], 3)
        fingerprint = self.nomination(1, stop=9)
        for voter in ("north", "south"):
            self.put(f"p_{voter}", "promise", resource=RESOURCE, term=1, voter=voter, tick=1, fingerprint=fingerprint)
        self.refused("lease_quorum_missing", "half", "issue", resource=RESOURCE, term=1, tick=1)
        self.put("p_west", "promise", resource=RESOURCE, term=1, voter="west", tick=1, fingerprint=fingerprint)
        self.put("strict", "issue", resource=RESOURCE, term=1, tick=1)


class StorageTests(ResourceScenario):
    def test_new_lease_revokes_old_proposal_before_new_fence_is_installed(self):
        results = self.before("superseded")
        head = results["commit1"]["hash"]
        token2 = results["issue2"]["token"]
        self.refused("superseded_or_unknown_token", "old_attempt", "commit", proposal="old_batch", tick=5)
        self.refused("write_fence_not_installed", "too_early", "prepare", resource=RESOURCE, holder="lineB",
                     token=token2, tick=5, parent=head, edits=[{"key": "mode", "action": "remove"}])
        self.reopen()
        fence = self.put("new_fence", "fence", resource=RESOURCE, holder="lineB", token=token2, tick=5)
        self.assertEqual(fence["abandoned"], 1)
        write = self.write("new_write", head, token2, holder="lineB", tick=5)
        self.vote("north_accepts", write, "north", 5)
        self.vote("south_accepts", write, "south", 5)
        self.put("new_commit", "commit", proposal="new_write", tick=5)
        self.assertEqual(self.engine.snapshot()["stores"][0]["floor"], 2)

    def test_lease_quorum_does_not_supply_a_write_quorum(self):
        values = self.before("missing_write_quorum")
        self.assertEqual(values["issue1"]["voters"], ["north", "south"])
        failure = self.refused("write_quorum_missing", "only_one_vote", "commit", proposal="batch1", tick=2)
        self.assertEqual(failure["voters"], ["north"])
        self.assertEqual(self.engine.snapshot()["stores"][0]["image"], "{}")
        self.vote("south_accepts", values["batch1"], "south", 3)
        self.put("quorum", "commit", proposal="batch1", tick=3)

    def test_preconditions_validate_entire_atomic_batch_with_exact_json_values(self):
        values = self.before("old_batch")
        parent, token = values["commit1"]["hash"], values["issue1"]["token"]
        initial = self.engine.snapshot()
        edits = [{"key": "alarm", "action": "put", "value": False, "expect": {"absent": True}},
                 {"key": "mode", "action": "put", "value": "heat", "expect": {"value": "cool"}}]
        self.refused("edit_precondition_failed", "failed_batch", "prepare", resource=RESOURCE, holder="lineA",
                     token=token, tick=4, parent=parent, edits=edits)
        self.assertEqual(initial, self.engine.snapshot())
        self.assertNotEqual(chain.change({}, edits[:1]), {})
        edits[1]["expect"] = {"value": "dry"}
        good = self.write("good_batch", parent, token, tick=4, edits=edits)
        self.vote("v_a", good, "north", 4)
        self.vote("v_b", good, "south", 4)
        result = self.put("seal", "commit", proposal="good_batch", tick=4)
        self.assertEqual(result["image"], digest({"alarm": False, "mode": "heat"}))

    def test_parallel_frames_cannot_both_use_the_same_slot(self):
        values = self.before("batch1")
        token, head = values["issue1"]["token"], values["storage"]["head"]
        one = self.write("first", head, token)
        two = self.write("second", head, token)
        self.vote("north_first", one, "north", 3)
        self.refused("write_vote_already_cast", "north_second", "write_vote", proposal="second", hash=two["hash"],
                     voter="north", tick=3)
        self.vote("south_first", one, "south", 3)
        self.put("commit_first", "commit", proposal="first", tick=3)
        self.refused("write_not_pending", "commit_second", "commit", proposal="second", tick=3)
        self.assertEqual(len(self.engine.snapshot()["committed_frames"]), 1)

    def test_storage_rejects_expired_holder_wrong_parent_and_backdated_issuance(self):
        values = self.before("old_batch")
        token, head = values["issue1"]["token"], values["commit1"]["hash"]
        body = dict(resource=RESOURCE, holder="lineA", token=token, parent=head, edits=[{"key": "mode", "action": "remove"}])
        self.refused("outside_live_lease", "expired", "prepare", tick=11, **body)
        self.refused("write_parent_mismatch", "fork", "prepare", tick=4, **{**body, "parent": chain.genesis(RESOURCE)})
        self.refused("wrong_lease_holder", "stolen", "prepare", tick=4, **{**body, "holder": "lineB"})
        fingerprint = self.nomination(2, start=1, stop=10, holder="lineB")
        for voter in ["north", "south"]:
            self.put(f"p_{voter}", "promise", resource=RESOURCE, term=2, voter=voter, tick=2, fingerprint=fingerprint)
        self.refused("issuance_before_storage_frontier", "backdated", "issue", resource=RESOURCE, term=2, tick=2)
        self.put("valid_time", "issue", resource=RESOURCE, term=2, tick=3)


class RepairTests(ResourceScenario):
    def test_fork_repair_restores_write_quorum_after_failed_install(self):
        values = self.before("lagging_vote")
        head = values["commit1"]["hash"]
        self.refused("write_quorum_missing", "insufficient", "commit", proposal="batch2", tick=6)
        self.refused("replica_not_at_checkpoint", "lagging", "write_vote", proposal="batch2", hash=values["batch2"]["hash"],
                     voter="west", tick=6)
        demo = fixture("demo")
        cases = demo[next(i for i, entry in enumerate(demo) if entry["id"] == "observe_fork"):]
        outcomes = self.run_events(cases[:3])
        self.assertEqual(outcomes["observe_fork"]["common"], 1)
        self.assertEqual(len(outcomes["plan_fork"]["discard"]), 1)
        self.assertEqual(outcomes["plan_fork"]["target"]["hash"], head)
        self.assertEqual(outcomes["bad_install"]["code"], "repair_proof_mismatch")
        self.reopen()
        fixed = self.run_events(cases[3:])
        self.assertEqual(fixed["commit2"]["voters"], ["north", "west"])
        self.assertEqual(fixed["commit2"]["image"], digest({"mode": "heat"}))
        self.assertTrue(self.engine.audit()["verified"])

    def test_observation_revokes_prior_vote_even_if_resulting_checkpoint_is_identical(self):
        values = self.before("commit1")
        genesis = values["storage"]["head"]
        self.put("recover_north", "observe", resource=RESOURCE, voter="north", generation=1, anchor=0,
                 anchor_hash=genesis, suffix=[])
        self.put("plan_north", "plan_repair", observation="recover_north")
        self.put("rejoin_north", "install_repair", plan="plan_north", voter="north", hash=genesis, image={}, discarded=[])
        lack = self.refused("write_quorum_missing", "old_generation_vote", "commit", proposal="batch1", tick=3)
        self.assertEqual(lack["voters"], ["south"])
        vote = self.vote("new_generation_vote", values["batch1"], "north", 3)
        self.assertEqual(vote["generation"], 1)
        self.put("write_now", "commit", proposal="batch1", tick=3)

    def test_advancing_head_requires_new_repair_plan_and_actual_suffix(self):
        values = self.before("commit1")
        genesis = values["storage"]["head"]
        self.put("west_seen", "observe", resource=RESOURCE, voter="west", generation=1, anchor=0,
                 anchor_hash=genesis, suffix=[])
        self.put("early_plan", "plan_repair", observation="west_seen")
        done = self.put("commit_competing", "commit", proposal="batch1", tick=3)
        self.refused("checkpoint_advanced", "obsolete_install", "install_repair", plan="early_plan", voter="west",
                     hash=genesis, image={}, discarded=[])
        plan = self.put("refresh", "plan_repair", observation="west_seen")
        self.assertEqual(plan["replay"], [{"frame": values["batch1"]["frame"], "hash": done["hash"]}])
        self.put("install", "install_repair", plan="refresh", voter="west", hash=done["hash"], image={"mode": "dry"}, discarded=[])

    def test_bad_branch_does_not_quarantine_good_voter(self):
        values = self.before("commit1")
        start = values["storage"]["head"]
        malformed = {**values["batch1"]["frame"], "parent": "incorrect"}
        self.refused("branch_not_contiguous", "bad_branch", "observe", resource=RESOURCE, voter="north", generation=1,
                     anchor=0, anchor_hash=start, suffix=[malformed])
        self.assertEqual(next(row for row in self.engine.snapshot()["replicas"] if row["voter"] == "north")["generation"], 0)
        self.put("still_valid", "commit", proposal="batch1", tick=3)

    def test_new_replica_generation_invalidates_prior_plan(self):
        self.run_events(fixture("repair_normal"))
        genesis = chain.genesis(RESOURCE)
        for generation in (2, 3):
            self.put(f"observe{generation}", "observe", resource=RESOURCE, voter="north", generation=generation,
                     anchor=0, anchor_hash=genesis, suffix=[])
            self.put(f"plan{generation}", "plan_repair", observation=f"observe{generation}")
        self.refused("stale_repair_generation", "install2", "install_repair", plan="plan2", voter="north",
                     hash=genesis, image={}, discarded=[])
        self.put("install3", "install_repair", plan="plan3", voter="north", hash=genesis, image={}, discarded=[])
