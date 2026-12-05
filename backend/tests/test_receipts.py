"""Third-party receipt verification contracts.

These tests run against the in-process handlers with an isolated dispatch DB,
mirroring the dispatch tests already used for the contract check.
"""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    CheckLease,
    CheckReturn,
    Delivery,
    Lease,
    Receipt,
    ReceiptIn,
    acknowledge,
    cases,
    claim,
    claim_check,
    create_resend,
    enqueue,
    handoff_verification,
    jobs,
    receipt_checks,
    receipt_view,
    retry_queue,
    return_check,
    submit_receipt,
)
from app.dispatch_store import database
from fastapi import HTTPException


class ReceiptVerificationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "receipts.db")}))

    # helpers ------------------------------------------------------------
    def _case(self, reference):
        return next(row for row in cases() if row["reference"] == reference)

    def _deliver(self, reference, platform, batch, message="报告发送"):
        enqueue(Delivery(reference=reference, message=message,
                         platform=platform, batch=batch))
        lease = claim(Lease(worker="sender"))
        return acknowledge(lease["id"], Receipt(token=lease["token"],
                                                outbound=True, outcome="已发出"))

    # platform + batch matching ------------------------------------------
    def test_same_batch_on_another_platform_never_closes(self):
        self._deliver("D-1", "平台甲", "B-001")
        self._deliver("D-2", "平台乙", "B-001")
        other = submit_receipt(ReceiptIn(platform="平台乙", batch="B-001",
                                          confirmation_no="X-1", content="已领取"))
        self.assertEqual(other["case_id"], self._case("D-2")["id"])
        self.assertEqual(self._case("D-1")["status"], "已发出待回执")

        # Explicitly pointing at the wrong platform is refused.
        refused = submit_receipt(ReceiptIn(platform="平台乙", batch="B-001",
                                            reference="D-1",
                                            confirmation_no="X-1", content="已领取"))
        self.assertFalse(refused["ok"])
        self.assertEqual(refused["state"], "平台批次不匹配")
        self.assertEqual(self._case("D-1")["status"], "已发出待回执")

    def test_unmatched_receipt_stays_in_view(self):
        self._deliver("D-1", "平台甲", "B-001")
        result = submit_receipt(ReceiptIn(platform="平台丙", batch="B-002",
                                           confirmation_no="N-9", content="已领取"))
        self.assertFalse(result["ok"])
        unmatched = receipt_view()["unmatched_receipts"]
        self.assertTrue(any(row["platform"] == "平台丙" and row["batch"] == "B-002"
                            for row in unmatched))

    # one result per confirmation number -------------------------------
    def test_repeated_confirmation_yields_one_result_and_keeps_both_contents(self):
        self._deliver("D-1", "平台甲", "B-001")
        first = submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                          confirmation_no="C-1", content="已领取"))
        again = submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                          confirmation_no="C-1", content=" 已领取 "))
        self.assertEqual(first["verification_id"], again["verification_id"])
        self.assertTrue(again.get("duplicate"))

        conflict = submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                             confirmation_no="C-1", content="未领取"))
        self.assertEqual(conflict["verification_id"], first["verification_id"])
        self.assertEqual(conflict["state"], "内容不一致待核查")
        with database() as conn:
            count = conn.execute(
                "SELECT COUNT(*) AS n FROM receipt_verifications "
                "WHERE platform='平台甲' AND batch='B-001' AND confirmation_no='C-1'"
            ).fetchone()["n"]
            held = conn.execute(
                "SELECT conflict FROM receipt_verifications WHERE id=?",
                (first["verification_id"],),
            ).fetchone()["conflict"]
        self.assertEqual(count, 1)
        self.assertIn("未领取", held)
        self.assertIn("已领取", held)
        kinds = {check["kind"] for check in receipt_checks()}
        self.assertIn("RECEIPT_CONFLICT", kinds)

    # J5 with unknown send result --------------------------------------
    def test_unknown_j5_is_verified_against_original_and_never_resent(self):
        enqueue(Delivery(reference="J-1", message="报告发送",
                          platform="平台甲", batch="B-001"))
        lease = claim(Lease(worker="original-executor"))
        ack = acknowledge(lease["id"], Receipt(token=lease["token"]))
        self.assertTrue(ack["needs_investigation"])
        self.assertEqual(self._case("J-1")["status"], "发送结果不明")

        ticket = next(c for c in receipt_checks() if c["kind"] == "J5_UNKNOWN")
        self.assertEqual(ticket["original_worker"], "original-executor")
        self.assertEqual(ticket["state"], "待领取")

        with self.assertRaises(HTTPException) as error:
            create_resend(self._case("J-1")["id"])
        self.assertEqual(error.exception.status_code, 409)

        # Path 1: the original executor returns the verification result.
        returned = return_check(
            ticket["id"],
            CheckReturn(worker="original-executor", token=lease["token"],
                        result="按原请求核实：请求已发出，第三方尚无收件结果"),
        )
        self.assertEqual(returned["state"], "已交回")
        self.assertIsNotNone(returned["retry_entry_id"])
        self.assertEqual(retry_queue()[0]["case_id"], self._case("J-1")["id"])

        # Path 2 (separate case): next duty officer claims the pending ticket.
        enqueue(Delivery(reference="J-2", message="报告发送",
                          platform="平台甲", batch="B-002"))
        lease = claim(Lease(worker="second-sender"))
        ack = acknowledge(lease["id"], Receipt(token=lease["token"]))
        pending = next(c for c in receipt_checks() if c["kind"] == "J5_UNKNOWN"
                       and c["case_id"] == self._case("J-2")["id"])
        got = claim_check(CheckLease(worker="next-shift"))
        self.assertEqual(got["id"], pending["id"])
        returned = return_check(
            got["id"],
            CheckReturn(worker="next-shift", token=got["token"],
                        result="按原请求核实：第三方无该批次记录", outbound=False,),
        )
        self.assertEqual(returned["state"], "已交回")
        self.assertIsNotNone(returned["retry_entry_id"])

    def test_j6_in_send_step_survives_receipt_confirmation(self):
        self._deliver("D-1", "平台甲", "B-001")
        case_id = self._case("D-1")["id"]
        resend = create_resend(case_id)
        self.assertEqual(resend["kind"], "J6")
        original = next(job for job in jobs() if job["kind"] == "J5")
        self.assertEqual(resend["parent_id"], original["id"])

        lease = claim(Lease(worker="resend-executor"))
        self.assertEqual(lease["id"], resend["id"])

        submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                  confirmation_no="C-2", content="已领取"))
        jobs_view = [job for job in jobs() if job["case_id"] == case_id]
        j6 = next(job for job in jobs_view if job["kind"] == "J6")
        # The in-flight resend is held from fresh pickups but stays claimed and
        # visible to the next shift.
        self.assertTrue(j6["suppressed"])
        self.assertEqual(j6["worker"], "resend-executor")
        self.assertTrue(j6["needs_investigation"])
        self.assertEqual(j6["state"], "执行中")

        ticket = next(c for c in receipt_checks() if c["kind"] == "J6_INFLIGHT")
        returned = return_check(
            ticket["id"],
            CheckReturn(worker="resend-executor", token=lease["token"],
                        result="补发请求已出站，第三方收件成功", outbound=True),
        )
        self.assertTrue(returned["outbound"])
        self.assertIsNone(returned["retry_entry_id"])

    def test_receipt_handoff_suppresses_unclaimed_j6(self):
        self._deliver("D-1", "平台甲", "B-001")
        resend = create_resend(self._case("D-1")["id"])
        submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                  confirmation_no="C-3", content="已领取"))
        j6 = next(job for job in jobs() if job["id"] == resend["id"])
        self.assertTrue(j6["suppressed"])
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="anyone"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(retry_queue()[0]["case_id"], self._case("D-1")["id"])

    def test_unclaimed_receipt_is_checked_before_handoff(self):
        self._deliver("D-1", "平台甲", "B-001")
        result = submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                           confirmation_no="C-4", content="第三方未领取"))
        self.assertEqual(result["decision"], "未领取")
        self.assertFalse(result["receipt_confirmed"])
        self.assertEqual(retry_queue(), [])
        self.assertIn("RECEIPT_UNCLAIMED", {c["kind"] for c in receipt_checks()})

        ticket = next(c for c in receipt_checks() if c["kind"] == "RECEIPT_UNCLAIMED")
        got = claim_check(CheckLease(worker="next-shift"))
        self.assertEqual(got["id"], ticket["id"])
        returned = return_check(
            got["id"],
            CheckReturn(worker="next-shift", token=got["token"],
                        result="核对确认第三方未领取", decision="未领取"),
        )
        self.assertIsNotNone(returned["retry_entry_id"])
        self.assertEqual(retry_queue()[0]["case_id"], self._case("D-1")["id"])

    def test_view_groups_by_platform_with_claims_and_timeout(self):
        self._deliver("D-1", "平台甲", "B-001")
        self._deliver("D-2", "平台乙", "B-002")
        submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                  confirmation_no="C-5", content="已领取"))
        with database() as conn:
            conn.execute("UPDATE delivery_cases SET deadline=? WHERE reference='D-2'", (1.0,))

        view = receipt_view()
        platforms = {entry["platform"]: entry for entry in view["platforms"]}
        self.assertIn("平台甲", platforms)
        self.assertIn("平台乙", platforms)
        batch = platforms["平台甲"]["batches"][0]
        self.assertTrue(batch["receipt_confirmed"])
        self.assertTrue(any(claim["kind"] == "J5" and claim["outbound"]
                            for claim in batch["claims"]))
        self.assertTrue(platforms["平台乙"]["batches"][0]["timed_out"])

    def test_handoff_endpoint_is_idempotent_and_blocks_conflicts(self):
        self._deliver("D-1", "平台甲", "B-001")
        first = submit_receipt(ReceiptIn(platform="平台甲", batch="B-001",
                                          confirmation_no="C-6", content="已领取"))
        again = handoff_verification(first["verification_id"])
        self.assertEqual(again["retry_entry_id"], first["retry_entry_id"])
        self.assertEqual(len(retry_queue()), 1)


if __name__ == "__main__":
    unittest.main()


class DeliveryStateFactsTests(unittest.TestCase):
    """A failed or unsure send must leave visible facts for the next shift."""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ,
                                     {"DISPATCH_DB": str(Path(temp) / "facts.db")}))

    def _case(self, reference):
        return next(row for row in cases() if row["reference"] == reference)

    def test_outbound_failure_is_not_reobservable_as_unknown(self):
        enqueue(Delivery(reference="F-1", message="报告发送",
                          platform="平台甲", batch="B-001"))
        lease = claim(Lease(worker="sender"))
        result = acknowledge(lease["id"], Receipt(token=lease["token"],
                                                  outbound=False, outcome="未出站"))
        self.assertEqual(result["state"], "已完成")
        self.assertFalse(result["outbound"])
        job = next(job for job in jobs() if job["id"] == result["id"])
        self.assertFalse(job["needs_investigation"])
        self.assertEqual(self._case("F-1")["status"], "发送失败")
        # The failed original already queued its own resend; asking again is
        # refused rather than duplicating it.
        with self.assertRaises(HTTPException) as error:
            create_resend(self._case("F-1")["id"])
        self.assertEqual(error.exception.status_code, 409)
        resend = next(job for job in jobs() if job["kind"] == "J6")
        self.assertTrue(resend["reference"].startswith("F-1-J6"))

    def test_unknown_j5_cannot_resend_even_after_check_is_closed(self):
        enqueue(Delivery(reference="F-2", message="报告发送",
                          platform="平台甲", batch="B-002"))
        lease = claim(Lease(worker="sender"))
        ack = acknowledge(lease["id"], Receipt(token=lease["token"]))
        ticket = next(c for c in receipt_checks() if c["kind"] == "J5_UNKNOWN")
        return_check(ticket["id"], CheckReturn(worker="sender", token=lease["token"],
                                              result="原请求未出站", outbound=False))
        with self.assertRaises(HTTPException) as error:
            create_resend(self._case("F-2")["id"])
        self.assertEqual(error.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
