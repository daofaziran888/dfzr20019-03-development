"""Durable hand-off queue with third-party evaluation receipt verification.

Queue jobs keep the original enqueue / claim / acknowledge contract.  On top of
that they now carry a job kind and the case facts the duty roster needs:

* ``J5`` – original report send.  If the sending node cannot state whether the
  external request left the building, the case is "send result unknown".  It is
  verified against the *original* request, never re-sent.
* ``J6`` – a resend of the same case.  Once the retry queue receives the
  receipt-verification ticket, unclaimed J6 jobs are not issued any more.  A J6
  that already entered the send step is kept visible until its executor reports
  whether it went out and the final result.

Receipt letters are matched on target platform **and** batch.  A confirmation
number produced by another platform for a same-named batch never closes the
delivery.  One (platform, batch, confirmation number) yields exactly one
verification result; conflicting contents stay attached to that single result
for the night shift.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.dispatch_store import database, default_timeout_seconds, normalized

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

_WS = re.compile(r"\s+")
_UNKNOWN_WORDS = ("结果不明", "中断", "未明", "unknown", "interrupted")


def _compact(value: str) -> str:
    return _WS.sub(" ", str(value or "")).strip()


def content_hash(content: str) -> str:
    return hashlib.sha256(_compact(content).encode("utf-8")).hexdigest()


def _unknown_outcome(value: object) -> bool:
    text = _compact(value).casefold()
    return not text or any(word in text for word in _UNKNOWN_WORDS)


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    platform: str | None = Field(default=None, max_length=100)
    batch: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    outbound: bool | None = None
    outcome: str | None = Field(default=None, max_length=500)
    detail: str | None = Field(default=None, max_length=2000)


class ReceiptIn(BaseModel):
    platform: str = Field(min_length=1, max_length=100)
    batch: str = Field(min_length=1, max_length=100)
    confirmation_no: str = Field(min_length=1, max_length=100)
    content: str = Field(min_length=1, max_length=2000)
    reference: str | None = Field(default=None, max_length=100)
    decision: str | None = Field(default=None, max_length=50)


class CheckLease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class CheckReturn(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    token: str = Field(min_length=1, max_length=100)
    result: str = Field(min_length=1, max_length=2000)
    outbound: bool | None = None
    decision: str | None = Field(default=None, max_length=50)


# ---------------------------------------------------------------------------
# Serialisation helpers
# ---------------------------------------------------------------------------


def public(row) -> dict:
    """Queue job view, including the facts the next shift must be able to see."""
    if row["done"]:
        state = "已完成"
    elif row["worker"] is not None and (row["expires"] or 0) > time.time():
        state = "执行中"
    elif row["suppressed"]:
        state = "已抑制"
    else:
        state = "待领取"
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        kind=row["kind"],
        platform=row["platform"],
        batch=row["batch"],
        case_id=row["case_id"],
        parent_id=row["parent_id"],
        outbound=None if row["outbound"] is None else bool(row["outbound"]),
        outcome=row["outcome"],
        detail=row["detail"],
        needs_investigation=bool(row["needs_investigation"]),
        suppressed=bool(row["suppressed"]),
    )


def public_check(row) -> dict:
    if row["returned"]:
        state = "已交回"
    elif row["status"] == "执行中" and (row["expires"] or 0) > time.time():
        state = "执行中"
    else:
        state = row["status"]
    return dict(
        id=row["id"],
        case_id=row["case_id"],
        platform=row["platform"],
        batch=row["batch"],
        kind=row["kind"],
        reason=row["reason"],
        state=state,
        worker=row["worker"],
        expires=row["expires"],
        original_job_id=row["original_job_id"],
        original_worker=row["original_worker"],
        result=row["result"],
        outbound=None if row["outbound"] is None else bool(row["outbound"]),
        decision=row["decision"],
        retry_entry_id=row["retry_entry_id"],
        handed_retry=bool(row["handed_retry"]),
    )


def _json(value: str | None):
    if not value:
        return None
    try:
        return json.loads(value)
    except ValueError:
        return value


def _case(conn, reference: str):
    return conn.execute(
        "SELECT * FROM delivery_cases WHERE reference=?", (reference,)
    ).fetchone()


def _case_by_id(conn, case_id: int):
    return conn.execute("SELECT * FROM delivery_cases WHERE id=?", (case_id,)).fetchone()


def _job(conn, reference: str):
    return conn.execute("SELECT * FROM deliveries WHERE reference=?", (reference,)).fetchone()


def _job_by_id(conn, job_id: int):
    return conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()


def _same(value: object, expected: object) -> bool:
    return normalized(value) == normalized(expected)


def _case_key(case) -> tuple[str, str]:
    return normalized(case["platform"]), normalized(case["batch"])


def _open_case(conn, reference: str, platform: str, batch: str, message: str):
    existing = _case(conn, reference)
    if existing is not None:
        return existing
    now = time.time()
    cur = conn.execute(
        "INSERT INTO delivery_cases(reference,platform,batch,message,created,deadline) "
        "VALUES (?,?,?,?,?,?)",
        (reference, platform, batch, message, now, now + default_timeout_seconds()),
    )
    return _case_by_id(conn, cur.lastrowid)


def _insert_job(conn, *, reference, message, kind, case, parent_id=None) -> int:
    now = time.time()
    cur = conn.execute(
        "INSERT INTO deliveries(reference,message,kind,platform,batch,case_id,"
        "parent_id,created,updated) VALUES (?,?,?,?,?,?,?,?,?)",
        (reference, message, kind, case["platform"], case["batch"], case["id"],
         parent_id, now, now),
    )
    return cur.lastrowid


def _ensure_check(conn, *, case, kind, reason, original_job=None) -> int:
    """One open verification item per case and kind."""
    existing = conn.execute(
        "SELECT id FROM receipt_checks WHERE case_id=? AND kind=? "
        "AND status IN ('待领取','执行中') AND returned IS NULL",
        (case["id"], kind),
    ).fetchone()
    if existing is not None:
        return existing["id"]
    now = time.time()
    cur = conn.execute(
        "INSERT INTO receipt_checks(case_id,platform,batch,kind,reason,created,"
        "original_job_id,original_worker,original_token) VALUES (?,?,?,?,?,?,?,?,?)",
        (
            case["id"], case["platform"], case["batch"], kind, reason, now,
            original_job["id"] if original_job is not None else None,
            original_job["worker"] if original_job is not None else None,
            original_job["token"] if original_job is not None else None,
        ),
    )
    return cur.lastrowid


def _record_job_facts(conn, job_id: int, *, outbound, outcome, detail) -> None:
    now = time.time()
    conn.execute(
        "UPDATE deliveries SET outbound=?,outcome=?,detail=?,updated=? WHERE id=?",
        (None if outbound is None else (1 if outbound else 0), outcome, detail, now, job_id),
    )
    if outbound is not None and not _unknown_outcome(outcome):
        conn.execute("UPDATE deliveries SET needs_investigation=0 WHERE id=?", (job_id,))
        _close_investigation(conn, job_id, outbound=outbound, outcome=outcome)


def _close_investigation(conn, job_id: int, *, outbound, outcome) -> None:
    """The executor has now reported the in-flight result; close its check."""
    rows = conn.execute(
        "SELECT * FROM receipt_checks WHERE original_job_id=? AND kind='J6_INFLIGHT' "
        "AND returned IS NULL",
        (job_id,),
    ).fetchall()
    for row in rows:
        conn.execute(
            "UPDATE receipt_checks SET status='已交回',returned=?,result=?,outbound=? WHERE id=?",
            (time.time(), outcome, 1 if outbound else 0, row["id"]),
        )


# ---------------------------------------------------------------------------
# Queue
# ---------------------------------------------------------------------------


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        platform = (item.platform or "").strip()
        batch = (item.batch or "").strip()
        existing = _job(conn, item.reference)
        if existing is not None:
            if existing["message"] != item.message:
                raise HTTPException(409, "该业务编号已用于另一条消息")
            return public(existing)
        case = _open_case(conn, item.reference, platform, batch, item.message)
        _insert_job(
            conn, reference=item.reference, message=item.message, kind="J5",
            case=case,
        )
        return public(_job(conn, item.reference))


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/cases")
def cases():
    with database() as conn:
        return [
            dict(
                id=row["id"], reference=row["reference"], platform=row["platform"],
                batch=row["batch"], status=row["status"],
                receipt_confirmed=bool(row["receipt_confirmed"]),
                receipt_ok=None if row["receipt_ok"] is None else bool(row["receipt_ok"]),
                result=row["result"], deadline=row["deadline"],
            )
            for row in conn.execute("SELECT * FROM delivery_cases ORDER BY id DESC LIMIT 100")
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries d WHERE d.done=0 AND d.suppressed=0 "
            "AND d.needs_investigation=0 AND COALESCE(d.expires,0)<=? "
            "AND NOT (d.kind='J6' AND ("
            "  d.worker IS NOT NULL"
            "  OR d.case_id IN (SELECT case_id FROM retry_entries WHERE case_id IS NOT NULL)"
            "  OR d.case_id IN (SELECT id FROM delivery_cases WHERE receipt_confirmed=1)"
            "  OR d.case_id IN (SELECT id FROM delivery_cases WHERE no_resend=1)"
            ")) ORDER BY d.id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = _job_by_id(conn, job_id)
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and (row["expires"] or 0) <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")

        case = _case_by_id(conn, row["case_id"]) if row["case_id"] else None
        # Legacy clients omit ``outbound``.  For a J5 the sending node then only
        # knows the request was interrupted, not whether it left the building;
        # that is an unknown send result, not a silent completion.
        outbound = receipt.outbound
        outcome = receipt.outcome
        if outbound is None and outcome is None:
            outcome = "外部请求已中断，最终收件结果不明" if row["kind"] == "J5" else None
        elif outbound is True and outcome is None:
            outcome = "已出站"
        elif outbound is False and outcome is None:
            outcome = "未出站"

        _record_job_facts(conn, job_id, outbound=outbound,
                          outcome=outcome, detail=receipt.detail)
        conn.execute("UPDATE deliveries SET done=1,updated=? WHERE id=?", (time.time(), job_id))
        refreshed = _job_by_id(conn, job_id)

        if case is None:
            return dict(id=job_id, state="已完成")

        retry_handed = conn.execute(
            "SELECT id FROM retry_entries WHERE case_id=?", (case["id"],)
        ).fetchone() is not None
        already_confirmed = bool(case["receipt_confirmed"])

        if already_confirmed or retry_handed:
            # The case is already settled or owned by the retry queue; the send
            # facts are recorded so the held request is accounted for.
            if outbound is not True or _unknown_outcome(outcome):
                _ensure_check(
                    conn, case=case, kind="J6_INFLIGHT",
                    reason="回执已确认，但补发/原请求的执行结果仍须查明是否出站及最终结果",
                    original_job=refreshed,
                )
            return dict(id=job_id, state="已完成", outbound=public(refreshed)["outbound"],
                        outcome=refreshed["outcome"])

        if outbound is None or (outbound is True and _unknown_outcome(outcome)):
            # The request may or may not have reached the third party.
            if row["kind"] == "J5":
                conn.execute(
                    "UPDATE delivery_cases SET status='发送结果不明',no_resend=1 WHERE id=?",
                    (case["id"],),
                )
                check_id = _ensure_check(
                    conn, case=case, kind="J5_UNKNOWN",
                    reason="外部请求已中断，第三方最终收件结果未知，须按原请求核实，不得补发原报告",
                    original_job=refreshed,
                )
            else:
                conn.execute("UPDATE deliveries SET needs_investigation=1 WHERE id=?",
                             (job_id,))
                check_id = _ensure_check(
                    conn, case=case, kind="J6_INFLIGHT",
                    reason="补发已进入发送步骤，但最终结果不明，须查明是否出站及最终结果",
                    original_job=refreshed,
                )
            return dict(id=job_id, state="已完成",
                        outbound=public(refreshed)["outbound"], outcome=outcome,
                        check_id=check_id, needs_investigation=True)

        if outbound is False:
            conn.execute(
                "UPDATE delivery_cases SET status=?,receipt_ok=0 WHERE id=?",
                ("发送失败" if row["kind"] == "J5" else "补发未出站", case["id"]),
            )
            if row["kind"] == "J5":
                try:
                    _create_resend(conn, case, reason="原发送未出站")
                except HTTPException:
                    # A resend already exists or the retry queue already owns
                    # the case; the send failure is recorded either way.
                    pass
            return dict(id=job_id, state="已完成", outbound=False)

        conn.execute(
            "UPDATE delivery_cases SET status=? WHERE id=?",
            ("已发出待回执" if row["kind"] == "J5" else "已补发待回执", case["id"]),
        )
        return dict(id=job_id, state="已完成", outbound=True, outcome=outcome)


# ---------------------------------------------------------------------------
# Third-party receipts
# ---------------------------------------------------------------------------


def _find_cases(conn, platform: str, batch: str) -> list:
    wanted = (normalized(platform), normalized(batch))
    rows = conn.execute("SELECT * FROM delivery_cases ORDER BY id DESC").fetchall()
    return [row for row in rows if _case_key(row) == wanted]


def _find_verification(conn, platform: str, batch: str, confirmation_no: str):
    wanted = (normalized(platform), normalized(batch), normalized(confirmation_no))
    for row in conn.execute("SELECT * FROM receipt_verifications").fetchall():
        if (normalized(row["platform"]), normalized(row["batch"]),
                normalized(row["confirmation_no"])) == wanted:
            return row
    return None


def _store_receipt(conn, *, case_id, platform, batch, confirmation_no, content,
                   content_hash_value, outcome, status) -> None:
    duplicate = conn.execute(
        "SELECT id FROM third_party_receipts WHERE platform=? AND batch=? "
        "AND confirmation_no=? AND content_hash=?",
        (platform, batch, confirmation_no, content_hash_value),
    ).fetchone()
    if duplicate is not None:
        return
    conn.execute(
        "INSERT INTO third_party_receipts(case_id,platform,batch,confirmation_no,"
        "content,content_hash,outcome,status,received,created) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (case_id, platform, batch, confirmation_no, content, content_hash_value,
         outcome, status, time.time(), time.time()),
    )


def _handoff(conn, case, verification, *, closed_by_receipt: bool = True) -> int:
    """Hand the receipt-verification ticket to the retry queue.

    The retry queue receives the ticket in the same transaction that suppresses
    every not-yet-issued J6.  A J6 that already entered the send step is not
    hidden: it gets an investigation item so the executor's request stays
    accounted for across the shift change.
    """
    existing = conn.execute(
        "SELECT id FROM retry_entries WHERE case_id=? AND verification_id=?",
        (case["id"], verification["id"]),
    ).fetchone()
    if existing is not None:
        retry_id = existing["id"]
    else:
        reason = (
            f"评估回执核对单 {verification['confirmation_no']}："
            f"{verification['decision']}；{verification['content']}"
        )
        cur = conn.execute(
            "INSERT INTO retry_entries(case_id,verification_id,reference,reason,created) "
            "VALUES (?,?,?,?,?)",
            (case["id"], verification["id"], f"RETRY-{case['reference']}", reason, time.time()),
        )
        retry_id = cur.lastrowid

    # The retry queue owns the follow-up: unclaimed J6 are not issued any more.
    conn.execute(
        "UPDATE deliveries SET suppressed=1,updated=? "
        "WHERE case_id=? AND kind='J6' AND done=0 AND worker IS NULL",
        (time.time(), case["id"]),
    )

    # A J6 already claimed by an executor is in the send step, not unclaimed.
    inflight = conn.execute(
        "SELECT * FROM deliveries WHERE case_id=? AND kind='J6' AND done=0 "
        "AND worker IS NOT NULL",
        (case["id"],),
    ).fetchall()
    for job in inflight:
        conn.execute("UPDATE deliveries SET needs_investigation=1,updated=? WHERE id=?",
                     (time.time(), job["id"]))
        # Keep the claim as it is (worker/token/expiry) so the executor can still
        # report its result; only stop it from being picked up as new work.
        conn.execute("UPDATE deliveries SET suppressed=1,updated=? WHERE id=?",
                     (time.time(), job["id"]))
        _ensure_check(
            conn, case=case, kind="J6_INFLIGHT",
            reason="回执已确认，但补发请求已进入发送步骤，接班须查明是否出站及最终结果",
            original_job=job,
        )
    # A resend that completed without a usable outcome also needs inspection,
    # even if its executor has already gone off shift.
    unknown = conn.execute(
        "SELECT * FROM deliveries WHERE case_id=? AND kind='J6' AND done=1 "
        "AND needs_investigation=1",
        (case["id"],),
    ).fetchall()
    for job in unknown:
        _ensure_check(
            conn, case=case, kind="J6_INFLIGHT",
            reason="补发已完成但最终结果不明，接班须查明是否出站及最终结果",
            original_job=job,
        )

    if verification["decision"] in ("已领取", "已确认", "已核对") and closed_by_receipt:
        conn.execute(
            "UPDATE delivery_cases SET status='已结案',receipt_confirmed=1,receipt_ok=1,"
            "closed_at=COALESCE(closed_at,?),result=? WHERE id=?",
            (time.time(), verification["decision"], case["id"]),
        )
        # The receipt answers the original J5 send-result question.  A resend
        # already in its send step is *not* closed here: the next shift must
        # still learn whether it went out and what came back.
        conn.execute(
            "UPDATE receipt_checks SET status='已关闭',returned=COALESCE(returned,?),"
            "result=COALESCE(result,?) WHERE case_id=? AND kind='J5_UNKNOWN' "
            "AND returned IS NULL",
            (time.time(), "回执已确认，原发送结果已由第三方回执确认", case["id"]),
        )
        conn.execute(
            "UPDATE deliveries SET needs_investigation=0 WHERE case_id=? AND kind='J5'",
            (case["id"],),
        )
    else:
        # A negative receipt is a correction, not a closure: if the case was
        # already booked as settled, put it back into the retry flow.
        conn.execute(
            "UPDATE delivery_cases SET status='已核对待重试',receipt_ok=0,"
            "receipt_confirmed=0,result=? WHERE id=?",
            (verification["decision"], case["id"]),
        )

    conn.execute(
        "UPDATE receipt_verifications SET retry_entry_id=?,status='已交重试队列',updated=? "
        "WHERE id=?",
        (retry_id, time.time(), verification["id"]),
    )
    conn.execute(
        "UPDATE receipt_checks SET retry_entry_id=?,handed_retry=1,status='已交回',returned=? "
        "WHERE case_id=? AND kind='RECEIPT' AND status IN ('待领取','执行中')",
        (retry_id, time.time(), case["id"]),
    )
    return retry_id


def _handoff_check(conn, case, check) -> int | None:
    """Give a returned verification result to the retry queue as its ticket.

    This covers the J5 path whose original send result was unknown: the result
    comes from checking the *original* request.  The retry queue may then plan
    a new report; the original report is still never re-sent.
    """
    if check["kind"] in ("RECEIPT_CONFLICT", "J6_INFLIGHT"):
        # A receipt already produced the retry ticket for the case; the in-flight
        # resend result is recorded on the job for the next shift instead.
        return None
    existing = conn.execute(
        "SELECT id FROM retry_entries WHERE case_id=? AND verification_id IS NULL "
        "AND reason LIKE ?",
        (case["id"], f"%核查#{check['id']}%"),
    ).fetchone()
    if existing is not None:
        return existing["id"]
    reason = f"评估回执核对单（核查#{check['id']} {check['kind']}）：{check['result']}"
    cur = conn.execute(
        "INSERT INTO retry_entries(case_id,verification_id,reference,reason,created) "
        "VALUES (?,?,?,?,?)",
        (case["id"], None, f"RETRY-{case['reference']}", reason, time.time()),
    )
    retry_id = cur.lastrowid
    conn.execute(
        "UPDATE deliveries SET suppressed=1,updated=? "
        "WHERE case_id=? AND kind='J6' AND done=0 AND worker IS NULL",
        (time.time(), case["id"]),
    )
    conn.execute(
        "UPDATE receipt_checks SET retry_entry_id=?,handed_retry=1 WHERE id=?",
        (retry_id, check["id"]),
    )
    conn.execute(
        "UPDATE delivery_cases SET status='已核对待重试',receipt_confirmed=0 "
        "WHERE id=? AND status IN ('已结案','已发出待回执')",
        (case["id"],),
    )
    return retry_id


def _case_retry_id(conn, case_id: int):
    row = conn.execute(
        "SELECT retry_entry_id FROM receipt_verifications WHERE case_id=? "
        "AND retry_entry_id IS NOT NULL ORDER BY id DESC LIMIT 1",
        (case_id,),
    ).fetchone()
    return row["retry_entry_id"] if row else None


def _decide(content: str, requested: str | None) -> str:
    if requested:
        return requested.strip()
    text = _compact(content)
    if any(word in text for word in ("未领取", "未收到", "未收件", "拒收")):
        return "未领取"
    return "已领取"


@router.post("/receipts")
def submit_receipt(item: ReceiptIn):
    """Register a third-party receipt letter and reconcile it with its batch.

    Matching uses the target platform *and* the batch.  A confirmation issued by
    another platform for a same-named batch is stored as unmatched and cannot
    close this delivery.
    """
    with database() as conn:
        platform, batch = item.platform.strip(), item.batch.strip()
        received = dict(
            platform=platform, batch=batch,
            confirmation_no=item.confirmation_no.strip(),
            content=item.content, content_hash=content_hash(item.content),
        )

        notes = {
            "platform": platform, "batch": batch,
            "confirmation_no": received["confirmation_no"],
        }

        if item.reference:
            case = _case(conn, item.reference)
            if case is None:
                _store_receipt(
                    conn, case_id=None, platform=platform, batch=batch,
                    confirmation_no=received["confirmation_no"], content=item.content,
                    content_hash_value=received["content_hash"], outcome=None,
                    status="无匹配批次",
                )
                return dict(ok=False, state="无匹配批次", case_id=None, **notes,
                            message="指定的投递编号不存在，本次回执不结案")
            if not (_same(case["platform"], platform) and _same(case["batch"], batch)):
                _store_receipt(
                    conn, case_id=None, platform=platform, batch=batch,
                    confirmation_no=received["confirmation_no"], content=item.content,
                    content_hash_value=received["content_hash"], outcome=None,
                    status="平台批次不匹配",
                )
                return dict(ok=False, state="平台批次不匹配", case_id=None, **notes,
                            message="确认号来自其他目标平台的同名批次，不能使这笔投递结案")
        else:
            candidates = _find_cases(conn, platform, batch)
            if not candidates:
                _store_receipt(
                    conn, case_id=None, platform=platform, batch=batch,
                    confirmation_no=received["confirmation_no"], content=item.content,
                    content_hash_value=received["content_hash"], outcome=None,
                    status="无匹配批次",
                )
                return dict(ok=False, state="无匹配批次", case_id=None, **notes,
                            message="该目标平台与批次没有待核对的投递，本次回执不结案")
            open_cases = [row for row in candidates
                          if row["status"] not in ("已结案", "已核对待重试")]
            case = open_cases[0] if open_cases else candidates[0]

        verification = _find_verification(
            conn, case["platform"], case["batch"], received["confirmation_no"])

        if verification is not None:
            if verification["content_hash"] == received["content_hash"]:
                _store_receipt(
                    conn, case_id=case["id"], platform=case["platform"],
                    batch=case["batch"], confirmation_no=received["confirmation_no"],
                    content=item.content, content_hash_value=received["content_hash"],
                    outcome=verification["decision"], status="已核对",
                )
                return dict(
                    ok=True, state=verification["status"], case_id=case["id"],
                    verification_id=verification["id"],
                    confirmation_no=verification["confirmation_no"],
                    retry_entry_id=verification["retry_entry_id"],
                    duplicate=True,
                    message="同一确认号与相同内容重复送达，沿用已有核对结果",
                )
            # Same confirmation number, different content: one verification
            # result, both contents retained for the night shift.
            conflict = {
                "verified_content": _json(verification["content"]),
                "other_content": {"content": item.content,
                                  "received": time.time(),
                                  "decision": _decide(item.content, item.decision)},
            }
            if not verification["conflict"]:
                conn.execute(
                    "UPDATE receipt_verifications SET conflict=?,updated=? WHERE id=?",
                    (json.dumps(conflict, ensure_ascii=False), time.time(), verification["id"]),
                )
            else:
                prior = _json(verification["conflict"])
                if isinstance(prior, dict):
                    contents = prior.setdefault("additional_contents", [])
                    contents.append({"content": item.content, "received": time.time()})
                    conn.execute(
                        "UPDATE receipt_verifications SET conflict=?,updated=? WHERE id=?",
                        (json.dumps(prior, ensure_ascii=False), time.time(), verification["id"]),
                    )
            _store_receipt(
                conn, case_id=case["id"], platform=case["platform"],
                batch=case["batch"], confirmation_no=received["confirmation_no"],
                content=item.content, content_hash_value=received["content_hash"],
                outcome=None, status="内容冲突",
            )
            # One verification result stays authoritative; the conflict lives on
            # it and in its pending check, not in a second result row.
            conn.execute(
                "UPDATE delivery_cases SET status='回执内容冲突',receipt_confirmed=0 "
                "WHERE id=?",
                (case["id"],),
            )
            _ensure_check(
                conn, case=case, kind="RECEIPT_CONFLICT",
                reason="同一平台重复出具相同确认号但内容不一致，两份内容均保留待值夜人员核查",
            )
            refreshed = _case_by_id(conn, case["id"])
            return dict(
                ok=True, state="内容不一致待核查", case_id=case["id"],
                verification_id=verification["id"],
                confirmation_no=verification["confirmation_no"],
                conflict=conflict,
                case_status=refreshed["status"],
                receipt_confirmed=bool(refreshed["receipt_confirmed"]),
                message="同一确认号产生了一项核对结果，两份确认内容均已保留",
            )

        decision = _decide(item.content, item.decision)
        cur = conn.execute(
            "INSERT INTO receipt_verifications(case_id,platform,batch,confirmation_no,"
            "content,content_hash,decision,created,updated) VALUES (?,?,?,?,?,?,?,?,?)",
            (case["id"], case["platform"], case["batch"], received["confirmation_no"],
             json.dumps({"content": item.content, "decision": decision},
                        ensure_ascii=False),
             received["content_hash"], decision, time.time(), time.time()),
        )
        verification = conn.execute(
            "SELECT * FROM receipt_verifications WHERE id=?", (cur.lastrowid,)
        ).fetchone()
        _store_receipt(
            conn, case_id=case["id"], platform=case["platform"], batch=case["batch"],
            confirmation_no=received["confirmation_no"], content=item.content,
            content_hash_value=received["content_hash"], outcome=decision,
            status="已核对",
        )
        if decision not in ("已领取", "已确认", "已核对"):
            conn.execute("UPDATE delivery_cases SET status='回执待核查' WHERE id=?",
                         (case["id"],))
            _ensure_check(
                conn, case=case, kind="RECEIPT_UNCLAIMED",
                reason=f"第三方回执显示{decision}，核对后交重试队列",
            )
        auto = verification["decision"] in ("已领取", "已确认", "已核对")
        if auto:
            _handoff(conn, case, verification, closed_by_receipt=True)
        refreshed = _case_by_id(conn, case["id"])
        return dict(
            ok=True, state=refreshed["status"], case_id=case["id"],
            verification_id=verification["id"],
            confirmation_no=verification["confirmation_no"],
            decision=decision, retry_entry_id=_case_retry_id(conn, case["id"]),
            receipt_confirmed=bool(refreshed["receipt_confirmed"]),
            message="回执核对完成，已交给重试队列" if auto
            else "回执待核对，确认后交给重试队列",
        )


@router.get("/receipts/view")
def receipt_view(platform: str | None = None):
    """Receipt-verification view grouped by target platform.

    Shows batches that have a receipt or whose receipt deadline passed without
    confirmation, together with every claim / send fact known for the batch.
    """
    with database() as conn:
        now = time.time()
        cases = conn.execute(
            "SELECT * FROM delivery_cases ORDER BY platform, batch, id"
        ).fetchall()
        groups: dict[str, dict] = {}

        def group(name: str) -> dict:
            return groups.setdefault(
                name, {"platform": name, "batches": [], "unmatched_receipts": [],
                       "summary": {"batches": 0, "timed_out": 0, "with_receipt": 0}})

        for case in cases:
            if platform and not _same(case["platform"], platform):
                continue
            receipts = conn.execute(
                "SELECT * FROM third_party_receipts WHERE case_id=? ORDER BY id",
                (case["id"],),
            ).fetchall()
            verifications = conn.execute(
                "SELECT * FROM receipt_verifications WHERE case_id=? ORDER BY id",
                (case["id"],),
            ).fetchall()
            claims = conn.execute(
                "SELECT * FROM deliveries WHERE case_id=? ORDER BY id",
                (case["id"],),
            ).fetchall()
            # A J5 learned to be lost may have no check left, yet it must stay
            # blocked from re-sending the original report.
            no_resend = bool(case["no_resend"])
            checks = conn.execute(
                "SELECT * FROM receipt_checks WHERE case_id=? ORDER BY id",
                (case["id"],),
            ).fetchall()
            retries = conn.execute(
                "SELECT * FROM retry_entries WHERE case_id=? ORDER BY id",
                (case["id"],),
            ).fetchall()
            timed_out = bool(
                not case["receipt_confirmed"]
                and case["status"] not in ("已结案", "已核对待重试")
                and case["deadline"] is not None
                and case["deadline"] <= now
            )
            has_receipt = bool(receipts)
            has_open_check = any(check["returned"] is None for check in checks)
            if not (has_receipt or timed_out or has_open_check or retries or no_resend):
                continue

            bucket = group(case["platform"])
            bucket["summary"]["batches"] += 1
            bucket["summary"]["timed_out"] += 1 if timed_out else 0
            bucket["summary"]["with_receipt"] += 1 if has_receipt else 0
            bucket["batches"].append(dict(
                case_id=case["id"],
                reference=case["reference"],
                batch=case["batch"],
                platform=case["platform"],
                status=case["status"],
                receipt_confirmed=bool(case["receipt_confirmed"]),
                receipt_ok=None if case["receipt_ok"] is None else bool(case["receipt_ok"]),
                no_resend=no_resend,
                timed_out=timed_out,
                deadline=case["deadline"],
                claims=[
                    dict(job_id=row["id"], kind=row["kind"], state=public(row)["state"],
                         worker=row["worker"], outbound=None if row["outbound"] is None
                         else bool(row["outbound"]), outcome=row["outcome"],
                         detail=row["detail"],
                         needs_investigation=bool(row["needs_investigation"]),
                         suppressed=bool(row["suppressed"]))
                    for row in claims
                ],
                receipts=[
                    dict(receipt_id=row["id"], confirmation_no=row["confirmation_no"],
                         content=row["content"], status=row["status"],
                         outcome=row["outcome"], received=row["received"])
                    for row in receipts
                ],
                verification=[
                    dict(verification_id=row["id"], confirmation_no=row["confirmation_no"],
                         decision=row["decision"], status=row["status"],
                         content=_json(row["content"]), conflict=_json(row["conflict"]),
                         retry_entry_id=row["retry_entry_id"])
                    for row in verifications
                ],
                checks=[public_check(row) for row in checks],
                retry_entries=[
                    dict(retry_entry_id=row["id"], reference=row["reference"],
                         reason=row["reason"], status=row["status"])
                    for row in retries
                ],
            ))

        # Receipts that matched no case stay visible, grouped under the platform
        # they were issued for.  A same-named batch on another platform is never
        # used to close a delivery, so it lands here for manual review.
        orphans = conn.execute(
            "SELECT * FROM third_party_receipts WHERE case_id IS NULL ORDER BY id"
        ).fetchall()
        orphan_view = []
        for row in orphans:
            if platform and not _same(row["platform"], platform):
                continue
            entry = dict(
                receipt_id=row["id"], platform=row["platform"], batch=row["batch"],
                confirmation_no=row["confirmation_no"], content=row["content"],
                status=row["status"], received=row["received"],
            )
            orphan_view.append(entry)
            group(row["platform"])["unmatched_receipts"].append(entry)

        return {
            "platforms": list(groups.values()),
            "unmatched_receipts": orphan_view,
        }


@router.post("/receipts/{verification_id}/handoff")
def handoff_verification(verification_id: int):
    """Hand one verified receipt result to the retry queue (idempotent)."""
    with database() as conn:
        verification = conn.execute(
            "SELECT * FROM receipt_verifications WHERE id=?", (verification_id,)
        ).fetchone()
        if verification is None:
            raise HTTPException(404, "核对结果不存在")
        case = _case_by_id(conn, verification["case_id"])
        if case is None:
            raise HTTPException(404, "核对结果对应的投递不存在")
        if verification["retry_entry_id"] and verification["status"] == "已交重试队列":
            return dict(ok=True, state="已交给重试队列", case_id=case["id"],
                        retry_entry_id=verification["retry_entry_id"],
                        message="该核对结果此前已交给重试队列")
        if verification["conflict"]:
            resolved = conn.execute(
                "SELECT * FROM receipt_checks WHERE case_id=? AND kind='RECEIPT_CONFLICT' "
                "AND returned IS NOT NULL ORDER BY id DESC LIMIT 1",
                (case["id"],),
            ).fetchone()
            if resolved is None:
                raise HTTPException(409, "确认内容存在冲突，须由值夜人员核查后才能交给重试队列")
            if resolved["decision"]:
                conn.execute(
                    "UPDATE receipt_verifications SET decision=? WHERE id=?",
                    (resolved["decision"], verification["id"]),
                )
                verification = conn.execute(
                    "SELECT * FROM receipt_verifications WHERE id=?", (verification_id,)
                ).fetchone()
        retry_id = _handoff(conn, case, verification)
        return dict(ok=True, state="已交给重试队列", case_id=case["id"],
                    retry_entry_id=retry_id, suppressed_j6=True,
                    message="核对单已交给重试队列，未领取的 J6 不再发放")


@router.get("/retry-queue")
def retry_queue():
    """Tickets received by the retry queue; unclaimed J6 are not issued after this."""
    with database() as conn:
        return [
            dict(
                retry_entry_id=row["id"], case_id=row["case_id"],
                reference=row["reference"], reason=row["reason"],
                status=row["status"], created=row["created"],
                verification_id=row["verification_id"],
                platform=case["platform"], batch=case["batch"],
                receipt_confirmation_no=verification["confirmation_no"]
                if verification is not None else None,
                receipt_decision=verification["decision"]
                if verification is not None else None,
            )
            for row in conn.execute("SELECT * FROM retry_entries ORDER BY id DESC LIMIT 100")
            for case in [_case_by_id(conn, row["case_id"])]
            for verification in [conn.execute(
                "SELECT * FROM receipt_verifications WHERE id=?", (row["verification_id"],)
            ).fetchone()]
        ]


# ---------------------------------------------------------------------------
# Receipt-check work items
# ---------------------------------------------------------------------------


@router.get("/receipts/checks")
def receipt_checks(stage: str | None = None):
    with database() as conn:
        query = "SELECT * FROM receipt_checks"
        params: list = []
        if stage:
            query += " WHERE status=?"
            params.append(stage)
        query += " ORDER BY id DESC LIMIT 100"
        return [public_check(row) for row in conn.execute(query, params)]


@router.post("/receipts/checks/claim")
def claim_check(item: CheckLease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM receipt_checks WHERE ((status='待领取') OR "
            "(status='执行中' AND COALESCE(expires,0)<=?)) AND returned IS NULL "
            "ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的回执核查待办")
        token = uuid4().hex
        conn.execute(
            "UPDATE receipt_checks SET status='执行中',worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/receipts/checks/{check_id}/return")
def return_check(check_id: int, payload: CheckReturn):
    """Return a verification result.

    The original executor may return it with the lease token it already holds;
    otherwise the item is a pending receipt-check that the next duty officer can
    claim.  Neither path re-sends the original report.
    """
    with database() as conn:
        row = conn.execute("SELECT * FROM receipt_checks WHERE id=?", (check_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "核查待办不存在")
        if row["returned"] is not None:
            return dict(id=check_id, state="已交回", result=row["result"],
                        platform=row["platform"], batch=row["batch"])
        token_ok = row["token"] == payload.token
        original_ok = (
            row["original_token"] is not None
            and row["original_token"] == payload.token
            and (row["status"] == "待领取" or row["worker"] == row["original_worker"])
        )
        if not (token_ok or original_ok):
            raise HTTPException(409, "核查租约已失效或已由其他值班员领取")
        if row["status"] == "执行中" and (row["expires"] or 0) <= time.time() and not original_ok:
            raise HTTPException(409, "核查租约已失效，重新领取后交回")

        conn.execute(
            "UPDATE receipt_checks SET status='已交回',worker=?,token=?,returned=?,"
            "result=?,outbound=?,decision=? WHERE id=?",
            (payload.worker, payload.token, time.time(), payload.result,
             None if payload.outbound is None else (1 if payload.outbound else 0),
             payload.decision, check_id),
        )
        if row["original_job_id"]:
            job = _job_by_id(conn, row["original_job_id"])
            detail = (
                f"{job['detail']} / {payload.result}"
                if job["detail"] else payload.result
            )
            _record_job_facts(
                conn, row["original_job_id"], outbound=payload.outbound,
                outcome=payload.result, detail=detail,
            )
        case = _case_by_id(conn, row["case_id"]) if row["case_id"] else None
        if case is not None and row["kind"] == "J5_UNKNOWN":
            if payload.outbound is False:
                conn.execute("UPDATE delivery_cases SET status='发送失败' WHERE id=?",
                             (case["id"],))
            elif payload.outbound is True:
                conn.execute("UPDATE delivery_cases SET status='已发出待回执' WHERE id=?",
                             (case["id"],))
        if case is not None and row["kind"] == "RECEIPT_CONFLICT" and payload.decision:
            conn.execute(
                "UPDATE delivery_cases SET status='回执冲突已核查' WHERE id=?",
                (case["id"],),
            )
            verification = conn.execute(
                "SELECT * FROM receipt_verifications WHERE case_id=? ORDER BY id DESC LIMIT 1",
                (case["id"],),
            ).fetchone()
            if verification is not None:
                conn.execute(
                    "UPDATE receipt_verifications SET decision=? WHERE id=?",
                    (payload.decision, verification["id"]),
                )
                _handoff(
                    conn, case, conn.execute(
                        "SELECT * FROM receipt_verifications WHERE id=?",
                        (verification["id"],)
                    ).fetchone(),
                    # A conflicting receipt is a query, not a proof; keep the case
                    # in the retry flow rather than closing it.
                    closed_by_receipt=payload.decision in ("已领取", "已确认", "已核对"),
                )
        retry_id = None
        if case is not None:
            retry_id = _handoff_check(
                conn, case, conn.execute(
                    "SELECT * FROM receipt_checks WHERE id=?", (check_id,)
                ).fetchone()
            )
        return dict(
            id=check_id, state="已交回", result=payload.result,
            platform=row["platform"], batch=row["batch"],
            original_job_id=row["original_job_id"], outbound=payload.outbound,
            retry_entry_id=retry_id if retry_id is not None
            else (
                _case_retry_id(conn, case["id"])
                if case is not None and row["kind"] != "J6_INFLIGHT"
                else None
            ),
        )


# ---------------------------------------------------------------------------
# Explicit resend
# ---------------------------------------------------------------------------


def _create_resend(conn, case, *, reason: str) -> int:
    """Create an unclaimed J6 for a case whose original send is known to be lost.

    A J5 with an unknown result may not be re-sent on either verification path;
    it must be checked against the original request first.
    """
    blocking = conn.execute(
        "SELECT id FROM receipt_checks WHERE case_id=? AND kind='J5_UNKNOWN' "
        "AND returned IS NULL AND status IN ('待领取','执行中')",
        (case["id"],),
    ).fetchone()
    if blocking is not None or case["no_resend"]:
        raise HTTPException(409, "原发送结果不明，须按原请求核实，不得补发原报告")
    if conn.execute("SELECT id FROM retry_entries WHERE case_id=?", (case["id"],)).fetchone():
        raise HTTPException(409, "重试队列已接收核对单，不再发放未领取的 J6")
    if conn.execute(
        "SELECT id FROM deliveries WHERE case_id=? AND kind='J6' AND suppressed=0",
        (case["id"],),
    ).fetchone() is not None:
        raise HTTPException(409, "该投递已有未完成的补发，不能重复发放")
    count = conn.execute(
        "SELECT COUNT(*) AS n FROM deliveries WHERE case_id=? AND kind='J6'",
        (case["id"],),
    ).fetchone()["n"]
    original = conn.execute(
        "SELECT id FROM deliveries WHERE case_id=? AND kind='J5' ORDER BY id DESC LIMIT 1",
        (case["id"],),
    ).fetchone()
    reference = f"{case['reference']}-J6-{count + 1}"
    job_id = _insert_job(
        conn, reference=reference, message=f"补发投递：{case['message']}",
        kind="J6", case=case, parent_id=original["id"] if original else None,
    )
    conn.execute(
        "UPDATE deliveries SET detail=?,updated=? WHERE id=?",
        (reason, time.time(), job_id),
    )
    return job_id


@router.post("/cases/{case_id}/resend")
def create_resend(case_id: int):
    with database() as conn:
        case = _case_by_id(conn, case_id)
        if case is None:
            raise HTTPException(404, "投递不存在")
        if case["receipt_confirmed"]:
            raise HTTPException(409, "该投递已由确认回执结案，不再补发")
        job_id = _create_resend(conn, case, reason="人工补发")
        return public(_job_by_id(conn, job_id))


# Alias kept for clients that call the view a "check view".
receipt_check_view = receipt_view
