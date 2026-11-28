from __future__ import annotations
from fastapi import APIRouter
from app.db import db
from app.services import contention as cz
from app.services.common import rows

router = APIRouter(tags=["对读屏"])


def _surface_align_impl():
    with db() as conn:
        cz.sweep_bag_timeouts(conn)
        # 读侧先把双成宣称按最新证据重判：缺口补齐即入账，否则继续冻结，
        # 绝不把冻结的双成算进已启动。
        cz.refresh_all_claims(conn)
        pods = rows(
            conn.execute(
                """
                SELECT p.id, p.name, p.run_state, pr.color AS probe_color, pr.fail_streak,
                       i.pull_state, o.status AS last_order_status, o.note AS last_order_note,
                       o.envelope_state AS last_envelope_state, o.policy_version AS order_policy_version,
                       o.overlap_flip_id AS order_overlap_flip_id
                FROM pods p
                LEFT JOIN probes pr ON pr.pod_id = p.id
                LEFT JOIN images i ON i.id = p.image_id
                LEFT JOIN start_orders o ON o.id = (
                  SELECT MAX(id) FROM start_orders WHERE pod_id = p.id
                )
                ORDER BY p.id
                """
            )
        )
        quota = dict(conn.execute("SELECT * FROM quotas WHERE id=1").fetchone())
        policy = dict(conn.execute("SELECT * FROM restart_policy WHERE id=1").fetchone())
        policy["contention_strategy"] = cz.get_strategy(conn)

        # 对读屏争用格：每个舱体的在途信封与开放争用一一对应
        disputes = rows(
            conn.execute(
                """
                SELECT a.id, a.seq, a.pod_id, a.order_id, a.strategy,
                       a.policy_version_at_tick, a.mode_at_tick, a.inflight_envelope,
                       a.outcome, a.state, o.envelope_state AS order_envelope_state
                FROM adjudications a
                LEFT JOIN start_orders o ON o.id = a.order_id
                ORDER BY a.seq
                """
            )
        )
        # 完整性自检：不得装成「无在途却已按新铜钮收口」
        phantom = cz.no_inflight_open_dispute(conn)
        inflight_total = cz.inflight_envelope_count(conn)
        open_disputes = sum(1 for d in disputes if d["state"] == cz.DISPUTE_OPEN)

        ledger = cz.evidence_ledger(conn)
        audit = cz.audit_replay(conn)
        audit_by_claim = {a["claim_id"]: a for a in audit}

        for p in pods:
            pid = p["id"]
            p["在途信封数"] = cz.inflight_envelope_count(conn, pid)
            p["争用格"] = [d for d in disputes if d["pod_id"] == pid]
            p["争用桶水位"] = cz.bucket_watermark(conn, pid)
            p["开放缺口"] = cz.open_gap_count(conn, pid)
            p["双成宣称"] = [
                {**c, "审计": audit_by_claim.get(c["id"], {})}
                for c in ledger["claims"] if c["pod_id"] == pid
            ]
            # 已启动：本舱真实完成的启动信封数；双成宣称只是「能否入账」的
            # 证据闸门，不得与真实启动数相加（否则一次启动在双成入账时被
            # 重复计一次，正是「审计双记、对读只加一」的另一面）。
            started_orders = conn.execute(
                "SELECT COUNT(*) AS c FROM start_orders "
                "WHERE pod_id=? AND action='启动' AND envelope_state=?",
                (pid, cz.ENVELOPE_DONE),
            ).fetchone()["c"]
            p["已启动"] = int(started_orders)
            p["双成入账"] = sum(1 for c in p["双成宣称"] if c["counts_toward_started"])
            p["双成冻结"] = sum(1 for c in p["双成宣称"] if c["state"] == cz.CLAIM_FROZEN)
            # 已启动计 = 真实启动数 − 仍被缺口冻结的双成（冻结的宣称虽已落库
            #「完成」，但在证据补齐前不许算进已启动）。按信封去重，连点/多翻
            # 不得把同一笔启动多减几次。
            frozen_orders = {
                int(c["order_id"]) for c in p["双成宣称"]
                if c["state"] == cz.CLAIM_FROZEN
            }
            p["已启动计"] = max(0, int(started_orders) - len(frozen_orders))
            # 双灯并存自检：舱体运行中却仍有启动中信封，或反之
            p["双灯并存"] = (
                (p["run_state"] == "运行中" and p["在途信封数"] > 0)
                or (p["last_envelope_state"] == cz.ENVELOPE_INFLIGHT
                    and p["last_order_status"] == cz.ENVELOPE_DONE)
            )

        return {
            "舱体投影": pods,
            "配额": quota,
            "重启策": policy,
            "争用格总数": len(disputes),
            "开放争用格": open_disputes,
            "在途信封总数": inflight_total,
            "鬼影争用格(无在途却在途收口)": phantom,
            # 双成 / 争用桶 / 缺口账：对读面与审计面共用同一份证据
            "双成宣称": ledger["claims"],
            "争用桶": ledger["bucket"],
            "争用桶水位": ledger["bucket_watermark"],
            "开放缺口": ledger["开放缺口"],
            "双成入账": ledger["双成入账"],
            "双成冻结": ledger["双成冻结"],
            "双成收束": ledger["双成收束"],
            "宣称与证据不一致": ledger["宣称与证据不一致"],
            "审计重放": audit,
            "双成入账口径": cz.DOUBLE_RECEIPT_ROUTE,
            "自洽": (
                phantom == 0
                and not any(p["双灯并存"] for p in pods)
                and ledger["宣称与证据不一致"] == 0
                and all(a["audit_ok"] or not a["counts_toward_started"] for a in audit)
            ),
        }


@router.get("/对读")
def align_view():
    return _surface_align_impl()
