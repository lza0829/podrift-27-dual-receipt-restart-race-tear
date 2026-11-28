"""铜钮（重启策）翻转与启停单抢点的并发裁决服务。

只处理「铜钮翻转 ↔ 启动信封」这一类抢点；在途推进、拨杆等不在本题范围。

两条互斥路由，由舱规 contention_strategy 决定，只许二选一：

* defer   —— 先后袋：启动闸信封落库完成前，铜钮翻转先入先后袋挂起；
             信封未落库就不按新铜钮裁决，袋中等落库后再消化。
* preempt —— 抢先改裁决表：新铜钮可先写入裁决表，但启停态与舱体必须在同一
             事务里补齐可核；对读屏争用格不得装成「无在途却已按新铜钮收口」。

所有写操作都在单事务里提交，两路提交要么一起成，要么一起回到铜钮前快照。
铜钮翻转痕、启动闸信封、舱体运行态、对读屏争用格通过 op_log 的单调序号
落到同一次序，读侧争用结局凭序号可重放。

双回执收口（本仓敲定路线，见 DOUBLE_RECEIPT_ROUTE）：

两个写口几乎同时打向同一舱、两边都弹「已完成」时，双成宣称能否入账一律
以「策翻争用缺口账」为准，不再靠伪造回执/刷面板凑成双成。双单号可先闪，
但入账必须由四条证据同屏可核：策翻终态 ∪ 争用桶 ∪ 回执对 ∪ 审计重放。
缺任一侧就把缺口钉进 contention_gaps 并冻结宣称；缺口未清前对读屏不得把
双成算进已启动；策翻与启动半截对撞（任一侧回滚）必须收束为「不成立」。
争用桶（contention_bucket）按「策翻 / 启停」两侧记格，双亮时桶里必须读
得到两侧，不许只记一笔；回执对（receipt_pairs）与双成宣称（double_claims）
随桶与终态同事务推进，对读与审计共用同一份证据视图，不得各说各话。
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass

from app.services.common import now_iso

# 舱规键：铜钮与启动抢点时谁让路
STRATEGY_KEY = "contention_strategy"
STRATEGY_DEFER = "defer"        # 先后袋为准
STRATEGY_PREEMPT = "preempt"    # 铜钮抢先改写裁决表为准
DEFAULT_STRATEGY = STRATEGY_DEFER

# 舱规键：先后袋超时秒数（挂起翻转超过该值须可回滚）
BAG_TIMEOUT_KEY = "policy_bag_timeout_sec"
DEFAULT_BAG_TIMEOUT_SEC = 30

# 信封在途状态
ENVELOPE_INFLIGHT = "启动中"
ENVELOPE_DONE = "已完成"
ENVELOPE_FAILED = "失败"

# 翻转袋状态
FLIP_PENDING = "挂起"
FLIP_DIGESTED = "已消化"
FLIP_TIMEOUT = "已超时回滚"

# 争用格状态
DISPUTE_OPEN = "在途"
DISPUTE_CLOSED = "已收口"

# ---------- 争用桶 / 策翻争用缺口账（本仓敲定路线二） ----------
# 双成宣称（策翻写口与启停写口几乎同时打向同一舱、两边都报成功）能否入账，
# 一律以「策翻争用缺口账」为准：双单号可以先闪（各自落库为已完成），但只要
# 策翻终态或争用桶缺席，就必须钉一条可核争用缺口并冻结该笔双成宣称；
# 缺口未清前对读屏不得把它算进已启动；半截对撞由 reconcile 收束。
SIDE_FLIP = "策翻"
SIDE_ORDER = "启停"

BUCKET_PENDING = "在桶"
BUCKET_CONFIRMED = "已核"
BUCKET_ROLLED_BACK = "回滚"

# 只有终态才能给双成宣称作证
FLIP_TERMINAL_STATES = {FLIP_DIGESTED, FLIP_TIMEOUT}

# 缺口状态
GAP_OPEN = "未清"
GAP_CLEARED = "已清"

# 回执对状态
RECEIPT_PENDING = "待对"
RECEIPT_PAIRED = "成对"
RECEIPT_HALF = "半截"

# 双成宣称状态
CLAIM_FROZEN = "冻结"
CLAIM_ENTERED = "已入账"
CLAIM_VOID = "双成不成立"

# 缺口两侧（缺哪一侧就钉哪一侧）
GAP_FLIP_TERMINAL = "策翻终态"
GAP_BUCKET = "争用桶"
GAP_RECEIPT_PAIR = "回执对"
GAP_AUDIT = "审计"
GAP_SIDES = (GAP_FLIP_TERMINAL, GAP_BUCKET, GAP_RECEIPT_PAIR, GAP_AUDIT)

# 本仓敲定的双回执收口路线（写死，只允许这一套；不得再做成可切换开关）：
#   「以策翻争用缺口账为准」——双单号可先闪，策翻终态或争用桶缺席时必须钉
#   可核策翻争用缺口并冻结双成宣称；缺口未清前对读不得把双成算进已启动；
#   策翻与启动半截对撞必须收束。
# 另一套「后到那笔退回」路线本仓不采用，任何写口/对读/审计面都不得各说各话。
DOUBLE_RECEIPT_ROUTE = "争用缺口账"

VALID_STRATEGIES = {STRATEGY_DEFER, STRATEGY_PREEMPT}


class ContentionError(RuntimeError):
    """抢点裁决无法成立，调用方必须整体回滚。"""


@dataclass
class Snapshot:
    """铜钮前快照：任一路提交失败都回到这里。"""

    mode: str
    backoff_sec: int
    policy_version: int


def ensure_contention_schema(conn: sqlite3.Connection) -> None:
    """建抢点裁决所需的表（幂等）。"""
    conn.executescript(
        """
        -- 全局次序表：铜钮翻转痕 / 启动信封 / 争用格都在此取号
        CREATE TABLE IF NOT EXISTS op_log (
          seq INTEGER PRIMARY KEY AUTOINCREMENT,
          kind TEXT NOT NULL,
          ref TEXT,
          detail TEXT NOT NULL,
          at TEXT NOT NULL
        );

        -- 铜钮翻转痕：每一次翻转都留痕，带版本号，可重放
        CREATE TABLE IF NOT EXISTS policy_flips (
          id INTEGER PRIMARY KEY,
          seq INTEGER NOT NULL UNIQUE,
          from_mode TEXT NOT NULL,
          to_mode TEXT NOT NULL,
          backoff_sec INTEGER NOT NULL,
          version_before INTEGER NOT NULL,
          version_after INTEGER NOT NULL,
          state TEXT NOT NULL,
          at TEXT NOT NULL,
          FOREIGN KEY(seq) REFERENCES op_log(seq)
        );

        -- 先后袋：defer 路由下，信封在途期间到达的翻转先入袋
        CREATE TABLE IF NOT EXISTS policy_flip_queue (
          id INTEGER PRIMARY KEY,
          flip_id INTEGER NOT NULL UNIQUE,
          state TEXT NOT NULL,
          enqueued_at TEXT NOT NULL,
          digested_at TEXT,
          timeout_at TEXT NOT NULL,
          FOREIGN KEY(flip_id) REFERENCES policy_flips(id)
        );

        -- 裁决表：每次铜钮 ↔ 启动抢点的可重放结局
        CREATE TABLE IF NOT EXISTS adjudications (
          id INTEGER PRIMARY KEY,
          seq INTEGER NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          order_id INTEGER,
          flip_id INTEGER,
          strategy TEXT NOT NULL,
          policy_version_at_tick INTEGER NOT NULL,
          mode_at_tick TEXT NOT NULL,
          inflight_envelope INTEGER NOT NULL,
          outcome TEXT NOT NULL,
          state TEXT NOT NULL,
          detail TEXT NOT NULL,
          created_at TEXT NOT NULL,
          closed_at TEXT,
          CHECK (inflight_envelope IN (0, 1))
        );

        -- 争用桶：每一笔双写口对撞的两侧各占一格；水位 = 该舱仍在桶格数。
        -- 双成宣称必须能在这只桶里读到两侧，缺一侧即为缺口，不得只记一笔。
        CREATE TABLE IF NOT EXISTS contention_bucket (
          id INTEGER PRIMARY KEY,
          seq INTEGER NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          side TEXT NOT NULL,
          flip_id INTEGER,
          order_id INTEGER,
          state TEXT NOT NULL,
          outcome TEXT NOT NULL,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          FOREIGN KEY(seq) REFERENCES op_log(seq)
        );

        -- 回执对：策翻写口与启停写口各一张回执，成对才谈双成。
        CREATE TABLE IF NOT EXISTS receipt_pairs (
          id INTEGER PRIMARY KEY,
          pod_id INTEGER NOT NULL,
          flip_id INTEGER NOT NULL,
          order_id INTEGER NOT NULL,
          flip_receipt_ok INTEGER NOT NULL,
          order_receipt_ok INTEGER NOT NULL,
          flip_receipt_seq INTEGER,
          order_receipt_seq INTEGER,
          state TEXT NOT NULL,
          created_at TEXT NOT NULL,
          UNIQUE(flip_id, order_id),
          CHECK (flip_receipt_ok IN (0, 1) AND order_receipt_ok IN (0, 1))
        );

        -- 双成宣称：双单号可先闪（两边都弹已完成），但入账须凭
        -- 策翻终态 ∪ 争用桶 ∪ 回执对 ∪ 审计重放；缺任一侧即冻结。
        CREATE TABLE IF NOT EXISTS double_claims (
          id INTEGER PRIMARY KEY,
          seq INTEGER NOT NULL UNIQUE,
          pod_id INTEGER NOT NULL,
          flip_id INTEGER NOT NULL,
          order_id INTEGER NOT NULL,
          receipt_pair_id INTEGER,
          state TEXT NOT NULL,
          counts_toward_started INTEGER NOT NULL DEFAULT 0,
          detail TEXT NOT NULL,
          created_at TEXT NOT NULL,
          resolved_at TEXT,
          UNIQUE(flip_id, order_id),
          FOREIGN KEY(seq) REFERENCES op_log(seq),
          CHECK (counts_toward_started IN (0, 1))
        );

        -- 策翻争用缺口账：缺哪一侧就钉哪一侧；未清前对读不得把双成算进已启动。
        CREATE TABLE IF NOT EXISTS contention_gaps (
          id INTEGER PRIMARY KEY,
          seq INTEGER NOT NULL UNIQUE,
          claim_id INTEGER,
          pod_id INTEGER NOT NULL,
          flip_id INTEGER,
          order_id INTEGER,
          missing_side TEXT NOT NULL,
          state TEXT NOT NULL,
          detail TEXT NOT NULL,
          created_at TEXT NOT NULL,
          cleared_at TEXT,
          FOREIGN KEY(seq) REFERENCES op_log(seq)
        );
        """
    )
    # restart_policy 增加版本列（老库平滑升级）
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(restart_policy)").fetchall()}
    if "version" not in cols:
        conn.execute("ALTER TABLE restart_policy ADD COLUMN version INTEGER NOT NULL DEFAULT 1")
    # start_orders 增加信封列
    ocols = {r["name"] for r in conn.execute("PRAGMA table_info(start_orders)").fetchall()}
    if "envelope_state" not in ocols:
        conn.execute("ALTER TABLE start_orders ADD COLUMN envelope_state TEXT")
    if "policy_version" not in ocols:
        conn.execute("ALTER TABLE start_orders ADD COLUMN policy_version INTEGER")
    if "seq" not in ocols:
        conn.execute("ALTER TABLE start_orders ADD COLUMN seq INTEGER")
    # 信封与哪一笔策翻对撞（双成宣称的策翻侧锚点）
    if "overlap_flip_id" not in ocols:
        conn.execute("ALTER TABLE start_orders ADD COLUMN overlap_flip_id INTEGER")


# ---------- 基础工具 ----------

def _next_seq(conn: sqlite3.Connection, kind: str, ref: str | None, detail: str) -> int:
    cur = conn.execute(
        "INSERT INTO op_log(kind, ref, detail, at) VALUES (?,?,?,?)",
        (kind, ref, detail, now_iso()),
    )
    return int(cur.lastrowid)


def _get_setting(conn: sqlite3.Connection, key: str, default: str) -> str:
    row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def get_strategy(conn: sqlite3.Connection) -> str:
    s = _get_setting(conn, STRATEGY_KEY, DEFAULT_STRATEGY)
    if s not in VALID_STRATEGIES:
        raise ContentionError(f"未知抢点路由舱规:{s}")
    return s


def get_bag_timeout_sec(conn: sqlite3.Connection) -> int:
    try:
        return max(1, int(_get_setting(conn, BAG_TIMEOUT_KEY, str(DEFAULT_BAG_TIMEOUT_SEC))))
    except ValueError:
        return DEFAULT_BAG_TIMEOUT_SEC


def _policy_snapshot(conn: sqlite3.Connection) -> Snapshot:
    row = conn.execute(
        "SELECT mode, backoff_sec, version FROM restart_policy WHERE id=1"
    ).fetchone()
    return Snapshot(row["mode"], int(row["backoff_sec"]), int(row["version"]))


def policy_snapshot(conn: sqlite3.Connection) -> Snapshot:
    """公开别名：供路由层取铜钮前快照。"""
    return _policy_snapshot(conn)


def _inflight_envelope_count(conn: sqlite3.Connection, pod_id: int | None = None) -> int:
    """启动闸信封在途数（启动中且未收口）。"""
    if pod_id is None:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM start_orders "
            "WHERE action='启动' AND envelope_state=?",
            (ENVELOPE_INFLIGHT,),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM start_orders "
            "WHERE pod_id=? AND action='启动' AND envelope_state=?",
            (pod_id, ENVELOPE_INFLIGHT),
        ).fetchone()
    return int(row["c"])


def inflight_envelope_count(conn: sqlite3.Connection, pod_id: int | None = None) -> int:
    """公开别名：在途启动闸信封数。"""
    return _inflight_envelope_count(conn, pod_id)


def _inflight_order_ids(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT id, pod_id FROM start_orders "
        "WHERE action='启动' AND envelope_state=? ORDER BY id",
        (ENVELOPE_INFLIGHT,),
    ).fetchall()


def _mark_overlap(conn, flip_id: int, inflight_ids: list[sqlite3.Row]) -> None:
    """在在途信封上盖下「与哪一笔策翻对撞」的锚点（幂等，只盖第一次）。"""
    for o in inflight_ids:
        conn.execute(
            "UPDATE start_orders SET overlap_flip_id=? "
            "WHERE id=? AND overlap_flip_id IS NULL",
            (flip_id, int(o["id"])),
        )


# ---------- 先后袋超时清扫（两条路由都须可回滚） ----------

def sweep_bag_timeouts(conn: sqlite3.Connection) -> list[int]:
    """把先后袋中已超时的挂起翻转回滚，返回被回滚的 flip_id 列表。

    回滚 = 翻转痕与袋记录都置为「已超时回滚」；若该翻转已经把铜钮改写，
    则恢复到 version_before 的模式。整个清扫在调用方事务内完成。
    """
    expired = conn.execute(
        """
        SELECT q.flip_id, f.version_before, f.from_mode, f.backoff_sec
        FROM policy_flip_queue q
        JOIN policy_flips f ON f.id = q.flip_id
        WHERE q.state = ? AND q.timeout_at <= ?
        """,
        (FLIP_PENDING, now_iso()),
    ).fetchall()
    rolled: list[int] = []
    for r in expired:
        flip_id = int(r["flip_id"])
        # 只有当铜钮当前版本正是这次翻转造成的，才恢复铜钮前快照
        pol = _policy_snapshot(conn)
        if pol.policy_version == int(r["version_before"]) + 1:
            conn.execute(
                "UPDATE restart_policy SET mode=?, backoff_sec=?, version=? WHERE id=1",
                (r["from_mode"], int(r["backoff_sec"]), int(r["version_before"])),
            )
        conn.execute(
            "UPDATE policy_flips SET state=? WHERE id=?", (FLIP_TIMEOUT, flip_id)
        )
        conn.execute(
            "UPDATE policy_flip_queue SET state=?, digested_at=? WHERE flip_id=?",
            (FLIP_TIMEOUT, now_iso(), flip_id),
        )
        _close_open_flip_disputes(conn, flip_id, "先后袋超时回滚，争用格一并回滚收口")
        # 争用桶策翻侧随超时回滚，水位不得虚挂
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE side=? AND flip_id=? AND state=?",
            (BUCKET_ROLLED_BACK, now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
        )
        _next_seq(conn, "铜钮翻转超时回滚", str(flip_id),
                  f"flip={flip_id} 恢复至 version={r['version_before']}")
        rolled.append(flip_id)
    if rolled:
        refresh_all_claims(conn)
    return rolled


# ---------- 铜钮翻转 ----------

def flip_policy(conn: sqlite3.Connection, to_mode: str, backoff_sec: int | None) -> dict:
    """翻转铜钮。两条路由的入口统一在此，结局可重放。

    严禁只抛争用提示：defer 下入袋挂起，preempt 下先写裁决表再补齐可核状态。
    """
    snap = _policy_snapshot(conn)
    new_backoff = snap.backoff_sec if backoff_sec is None else int(backoff_sec)
    strategy = get_strategy(conn)

    seq = _next_seq(conn, "铜钮翻转请求", None,
                    f"{snap.mode}(v{snap.policy_version}) -> {to_mode} 路由={strategy}")
    flip_cur = conn.execute(
        """
        INSERT INTO policy_flips(seq, from_mode, to_mode, backoff_sec,
                                 version_before, version_after, state, at)
        VALUES (?,?,?,?,?,?,?,?)
        """,
        (seq, snap.mode, to_mode, new_backoff, snap.policy_version,
         snap.policy_version + 1, FLIP_PENDING, now_iso()),
    )
    flip_id = int(flip_cur.lastrowid)

    inflight = _inflight_envelope_count(conn)
    inflight_ids = _inflight_order_ids(conn)
    # 策翻写口自身入桶（即使无在途信封也留痕，供「连点双花」核对）。
    target_pods = {int(o["pod_id"]) for o in inflight_ids}
    if not target_pods:
        # 无在途信封时，把最近一笔启停单所在舱记为策翻侧落点；双写口几乎
        # 同时打向同一舱时，两侧才能在桶里对上账，不至于只记一笔。
        recent = conn.execute(
            "SELECT pod_id FROM start_orders ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if recent is not None:
            target_pods = {int(recent["pod_id"])}
    for pod_id in target_pods:
        _bucket_set_state(conn, pod_id=pod_id, side=SIDE_FLIP, flip_id=flip_id,
                          order_id=None, state=BUCKET_PENDING,
                          outcome=f"策翻写口 {flip_id} 入桶")
    if inflight > 0:
        # 策翻侧与同舱在途启停信封一并挂进争用桶；双亮时桶里必须读得到两侧，
        # 不许只记一笔。同时在信封上盖下对撞锚点，收口时据此判双成。
        _mark_overlap(conn, flip_id, inflight_ids)
        for o in inflight_ids:
            _bucket_set_state(conn, pod_id=int(o["pod_id"]), side=SIDE_ORDER,
                              flip_id=None, order_id=int(o["id"]),
                              state=BUCKET_PENDING,
                              outcome=f"在途信封 {o['id']} 随策翻 {flip_id} 入桶")

    if strategy == STRATEGY_DEFER:
        # 路由一：信封落库完成前，翻转先丢进先后袋；信封未落库不按新铜钮裁决
        if inflight > 0:
            timeout_at = _iso_after(conn, get_bag_timeout_sec(conn))
            conn.execute(
                "INSERT INTO policy_flip_queue(flip_id, state, enqueued_at, timeout_at) "
                "VALUES (?,?,?,?)",
                (flip_id, FLIP_PENDING, now_iso(), timeout_at),
            )
            _open_flip_disputes(conn, flip_id=flip_id, strategy=strategy,
                                snap=snap, outcome="翻转入先后袋，等信封落库后消化")
            return {"flip_id": flip_id, "state": FLIP_PENDING,
                    "detail": "启动闸信封在途，铜钮翻转已入先后袋挂起"}
        # 无在途信封：直接翻转并消化
        _apply_flip(conn, flip_id, to_mode, new_backoff, snap)
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE side=? AND flip_id=? AND state=?",
            (BUCKET_CONFIRMED, now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
        )
        _digest_queue(conn, strategy)
        refresh_all_claims(conn)
        _pair_new_flip(conn, flip_id, snap, target_pods)
        return {"flip_id": flip_id, "state": FLIP_DIGESTED,
                "detail": "无在途信封，铜钮翻转立即生效"}

    # 路由二：铜钮可抢先改写裁决表，但启停态与舱体必须补齐可核
    # 先写裁决表（可在信封在途时存在），再翻转铜钮
    _apply_flip(conn, flip_id, to_mode, new_backoff, snap)
    if inflight > 0:
        _open_flip_disputes(conn, flip_id=flip_id, strategy=strategy,
                            snap=snap,
                            outcome="铜钮抢先写入裁决表，待在途信封收口补齐可核")
        # 在途时策翻侧留在桶里（未核），待信封收口按四证判双成
    else:
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE side=? AND flip_id=? AND state=?",
            (BUCKET_CONFIRMED, now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
        )
    refresh_all_claims(conn)
    _pair_new_flip(conn, flip_id, snap, target_pods)
    return {"flip_id": flip_id, "state": FLIP_DIGESTED,
            "detail": "铜钮已抢先翻转并登记裁决表"
                      + ("（存在在途信封，收口前争用格保持在途）" if inflight else "")}


def _pair_new_flip(conn, flip_id: int, snap: Snapshot,
                   pod_ids: set[int]) -> None:
    """无在途重叠时，把窗口内同舱已弹完成的启动单与本笔策翻认领成对。

    只在本笔策翻确实生效（终态=已消化）时才成对；回滚的策翻不得凑数。
    """
    if not _flip_applied_ok(conn, flip_id):
        return
    for pod_id in pod_ids:
        _pair_after_flip(conn, flip_id=flip_id, pod_id=pod_id)
    refresh_all_claims(conn)


def _apply_flip(conn, flip_id: int, to_mode: str, backoff: int, snap: Snapshot) -> None:
    conn.execute(
        "UPDATE restart_policy SET mode=?, backoff_sec=?, version=? WHERE id=1",
        (to_mode, backoff, snap.policy_version + 1),
    )
    conn.execute(
        "UPDATE policy_flips SET state=? WHERE id=?", (FLIP_DIGESTED, flip_id)
    )
    _next_seq(conn, "铜钮翻转生效", str(flip_id),
              f"flip={flip_id} mode={to_mode} version={snap.policy_version + 1}")


def _iso_after(conn: sqlite3.Connection, secs: int) -> str:
    row = conn.execute(
        "SELECT strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?) AS t",
        (f"+{secs} seconds",),
    ).fetchone()
    return row["t"]


def _digest_queue(conn: sqlite3.Connection, strategy: str) -> list[int]:
    """信封收口后消化先后袋：按入袋次序逐个应用挂起翻转。"""
    pending = conn.execute(
        """
        SELECT q.flip_id, f.to_mode, f.backoff_sec, f.version_before
        FROM policy_flip_queue q
        JOIN policy_flips f ON f.id = q.flip_id
        WHERE q.state = ?
        ORDER BY q.id
        """,
        (FLIP_PENDING,),
    ).fetchall()
    digested: list[int] = []
    for r in pending:
        flip_id = int(r["flip_id"])
        snap = _policy_snapshot(conn)
        # 袋中翻转的 version_before 可能已过期，以当前版本为准推进
        conn.execute(
            "UPDATE restart_policy SET mode=?, backoff_sec=?, version=? WHERE id=1",
            (r["to_mode"], int(r["backoff_sec"]), snap.policy_version + 1),
        )
        conn.execute(
            "UPDATE policy_flips SET state=?, version_before=?, version_after=? WHERE id=?",
            (FLIP_DIGESTED, snap.policy_version, snap.policy_version + 1, flip_id),
        )
        conn.execute(
            "UPDATE policy_flip_queue SET state=?, digested_at=? WHERE flip_id=?",
            (FLIP_DIGESTED, now_iso(), flip_id),
        )
        _next_seq(conn, "先后袋消化", str(flip_id),
                  f"flip={flip_id} 信封落库后消化 mode={r['to_mode']}")
        _close_open_flip_disputes(conn, flip_id, "先后袋消化，争用格随信封收口")
        # 争用桶策翻侧随消化确认；双成宣称据此重判
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE side=? AND flip_id=? AND state=?",
            (BUCKET_CONFIRMED, now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
        )
        digested.append(flip_id)
    if digested:
        refresh_all_claims(conn)
    return digested


# ---------- 裁决表（争用格） ----------

def _open_dispute(conn, *, pod_id: int, order_id: int | None,
                  flip_id: int | None, strategy: str, snap: Snapshot,
                  inflight: int, outcome: str) -> int:
    seq = _next_seq(conn, "争用格开启", str(order_id) if order_id else None, outcome)
    cur = conn.execute(
        """
        INSERT INTO adjudications(seq, pod_id, order_id, flip_id, strategy,
                                  policy_version_at_tick, mode_at_tick,
                                  inflight_envelope, outcome, state, detail,
                                  created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (seq, pod_id, order_id, flip_id, strategy,
         snap.policy_version, snap.mode, 1 if inflight else 0, outcome,
         DISPUTE_OPEN, outcome, now_iso()),
    )
    return int(cur.lastrowid)


def _open_flip_disputes(conn, *, flip_id: int, strategy: str,
                        snap: Snapshot, outcome: str) -> list[int]:
    """翻转与在途信封撞车：给每一个在途信封开一个争用格并挂到该信封上。

    这样信封收口时争用格必然随同一事务收口，不会留下「无主」开放格，
    也不可能装成无在途却已按新铜钮收口。
    """
    inflight_orders = conn.execute(
        "SELECT id, pod_id FROM start_orders "
        "WHERE action='启动' AND envelope_state=? ORDER BY id",
        (ENVELOPE_INFLIGHT,),
    ).fetchall()
    ids = []
    for o in inflight_orders:
        ids.append(_open_dispute(conn, pod_id=int(o["pod_id"]),
                                 order_id=int(o["id"]), flip_id=flip_id,
                                 strategy=strategy, snap=snap, inflight=1,
                                 outcome=outcome))
    return ids


def _close_open_flip_disputes(conn, flip_id: int, detail: str) -> None:
    """翻转被消化或超时回滚时，关闭仍挂在它名下的开放争用格。"""
    conn.execute(
        "UPDATE adjudications SET state=?, closed_at=?, detail=? "
        "WHERE flip_id=? AND state=?",
        (DISPUTE_CLOSED, now_iso(), detail, flip_id, DISPUTE_OPEN),
    )


def _close_disputes_for_order(conn, order_id: int, detail: str) -> None:
    """信封收口时，把与该信封相关的在途争用格收口（必须仍有在途事实才可收口）。"""
    conn.execute(
        "UPDATE adjudications SET state=?, closed_at=?, detail=? "
        "WHERE order_id=? AND state=?",
        (DISPUTE_CLOSED, now_iso(), detail, order_id, DISPUTE_OPEN),
    )


# ---------- 启动闸信封 ----------

def open_start_envelope(conn: sqlite3.Connection, pod_id: int) -> dict:
    """启动按钮砸下：先开在途信封（启动中），返回信封上下文。

    信封未落库前，defer 路由下新铜钮只能入袋、不得参与本笔裁决。
    """
    strategy = get_strategy(conn)
    snap = _policy_snapshot(conn)
    seq = _next_seq(conn, "启动闸信封开启", str(pod_id),
                    f"pod={pod_id} 铜钮版本 v{snap.policy_version}({snap.mode}) 路由={strategy}")
    return {"seq": seq, "strategy": strategy, "snapshot": snap}


def close_start_envelope(conn: sqlite3.Connection, *, order_id: int, pod_id: int,
                         envelope_state: str, ctx: dict) -> None:
    """信封收口：登记裁决、消化先后袋、收口争用格，全部同事务。

    双灯并存（启动中与已完成两套灯）在事务提交后不可能被读到：
    信封状态与舱体运行态在同一事务里翻转。
    """
    snap: Snapshot = ctx["snapshot"]
    strategy: str = ctx["strategy"]
    inflight_before = _inflight_envelope_count(conn, pod_id)
    # 本笔信封仍在在途计数内（即将收口），preempt 下若有翻转抢先写表，
    # 争用格必须带着「曾有在途」事实收口，不许装成无在途却按新铜钮收口。
    current = _policy_snapshot(conn)
    preempted = current.policy_version != snap.policy_version
    outcome = (
        "按信封开启时铜钮版本裁决，抢先翻转不回溯本笔"
        if strategy == STRATEGY_PREEMPT and preempted
        else f"信封收口 envelope={envelope_state}"
    )
    seq = _next_seq(conn, "启动闸信封收口", str(order_id),
                    f"order={order_id} {outcome}")
    conn.execute(
        """
        INSERT INTO adjudications(seq, pod_id, order_id, flip_id, strategy,
                                  policy_version_at_tick, mode_at_tick,
                                  inflight_envelope, outcome, state, detail,
                                  created_at, closed_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (seq, pod_id, order_id, None, strategy, snap.policy_version, snap.mode,
         1 if (inflight_before > 0 or preempted) else 0, outcome,
         DISPUTE_CLOSED, outcome, now_iso(), now_iso()),
    )
    # preempt 路由下铜钮翻转时登记的开放争用格，此刻补齐收口
    _close_disputes_for_order(conn, order_id, f"信封 {order_id} 收口补齐可核")
    # defer 路由：信封落库后消化先后袋；只要还有任一在途信封，袋继续等，
    # 绝不在信封未落库时按新铜钮裁决。
    if strategy == STRATEGY_DEFER and _inflight_envelope_count(conn) == 0:
        _digest_queue(conn, strategy)
    # 争用桶与双成宣称：启停侧随收口收束，若本笔信封曾被策翻对撞，
    # 必须在此刻钉缺口或入账，绝不让「双成」与策翻争用证据各说各话。
    settle_order_envelope(conn, order_id=order_id, pod_id=pod_id,
                          envelope_state=envelope_state)


def no_inflight_open_dispute(conn: sqlite3.Connection) -> int:
    """完整性自检：不得存在「无在途信封却仍按在途处理」的开放争用格。"""
    row = conn.execute(
        """
        SELECT COUNT(*) AS c FROM adjudications a
        WHERE a.state = ? AND a.inflight_envelope = 1
          AND NOT EXISTS (
            SELECT 1 FROM start_orders o
            WHERE o.id = a.order_id AND o.envelope_state = ?
          )
          AND a.order_id IS NOT NULL
        """,
        (DISPUTE_OPEN, ENVELOPE_INFLIGHT),
    ).fetchone()
    return int(row["c"])


# ---------- 争用桶 ----------

def _bucket_put(conn, *, pod_id: int, side: str, flip_id: int | None,
                order_id: int | None, state: str, outcome: str) -> int:
    """在争用桶里占一格（同一侧同一笔只占一格，重放幂等）。"""
    exists = conn.execute(
        "SELECT id FROM contention_bucket WHERE pod_id=? AND side=? "
        "AND (flip_id IS ?) AND (order_id IS ?)",
        (pod_id, side, flip_id, order_id),
    ).fetchone()
    if exists is not None:
        return int(exists["id"])
    seq = _next_seq(conn, "争用桶入桶", str(order_id or flip_id or pod_id),
                    f"{side} pod={pod_id} flip={flip_id} order={order_id} → {state}")
    cur = conn.execute(
        "INSERT INTO contention_bucket(seq, pod_id, side, flip_id, order_id, "
        "state, outcome, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
        (seq, pod_id, side, flip_id, order_id, state, outcome, now_iso(), now_iso()),
    )
    return int(cur.lastrowid)


def _bucket_set_state(conn, *, pod_id: int, side: str, flip_id: int | None,
                      order_id: int | None, state: str, outcome: str) -> None:
    row = _bucket_put(conn, pod_id=pod_id, side=side, flip_id=flip_id,
                      order_id=order_id, state=state, outcome=outcome)
    conn.execute(
        "UPDATE contention_bucket SET state=?, outcome=?, updated_at=? WHERE id=?",
        (state, outcome, now_iso(), row),
    )


def bucket_watermark(conn: sqlite3.Connection, pod_id: int | None = None) -> int:
    """争用桶水位：仍在桶内未收束（在桶）的格数；可按舱体取。

    已核 / 回滚的格是结案留痕，不再推高水位——否则水位只涨不落，
    双成与争用证据就会长期各说各话。
    """
    if pod_id is None:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM contention_bucket WHERE state=?",
            (BUCKET_PENDING,),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM contention_bucket WHERE pod_id=? AND state=?",
            (pod_id, BUCKET_PENDING),
        ).fetchone()
    return int(row["c"])


# ---------- 回执对 ----------

def _receipt_pair_put(conn, *, pod_id: int, flip_id: int, order_id: int,
                      flip_ok: bool, order_ok: bool,
                      flip_seq: int | None, order_seq: int | None,
                      state: str) -> int:
    row = conn.execute(
        "SELECT id FROM receipt_pairs WHERE flip_id=? AND order_id=?",
        (flip_id, order_id),
    ).fetchone()
    if row is not None:
        conn.execute(
            "UPDATE receipt_pairs SET flip_receipt_ok=?, order_receipt_ok=?, "
            "flip_receipt_seq=?, order_receipt_seq=?, state=? WHERE id=?",
            (1 if flip_ok else 0, 1 if order_ok else 0, flip_seq, order_seq,
             state, int(row["id"])),
        )
        return int(row["id"])
    cur = conn.execute(
        "INSERT INTO receipt_pairs(pod_id, flip_id, order_id, flip_receipt_ok, "
        "order_receipt_ok, flip_receipt_seq, order_receipt_seq, state, created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (pod_id, flip_id, order_id, 1 if flip_ok else 0, 1 if order_ok else 0,
         flip_seq, order_seq, state, now_iso()),
    )
    return int(cur.lastrowid)


# ---------- 策翻争用缺口账 ----------

def _gap_open(conn, *, claim_id: int | None, pod_id: int, flip_id: int | None,
              order_id: int | None, missing_side: str, detail: str) -> int:
    """钉一条可核缺口；同一侧同一笔不重复钉（幂等）。"""
    exists = conn.execute(
        "SELECT id FROM contention_gaps WHERE state=? AND missing_side=? "
        "AND (flip_id IS ?) AND (order_id IS ?)",
        (GAP_OPEN, missing_side, flip_id, order_id),
    ).fetchone()
    if exists is not None:
        return int(exists["id"])
    seq = _next_seq(conn, "策翻争用缺口", str(order_id or flip_id or pod_id),
                    f"缺{missing_side} pod={pod_id} flip={flip_id} order={order_id}｜{detail}")
    cur = conn.execute(
        "INSERT INTO contention_gaps(seq, claim_id, pod_id, flip_id, order_id, "
        "missing_side, state, detail, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
        (seq, claim_id, pod_id, flip_id, order_id, missing_side, GAP_OPEN,
         detail, now_iso()),
    )
    return int(cur.lastrowid)


def open_gap_count(conn: sqlite3.Connection, pod_id: int | None = None) -> int:
    if pod_id is None:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM contention_gaps WHERE state=?", (GAP_OPEN,)
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM contention_gaps WHERE state=? AND pod_id=?",
            (GAP_OPEN, pod_id),
        ).fetchone()
    return int(row["c"])


def _flip_terminal_ok(conn, flip_id: int) -> bool:
    """策翻终态可核：翻转痕已落到终态（已消化 / 已超时回滚）。"""
    row = conn.execute("SELECT state FROM policy_flips WHERE id=?", (flip_id,)).fetchone()
    return row is not None and row["state"] in FLIP_TERMINAL_STATES


def _flip_applied_ok(conn, flip_id: int) -> bool:
    """策翻侧确实生效（终态且不是回滚），才谈得上「双成」。"""
    row = conn.execute("SELECT state FROM policy_flips WHERE id=?", (flip_id,)).fetchone()
    return row is not None and row["state"] == FLIP_DIGESTED


def _order_done(conn, order_id: int) -> bool:
    row = conn.execute(
        "SELECT envelope_state FROM start_orders WHERE id=?", (order_id,)
    ).fetchone()
    return row is not None and row["envelope_state"] == ENVELOPE_DONE


def _bucket_two_sided(conn, *, pod_id: int, flip_id: int, order_id: int) -> bool:
    flip_rows = conn.execute(
        "SELECT 1 FROM contention_bucket WHERE pod_id=? AND flip_id=? AND order_id IS NULL",
        (pod_id, flip_id),
    ).fetchone()
    order_rows = conn.execute(
        "SELECT 1 FROM contention_bucket WHERE pod_id=? AND order_id=? AND flip_id IS NULL",
        (pod_id, order_id),
    ).fetchone()
    return flip_rows is not None and order_rows is not None


# ---------- 「几乎同时」配对：无在途重叠时也要对上账 ----------

def _pair_window_sec(conn) -> int:
    try:
        return max(1, int(_get_setting(conn, "double_claim_window_sec", "5")))
    except ValueError:
        return 5


def _unclaimed_flip_for_pod(conn, pod_id: int, order_ts: str) -> int | None:
    """窗口内尚未被任何宣称认领的最近一笔策翻（按翻转痕时间对齐）。

    不要求策翻侧已在该舱入桶：策翻先于启动到达时桶里还没有落点，
    此处据时间窗认领，并由调用方补挂策翻侧桶格。
    """
    row = conn.execute(
        """
        SELECT id FROM policy_flips f
        WHERE f.id NOT IN (SELECT flip_id FROM double_claims)
          AND ABS(strftime('%s', f.at) - strftime('%s', ?)) <= ?
          AND NOT EXISTS (
            SELECT 1 FROM contention_bucket b
            WHERE b.side=? AND b.flip_id=f.id AND b.pod_id<>?
          )
        ORDER BY f.id DESC LIMIT 1
        """,
        (order_ts, _pair_window_sec(conn), SIDE_FLIP, pod_id),
    ).fetchone()
    return int(row["id"]) if row else None


def _unclaimed_order_for_pod(conn, pod_id: int, flip_ts: str) -> int | None:
    """该舱窗口内、已弹完成、尚未被任何宣称认领的最近一笔启动单。"""
    row = conn.execute(
        """
        SELECT id FROM start_orders
        WHERE pod_id=? AND action='启动' AND envelope_state=?
          AND id NOT IN (SELECT order_id FROM double_claims)
          AND ABS(strftime('%s', created_at) - strftime('%s', ?)) <= ?
        ORDER BY id DESC LIMIT 1
        """,
        (pod_id, ENVELOPE_DONE, flip_ts, _pair_window_sec(conn)),
    ).fetchone()
    return int(row["id"]) if row else None


def _pair_after_flip(conn, flip_id: int, pod_id: int) -> dict | None:
    """策翻落库后，若同舱窗口内有已弹完成的启动单且双方都未被认领，成对入账。"""
    flip = conn.execute("SELECT seq, at FROM policy_flips WHERE id=?", (flip_id,)).fetchone()
    if flip is None:
        return None
    order_id = _unclaimed_order_for_pod(conn, pod_id, flip["at"])
    if order_id is None:
        return None
    order = conn.execute(
        "SELECT seq FROM start_orders WHERE id=?", (order_id,)
    ).fetchone()
    _bucket_put(conn, pod_id=pod_id, side=SIDE_ORDER, flip_id=None,
                order_id=order_id, state=BUCKET_CONFIRMED,
                outcome=f"启停写口信封 {order_id} 已在桶")
    return record_double_claim(
        conn, pod_id=pod_id, flip_id=flip_id, order_id=order_id,
        flip_receipt_ok=True, order_receipt_ok=True,
        flip_receipt_seq=int(flip["seq"]),
        order_receipt_seq=int(order["seq"]) if order and order["seq"] else None,
    )


def _pair_after_order(conn, pod_id: int, order_id: int) -> dict | None:
    """启停单弹完成后，若同舱窗口内有未被认领的策翻，成对入账。"""
    order = conn.execute(
        "SELECT seq, created_at FROM start_orders WHERE id=?", (order_id,)
    ).fetchone()
    if order is None:
        return None
    flip_id = _unclaimed_flip_for_pod(conn, pod_id, order["created_at"])
    if flip_id is None:
        return None
    flip = conn.execute(
        "SELECT seq FROM policy_flips WHERE id=?", (flip_id,)
    ).fetchone()
    # 策翻先到时该舱可能还没有策翻侧落点，这里补挂，保证桶里读得到两侧。
    _bucket_put(conn, pod_id=pod_id, side=SIDE_FLIP, flip_id=flip_id,
                order_id=None, state=BUCKET_CONFIRMED,
                outcome=f"策翻写口 {flip_id} 已在桶（先于信封）")
    return record_double_claim(
        conn, pod_id=pod_id, flip_id=flip_id, order_id=order_id,
        flip_receipt_ok=True, order_receipt_ok=True,
        flip_receipt_seq=int(flip["seq"]) if flip else None,
        order_receipt_seq=int(order["seq"]) if order["seq"] else None,
    )


# ---------- 双成宣称：入账 / 冻结 ----------

def record_double_claim(conn: sqlite3.Connection, *, pod_id: int, flip_id: int,
                        order_id: int, flip_receipt_ok: bool = True,
                        order_receipt_ok: bool = True,
                        flip_receipt_seq: int | None = None,
                        order_receipt_seq: int | None = None) -> dict:
    """登记一笔「策翻写口与启停写口几乎同时打向同一舱、两边都弹已完成」。

    双单号可先闪；此处按本仓敲定路线（争用缺口账）判定：
      * 策翻终态缺席（仍在途/未消化）→ 钉缺口，宣称冻结；
      * 争用桶读不到两侧（只记一笔）→ 钉缺口，宣称冻结；
      * 回执对不齐 → 钉缺口，宣称冻结；
      * 启停侧半截回滚 → 宣称不成立（void），绝不入账；
      * 四证齐（策翻终态 ∪ 争用桶 ∪ 回执对 ∪ 审计重放序号）→ 入账计入已启动。
    一律不做「后到那笔退回」，只做缺口挂账 / 冻结 / 收束。
    """
    pair_state = RECEIPT_PAIRED if (flip_receipt_ok and order_receipt_ok) else RECEIPT_HALF
    pair_id = _receipt_pair_put(conn, pod_id=pod_id, flip_id=flip_id,
                                order_id=order_id, flip_ok=flip_receipt_ok,
                                order_ok=order_receipt_ok,
                                flip_seq=flip_receipt_seq,
                                order_seq=order_receipt_seq, state=pair_state)
    bucket_two_sided = _bucket_two_sided(conn, pod_id=pod_id, flip_id=flip_id,
                                         order_id=order_id)

    claim_seq = _next_seq(conn, "双成宣称", str(order_id),
                          f"pod={pod_id} flip={flip_id} order={order_id}")

    order_done = _order_done(conn, order_id)
    flip_applied = _flip_applied_ok(conn, flip_id)
    flip_terminal = _flip_terminal_ok(conn, flip_id)

    if flip_terminal and not flip_applied:
        # 策翻终态为回滚：策翻侧没有生效证据，不构成双成，收束为 void。
        claim_state = CLAIM_VOID
        counts = 0
        missing: list[str] = []
        detail = "策翻侧已超时回滚，双成宣称不成立"
    elif flip_terminal and not order_done:
        # 策翻侧已收束而启停侧半截回滚：双成不成立，收束为 void。
        claim_state = CLAIM_VOID
        counts = 0
        missing = []
        detail = "半截对撞已收束：启停侧回滚，双成宣称不成立"
    else:
        missing = []
        if not flip_terminal:
            missing.append(GAP_FLIP_TERMINAL)
        if not bucket_two_sided:
            missing.append(GAP_BUCKET)
        if pair_state != RECEIPT_PAIRED:
            missing.append(GAP_RECEIPT_PAIR)
        if missing:
            claim_state = CLAIM_FROZEN
            counts = 0
            detail = "双成宣称已冻结：缺 " + "、".join(missing)
        else:
            claim_state = CLAIM_ENTERED
            counts = 1
            detail = "四证齐（策翻终态∪争用桶∪回执对∪审计重放），双成入账"

    existing = conn.execute(
        "SELECT id FROM double_claims WHERE flip_id=? AND order_id=?",
        (flip_id, order_id),
    ).fetchone()
    if existing is not None:
        claim_id = int(existing["id"])
        conn.execute(
            "UPDATE double_claims SET receipt_pair_id=?, state=?, "
            "counts_toward_started=?, detail=?, resolved_at=? WHERE id=?",
            (pair_id, claim_state, counts, detail,
             now_iso() if claim_state != CLAIM_FROZEN else None, claim_id),
        )
    else:
        cur = conn.execute(
            "INSERT INTO double_claims(seq, pod_id, flip_id, order_id, receipt_pair_id, "
            "state, counts_toward_started, detail, created_at, resolved_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (claim_seq, pod_id, flip_id, order_id, pair_id, claim_state, counts,
             detail, now_iso(), now_iso() if claim_state != CLAIM_FROZEN else None),
        )
        claim_id = int(cur.lastrowid)

    for side in missing:
        _gap_open(conn, claim_id=claim_id, pod_id=pod_id, flip_id=flip_id,
                  order_id=order_id, missing_side=side,
                  detail=f"{detail}｜{side} 缺席")
    # 证据齐了就把旧缺口清掉（同一断言重放时不留鬼影）
    for side in (GAP_FLIP_TERMINAL, GAP_BUCKET, GAP_RECEIPT_PAIR):
        if side not in missing:
            conn.execute(
                "UPDATE contention_gaps SET state=?, cleared_at=? "
                "WHERE claim_id=? AND missing_side=? AND state=?",
                (GAP_CLEARED, now_iso(), claim_id, side, GAP_OPEN),
            )

    return {
        "claim_id": claim_id,
        "state": claim_state,
        "counts_toward_started": counts,
        "missing": missing,
        "detail": detail,
    }


def _claim_refresh(conn, claim_id: int) -> None:
    """按最新证据重判一笔双成宣称：补齐则入账，半截对撞则收束为 void。"""
    row = conn.execute("SELECT * FROM double_claims WHERE id=?", (claim_id,)).fetchone()
    if row is None or row["state"] == CLAIM_VOID:
        return
    flip_id = int(row["flip_id"])
    order_id = int(row["order_id"])
    pod_id = int(row["pod_id"])
    pair = conn.execute(
        "SELECT * FROM receipt_pairs WHERE flip_id=? AND order_id=?", (flip_id, order_id)
    ).fetchone()
    pair_ok = pair is not None and pair["flip_receipt_ok"] and pair["order_receipt_ok"]
    bucket_two_sided = _bucket_two_sided(conn, pod_id=pod_id, flip_id=flip_id,
                                         order_id=order_id)
    flip_applied = _flip_applied_ok(conn, flip_id)
    flip_terminal = _flip_terminal_ok(conn, flip_id)
    order_done = _order_done(conn, order_id)

    if flip_terminal and (not flip_applied or not order_done):
        # 策翻已回滚，或启停半截回滚：双成不成立，收束为 void（缺口一并清）。
        detail = ("策翻侧已超时回滚，双成宣称不成立" if not flip_applied
                  else "半截对撞已收束：启停侧回滚，双成宣称不成立")
        conn.execute(
            "UPDATE contention_gaps SET state=?, cleared_at=? "
            "WHERE claim_id=? AND state=?",
            (GAP_CLEARED, now_iso(), claim_id, GAP_OPEN),
        )
        conn.execute(
            "UPDATE double_claims SET state=?, counts_toward_started=0, detail=?, "
            "resolved_at=? WHERE id=?",
            (CLAIM_VOID, detail, now_iso(), claim_id),
        )
        # 策翻侧即便已生效也不得被算成「双成」，水位按实收束。
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE side=? AND flip_id=? AND state=?",
            (BUCKET_CONFIRMED if flip_applied else BUCKET_ROLLED_BACK,
             now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
        )
        return

    resolved = {
        GAP_FLIP_TERMINAL: flip_terminal and flip_applied,
        GAP_BUCKET: bucket_two_sided,
        GAP_RECEIPT_PAIR: pair_ok,
    }
    for side, ok in resolved.items():
        if ok:
            conn.execute(
                "UPDATE contention_gaps SET state=?, cleared_at=? "
                "WHERE claim_id=? AND missing_side=? AND state=?",
                (GAP_CLEARED, now_iso(), claim_id, side, GAP_OPEN),
            )
        else:
            _gap_open(conn, claim_id=claim_id, pod_id=pod_id, flip_id=flip_id,
                      order_id=order_id, missing_side=side,
                      detail=f"宣称 {claim_id} 重判：{side} 仍缺席")

    remaining = conn.execute(
        "SELECT COUNT(*) AS c FROM contention_gaps WHERE claim_id=? AND state=?",
        (claim_id, GAP_OPEN),
    ).fetchone()["c"]
    if int(remaining) == 0:
        conn.execute(
            "UPDATE double_claims SET state=?, counts_toward_started=1, "
            "detail=?, resolved_at=? WHERE id=?",
            (CLAIM_ENTERED, "缺口补齐，双成按四证入账", now_iso(), claim_id),
        )
        conn.execute(
            "UPDATE contention_bucket SET state=?, updated_at=? "
            "WHERE pod_id=? AND state=? AND (flip_id=? OR order_id=?)",
            (BUCKET_CONFIRMED, now_iso(), pod_id, BUCKET_PENDING, flip_id, order_id),
        )
    else:
        conn.execute(
            "UPDATE double_claims SET state=?, counts_toward_started=0, detail=? "
            "WHERE id=?",
            (CLAIM_FROZEN, f"双成宣称仍冻结：缺口未清 {int(remaining)} 条", claim_id),
        )


def refresh_all_claims(conn: sqlite3.Connection) -> None:
    """对读/审计前刷新全部双成宣称（缺口补齐则入账，否则继续冻结）。"""
    ids = [int(r["id"]) for r in conn.execute("SELECT id FROM double_claims").fetchall()]
    for cid in ids:
        _claim_refresh(conn, cid)


def record_order_side(conn: sqlite3.Connection, *, pod_id: int, order_id: int) -> None:
    """启停写口落库即入争用桶；若该舱最近一笔策翻已落库，则顺手成对，
    等收口按四证判双成。这样连点时桶里不会出现「双亮只记一笔」。
    """
    _bucket_set_state(conn, pod_id=pod_id, side=SIDE_ORDER, flip_id=None,
                      order_id=order_id, state=BUCKET_PENDING,
                      outcome=f"启停写口信封 {order_id} 入桶")


def _settle_flip_side(conn, flip_id: int) -> None:
    """按策翻真实终态收束桶内策翻侧：已消化→已核，已超时回滚→回滚。

    仍在先后袋挂起（未消化）的翻转保持「在桶」，等袋消化时再确认；
    绝不让已收束的翻转长期虚挂在水位里。
    """
    row = conn.execute("SELECT state FROM policy_flips WHERE id=?", (flip_id,)).fetchone()
    if row is None:
        return
    if row["state"] == FLIP_DIGESTED:
        target = BUCKET_CONFIRMED
    elif row["state"] == FLIP_TIMEOUT:
        target = BUCKET_ROLLED_BACK
    else:
        return
    conn.execute(
        "UPDATE contention_bucket SET state=?, updated_at=? "
        "WHERE side=? AND flip_id=? AND state=?",
        (target, now_iso(), SIDE_FLIP, flip_id, BUCKET_PENDING),
    )


def _settle_all_flip_sides(conn) -> None:
    """把所有已落终态的策翻侧桶格一次收束，防止连点/多翻时虚挂水位。"""
    for r in conn.execute(
        "SELECT b.flip_id AS flip_id, f.state AS state "
        "FROM contention_bucket b JOIN policy_flips f ON f.id = b.flip_id "
        "WHERE b.side=? AND b.state=? AND f.state IN (?,?)",
        (SIDE_FLIP, BUCKET_PENDING, FLIP_DIGESTED, FLIP_TIMEOUT),
    ).fetchall():
        _settle_flip_side(conn, int(r["flip_id"]))


def reconcile_bucket(conn: sqlite3.Connection, *, order_id: int,
                     envelope_state: str) -> None:
    """启停信封收口时收束桶：成功→已核；失败/回滚→回滚。"""
    target = BUCKET_CONFIRMED if envelope_state == ENVELOPE_DONE else BUCKET_ROLLED_BACK
    conn.execute(
        "UPDATE contention_bucket SET state=?, updated_at=? "
        "WHERE side=? AND order_id=? AND state=?",
        (target, now_iso(), SIDE_ORDER, order_id, BUCKET_PENDING),
    )
    # 同笔双成宣称随收口重判（缺口是否补齐）
    claim = conn.execute(
        "SELECT id FROM double_claims WHERE order_id=?", (order_id,)
    ).fetchone()
    if claim is not None:
        _claim_refresh(conn, int(claim["id"]))


def settle_order_envelope(conn: sqlite3.Connection, *, order_id: int, pod_id: int,
                          envelope_state: str) -> None:
    """信封收口时把争用桶 / 回执对 / 双成宣称一并落账。

    * 启停侧单方面入桶 → 随收口收束；
    * 信封曾被某一笔策翻对撞（overlap_flip_id）→ 两侧齐备，登记回执对与
      双成宣称，按四证判入账 / 冻结 / 收束。
    这样「双亮后争用桶只记一笔」「审计双记对读只加一」「连点双花」都不会
    与策翻争用证据长期各说各话。
    """
    _bucket_set_state(conn, pod_id=pod_id, side=SIDE_ORDER, flip_id=None,
                      order_id=order_id, state=BUCKET_PENDING,
                      outcome=f"启停写口信封 {order_id} 入桶")
    reconcile_bucket(conn, order_id=order_id, envelope_state=envelope_state)
    # 连点/多翻：凡已落终态的策翻侧桶格一并收束，水位不得虚挂。
    _settle_all_flip_sides(conn)

    row = conn.execute(
        "SELECT overlap_flip_id, seq FROM start_orders WHERE id=?", (order_id,)
    ).fetchone()
    flip_id = int(row["overlap_flip_id"]) if row and row["overlap_flip_id"] is not None else None
    if flip_id is None:
        # 无在途重叠时也可能是「几乎同时」打来：按时间窗把同舱另一侧认领成对。
        if envelope_state == ENVELOPE_DONE:
            _pair_after_order(conn, pod_id=pod_id, order_id=order_id)
        return
    flip = conn.execute("SELECT seq FROM policy_flips WHERE id=?", (flip_id,)).fetchone()
    # 策翻侧按真实终态收束（先后袋尚未消化的仍留在桶里）
    _settle_flip_side(conn, flip_id)

    # 两侧齐：策翻侧原本已入桶（翻转入桶时挂过），此处只确保存在、不改其水位；
    # 策翻侧是否生效由终态判定（回滚的策翻不得被这里抬成已核）。
    _bucket_put(conn, pod_id=pod_id, side=SIDE_FLIP, flip_id=flip_id,
                order_id=None, state=BUCKET_PENDING,
                outcome=f"策翻写口 {flip_id} 与信封 {order_id} 成对")
    # 双成宣称：两边都宣称已完成便是双成；启停侧半截回滚则宣称不成立。
    claim_result = record_double_claim(
        conn, pod_id=pod_id, flip_id=flip_id, order_id=order_id,
        flip_receipt_ok=True, order_receipt_ok=(envelope_state == ENVELOPE_DONE),
        flip_receipt_seq=int(flip["seq"]) if flip else None,
        order_receipt_seq=int(row["seq"]) if row and row["seq"] else None,
    )
    _next_seq(conn, "双成对账", str(order_id),
              f"flip={flip_id} order={order_id} → {claim_result['state']}"
              f"（{claim_result['detail']}）")


# ---------- 对读面：双成不得与策翻争用证据各说各话 ----------

def audit_replay(conn: sqlite3.Connection) -> list[dict]:
    """审计重放：每笔双成宣称的四证必须都能在 op_log 序号里读到。

    四证 = 策翻终态（policy_flips.seq）∪ 争用桶（两侧桶格 seq）
           ∪ 回执对（两侧回执序号）∪ 审计（本笔双成 op_log 序号）。
    缺任一侧即判审计不齐，对读面不把该笔双成算进已启动。
    """
    out: list[dict] = []
    op_seqs = {int(r["seq"]) for r in conn.execute("SELECT seq FROM op_log").fetchall()}
    claims = conn.execute("SELECT * FROM double_claims ORDER BY seq").fetchall()
    for c in claims:
        flip_id = int(c["flip_id"])
        order_id = int(c["order_id"])
        flip = conn.execute(
            "SELECT seq, state FROM policy_flips WHERE id=?", (flip_id,)
        ).fetchone()
        bucket = conn.execute(
            "SELECT seq, side FROM contention_bucket WHERE pod_id=? "
            "AND ((side=? AND flip_id=?) OR (side=? AND order_id=?)) ORDER BY seq",
            (c["pod_id"], SIDE_FLIP, flip_id, SIDE_ORDER, order_id),
        ).fetchall()
        pair = conn.execute(
            "SELECT id, flip_receipt_seq, order_receipt_seq FROM receipt_pairs "
            "WHERE flip_id=? AND order_id=?", (flip_id, order_id)
        ).fetchone()
        missing: list[str] = []
        if flip is None or int(flip["seq"]) not in op_seqs:
            missing.append(GAP_FLIP_TERMINAL)
        if len(bucket) < 2 or not all(int(b["seq"]) in op_seqs for b in bucket):
            missing.append(GAP_BUCKET)
        if pair is None or not pair["flip_receipt_seq"] or not pair["order_receipt_seq"]:
            missing.append(GAP_RECEIPT_PAIR)
        if int(c["seq"]) not in op_seqs:
            missing.append(GAP_AUDIT)
        out.append({
            "claim_id": int(c["id"]),
            "flip_id": flip_id,
            "order_id": order_id,
            "state": c["state"],
            "counts_toward_started": int(c["counts_toward_started"]),
            "replay_missing": missing,
            "audit_ok": not missing,
        })
    return out


def evidence_ledger(conn: sqlite3.Connection) -> dict:
    """双成宣称 / 争用桶水位 / 缺口账的单一可核视图（对读与审计共用）。"""
    claims = conn.execute(
        "SELECT * FROM double_claims ORDER BY seq"
    ).fetchall()
    gaps = conn.execute(
        "SELECT * FROM contention_gaps ORDER BY seq"
    ).fetchall()
    pairs = conn.execute(
        "SELECT * FROM receipt_pairs ORDER BY id"
    ).fetchall()
    buckets = conn.execute(
        "SELECT * FROM contention_bucket ORDER BY seq"
    ).fetchall()
    entered = sum(1 for c in claims if c["counts_toward_started"])
    frozen = sum(1 for c in claims if c["state"] == CLAIM_FROZEN)
    voided = sum(1 for c in claims if c["state"] == CLAIM_VOID)
    open_gaps = sum(1 for g in gaps if g["state"] == GAP_OPEN)
    settled = sum(1 for b in buckets if b["state"] in (BUCKET_CONFIRMED, BUCKET_ROLLED_BACK))
    open_gap_claims = {g["claim_id"] for g in gaps if g["state"] == GAP_OPEN}
    # 自洽：已入账宣称必须四证齐全；冻结宣称必须有未清缺口；void 不得计入。
    inconsistent = 0
    for c in claims:
        pair_ok = any(
            p["flip_id"] == c["flip_id"] and p["order_id"] == c["order_id"]
            and p["flip_receipt_ok"] and p["order_receipt_ok"]
            for p in pairs
        )
        if c["counts_toward_started"]:
            if not pair_ok or not _flip_applied_ok(conn, int(c["flip_id"])):
                inconsistent += 1
        elif c["state"] == CLAIM_FROZEN and int(c["id"]) not in open_gap_claims:
            inconsistent += 1
    return {
        "route": DOUBLE_RECEIPT_ROUTE,
        "claims": [dict(c) for c in claims],
        "gaps": [dict(g) for g in gaps],
        "receipt_pairs": [dict(p) for p in pairs],
        "bucket": [dict(b) for b in buckets],
        "bucket_watermark": bucket_watermark(conn),
        "bucket_settled": settled,
        "双成入账": entered,
        "双成冻结": frozen,
        "双成收束": voided,
        "开放缺口": open_gaps,
        "对读可核": inconsistent == 0,
        "宣称与证据不一致": inconsistent,
    }

