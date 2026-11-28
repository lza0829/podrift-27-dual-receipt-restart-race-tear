"""抢点裁决测试夹具。

覆盖题目点名的四类夹具：
  1. 铜钮与启动对砸（defer / preempt 两条路由各一）
  2. 先后袋超时回滚
  3. 双灯并存回滚（回执丢失兜底）
  4. 半截脏裁决整体回滚
另加：并发对砸、次序可重放、鬼影争用格自检、路由互斥校验。

双回执收口（本仓敲定「以策翻争用缺口账为准」）另有一组夹具：
  四证齐入账 / 策翻终态缺席冻结 / 启停半截回滚收束 / 策翻回滚收束不留缺口 /
  连点双花被桶与缺口账挡住 / 对读与审计同口径 / 同舱几乎同时双向成对。
"""
from __future__ import annotations

import threading
import time

import pytest

from app import db as db_mod


@pytest.fixture()
def client(tmp_path, monkeypatch):
    # 每个用例独立临时库；connect() 在调用时读取该模块全局，patch 即生效
    monkeypatch.setattr(db_mod, "DB_PATH", tmp_path / "test.db")
    from fastapi.testclient import TestClient

    from app.main import app
    from app.seed import seed_if_empty

    seed_if_empty()
    return TestClient(app)


def set_strategy(client, strategy: str):
    r = client.post("/api/重启策/路由", json={"strategy": strategy})
    assert r.status_code == 200 and r.json().get("ok")


def open_gate(client, pod_id: int = 1):
    r = client.post("/api/启停单/开闸", json={"pod_id": pod_id})
    assert r.status_code == 200
    return r.json()


def close_gate(client, order_id: int):
    return client.post(f"/api/启停单/{order_id}/收口").json()


def align(client):
    return client.get("/api/对读").json()


def policy(client):
    return client.get("/api/重启策").json()


# ---------- 夹具 1a：铜钮与启动对砸 —— 先后袋路由 ----------

def test_夹具1a_对砸_defer_信封未落库不按新铜钮(client):
    set_strategy(client, "defer")
    v0 = policy(client)["version"]
    mode0 = policy(client)["mode"]

    gate = open_gate(client)
    # 铜钮在信封在途时翻转：必须入袋挂起，绝不只弹争用提示
    flip = client.post("/api/重启策", json={"mode": "总是"}).json()
    assert flip["state"] == "挂起"
    assert policy(client)["mode"] == mode0          # 铜钮未生效
    assert policy(client)["version"] == v0

    bag = client.get("/api/先后袋").json()
    assert len(bag) == 1 and bag[0]["state"] == "挂起"

    # 信封收口期间裁决仍按盖印的旧版本，收口后才消化袋
    closed = close_gate(client, gate["id"])
    assert closed["status"] == "已完成"
    assert policy(client)["mode"] == "总是"
    assert policy(client)["version"] == v0 + 1
    assert client.get("/api/先后袋").json()[0]["state"] == "已消化"

    al = align(client)
    assert al["自洽"] is True
    assert al["开放争用格"] == 0 and al["鬼影争用格(无在途却在途收口)"] == 0


# ---------- 夹具 1b：铜钮与启动对砸 —— 抢先改裁决表路由 ----------

def test_夹具1b_对砸_preempt_铜钮可抢先但须补齐可核(client):
    set_strategy(client, "preempt")
    v0 = policy(client)["version"]

    gate = open_gate(client)
    flip = client.post("/api/重启策", json={"mode": "永不"}).json()
    assert flip["state"] == "已消化"
    # 铜钮确实抢先改写
    assert policy(client)["mode"] == "永不"
    assert policy(client)["version"] == v0 + 1

    # 在途未收口：争用格必须保持开放且带着在途事实，不许装成无在途收口
    mid = align(client)
    assert mid["在途信封总数"] == 1
    assert mid["开放争用格"] >= 1
    assert mid["自洽"] is True
    assert mid["鬼影争用格(无在途却在途收口)"] == 0

    closed = close_gate(client, gate["id"])
    assert closed["status"] == "已完成"
    after = align(client)
    # 收口后开放格清零，裁决表保留可重放记录，本笔按信封盖印版本裁决
    assert after["开放争用格"] == 0 and after["在途信封总数"] == 0
    assert after["自洽"] is True
    adjs = client.get("/api/裁决表").json()
    order_adjs = [a for a in adjs if a["order_id"] == gate["id"]]
    assert any(a["policy_version_at_tick"] == v0 for a in order_adjs)


# ---------- 夹具 2：先后袋超时回滚 ----------

def test_夹具2_先后袋超时_翻转与争用格一并回滚(client):
    set_strategy(client, "defer")
    client.post("/api/舱规", json={"key": "policy_bag_timeout_sec", "value": "1"})
    mode0 = policy(client)["mode"]
    v0 = policy(client)["version"]

    gate = open_gate(client)
    flip = client.post("/api/重启策", json={"mode": "总是"}).json()
    assert flip["state"] == "挂起"

    time.sleep(1.1)
    swept = client.post("/api/先后袋/清扫超时").json()["回滚翻转"]
    assert flip["flip_id"] in swept

    # 铜钮回到翻转前快照
    p = policy(client)
    assert p["mode"] == mode0 and p["version"] == v0
    assert client.get("/api/先后袋").json()[0]["state"] == "已超时回滚"
    assert client.get("/api/翻转痕").json()[0]["state"] == "已超时回滚"

    # 信封仍可正常收口，收口后袋已空不再消化
    close_gate(client, gate["id"])
    assert policy(client)["mode"] == mode0
    al = align(client)
    assert al["自洽"] is True and al["开放争用格"] == 0


# ---------- 夹具 3：双灯并存回滚（回执丢失，长期卡启动中） ----------

def test_夹具3_回执丢失_在途信封回滚_无双灯(client):
    gate = open_gate(client)
    pod_before = [p for p in align(client)["舱体投影"] if p["id"] == 1][0]
    assert pod_before["run_state"] == "已停止"      # 舱体没被提前点亮
    assert pod_before["在途信封数"] == 1

    recovered = client.post("/api/启停单/收口在途").json()["回滚信封"]
    assert gate["id"] in recovered

    al = align(client)
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["双灯并存"] is False
    assert pod["在途信封数"] == 0 and pod["run_state"] == "已停止"
    assert al["自洽"] is True and al["开放争用格"] == 0

    order = [o for o in client.get("/api/启停单").json() if o["id"] == gate["id"]][0]
    assert order["envelope_state"] == "失败"


def test_夹具3b_正常收口不存在双灯(client):
    gate = open_gate(client)
    close_gate(client, gate["id"])
    al = align(client)
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["run_state"] == "运行中"
    assert pod["在途信封数"] == 0 and pod["双灯并存"] is False


# ---------- 夹具 4：半截脏裁决整体回滚到铜钮前快照 ----------

def test_夹具4_半截脏裁决_事务整体回滚(client):
    from app.db import db
    from app.services import contention as cz

    with db() as conn:
        before = dict(conn.execute(
            "SELECT mode, version FROM restart_policy WHERE id=1").fetchone())

    with pytest.raises(RuntimeError):
        with db() as conn:
            cz.flip_policy(conn, "总是", None)
            # 舱体补齐前崩溃
            raise RuntimeError("半截脏裁决")

    with db() as conn:
        after = dict(conn.execute(
            "SELECT mode, version FROM restart_policy WHERE id=1").fetchone())
        n_flips = conn.execute("SELECT COUNT(*) c FROM policy_flips").fetchone()["c"]
        n_bag = conn.execute("SELECT COUNT(*) c FROM policy_flip_queue").fetchone()["c"]
        n_adj = conn.execute("SELECT COUNT(*) c FROM adjudications").fetchone()["c"]

    assert after == before
    assert (n_flips, n_bag, n_adj) == (0, 0, 0)


# ---------- 多信封：袋须等全部在途信封落库后才消化 ----------

def test_夹具1c_defer_多个在途信封_最后一个落库才消化(client):
    set_strategy(client, "defer")
    mode0 = policy(client)["mode"]

    g1 = open_gate(client, pod_id=1)
    g2 = open_gate(client, pod_id=1)
    flip = client.post("/api/重启策", json={"mode": "总是"}).json()
    assert flip["state"] == "挂起"

    # 第一个信封收口：仍有在途信封，袋必须继续等，铜钮不生效
    close_gate(client, g1["id"])
    assert policy(client)["mode"] == mode0
    assert client.get("/api/先后袋").json()[0]["state"] == "挂起"
    assert align(client)["在途信封总数"] == 1

    # 最后一个信封落库后才消化
    close_gate(client, g2["id"])
    assert policy(client)["mode"] == "总是"
    assert client.get("/api/先后袋").json()[0]["state"] == "已消化"
    al = align(client)
    assert al["自洽"] is True and al["开放争用格"] == 0 and al["在途信封总数"] == 0


# ---------- 并发对砸：库层串行化，结局可重放 ----------

def test_并发对砸_次序单调且自洽(client):
    set_strategy(client, "defer")
    errors: list[Exception] = []

    def worker(i: int):
        try:
            if i % 2 == 0:
                client.post("/api/重启策", json={"mode": "总是" if i % 4 == 0 else "永不"})
            else:
                g = open_gate(client, pod_id=1)
                if "id" in g:
                    close_gate(client, g["id"])
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    al = align(client)
    assert al["自洽"] is True
    assert al["鬼影争用格(无在途却在途收口)"] == 0
    assert al["开放争用格"] == 0 and al["在途信封总数"] == 0

    seqs = [row["seq"] for row in client.get("/api/次序").json()]
    assert seqs == sorted(seqs) and len(seqs) == len(set(seqs))
    # 裁决表每一行都能凭 seq 在次序里回放
    log_seqs = set(seqs)
    for adj in client.get("/api/裁决表").json():
        assert adj["seq"] in log_seqs


# ---------- 路由互斥与校验 ----------

def test_抢点路由只许二选一(client):
    r = client.post("/api/重启策/路由", json={"strategy": "bogus"})
    assert "错误" in r.json()
    r = client.post("/api/舱规", json={"key": "contention_strategy", "value": "bogus"})
    assert "错误" in r.json()
    r = client.post("/api/舱规", json={"key": "policy_bag_timeout_sec", "value": "0"})
    assert "错误" in r.json()


def test_一站式启停单仍原子(client):
    ok = client.post("/api/启停单", json={"pod_id": 1, "action": "启动"}).json()
    assert ok["status"] == "已完成"
    bad = client.post("/api/启停单", json={"pod_id": 2, "action": "启动"}).json()
    assert bad["status"] == "失败" and bad["note"] == "镜像未就绪"
    assert align(client)["自洽"] is True


# ==========================================================================
# 双回执收口：本仓敲定「以策翻争用缺口账为准」
# 双单号可先闪；策翻终态 ∪ 争用桶 ∪ 回执对 ∪ 审计重放缺任一侧即冻结，
# 缺口未清前对读不得把双成算进已启动；半截对撞必须收束。
# ==========================================================================

def gaps(client):
    return client.get("/api/缺口账").json()


def test_双回执_四证齐则双成入账(client):
    """策翻与启停在途对撞，收口后四证齐：双成入账、争用桶两侧可读、审计可重放。"""
    set_strategy(client, "defer")
    gate = open_gate(client)
    flip = client.post("/api/重启策", json={"mode": "总是"}).json()
    assert flip["state"] == "挂起"

    # 双亮前：策翻终态未落，桶里两侧都在（不得只记一笔）
    mid = gaps(client)
    assert mid["bucket_watermark"] >= 2

    close_gate(client, gate["id"])
    al = align(client)
    assert al["自洽"] is True
    assert al["双成入账"] == 1 and al["双成冻结"] == 0 and al["开放缺口"] == 0
    claim = al["双成宣称"][0]
    assert claim["state"] == "已入账" and claim["counts_toward_started"] == 1
    # 争用桶里读得到策翻侧与启停侧，不是只记一笔
    sides = {b["side"] for b in al["争用桶"] if b["state"] == "已核"}
    assert sides == {"策翻", "启停"}
    # 审计四证齐：凭 op_log 序号可重放
    audit = [a for a in al["审计重放"] if a["claim_id"] == claim["id"]][0]
    assert audit["audit_ok"] is True and audit["replay_missing"] == []
    # 双成只加一，不双花：一次启动只计一次，不因双成入账再叠一次
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["已启动"] == 1 and pod["已启动计"] == 1
    assert pod["双成入账"] == 1


def test_双回执_策翻终态缺席则冻结且不计入已启动(client):
    """半截：启停侧先弹完成、策翻仍在途未消化 → 钉缺口、冻结、对读不加一。"""
    set_strategy(client, "defer")
    gate = open_gate(client)
    # 策翻在途时只把启停侧推到「已完成」并收口：模拟启停写口先弹完成。
    client.post("/api/重启策", json={"mode": "总是"})   # defer：入先后袋挂起
    close_gate(client, gate["id"])                       # 收口后袋才消化
    al = align(client)
    assert al["自洽"] is True

    # 人为把策翻终态打回在途（模拟翻转痕丢失半截），宣称必须冻结、不计入已启动。
    from app.db import db
    with db() as conn:
        conn.execute("UPDATE policy_flips SET state='挂起'")
    # 不对读 refetch 之外做任何账目修补
    gl = gaps(client)
    claim = gl["claims"][0]
    assert claim["counts_toward_started"] == 0
    assert claim["state"] == "冻结"
    assert gl["开放缺口"] >= 1
    pod = [p for p in align(client)["舱体投影"] if p["id"] == 1][0]
    assert pod["已启动"] == 1  # 信封已弹完成
    assert pod["已启动计"] == 0  # 但双成被冻结，证据未齐前不算进已启动


def test_双回执_启停侧半截回滚则宣称不成立(client):
    """策翻已消化、启停信封回滚 → 双成收束为「不成立」，不得入账。"""
    set_strategy(client, "preempt")
    gate = open_gate(client)
    client.post("/api/重启策", json={"mode": "永不"})  # preempt：策翻瞬时生效
    # 把在途信封整笔回滚（回执丢失兜底）
    recovered = client.post("/api/启停单/收口在途").json()["回滚信封"]
    assert gate["id"] in recovered

    al = align(client)
    assert al["自洽"] is True
    if al["双成宣称"]:
        claim = al["双成宣称"][0]
        assert claim["counts_toward_started"] == 0
        assert claim["state"] in ("双成不成立", "冻结")
    assert al["双成入账"] == 0
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["双灯并存"] is False


def test_双回执_连点双花被桶与缺口账挡住(client):
    """连点两次：同一笔双成只入账一次，桶/宣称都不会因连点重复加一。"""
    set_strategy(client, "defer")
    g1 = open_gate(client)
    flip = client.post("/api/重启策", json={"mode": "总是"}).json()
    assert flip["state"] == "挂起"
    close_gate(client, g1["id"])

    al = align(client)
    assert al["双成入账"] == 1
    # 再连点一次同一舱启动并收口：不得把已入账的双成重复计
    g2 = open_gate(client)
    close_gate(client, g2["id"])
    al2 = align(client)
    assert al2["双成入账"] == 1
    assert al2["自洽"] is True


def test_双回执_审计面与对读面同口径(client):
    """对读与审计共用同一份缺口账；四证齐则两边都判可核，不得各说各话。"""
    set_strategy(client, "defer")
    gate = open_gate(client)
    client.post("/api/重启策", json={"mode": "总是"})
    close_gate(client, gate["id"])

    al = align(client)
    gl = gaps(client)
    assert al["双成入账"] == gl["双成入账"]
    assert al["开放缺口"] == gl["开放缺口"]
    assert al["双成入账口径"] == gl["route"] == "争用缺口账"
    # 每条入账宣称在审计面都可重放
    for a in gl["审计重放"]:
        if a["counts_toward_started"]:
            assert a["audit_ok"] is True


def test_双回执_同舱几乎同时_先启动后策翻也要对上账(client):
    """双完成而争用桶空：一站启动先弹完成、随后策翻落库，桶里必须成对入账。"""
    set_strategy(client, "preempt")
    order = client.post("/api/启停单", json={"pod_id": 1, "action": "启动"}).json()
    assert order["status"] == "已完成"
    flip = client.post("/api/重启策", json={"mode": "永不"}).json()
    assert flip["state"] == "已消化"

    al = align(client)
    assert al["自洽"] is True
    # 桶里读得到两侧，不是只记一笔；四证齐则入账一次
    sides = {b["side"] for b in al["争用桶"]}
    assert sides == {"策翻", "启停"}
    assert al["双成入账"] == 1 and al["开放缺口"] == 0
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["已启动"] == 1 and pod["已启动计"] == 1  # 一次启动只计一次


def test_双回执_同舱几乎同时_先策翻后启动也要对上账(client):
    """反向顺序同样成对：不得因顺序不同一边入账一边只闪。"""
    set_strategy(client, "preempt")
    client.post("/api/重启策", json={"mode": "总是"})
    order = client.post("/api/启停单", json={"pod_id": 1, "action": "启动"}).json()
    assert order["status"] == "已完成"

    al = align(client)
    assert al["自洽"] is True
    assert al["双成入账"] == 1
    pod = [p for p in al["舱体投影"] if p["id"] == 1][0]
    assert pod["已启动计"] == 1
    gl = gaps(client)
    for a in gl["审计重放"]:
        if a["counts_toward_started"]:
            assert a["audit_ok"] is True


def test_双回执_策翻回滚后收口_宣称收束不留缺口(client):
    """先后袋超时把策翻回滚、信封随后完成：不构成双成，收束为不成立且不留悬挂缺口。"""
    set_strategy(client, "defer")
    client.post("/api/舱规", json={"key": "policy_bag_timeout_sec", "value": "1"})
    gate = open_gate(client)
    client.post("/api/重启策", json={"mode": "总是"})
    time.sleep(1.1)
    assert client.post("/api/先后袋/清扫超时").json()["回滚翻转"]
    close_gate(client, gate["id"])

    al = align(client)
    assert al["自洽"] is True
    assert al["开放缺口"] == 0
    assert al["双成入账"] == 0
    assert al["双成宣称"][0]["state"] == "双成不成立"


def test_双回执_连点双翻_水位落回且审计不双花(client):
    """连点开闸 + 连翻两笔：每笔双成各自入账一次，重复收口被拒，水位不虚挂。"""
    set_strategy(client, "preempt")
    g1 = open_gate(client)
    g2 = open_gate(client)
    client.post("/api/重启策", json={"mode": "永不"})
    client.post("/api/重启策", json={"mode": "总是"})
    assert close_gate(client, g1["id"])["status"] == "已完成"
    assert close_gate(client, g2["id"])["status"] == "已完成"
    # 重复收口必须被拒，不得二次入账
    assert "错误" in client.post(f"/api/启停单/{g1['id']}/收口").json()

    gl = gaps(client)
    al = align(client)
    assert al["自洽"] is True and al["开放缺口"] == 0
    assert gl["bucket_watermark"] == 0
    assert al["双成入账"] == len(gl["claims"])  # 每笔宣称至多入账一次
    for a in gl["审计重放"]:
        if a["counts_toward_started"]:
            assert a["audit_ok"] is True
