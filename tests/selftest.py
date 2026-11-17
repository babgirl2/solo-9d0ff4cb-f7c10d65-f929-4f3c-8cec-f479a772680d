#!/usr/bin/env python3
"""失败发布 / 回滚通知端到端自测（仅依赖 Python 标准库）。

覆盖：
  R1  失败发布正常送达 → 已确认；接收端案件为「待回滚」
  R2  失败→回滚顺序入账 → 已回滚（结案），关联回执齐全
  R3  回滚先于失败入账（乱序）→ 待关联回滚 → 失败到账自动归位结案
  R4  同内容重试幂等：两端均不重复记账
  R5  同键更换关联目标 → 409 冲突，原回执保留不被篡改（两端均验证）
  R6  两个不同回滚指向同一失败发布 → 关联冲突，回执一条不丢、不结案
  R7  失败入账超时仍无回滚 → 超时；迟到回滚 → 已回滚但标记 SLA 突破
  R8  入库后丢回执 → 待核 → 核对补账 → 已确认（失败/回滚各一次）
  R9  慢回执超时 → 待核 → 核对 → 已确认
  R10 接收端停机不虚报、发送端重启状态持久、恢复后核对补账（--lifecycle）
  R11 丢回执后发送端重启 → 启动自动凭回执结案（--lifecycle）
  R12 接收端重启 → 案件视图与原始回执完全一致（--lifecycle）
  R13 12 线程并发同内容 → 两端各仅一条且已确认
  R14 4 线程并发不同回滚指向同一失败 → 4 条全保留、案件冲突
  R15 环境隔离：跨环境回滚不关联，案件按环境分组
  R16 入参校验：回滚缺失败发布号 / 失败带关联目标 → 400

用法：
  python3 tests/selftest.py [--lifecycle]
环境变量：
  SENDER_URL / RECEIVER_URL   服务地址（默认 http://127.0.0.1:8000 / :8001）
  RN_LIFECYCLE=1              等价于 --lifecycle
  RN_HOOK_*                   生命周期钩子命令（默认 docker compose ...）
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

SENDER = os.environ.get("SENDER_URL", "http://127.0.0.1:8000").rstrip("/")
RECEIVER = os.environ.get("RECEIVER_URL", "http://127.0.0.1:8001").rstrip("/")
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUN = str(int(time.time()))
ENV = "itest"
ENV2 = "itest2"

PASSED, FAILED = [], []


def check(name, cond, extra=""):
    (PASSED if cond else FAILED).append(name)
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + ("" if cond else f"  | {extra}"), flush=True)


def req(method, url, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method,
                               headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw.decode(errors="replace")}
        return e.code, payload
    except urllib.error.URLError as e:
        return 0, {"error": str(e)}


# ---------------- 业务辅助 ----------------

def create(rel, kind="failure", target=None, env=ENV):
    body = {"env": env, "release_no": rel, "kind": kind}
    if target is not None:
        body["target_release_no"] = target
    return req("POST", SENDER + "/api/notifications", body)


def send(nid, simulate=None):
    url = f"{SENDER}/api/notifications/{nid}/send"
    if simulate:
        url += f"?simulate={simulate}"
    return req("POST", url)


def reconcile(nid):
    return req("POST", f"{SENDER}/api/notifications/{nid}/reconcile")


def register(rel, kind="failure", target=None, env=ENV, simulate=None):
    """登记并发送的一条龙快捷方式。"""
    code, n = create(rel, kind, target, env)
    if code not in (200, 201):
        return code, n
    return send(n["id"], simulate)


def receiver_post(rel, kind="failure", target=None, env=ENV, simulate=None):
    body = {"env": env, "release_no": rel, "kind": kind}
    if target is not None:
        body["target_release_no"] = target
    if simulate:
        body["simulate"] = simulate
    return req("POST", RECEIVER + "/api/receipts", body)


def sender_rows(rel, env=ENV):
    _, d = req("GET", SENDER + "/api/notifications")
    return [x for x in d.get("items", []) if x["env"] == env and x["release_no"] == rel]


def receiver_receipt(rel, env=ENV):
    return req("GET", f"{RECEIVER}/api/receipts?env={urllib.parse.quote(env)}&release_no={urllib.parse.quote(rel)}")


def all_receiver_receipts():
    _, d = req("GET", RECEIVER + "/api/receipts")
    return d.get("items", [])


def cases(env=ENV):
    _, d = req("GET", f"{RECEIVER}/api/cases?env={urllib.parse.quote(env)}")
    return d


def case_of(rel, env=ENV):
    for c in cases(env).get("items", []):
        if c["release_no"] == rel:
            return c
    return None


def orphans(env=ENV):
    return [o for o in cases(env).get("orphan_rollbacks", []) if o["env"] == env]


def hook(env_var, default_cmd):
    cmd = os.environ.get(env_var, default_cmd)
    print(f"  >> 钩子: {cmd}", flush=True)
    r = subprocess.run(cmd, shell=True, cwd=PROJECT_ROOT,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if r.returncode != 0:
        print(f"  !! 钩子返回码 {r.returncode}", flush=True)


def wait_up(base, tries=60):
    for _ in range(tries):
        code, _ = req("GET", base + "/api/health", timeout=3)
        if code == 200:
            return True
        time.sleep(0.5)
    return False


def key(tag):
    return f"R{RUN}-{tag}"


# ---------------- 场景 ----------------

def r1_failure_basic():
    k = key("F1")
    code, n = register(k, "failure")
    check("R1 失败发布发送后已确认且有回执号",
          code == 200 and n.get("status") == "ACKED" and bool(n.get("receipt_id")), f"{n}")
    c = case_of(k)
    check("R1 案件为待回滚且未结案", c and c["status"] == "PENDING_ROLLBACK" and c["closed"] is False, f"{c}")
    check("R1 案件关联回滚数为 0", c and c["rollback_count"] == 0)


def r2_ordered_pair():
    f, rb = key("F2"), key("RB2")
    code, n1 = register(f, "failure")
    check("R2 失败发布已确认", n1.get("status") == "ACKED", f"{n1}")
    code, n2 = register(rb, "rollback", target=f)
    check("R2 回滚通知已确认", n2.get("status") == "ACKED", f"{n2}")
    c = case_of(f)
    check("R2 两份回执到齐且回滚唯一 → 已回滚结案",
          c and c["status"] == "ROLLED_BACK" and c["closed"] is True, f"{c}")
    check("R2 关联回执齐全（失败# + 回滚# + 回滚发布号）",
          c and c["failure_receipt"]["id"] == n1["receipt_id"]
          and len(c["rollback_receipts"]) == 1
          and c["rollback_receipts"][0]["id"] == n2["receipt_id"]
          and c["rollback_receipts"][0]["release_no"] == rb, f"{c}")


def r3_out_of_order():
    f, rb = key("F3"), key("RB3")
    code, n = register(rb, "rollback", target=f)
    check("R3 回滚先入账已确认（失败尚不存在）", n.get("status") == "ACKED", f"{n}")
    check("R3 回滚暂时列为待关联回滚", any(o["release_no"] == rb for o in orphans()), f"{orphans()}")
    register(f, "failure")
    c = case_of(f)
    check("R3 失败到账后自动归位 → 已回滚结案", c and c["status"] == "ROLLED_BACK", f"{c}")
    check("R3 待关联列表中该回滚已消失", not any(o["release_no"] == rb for o in orphans()))


def r4_dedup():
    f, rb = key("F4"), key("RB4")
    register(f, "failure")
    register(rb, "rollback", target=f)
    code, n = create(f, "failure")
    check("R4 失败同内容重复登记被幂等去重", code == 200 and n.get("deduplicated") is True, f"code={code}")
    code, n = create(rb, "rollback", target=f)
    check("R4 回滚同内容重复登记被幂等去重", code == 200 and n.get("deduplicated") is True, f"code={code}")
    code, d = receiver_post(rb, "rollback", target=f)
    check("R4 接收端直连同内容重试去重", code == 200 and d.get("deduplicated") is True, f"code={code}")
    check("R4 发送端各仅一条", len(sender_rows(f)) == 1 and len(sender_rows(rb)) == 1)
    rcpt = [r for r in all_receiver_receipts() if r["release_no"] in (f, rb)]
    check("R4 接收端各仅一条", len(rcpt) == 2, f"{rcpt}")
    check("R4 案件仍为已回滚且仅一个回滚", case_of(f)["rollback_count"] == 1)


def r5_retarget_conflict():
    rb, fa, fb = key("RB5"), key("F5a"), key("F5b")
    register(rb, "rollback", target=fa)
    code, n = create(rb, "rollback", target=fb)
    check("R5 同键更换关联目标 → 发送端 409", code == 409, f"code={code} {n}")
    rows = sender_rows(rb)
    check("R5 发送端原通知未被篡改", len(rows) == 1 and rows[0]["target_release_no"] == fa, f"{rows}")
    code, d = receiver_post(rb, "rollback", target=fb)
    check("R5 接收端直连同键不同目标 → 409", code == 409, f"code={code}")
    code, rcpt = receiver_receipt(rb)
    check("R5 接收端原回执保留且目标未变",
          code == 200 and rcpt["target_release_no"] == fa, f"{rcpt}")


def r6_multiple_rollback_conflict():
    f = key("F6")
    register(f, "failure")
    rbs = [key(f"RB6{i}") for i in ("a", "b")]
    ids = []
    for rb in rbs:
        code, n = register(rb, "rollback", target=f)
        check(f"R6 回滚 {rb} 正常入账", n.get("status") == "ACKED", f"{n}")
        ids.append(n.get("receipt_id"))
    c = case_of(f)
    check("R6 不同回滚指向同一失败 → 关联冲突且不结案",
          c["status"] == "CONFLICT" and c["closed"] is False, f"{c}")
    check("R6 两条回滚回执均保留不丢",
          c["rollback_count"] == 2 and {r["id"] for r in c["rollback_receipts"]} == set(ids), f"{c}")
    # 其中一条同内容重试不应新增、不应改变冲突事实
    receiver_post(rbs[0], "rollback", target=f)
    c2 = case_of(f)
    check("R6 冲突后重试仍为冲突且仍为两条", c2["status"] == "CONFLICT" and c2["rollback_count"] == 2)
    check("R6 原始回执台账一条未丢",
          len([r for r in all_receiver_receipts() if r["release_no"] in rbs]) == 2)


def r7_timeout():
    f = key("F7")
    register(f, "failure")
    c0 = case_of(f)
    timeout_s = c0["timeout_seconds"]
    check("R7 超时阈值为正数（测试环境通常调小）", timeout_s > 0, f"{timeout_s}")
    time.sleep(timeout_s + 0.5)
    c = case_of(f)
    check("R7 失败入账超时无回滚 → 超时", c["status"] == "TIMEOUT" and c["overdue"] is True, f"{c}")
    rb = key("RB7")
    register(rb, "rollback", target=f)
    c2 = case_of(f)
    check("R7 迟到回滚后 → 已回滚结案", c2["status"] == "ROLLED_BACK" and c2["closed"] is True, f"{c2}")
    check("R7 迟到回滚标记 SLA 突破", c2["sla_breached"] is True, f"{c2}")


def r8_lost_response():
    f, rb = key("F8"), key("RB8")
    code, n = register(f, "failure", simulate="lose_response")
    check("R8 失败通知丢回执 → 待核而非成功", n.get("status") == "UNCERTAIN", f"{n}")
    code, rcpt = receiver_receipt(f)
    check("R8 接收端其实已记账", code == 200, f"{rcpt}")
    code, n2 = reconcile(sender_rows(f)[0]["id"])
    check("R8 核对后凭回执确认", n2.get("status") == "ACKED", f"{n2}")
    code, n = register(rb, "rollback", target=f, simulate="lose_response")
    check("R8 回滚通知丢回执 → 待核", n.get("status") == "UNCERTAIN", f"{n}")
    code, n2 = reconcile(sender_rows(rb)[0]["id"])
    check("R8 回滚核对确认后案件结案",
          n2.get("status") == "ACKED" and case_of(f)["status"] == "ROLLED_BACK", f"{n2}")


def r9_slow():
    f = key("F9")
    code, n = register(f, "failure", simulate="slow")
    check("R9 慢回执超时 → 待核", n.get("status") == "UNCERTAIN", f"{n}")
    code, n2 = reconcile(sender_rows(f)[0]["id"])
    check("R9 核对后确认", n2.get("status") == "ACKED", f"{n2}")


def r10_receiver_down_and_restart():
    f = key("F10")
    hook("RN_HOOK_STOP_RECEIVER", "docker compose stop receiver")
    time.sleep(1)
    code, n = create(f, "failure")
    check("R10 接收端停机时本地可登记", code in (200, 201), f"code={code} {n}")
    nid = n["id"]
    code, n2 = send(nid)
    check("R10 不可达 → 待核而非成功", n2.get("status") == "UNCERTAIN", f"{n2}")
    code, n3 = reconcile(nid)
    check("R10 不可达时核对保持待核（不虚报结案）", n3.get("status") == "UNCERTAIN", f"{n3}")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("R10 发送端重启后恢复服务", False)
        return
    time.sleep(4)
    rows = sender_rows(f)
    check("R10 重启后待核持久（未丢未虚报）", bool(rows) and rows[0]["status"] == "UNCERTAIN", f"{rows}")
    hook("RN_HOOK_START_RECEIVER", "docker compose start receiver")
    if not wait_up(RECEIVER):
        check("R10 接收端恢复", False)
        return
    code, n4 = reconcile(nid)
    check("R10 恢复后核对判定未送达（回退待发送，旧通知可投递）",
          n4.get("status") == "PENDING", f"{n4}")
    code, n5 = send(nid)
    check("R10 安全重发后确认且接收端仅一条",
          n5.get("status") == "ACKED" and len([r for r in all_receiver_receipts() if r["release_no"] == f]) == 1,
          f"{n5}")


def r11_auto_reconcile_after_restart():
    f = key("F11")
    code, n = register(f, "failure", simulate="lose_response")
    check("R11 重启前为待核", n.get("status") == "UNCERTAIN", f"{n}")
    hook("RN_HOOK_RESTART_SENDER", "docker compose restart sender")
    if not wait_up(SENDER):
        check("R11 发送端重启后恢复服务", False)
        return
    final = None
    for _ in range(20):
        rows = sender_rows(f)
        if rows and rows[0]["status"] == "ACKED":
            final = rows[0]
            break
        time.sleep(0.5)
    check("R11 重启后自动凭接收端回执结案", final is not None, f"{sender_rows(f)}")


def r12_receiver_restart_view_consistent():
    before = {r["id"]: r for r in all_receiver_receipts()}
    cb = cases(ENV)
    hook("RN_HOOK_RESTART_RECEIVER", "docker compose restart receiver")
    if not wait_up(RECEIVER):
        check("R12 接收端重启后恢复服务", False)
        return
    after = {r["id"]: r for r in all_receiver_receipts()}
    check("R12 重启后原始回执逐条一致", before == after, f"{len(before)} vs {len(after)}")
    ca = cases(ENV)
    def simplify(d):
        return [(c["release_no"], c["status"], c["closed"],
                 sorted(r["id"] for r in c["rollback_receipts"])) for c in d.get("items", [])]
    check("R12 重启后案件视图与已提交回执一致", simplify(cb) == simplify(ca),
          f"{simplify(cb)} vs {simplify(ca)}")


def r13_concurrent_same():
    f = key("F13")
    results = []

    def worker():
        try:
            c1, n1 = create(f, "failure")
            c2, n2 = send(n1["id"])
            results.append((c1, c2, n2.get("status")))
        except Exception as e:  # noqa: BLE001
            results.append(("EXC", str(e), None))

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("R13 并发同内容无线程异常", all(r[0] != "EXC" for r in results), f"{results}")
    check("R13 发送端仅一条", len(sender_rows(f)) == 1, f"{sender_rows(f)}")
    check("R13 接收端仅一条",
          len([r for r in all_receiver_receipts() if r["release_no"] == f]) == 1)
    check("R13 最终已确认", sender_rows(f)[0]["status"] == "ACKED", f"{sender_rows(f)}")


def r14_concurrent_rollbacks():
    f = key("F14")
    register(f, "failure")
    rbs = [key(f"RB14{i}") for i in range(4)]
    errors = []

    def worker(rb):
        try:
            code, n = register(rb, "rollback", target=f)
            if n.get("status") != "ACKED":
                errors.append((rb, code, n))
        except Exception as e:  # noqa: BLE001
            errors.append((rb, "EXC", str(e)))

    threads = [threading.Thread(target=worker, args=(rb,)) for rb in rbs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("R14 并发不同回滚全部入账无异常", not errors, f"{errors}")
    c = case_of(f)
    check("R14 4 条回滚全保留且案件冲突不结案",
          c["status"] == "CONFLICT" and c["rollback_count"] == 4 and c["closed"] is False, f"{c}")
    check("R14 原始回执 4 条一条不丢",
          len([r for r in all_receiver_receipts() if r["release_no"] in rbs]) == 4)


def r15_env_isolation():
    f1, rb1 = key("F15"), key("RB15-cross")
    register(f1, "failure", env=ENV)
    # 回滚在 ENV2，却指向 ENV 的失败：跨环境不得关联
    register(rb1, "rollback", target=f1, env=ENV2)
    c1 = case_of(f1, env=ENV)
    check("R15 跨环境回滚不关联：原案件仍待回滚",
          c1["status"] == "PENDING_ROLLBACK" and c1["rollback_count"] == 0, f"{c1}")
    c2 = cases(ENV2)
    check("R15 跨环境回滚留在 ENV2 的待关联列表",
          any(o["release_no"] == rb1 and o["target_release_no"] == f1 for o in c2.get("orphan_rollbacks", [])),
          f"{c2}")
    # 同环境补齐后正常结案
    rb2 = key("RB15-same")
    register(rb2, "rollback", target=f1, env=ENV)
    check("R15 同环境回滚到账后结案", case_of(f1)["status"] == "ROLLED_BACK")


def r16_validation():
    rb = key("RB16")
    code, n = create(rb, "rollback", target=None)
    check("R16 发送端回滚缺失败发布号 → 400", code == 400, f"code={code} {n}")
    code, d = receiver_post(rb, "rollback", target=None)
    check("R16 接收端回滚缺失败发布号 → 400", code == 400, f"code={code}")
    f = key("F16")
    code, n = create(f, "failure", target=key("X"))
    check("R16 发送端失败通知携带关联目标 → 400", code == 400, f"code={code} {n}")
    code, d = receiver_post(f, "failure", target=key("X"))
    check("R16 接收端失败通知携带关联目标 → 400", code == 400, f"code={code}")


def main():
    lifecycle = "--lifecycle" in sys.argv or os.environ.get("RN_LIFECYCLE") == "1"
    print(f"发送端 {SENDER}  接收端 {RECEIVER}  lifecycle={lifecycle}", flush=True)
    if not wait_up(SENDER) or not wait_up(RECEIVER):
        print("服务未就绪，请先启动两端。")
        sys.exit(2)

    r1_failure_basic()
    r2_ordered_pair()
    r3_out_of_order()
    r4_dedup()
    r5_retarget_conflict()
    r6_multiple_rollback_conflict()
    r7_timeout()
    r8_lost_response()
    r9_slow()
    r13_concurrent_same()
    r14_concurrent_rollbacks()
    r15_env_isolation()
    r16_validation()
    if lifecycle:
        r10_receiver_down_and_restart()
        r11_auto_reconcile_after_restart()
        r12_receiver_restart_view_consistent()

    print(f"\n通过 {len(PASSED)} 项，失败 {len(FAILED)} 项")
    if FAILED:
        print("失败项：")
        for name in FAILED:
            print(f"  - {name}")
        sys.exit(1)


if __name__ == "__main__":
    main()
