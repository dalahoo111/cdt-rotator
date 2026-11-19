import os, sys, json, time, importlib.util, tempfile, shutil
from datetime import datetime, timedelta, timezone

B = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
d = tempfile.mkdtemp()
shutil.copy(f"{B}/config.example.json", f"{d}/config.json")
open(f"{d}/creds.env","w").write("AK_A=a\nSK_A=a\nINSTANCE_A=i-A\nAK_B=b\nSK_B=b\nINSTANCE_B=i-B\nREGION=cn-hongkong\nTG_TOKEN=t\nTG_CHAT_ID=1\nCF_TOKEN_DNS=x\n")
os.environ.update(CDT_DRY_RUN="1", ALIYUN_ROTATION_CONFIG=f"{d}/config.json", ALIYUN_ROTATION_CREDS=f"{d}/creds.env",
                  ALIYUN_ROTATION_STATE=f"{d}/state.json", ALIYUN_ROTATION_LOG=f"{d}/log")
spec = importlib.util.spec_from_file_location("rot", f"{B}/aliyun-rotation.py")
M = importlib.util.module_from_spec(spec); spec.loader.exec_module(M)

CST = M.CST
clock = [datetime(2026,11,20,10,0,tzinfo=CST)]
class FakeDT(datetime):
    @classmethod
    def now(cls, tz=None): return clock[0]
M.datetime = FakeDT
real_sleep = time.sleep
M.time.sleep = lambda s: real_sleep(0.01)
M.SHIFT_TIMEOUT = 0.3
M.SHIFT_OVERLAP_WINDOW = 0
tgs = []; M.send_tg_message = lambda t, c, text: tgs.append(text)
shifts = []
orig_do = M.do_shift
def spy(creds, state, new, reason="scheduled", detail=""):
    shifts.append((new, reason)); return orig_do(creds, state, new, reason, detail)
M.do_shift = spy
traffic = {2: 10.0, 4: 10.0}
M.get_traffic_from_cdt_monitor = lambda i: (traffic[i], "x")

creds = M.load_credentials()
F = M._FAKE_ECS
def reset(a="Running", b="Stopped"):
    F.clear()
    F["i-A"] = {"Status": a, "ip": "203.0.113.10", "recycling": False, "start_fails": False}
    F["i-B"] = {"Status": b, "ip": "203.0.113.20", "recycling": False, "start_fails": False}
    traffic.update({2: 10.0, 4: 10.0}); tgs.clear(); shifts.clear()
    if os.path.exists(M.STATE_FILE): os.remove(M.STATE_FILE)
    return M.load_state()
def at(h, m=0, day=20): clock[0] = datetime(2026,11,day,h,m,tzinfo=CST)
def st(): return F["i-A"]["Status"], F["i-B"]["Status"]
ok = []
def check(name, cond):
    ok.append(cond); print(("PASS" if cond else "FAIL"), name)

# 0 schedule
at(6,29); check("06:29 属于 B(昨天夜班)", M.get_current_shift() == "B")
at(6,30); check("06:30 属于 A", M.get_current_shift() == "A")
at(18,30); check("18:30 属于 B", M.get_current_shift() == "B")
at(10); check("next_boundary=18:30", M.next_boundary().hour == 18 and M.next_boundary().minute == 30)
at(20); check("next_boundary 次日06:30", M.next_boundary().day == 21 and M.next_boundary().hour == 6)

# 1 旧版 state.json 兼容 + startup
at(10); state = reset()
json.dump({"current_shift":"A","last_shift_change":"x","notified_recovery":{"A":False,"B":False},"daily_report_sent":False,"last_daily_report_date":None}, open(M.STATE_FILE,"w"))
state = M.load_state()
check("旧 state 补齐新字段", state["tripped"] == {"A":False,"B":False} and state["override"] is None)
M.startup_sync(creds, state); check("startup: A运行 B停", st() == ("Running","Stopped"))

# 2 定时换班 A->B
at(18,31); M.loop_once(creds, state)
check("定时换班 A→B, A停B开", st() == ("Stopped","Running") and state["current_shift"] == "B" and shifts == [("B","scheduled")])
check("DDNS 指向 B", M._FAKE_CF["rec"]["content"] == "203.0.113.20")
check("定时换班不推 TG", tgs == [])

# 3 流量故障转移不抖动
at(10); state = reset(); M.startup_sync(creds, state); shifts.clear()
traffic[2] = 200.0
M.loop_once(creds, state)
check("A超限→转移B, tripped[A]", state["tripped"]["A"] and state["current_shift"] == "B" and st() == ("Stopped","Running"))
n = len(shifts)
for _ in range(4): at(10, 5 + _); M.loop_once(creds, state)
check("转移后 4 轮无抖动(无新换班)", len(shifts) == n and st() == ("Stopped","Running"))
check("故障转移推了 TG", sum("故障转移" in t for t in tgs) == 1)

# 4 流量回落自动恢复(A 在班次内)
traffic[2] = 50.0; tgs.clear()
M.loop_once(creds, state)
check("A流量回落→清除tripped并切回A", not state["tripped"]["A"] and state["current_shift"] == "A" and st() == ("Running","Stopped"))
check("回落有恢复通知", any("流量回落" in t for t in tgs))

# 5 次日班次边界: A 仍超限则不切回 A
at(10); state = reset(); M.startup_sync(creds, state)
traffic[2] = 200.0; M.loop_once(creds, state)       # 转移到 B
at(6,31,day=21); M.loop_once(creds, state)          # A 的班次到了，但 A 仍超限
check("班次到A但A超限→仍留B", state["current_shift"] == "B" and st() == ("Stopped","Running"))

# 6 全局熔断
at(10); state = reset(); M.startup_sync(creds, state); shifts.clear()
traffic.update({2: 200.0, 4: 200.0}); M.loop_once(creds, state)
check("双超限→熔断,两台都停", st() == ("Stopped","Stopped") and all(state["tripped"].values()))
tgs.clear()
for _ in range(3): at(10, 10+_); M.loop_once(creds, state)
check("熔断后不被拉起、不重复告警", st() == ("Stopped","Stopped") and tgs == [])
traffic[4] = 20.0; tgs.clear(); at(10,30); M.loop_once(creds, state)
check("一台回落(B)→只清B;A仍tripped→改由B当班", not state["tripped"]["B"] and state["tripped"]["A"] and st() == ("Stopped","Running"))
traffic[2] = 20.0; at(10,35); M.loop_once(creds, state)
check("A也回落→回到A当班", not any(state["tripped"].values()) and st() == ("Running","Stopped"))

# 7 连续拉起失败 → 转移
at(10); state = reset(); M.startup_sync(creds, state); shifts.clear(); tgs.clear()
F["i-A"]["Status"] = "Stopped"; F["i-A"]["start_fails"] = True   # 被抢占且起不来
M.loop_once(creds, state); check("第1次失败: 仍是A, 告警1条", state["fail_count"]["A"] == 1 and state["current_shift"] == "A" and len(tgs) == 1)
M.loop_once(creds, state); check("第2次失败: 不再刷告警", state["fail_count"]["A"] == 2 and len(tgs) == 1)
M.loop_once(creds, state)
check("第3次失败→转移B(override)", state["current_shift"] == "B" and state["override"]["shift"] == "B" and F["i-B"]["Status"] == "Running")
for _ in range(3): at(10, 20+_); M.loop_once(creds, state)
check("转移后无抖动", state["current_shift"] == "B" and shifts.count(("B","failover")) == 1)
F["i-A"]["start_fails"] = False
at(18,31); M.loop_once(creds, state)
check("越过边界override失效, 按时间表走(B班)", state["current_shift"] == "B")
at(6,31,day=21); M.loop_once(creds, state)
check("次日A班次, A可用→切回A", state["current_shift"] == "A" and F["i-A"]["Status"] == "Running")

# 8 备选也超限时, 拉起失败不转移
at(10); state = reset(); M.startup_sync(creds, state); tgs.clear()
state["tripped"]["B"] = True; traffic[4] = 200.0; F["i-A"]["Status"] = "Stopped"; F["i-A"]["start_fails"] = True
for _ in range(3): M.loop_once(creds, state)
check("备选tripped→不转移,告警说明", state["current_shift"] == "A" and any("无法转移" in t for t in tgs))

# 9 IP 以 API 为准
at(10); state = reset(); F["i-A"]["ip"] = "1.2.3.4"
a = M.resolve_ip(creds, M.get_account_config("A", creds))
check("API 返回的 IP 覆盖 config", a["ip"] == "1.2.3.4")
F["i-A"]["ip"] = ""
a = M.resolve_ip(creds, M.get_account_config("A", creds))
check("API 无 IP 时回退 config", a["ip"] == "203.0.113.10")

print(f"\n{sum(ok)}/{len(ok)} passed"); shutil.rmtree(d)
sys.exit(0 if all(ok) else 1)
