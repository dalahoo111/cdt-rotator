#!/usr/bin/env python3
"""
阿里云 CDT 抢占式 ECS 自动轮换保活脚本
运行在一台常驻控制机上（不在被轮换的实例里），通过阿里云 OpenAPI 远程控制两台抢占式实例。

配置分两处：
  - 密钥/Token：/root/.config/aliyun-rotation/credentials.env
  - 其余（账号名、IP、班次、阈值、DDNS、端口、间隔）：/root/.config/aliyun-rotation/config.json
    （环境变量 ALIYUN_ROTATION_CONFIG 可改路径）

核心逻辑：
1. 按 config.json 的 schedule 轮换当班账号。
2. 流量保护：每台单独阈值，超限标记 tripped 并故障转移；双台都超限则全局熔断。
   流量回落到阈值以下（月初重置/调高阈值）自动清除标记并恢复。
3. 抢占恢复：当班实例被回收(Stopped)自动拉起；连续 N 次拉起失败则故障转移到备选，
   直到下一个班次边界。
4. 换班前验证：新当班 Running 后还要验证前端端口可连，否则中止换班。
5. TG 通知：只在异常时推送，例行成功只写日志。

本地演练：CDT_DRY_RUN=1 时阿里云/Cloudflare/TG/心跳全部走内存桩，不碰真实账号。
"""

import os, sys, json, time, socket, hashlib, hmac, base64, html, urllib.request, urllib.parse, logging
from datetime import datetime, timezone, timedelta

DRY_RUN = os.environ.get("CDT_DRY_RUN") == "1"

# ─── 配置 ────────────────────────────────────────────────────────────────────────────────────────────

CRED_FILE = os.environ.get("ALIYUN_ROTATION_CREDS", "/root/.config/aliyun-rotation/credentials.env")
CONFIG_FILE = os.environ.get("ALIYUN_ROTATION_CONFIG", "/root/.config/aliyun-rotation/config.json")
STATE_FILE = os.environ.get("ALIYUN_ROTATION_STATE", "/var/lib/aliyun-rotation/state.json")
LOG_FILE = os.environ.get("ALIYUN_ROTATION_LOG", "/var/log/aliyun-rotation.log")
CST = timezone(timedelta(hours=8))


def load_config(path=None):
    path = path or CONFIG_FILE
    try:
        with open(path, "r", encoding="utf-8") as f:
            cfg = json.load(f)
    except FileNotFoundError:
        sys.exit(f"config not found: {path}")
    except json.JSONDecodeError as e:
        sys.exit(f"config invalid JSON: {path}: {e}")
    for key in ("accounts", "schedule", "ddns"):
        if key not in cfg:
            sys.exit(f"config missing '{key}': {path}")
    return cfg


CONFIG = load_config()
ACCOUNTS = CONFIG["accounts"]
DDNS_NAME = CONFIG["ddns"]["name"]
DDNS_ZONE_ID = CONFIG["ddns"]["zone_id"]
DDNS_TTL = CONFIG["ddns"].get("ttl", 60)
HEALTH_PORTS = tuple(CONFIG.get("health_ports", [8445]))
POLL_INTERVAL = CONFIG.get("poll_interval", 300)
SHIFT_TIMEOUT = CONFIG.get("shift_timeout", 600)
# DDNS 切换后新旧前端重叠窗口，必须覆盖 DNS TTL 与客户端缓存传播
SHIFT_OVERLAP_WINDOW = CONFIG.get("overlap_window", 300)
RECOVERY_FAILOVER_AFTER = CONFIG.get("recovery_failover_after", 3)
UPTIME_PUSH_URL = CONFIG.get("uptime_push_url", "")
CDT_DB = CONFIG.get("cdt_monitor_db", "/opt/cdt-monitor/data/data.sqlite")


def _parse_hm(s):
    h, m = s.split(":")
    return int(h) * 60 + int(m)


# 按起始时间排序的班次表：[(分钟数, 账号key)]
SCHEDULE = sorted((_parse_hm(e["start"]), e["account"]) for e in CONFIG["schedule"])
for _, _k in SCHEDULE:
    if _k not in ACCOUNTS:
        sys.exit(f"schedule references unknown account: {_k}")
if len(ACCOUNTS) != 2:
    sys.exit("this script manages exactly two accounts")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()]
)
log = logging.getLogger("aliyun-rotation")


# ─── 凭据加载 ───────────────────────────────────────────────────────────────────────────────────────────────

def load_credentials():
    creds = {}
    with open(CRED_FILE, 'r') as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith('#') and '=' in line:
                k, v = line.split('=', 1)
                creds[k.strip()] = v.strip()
    return creds


# ─── Cloudflare DDNS ──────────────────────────────────────────────────────────────────────────────────────

_FAKE_CF = {}  # DRY_RUN：内存里的 DNS 记录


def cloudflare_api(creds, path, method="GET", payload=None):
    """调用 Cloudflare DNS API；日志只记录路径和结果，不记录 Token。"""
    if DRY_RUN:
        rec = _FAKE_CF.setdefault("rec", {"id": "rec1", "type": "A", "name": DDNS_NAME,
                                          "content": "0.0.0.0", "ttl": DDNS_TTL, "proxied": False})
        if method == "PUT":
            rec.update(payload)
            return {"success": True, "result": dict(rec)}
        if path.endswith("rec1"):
            return {"success": True, "result": dict(rec)}
        return {"success": True, "result": [dict(rec)]}
    token = creds.get("CF_TOKEN_DNS", "")
    if not token:
        raise RuntimeError("CF_TOKEN_DNS is not configured")
    url = "https://api.cloudflare.com/client/v4" + path
    headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
    }
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, headers=headers, method=method, data=data)
    log.info("Cloudflare API request: %s %s", method, path)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            result = json.loads(resp.read().decode())
        log.info("Cloudflare API response: %s %s success=%s", method, path, result.get("success"))
        return result
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        log.error("Cloudflare API HTTP error: %s %s status=%s body=%s", method, path, e.code, body[:500])
        raise
    except Exception as e:
        log.error("Cloudflare API exception: %s %s error=%s", method, path, e)
        raise


def sync_ddns(creds, target_ip, reason):
    """原子化同步 DDNS 记录，并回读确认实际记录。"""
    if not target_ip:
        raise RuntimeError("DDNS target IP is empty")
    query = urllib.parse.urlencode({"type": "A", "name": DDNS_NAME, "per_page": 100})
    result = cloudflare_api(creds, f"/zones/{DDNS_ZONE_ID}/dns_records?{query}")
    if not result.get("success"):
        raise RuntimeError(f"Cloudflare list failed: {result.get('errors')}")
    records = result.get("result", [])
    if len(records) != 1:
        raise RuntimeError(f"expected exactly one A record for {DDNS_NAME}, got {len(records)}")
    record = records[0]
    if record.get("type") != "A" or record.get("name") != DDNS_NAME:
        raise RuntimeError(f"unexpected DDNS record shape: {record.get('type')} {record.get('name')}")
    if record.get("proxied"):
        raise RuntimeError("DDNS record must remain DNS-only (proxied=false)")

    payload = {"type": "A", "name": DDNS_NAME, "content": target_ip,
               "ttl": DDNS_TTL, "proxied": False}
    if record.get("content") != target_ip or record.get("ttl") != DDNS_TTL:
        cloudflare_api(creds, f"/zones/{DDNS_ZONE_ID}/dns_records/{record['id']}", "PUT", payload)
    else:
        log.info("Cloudflare DDNS already current: %s -> %s", DDNS_NAME, target_ip)

    verified = cloudflare_api(creds, f"/zones/{DDNS_ZONE_ID}/dns_records/{record['id']}")
    if not verified.get("success"):
        raise RuntimeError(f"Cloudflare readback failed: {verified.get('errors')}")
    actual = verified.get("result", {})
    if (actual.get("type"), actual.get("name"), actual.get("content"), actual.get("proxied")) != ("A", DDNS_NAME, target_ip, False):
        raise RuntimeError(f"DDNS readback mismatch: {actual}")
    log.info("DDNS sync confirmed: reason=%s %s -> %s ttl=%s proxied=%s",
             reason, DDNS_NAME, actual.get("content"), actual.get("ttl"), actual.get("proxied"))
    return {"name": DDNS_NAME, "ip": actual.get("content"), "ttl": actual.get("ttl"), "proxied": actual.get("proxied"), "reason": reason}


# ─── 阿里云 OpenAPI ─────────────────────────────────────────────────────────────────────────────────────────

_FAKE_ECS = {}  # DRY_RUN：instance_id -> {"Status","ip","recycling","start_fails"}


def _fake_ecs(action, params):
    if "InstanceId" in params:
        iid = params["InstanceId"]
    else:
        iid = json.loads(params["InstanceIds"])[0]
    inst = _FAKE_ECS.setdefault(iid, {"Status": "Stopped", "ip": "", "recycling": False, "start_fails": False})
    if action == "DescribeInstances":
        item = {"InstanceId": iid, "Status": inst["Status"],
                "OperationLocks": {"LockReason": [{"LockReason": "Recycling"}] if inst["recycling"] else []}}
        if inst["ip"]:
            item["PublicIpAddress"] = {"IpAddress": [inst["ip"]]}
        return {"Instances": {"Instance": [item]}}
    if action == "StartInstance":
        if not inst["start_fails"]:
            inst["Status"] = "Running"
        return {"RequestId": "fake"}
    if action == "StopInstance":
        inst["Status"] = "Stopped"
        return {"RequestId": "fake"}
    return {"error": f"unsupported fake action {action}"}


def call_aliyun_api(ak, sk, region, action, params=None):
    """调用阿里云 ECS OpenAPI (RPC 签名 v1)"""
    if params is None:
        params = {}
    if DRY_RUN:
        return _fake_ecs(action, params)
    params['Action'] = action
    params['RegionId'] = region
    params['Format'] = 'JSON'
    params['Version'] = '2014-05-26'
    params['AccessKeyId'] = ak
    params['SignatureMethod'] = 'HMAC-SHA1'
    params['Timestamp'] = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    params['SignatureVersion'] = '1.0'
    params['SignatureNonce'] = str(int(time.time() * 1000))

    sorted_params = sorted(params.items())
    canonical = urllib.parse.urlencode(sorted_params, quote_via=urllib.parse.quote)
    canonical_encoded = urllib.parse.quote(canonical, safe='')
    string_to_sign = 'GET&%2F&' + canonical_encoded
    signing_key = sk + '&'
    signature = base64.b64encode(
        hmac.new(signing_key.encode(), string_to_sign.encode(), hashlib.sha1).digest()
    ).decode()

    params['Signature'] = signature
    url = f'https://ecs.{region}.aliyuncs.com/?' + urllib.parse.urlencode(params)

    req = urllib.request.Request(url)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        log.error(f"Aliyun API error: {action} HTTP {e.code}: {body[:200]}")
        return json.loads(body) if body.startswith('{') else {"error": body}
    except Exception as e:
        log.error(f"Aliyun API exception: {action}: {e}")
        return {"error": str(e)}


def _describe(ak, sk, region, instance_id):
    """DescribeInstances，返回单个实例 dict；失败返回 None，不存在返回 {}。"""
    result = call_aliyun_api(ak, sk, region, 'DescribeInstances', {
        'InstanceIds': json.dumps([instance_id])
    })
    if not isinstance(result, dict) or result.get("error") or result.get("Code"):
        log.warning(f"instance status unreadable {instance_id}: {str(result)[:180]}")
        return None
    instances = result.get('Instances', {}).get('Instance', [])
    return instances[0] if instances else {}


def get_instance_status(ak, sk, region, instance_id):
    """获取实例状态，返回 (status, is_recycling)"""
    inst = _describe(ak, sk, region, instance_id)
    if inst is None:
        return "ApiError", False
    if not inst:
        return "NotFound", False
    status = inst.get('Status', 'Unknown')
    locks = inst.get('OperationLocks', {}).get('LockReason', [])
    is_recycling = any(l.get('LockReason') == 'Recycling' for l in locks)
    return status, is_recycling


def resolve_ip(creds, acct):
    """从 API 读实例当前公网 IP（弹性 IP 优先），读到就覆盖 acct['ip']，读不到沿用 config.json 的值。"""
    inst = _describe(acct['ak'], acct['sk'], creds['REGION'], acct['instance'])
    if not inst:
        return acct
    ip = (inst.get('EipAddress') or {}).get('IpAddress') or ""
    if not ip:
        ips = (inst.get('PublicIpAddress') or {}).get('IpAddress') or []
        ip = ips[0] if ips else ""
    if ip and ip != acct['ip']:
        log.warning("%s public IP from API (%s) differs from config (%s); using API value",
                    acct['name'], ip, acct['ip'])
        acct['ip'] = ip
    return acct


def start_instance(ak, sk, region, instance_id):
    """启动实例"""
    return call_aliyun_api(ak, sk, region, 'StartInstance', {'InstanceId': instance_id})


def stop_instance_charging(ak, sk, region, instance_id):
    """节省停机模式停止实例"""
    return call_aliyun_api(ak, sk, region, 'StopInstance', {
        'InstanceId': instance_id,
        'StoppedMode': 'StopCharging'
    })


# 心跳节流器：避免轮询循环每 10s 就推一次，把 Kuma 心跳表刷爆
_last_hb = [0.0]


def wait_for_status(ak, sk, region, instance_id, target_status, timeout=None):
    """等待实例达到目标状态（分片上报心跳，避免 Kuma 误报 DOWN）"""
    if timeout is None:
        timeout = SHIFT_TIMEOUT
    start = time.time()
    _last_hb[0] = start
    while time.time() - start < timeout:
        status, _ = get_instance_status(ak, sk, region, instance_id)
        if status == target_status:
            return True
        if time.time() - _last_hb[0] >= 60:
            push_heartbeat("up", f"wait {target_status} {instance_id}")
            _last_hb[0] = time.time()
        time.sleep(10)
    return False


# ─── CDT 流量查询 ────────────────────────────────────────────────────────────────────────────────────────────

def get_traffic_from_cdt_monitor(account_id):
    """从 CDT-Monitor 读取指定账户的已用流量 (GB)"""
    try:
        import sqlite3
        db = sqlite3.connect(CDT_DB, timeout=5)
        db.row_factory = sqlite3.Row
        row = db.execute("SELECT traffic_used, remark FROM accounts WHERE id=? AND deleted_at=0", (account_id,)).fetchone()
        db.close()
        if row and row['traffic_used'] is not None:
            return row['traffic_used'], row['remark']
        log.warning(f"CDT traffic: no record for account {account_id}")
        return None, "unknown"
    except Exception as e:
        log.warning(f"CDT traffic read failed for account {account_id}: {e}")
        return None, "error"


# ─── TG 通知 ────────────────────────────────────────────────────────────────────────────────────────────

def send_tg_message(token, chat_id, text):
    """发送 Telegram 消息"""
    if DRY_RUN:
        log.info("[DRY_RUN TG] %s", text.replace("\n", " | "))
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    data = urllib.parse.urlencode({
        'chat_id': chat_id,
        'text': html.escape(text),
        'parse_mode': 'HTML'
    }).encode()
    req = urllib.request.Request(url, data=data)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            result = json.loads(resp.read().decode())
            if result.get('ok'):
                log.info("TG notification sent")
            else:
                log.error(f"TG send failed: {result}")
    except Exception as e:
        log.error(f"TG send exception: {e}")


def tg(creds, text):
    send_tg_message(creds['TG_TOKEN'], creds['TG_CHAT_ID'], text)


# ─── 状态管理 ────────────────────────────────────────────────────────────────────────────────────────────

def push_heartbeat(status="up", msg="OK"):
    """发送心跳到 Uptime Kuma"""
    if DRY_RUN or not UPTIME_PUSH_URL:
        return
    try:
        url = f"{UPTIME_PUSH_URL}?status={status}&msg={urllib.parse.quote(msg)}&ping="
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req, timeout=10) as resp:
            pass
    except Exception as e:
        log.warning(f"Heartbeat push failed: {e}")


def _sleep_with_heartbeat(total_seconds, msg="OK", chunk=60):
    """分片等待，并在每片结束时上报心跳。

    换班重叠窗口以及 DDNS 回读等阻塞操作会占住主循环。若阻塞期间不上报心跳，
    Uptime Kuma（interval=300s, maxretries=2）会在每个换班时刻误报 DOWN。
    """
    remaining = float(total_seconds)
    while remaining > 0:
        step = min(chunk, remaining)
        time.sleep(step)
        remaining -= step
        push_heartbeat("up", msg)


def check_frontend_health(acct, ports=None, timeout=300, interval=10):
    """验证当班前端端口真正可连（TCP）。

    ports 取自 config.json 的 health_ports。任一端口不通就中止换班、保持旧当班在线并 TG 告警。
    若将来调整入站，必须同步更新 config.json 的 health_ports，否则换班会被永久拦下。

    补上只验 ECS Running 的缺口：Alpine/OpenRC 实例 StopCharging -> Start 后
    机内代理/前端服务可能未被自动拉起，出现"实例 Running 但服务不通"的静默故障。
    """
    if DRY_RUN:
        return True
    ports = HEALTH_PORTS if ports is None else ports
    started = time.time()
    _last_hb[0] = time.time()
    while True:
        bad = []
        for p in ports:
            try:
                with socket.create_connection((acct["ip"], p), timeout=5):
                    pass
            except OSError as e:
                bad.append(f"{p}({e.__class__.__name__})")
        if not bad:
            log.info("Frontend health OK: %s %s ports=%s", acct["name"], acct["ip"], list(ports))
            return True
        if time.time() - started >= timeout:
            log.error("Frontend health FAILED: %s %s unreachable=%s", acct["name"], acct["ip"], bad)
            return False
        if time.time() - _last_hb[0] >= 60:
            push_heartbeat("up", f"health-wait {acct['name']}")
            _last_hb[0] = time.time()
        time.sleep(interval)


def _default_state():
    return {
        "current_shift": None,
        "last_shift_change": None,
        "notified_recovery": {"A": False, "B": False},
        # 流量超限标记：True 表示该账号因流量被停用，直到流量回落到阈值以下
        "tripped": {"A": False, "B": False},
        # 当班被抢占后连续拉起失败次数
        "fail_count": {"A": 0, "B": 0},
        # 拉起失败转移：{"shift": "B", "until": ISO时间}，到下一个班次边界自动失效
        "override": None,
    }


def load_state():
    """加载持久化状态（旧版 state.json 缺的字段用默认值补齐）"""
    state = _default_state()
    try:
        with open(STATE_FILE, 'r') as f:
            state.update(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    for k in ("notified_recovery", "tripped", "fail_count"):
        for acct in ACCOUNTS:
            state[k].setdefault(acct, False if k != "fail_count" else 0)
    return state


def save_state(state):
    """保存状态"""
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    with open(STATE_FILE, 'w') as f:
        json.dump(state, f, indent=2)


# ─── 班次与账号 ──────────────────────────────────────────────────────────────────────────────────────────────

def other(shift):
    return next(k for k in ACCOUNTS if k != shift)


def get_current_shift(now=None):
    """按 schedule 判断当前时间表上的当班账号"""
    if now is None:
        now = datetime.now(CST)
    minutes = now.hour * 60 + now.minute
    current = SCHEDULE[-1][1]  # 早于第一个班次起点 → 属于昨天最后一班
    for start, key in SCHEDULE:
        if start <= minutes:
            current = key
    return current


def next_boundary(now=None):
    """下一个班次边界时间"""
    if now is None:
        now = datetime.now(CST)
    minutes = now.hour * 60 + now.minute
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    for start, _ in SCHEDULE:
        if start > minutes:
            return midnight + timedelta(minutes=start)
    return midnight + timedelta(days=1, minutes=SCHEDULE[0][0])


def get_account_config(shift, creds):
    """获取账号配置：密钥来自 credentials.env，其余来自 config.json"""
    a = ACCOUNTS[shift]
    return {
        'key': shift,
        'ak': creds[f'AK_{shift}'],
        'sk': creds[f'SK_{shift}'],
        'instance': creds[f'INSTANCE_{shift}'],
        'ip': a['ip'],
        'name': a['name'],
        'cdt_account_id': a['cdt_account_id'],
        'threshold': a.get('threshold_gb', 188),
    }


def get_backup_config(shift, creds):
    return get_account_config(other(shift), creds)


def refresh_tripped(creds, state):
    """流量回落到阈值以下 → 清除 tripped 标记，恢复该账号参与轮换。"""
    cleared = []
    for key, flag in list(state['tripped'].items()):
        if not flag:
            continue
        acct = get_account_config(key, creds)
        traffic, _ = get_traffic_from_cdt_monitor(acct['cdt_account_id'])
        if traffic is not None and traffic < acct['threshold']:
            state['tripped'][key] = False
            cleared.append(f"{acct['name']}: {traffic:.2f}GB < {acct['threshold']}GB")
    if cleared:
        save_state(state)
        msg = "✅ 流量回落，恢复参与轮换\n" + "\n".join(cleared) + \
              f"\n时间: {datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')}"
        log.info(msg.replace("\n", " | "))
        tg(creds, msg)


def desired_shift(state, now=None):
    """综合时间表、拉起失败转移、流量 tripped，决定此刻应当班的账号。"""
    if now is None:
        now = datetime.now(CST)
    scheduled = get_current_shift(now)

    ov = state.get('override')
    if ov:
        try:
            if now < datetime.fromisoformat(ov['until']):
                return ov['shift'], "failover"
        except (KeyError, ValueError):
            pass
        state['override'] = None  # 过期或损坏
        save_state(state)

    if state['tripped'].get(scheduled) and not state['tripped'].get(other(scheduled)):
        return other(scheduled), "failover"
    return scheduled, "scheduled"


# ─── 核心逻辑 ────────────────────────────────────────────────────────────────────────────────────────────

def do_shift(creds, state, new_shift, reason="scheduled", detail=""):
    """执行换班操作: 先开新当班 → 验证 Running → 前端健康 → DDNS → 重叠窗口 → 停旧当班"""
    new_acct = get_account_config(new_shift, creds)
    old_acct = get_backup_config(new_shift, creds)
    now_str = datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Shift change: {old_acct['name']} → {new_acct['name']} (reason: {reason})")

    # 1. 启动新当班实例
    status, is_rec = get_instance_status(new_acct['ak'], new_acct['sk'], creds['REGION'], new_acct['instance'])
    if status == "ApiError":
        msg = (f"⚠️ 换班中止\n查不到 {new_acct['name']} 的实例状态（接口故障，不是实例不存在）\n"
               f"未启动、未停机\n时间: {now_str}")
        tg(creds, msg)
        log.error(msg)
        return False
    if status == "Stopped":
        log.info(f"Starting {new_acct['name']} ({new_acct['instance']})...")
        start_instance(new_acct['ak'], new_acct['sk'], creds['REGION'], new_acct['instance'])
    elif status == "Running":
        log.info(f"{new_acct['name']} already Running")
    else:
        log.warning(f"{new_acct['name']} status: {status}, attempting start anyway")
        start_instance(new_acct['ak'], new_acct['sk'], creds['REGION'], new_acct['instance'])

    # 2. 等待新当班 Running
    if not wait_for_status(new_acct['ak'], new_acct['sk'], creds['REGION'],
                           new_acct['instance'], "Running"):
        msg = f"⚠️ 换班异常\n新当班 {new_acct['name']} 启动超时({SHIFT_TIMEOUT // 60}min)，状态未达 Running\n时间: {now_str}"
        tg(creds, msg)
        log.error(msg)
        return False

    resolve_ip(creds, new_acct)

    # 2.5 前端健康验证：ECS Running != 服务在跑。失败则中止：不切 DDNS、不停旧当班，下一轮重试。
    if not check_frontend_health(new_acct):
        ports_txt = "/".join(str(p) for p in HEALTH_PORTS)
        msg = (f"⚠️ 换班中止\n新当班 {new_acct['name']} ({new_acct['ip']}) 实例已 Running，"
               f"但前端 {ports_txt} 未监听\n"
               f"已保持旧当班 {old_acct['name']} 在线，DDNS 未切换\n"
               f"排查: SSH 登录新当班，确认前端服务已启动并监听端口\n时间: {now_str}")
        tg(creds, msg)
        log.error(msg)
        return False

    # 3. DDNS 原子切换：先更新并回读确认，失败则保留旧当班作为回滚路径
    try:
        ddns = sync_ddns(creds, new_acct['ip'], reason)
    except Exception as e:
        msg = (f"🚨 DDNS同步失败，未停止旧当班\n"
               f"目标: {new_acct['name']} ({new_acct['ip']})\n"
               f"域名: {DDNS_NAME}\n"
               f"错误: {str(e)[:300]}\n"
               f"时间: {now_str}")
        tg(creds, msg)
        log.error(msg, exc_info=True)
        return False

    # 4. DDNS 已回读确认；保留新旧前端重叠窗口，覆盖 TTL/缓存传播
    log.info(f"DDNS confirmed; keeping old frontend online for {SHIFT_OVERLAP_WINDOW}s overlap")
    push_heartbeat("up", f"Shift={new_shift} overlap")
    _sleep_with_heartbeat(SHIFT_OVERLAP_WINDOW, f"Shift={new_shift} overlap")

    # 5. 节省停机旧当班
    stop_ok = True
    status, _ = get_instance_status(old_acct['ak'], old_acct['sk'], creds['REGION'], old_acct['instance'])
    if status == "ApiError":
        stop_ok = False
        log.warning(f"{old_acct['name']} status unreadable, skip StopCharging this round")
    elif status == "Running":
        log.info(f"StopCharging {old_acct['name']} ({old_acct['instance']})...")
        stop_instance_charging(old_acct['ak'], old_acct['sk'], creds['REGION'], old_acct['instance'])
        if not wait_for_status(old_acct['ak'], old_acct['sk'], creds['REGION'],
                               old_acct['instance'], "Stopped"):
            stop_ok = False
            log.warning(f"{old_acct['name']} stop timeout, continuing anyway")

    # 6. 更新状态
    state['current_shift'] = new_shift
    state['last_shift_change'] = now_str
    state['notified_recovery'][new_shift] = False
    state['fail_count'][new_shift] = 0
    save_state(state)

    # 7. 例行成功不推 TG。停机失败、故障转移仍推。
    ddns_line = f"DDNS: {ddns['name']} → {ddns['ip']} (TTL={ddns['ttl']}, DNS-only) ✓"
    if not stop_ok:
        msg = (f"⚠️ 换班异常\n{old_acct['name']} → {new_acct['name']} 已切到新当班，"
               f"但旧当班节省停机超时\n新当班: Running ✓\n旧当班: 停机未确认\n"
               f"{ddns_line}\n时间: {now_str}")
        tg(creds, msg)
        log.error(msg)
    elif reason == "failover":
        msg = (f"⚠️ 临时换班(故障转移)\n{old_acct['name']} → {new_acct['name']}\n"
               f"原因: {detail or '流量超限'}\n新当班: Running ✓\n旧当班: 节省停机 ✓\n"
               f"{ddns_line}\n时间: {now_str}")
        tg(creds, msg)
        log.info(f"Shift change completed: {msg}")
    else:
        log.info("Shift change completed (TG suppressed): %s → %s reason=%s %s",
                 old_acct['name'], new_acct['name'], reason, ddns_line)
    return True


def check_and_recover(creds, state, shift):
    """检测抢占式回收并自动恢复；连续失败达到阈值则故障转移到备选。"""
    acct = get_account_config(shift, creds)
    if state['tripped'].get(shift):
        return  # 因流量被停用，不拉起
    status, is_recycling = get_instance_status(
        acct['ak'], acct['sk'], creds['REGION'], acct['instance'])

    if status == "ApiError":
        log.warning(f"{acct['name']} status unreadable, skip recovery this round")
        return

    if status == "Running":
        changed = False
        if state['notified_recovery'].get(shift, False):
            state['notified_recovery'][shift] = False
            changed = True
        if state['fail_count'].get(shift, 0):
            state['fail_count'][shift] = 0
            changed = True
        if changed:
            save_state(state)
        return

    if status == "Stopped" and not state['notified_recovery'].get(shift, False):
        now_str = datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')

        if is_recycling:
            log.warning(f"{acct['name']} is being recycled (LockReason=Recycling)")
            time.sleep(30)  # 等待回收完成
            status, _ = get_instance_status(acct['ak'], acct['sk'], creds['REGION'], acct['instance'])

        if status == "Stopped":
            log.info(f"Recovering {acct['name']} from Stopped...")
            start_instance(acct['ak'], acct['sk'], creds['REGION'], acct['instance'])
            if wait_for_status(acct['ak'], acct['sk'], creds['REGION'],
                               acct['instance'], "Running"):
                resolve_ip(creds, acct)
                state['fail_count'][shift] = 0
                recovery_ddns_ok = False
                try:
                    ddns = sync_ddns(creds, acct['ip'], "recovery")
                    recovery_ddns_ok = True
                    log.info("Recovery successful (TG suppressed): %s DDNS %s → %s",
                             acct['name'], ddns['name'], ddns['ip'])
                except Exception as e:
                    msg = (f"🚨 抢占恢复后 DDNS 同步失败\n{acct['name']} 已恢复 Running，但 {DDNS_NAME} 未确认切换\n"
                           f"错误: {str(e)[:300]}\n时间: {now_str}")
                    tg(creds, msg)
                    log.error(msg, exc_info=True)
                if recovery_ddns_ok:
                    state['notified_recovery'][shift] = True
                save_state(state)
            else:
                state['fail_count'][shift] = state['fail_count'].get(shift, 0) + 1
                n = state['fail_count'][shift]
                save_state(state)
                log.error(f"Recovery failed: {acct['name']} ({n}/{RECOVERY_FAILOVER_AFTER})")
                if n >= RECOVERY_FAILOVER_AFTER:
                    _failover_unavailable(creds, state, shift, n)
                elif n == 1:  # 只在首次失败告警，避免每轮刷屏
                    tg(creds, f"⚠️ 抢占恢复失败\n{acct['name']} 启动超时\n"
                              f"可能库存不足，将持续重试；连续 {RECOVERY_FAILOVER_AFTER} 次失败会切到备选\n时间: {now_str}")


def _failover_unavailable(creds, state, shift, n):
    """当班连续拉起失败 → 临时切到备选，直到下一个班次边界。"""
    backup_key = other(shift)
    acct = get_account_config(shift, creds)
    backup = get_account_config(backup_key, creds)
    now_str = datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')
    if state['tripped'].get(backup_key):
        tg(creds, f"🚨 {acct['name']} 连续 {n} 次拉起失败，但备选 {backup['name']} 也因流量超限停用，无法转移\n时间: {now_str}")
        state['fail_count'][shift] = 0  # 重新计数，避免每轮重复告警
        save_state(state)
        return
    until = next_boundary()
    state['override'] = {"shift": backup_key, "until": until.isoformat()}
    save_state(state)
    ok = do_shift(creds, state, backup_key, reason="failover",
                  detail=f"{acct['name']} 连续 {n} 次拉起失败（可能库存不足）")
    if ok:
        state['fail_count'][shift] = 0
        save_state(state)
    else:
        state['override'] = None  # 转移失败，撤销，下轮继续重试原当班
        save_state(state)


def _traffic_unreadable(creds, acct):
    """流量读取失败(None)：本轮跳过保护，只记日志 + TG 告警，不停机不换班。"""
    now_str = datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')
    log.warning(f"{acct['name']} traffic unreadable (None), skip traffic protection this round")
    tg(creds, f"⚠️ 流量读取失败\n未读到 {acct['name']} 的流量数据\n"
              f"本轮未做流量保护（未停机、未换班）\n时间: {now_str}")


def check_traffic_protection(creds, state, shift):
    """检查当班账号流量是否超过它自己的阈值，超限则标记 tripped 并故障转移到备选。"""
    if state['tripped'].get(shift):
        return False  # 已处理过，等流量回落
    acct = get_account_config(shift, creds)
    traffic_gb, _ = get_traffic_from_cdt_monitor(acct['cdt_account_id'])

    if traffic_gb is None:
        _traffic_unreadable(creds, acct)
        return False

    if traffic_gb < acct['threshold']:
        return False

    log.warning(f"{acct['name']} traffic {traffic_gb:.2f}GB >= {acct['threshold']}GB, failover needed")
    backup_shift = other(shift)
    backup_acct = get_account_config(backup_shift, creds)
    backup_traffic, _ = get_traffic_from_cdt_monitor(backup_acct['cdt_account_id'])

    if backup_traffic is None:
        _traffic_unreadable(creds, backup_acct)
        return False

    state['tripped'][shift] = True
    save_state(state)

    if backup_traffic >= backup_acct['threshold']:
        # 双实例都超限 — 全局熔断
        state['tripped'][backup_shift] = True
        save_state(state)
        now_str = datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')
        for a in (acct, backup_acct):
            st, _ = get_instance_status(a['ak'], a['sk'], creds['REGION'], a['instance'])
            if st == "Running":
                stop_instance_charging(a['ak'], a['sk'], creds['REGION'], a['instance'])
                wait_for_status(a['ak'], a['sk'], creds['REGION'], a['instance'], "Stopped")

        msg = (f"🚨 全局熔断\n双实例流量均已达到各自阈值\n"
               f"{acct['name']}: {traffic_gb:.2f}GB / {acct['threshold']}GB\n"
               f"{backup_acct['name']}: {backup_traffic:.2f}GB / {backup_acct['threshold']}GB\n"
               f"两台均已节省停机，流量回落或调高阈值后自动恢复\n时间: {now_str}")
        tg(creds, msg)
        log.error(f"Global circuit breaker: {msg}")
        return True

    log.info(f"Failover: {shift} → {backup_shift}")
    ok = do_shift(creds, state, backup_shift, reason="failover",
                  detail=f"流量超限 {traffic_gb:.2f}GB ≥ {acct['threshold']}GB")
    return ok


# ─── 主循环 ────────────────────────────────────────────────────────────────────────────────────────────

def startup_sync(creds, state):
    """脚本启动时检查两台机器状态，按应当班次修正。
    当班实例应为 Running，非当班实例（或流量停用的实例）应为 Stopped(节省停机)。
    异常情况先 TG 通知再尝试修正。
    """
    now = datetime.now(CST)
    refresh_tripped(creds, state)
    current_shift, _ = desired_shift(state, now)
    on_duty = get_account_config(current_shift, creds)
    off_duty = get_backup_config(current_shift, creds)
    now_str = now.strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Startup sync: current shift={current_shift} ({on_duty['name']} on duty)")

    errors = []
    on_tripped = state['tripped'].get(current_shift)
    off_tripped = state['tripped'].get(other(current_shift))

    # 当班实例：应为 Running（流量停用则应为 Stopped）
    status_on, is_rec = get_instance_status(
        on_duty['ak'], on_duty['sk'], creds['REGION'], on_duty['instance'])
    log.info(f"  {on_duty['name']}(on-duty): {status_on}" + (" [Recycling]" if is_rec else ""))

    if on_tripped:
        if status_on == "Running":
            stop_instance_charging(on_duty['ak'], on_duty['sk'], creds['REGION'], on_duty['instance'])
    else:
        if is_rec:
            errors.append(f"{on_duty['name']}(当班) 正在被回收(Recycling)")
            time.sleep(30)
            status_on, _ = get_instance_status(
                on_duty['ak'], on_duty['sk'], creds['REGION'], on_duty['instance'])

        if status_on == "ApiError":
            errors.append(f"{on_duty['name']}(当班) 状态接口故障，本轮未启动")
        elif status_on != "Running":
            log.warning(f"  {on_duty['name']} should be Running but is {status_on}, starting...")
            start_instance(on_duty['ak'], on_duty['sk'], creds['REGION'], on_duty['instance'])
            if not wait_for_status(on_duty['ak'], on_duty['sk'], creds['REGION'],
                                   on_duty['instance'], "Running"):
                errors.append(f"{on_duty['name']}(当班) 启动失败，{SHIFT_TIMEOUT // 60}分钟未达 Running")

    # 非当班实例：应为 Stopped
    status_off, _ = get_instance_status(
        off_duty['ak'], off_duty['sk'], creds['REGION'], off_duty['instance'])
    log.info(f"  {off_duty['name']}(off-duty): {status_off}")

    if status_off == "ApiError":
        errors.append(f"{off_duty['name']}(非当班) 状态接口故障，本轮未停机")
    elif status_off == "Running":
        log.info(f"  {off_duty['name']} should be Stopped, stopping(节省停机)...")
        stop_instance_charging(off_duty['ak'], off_duty['sk'], creds['REGION'], off_duty['instance'])
        if not wait_for_status(off_duty['ak'], off_duty['sk'], creds['REGION'],
                               off_duty['instance'], "Stopped"):
            errors.append(f"{off_duty['name']}(非当班) 节省停机失败，{SHIFT_TIMEOUT // 60}分钟未达 Stopped")

    # 启动收敛后同步 DDNS（两台都停用时不动 DDNS）
    ddns = None
    if not (on_tripped and off_tripped):
        try:
            resolve_ip(creds, on_duty)
            ddns = sync_ddns(creds, on_duty['ip'], "startup_sync")
        except Exception as e:
            errors.append(f"DDNS {DDNS_NAME} 同步失败: {str(e)[:300]}")
            log.error("Startup DDNS sync failed", exc_info=True)

    if errors:
        ddns_line = (f"DDNS回读: {ddns['name']} → {ddns['ip']} ✓" if ddns else
                     f"DDNS回读: 未确认 ({DDNS_NAME})")
        msg = (f"⚠️ 脚本启动异常\n脚本从未运行状态恢复，检测到以下异常:\n\n"
               + "\n".join(f"  • {e}" for e in errors)
               + f"\n\n当前班次: {current_shift} ({on_duty['name']} 当班)\n"
               + ddns_line + f"\n时间: {now_str}")
        tg(creds, msg)
        log.error(f"Startup sync errors: {errors}")
    else:
        log.info("Startup sync: instances in correct state ✓; DDNS %s",
                 f"confirmed at {ddns['ip']}" if ddns else "skipped (both accounts over traffic limit)")

    state['current_shift'] = current_shift
    state['last_shift_change'] = now_str
    state['notified_recovery'] = {k: False for k in ACCOUNTS}
    state['fail_count'] = {k: 0 for k in ACCOUNTS}
    save_state(state)


def loop_once(creds, state):
    """主循环单轮逻辑（拆出来便于演练测试）"""
    now = datetime.now(CST)

    # 0. 流量已回落的账号恢复参与轮换
    refresh_tripped(creds, state)

    # 1. 计算此刻应当班的账号（时间表 / 拉起失败转移 / 流量转移）
    shift, why = desired_shift(state, now)

    # 2. 需要换班
    if state.get('current_shift') != shift:
        do_shift(creds, state, shift,
                 reason="scheduled" if why == "scheduled" else "failover",
                 detail="另一台因流量超限停用" if why == "failover" else "")
        shift, _ = desired_shift(state, now)  # do_shift 内部可能改了状态

    # 3. 抢占式回收恢复（可能触发转移）
    check_and_recover(creds, state, shift)
    shift, _ = desired_shift(state, now)

    # 4. 流量保护
    check_traffic_protection(creds, state, shift)

    # 5. 心跳
    push_heartbeat("up", f"Shift={state.get('current_shift','?')} OK")

    # 6. 静默收敛 DDNS：覆盖启动时/API 临时失败等异常恢复场景（两台都停用时不动）
    if not all(state['tripped'].values()):
        try:
            active = get_account_config(state.get('current_shift') or shift, creds)
            resolve_ip(creds, active)
            sync_ddns(creds, active['ip'], "periodic_reconcile")
        except Exception:
            log.error("Periodic DDNS reconcile failed", exc_info=True)


def main():
    creds = load_credentials()
    state = load_state()

    log.info("=== Aliyun CDT Rotation Script Started%s ===", " [DRY_RUN]" if DRY_RUN else "")
    for start, key in SCHEDULE:
        log.info("Account %s: %s from %02d:%02d (threshold %sGB)", key, ACCOUNTS[key]['name'],
                 start // 60, start % 60, ACCOUNTS[key].get('threshold_gb', 188))
    log.info(f"DDNS: {DDNS_NAME} (TTL={DDNS_TTL}, DNS-only)")
    log.info(f"Poll interval: {POLL_INTERVAL}s; health ports: {list(HEALTH_PORTS)}; "
             f"failover after {RECOVERY_FAILOVER_AFTER} failed recoveries")

    startup_sync(creds, state)

    while True:
        _loop_t0 = time.monotonic()
        try:
            loop_once(creds, state)
        except Exception as e:
            log.error(f"Main loop exception: {e}", exc_info=True)
            push_heartbeat("down", f"Error: {str(e)[:50]}")

        # 按周期校正：循环体耗时不叠加到睡眠上，保证心跳间隔 <= POLL_INTERVAL
        _elapsed = time.monotonic() - _loop_t0
        time.sleep(max(5.0, POLL_INTERVAL - _elapsed))


if __name__ == "__main__":
    main()
