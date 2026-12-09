# -*- coding: utf-8 -*-
"""
橙子社区 Token Info️ 转发 · 云端独立长驻版
==========================================
设计要点（针对「云端其实没在跑」的根因）：
  * 不做「跑一次就退出」的短任务，避免每分钟等待 GitHub cron 调度（cron 会被降频到几小时）。
  * 单次运行常驻 RUN_MINUTES 分钟，循环 20s 轮询源群；结束前用 PAT 自触发下一轮，
    形成自链式连续覆盖，cron 仅作看门狗兜底。
  * 计数口径：出现次数 = base + 去重后的源消息 id 集合；双端写状态前先 GET 并集，
    幂等、不重复计数。
  * 本机在线时只记录不推送（本机负责推）；本机离线时由云端接管推送。
  * 只推第 2 次及以后；云端接管期间按同规则推送（不开 ego，ego 是本机浏览器）。
  * 本机与云端必须各持一把独立 auth key（同 key 双端并发会被 Telegram 判
    AuthKeyDuplicatedError 永久吊销）。2026-11-29 已用两次二维码登录分别取得。

断心跳接管实测（2026-11-29 晚，本机时间）
------------------------------------------
  条件：本机 relay / sync / watchdog 全部停掉，进程数 0；云端长驻 run 46265491763 在跑，
       云端持独立 key。
  判定：停表约 300s 后本地心跳 age 达 328s（> LOCAL_HB_MAX_AGE=200 且过 STALE_CONFIRM=2
       两轮确认），云端转入接管态。纯判定延迟仍按 200s + 约 40s ≈ 240s 计。
  推送：21:25:47 msg 438811、21:26:09 438812（ELON6900 0x2a7d54a1...c7777）、
       21:26:32 438813（ELONCOIN 0x9146d40f...a97777）、21:26:54 438814，均由云端发出，
       此时本机进程数为 0。云端 state 计数 0x2a7d...=4、0x9146...=2，承接本机历史 base。
  让位：21:27:40 watchdog 拉起本机 relay + sync，21:27:45 回补 9 条 Token Info 全部
       「只记不推」（水位 2374216 -> 2374324）；心跳恢复后云端不再推送，只写 state
       （wm 2374351），最后一次推送停在 21:26:54。
  结论：接管与让位都生效，未出现双端重复推送。
"""
import asyncio
import base64
import html
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from telethon import TelegramClient, events
from telethon.sessions import StringSession

REPO = os.environ.get("GITHUB_REPOSITORY", "")
GH = os.environ.get("GITHUB_TOKEN", "")
PAT = os.environ.get("GH_PAT", "")
API_ID = int(os.environ.get("TG_API_ID") or 0)
API_HASH = os.environ.get("TG_API_HASH") or ""
SESS = os.environ.get("TG_STRING_SESSION") or ""
PROXY = (os.environ.get("TG_PROXY") or "").strip()

SOURCE_GROUP = os.environ.get("SOURCE_GROUP", "chengzi_golden")
TARGET_SPEC = os.environ.get("TG_TARGET_CHAT", "")            # 可填链接/用户名
TARGET_ID = int(os.environ.get("TARGET_CHAT") or 5194908956)   # 会话 id（基本群为正数）
TARGET_TITLE = os.environ.get("TARGET_TITLE", "BSC推送群")
TARGET_SENDER_ID = int(os.environ.get("TARGET_SENDER_ID") or 7535451942)
WORKFLOW_FILE = os.environ.get("WORKFLOW_FILE", "relay.yml")

LOOP_SEC = int(os.environ.get("LOOP_SEC") or 20)
RUN_MINUTES = int(os.environ.get("RUN_MINUTES") or 330)
STATE_PATH = "golden_relay_state.json"
HB_PATH = "golden_relay_heartbeat.json"
LOCK_PATH = "cloud_lock.json"
LOCAL_HB_MAX_AGE = 200       # 口径：心跳超过 200s 未更新才可接管
STALE_CONFIRM = 2            # 需连续 N 轮判定离线才推送，挡单次写失败的误判
UNKNOWN_TO_OFFLINE = 3       # 心跳文件连续 N 轮读不到，按离线处理（避免永不接管）
LOCK_MAX_AGE = 260           # 云端互斥锁
STATE_MAX = 30000

EVM_RE = re.compile(r"\b0x[a-fA-F0-9]{40}\b")
BASE58_RE = re.compile(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b")

# 源消息括号内的链标记 → 内部链名（与 golden_relay.py 保持一致）
CHAIN_TAGS = (("BSC", "bsc"), ("BNB", "bsc"), ("SOL", "sol"), ("TRON", "tron"),
              ("TRX", "tron"), ("BASE", "base"), ("ETH", "eth"),
              ("ROBINHOOD", "robinhood"), ("RH", "robinhood"), ("ELYS", "elysium"))
CHAIN_LABEL = {"bsc": "BSC", "sol": "SOL", "tron": "TRON", "base": "BASE",
               "eth": "ETH", "robinhood": "ROBINHOOD", "elysium": "ELYSIUM"}
RUN_ID = os.environ.get("GITHUB_RUN_ID") or str(int(time.time()))


def log(msg):
    print("[{}] {}".format(time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def opener():
    if PROXY:
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": PROXY, "https": PROXY}))
    return urllib.request.build_opener()


def api(method, path, body=None):
    req = urllib.request.Request(
        "https://api.github.com" + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method)
    req.add_header("Authorization", "token " + (GH or PAT))
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("User-Agent", "golden-token-cloud")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with opener().open(req, timeout=25) as r:
            return r.status, r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except Exception as e:
        return 0, "{}: {}".format(type(e).__name__, e)


def get_file(path):
    code, txt = api("GET", "/repos/{}/contents/{}".format(REPO, path))
    if code == 404:
        return None, None
    if code != 200:
        raise RuntimeError("GET {} -> {} {}".format(path, code, txt[:120]))
    j = json.loads(txt)
    return json.loads(base64.b64decode(j["content"]).decode("utf-8")), j["sha"]


def put_file(path, obj, msg, sha=None, attempts=4):
    for i in range(1, attempts + 1):
        if sha is None:
            try:
                _, sha = get_file(path)
            except Exception:
                sha = None
        payload = json.dumps(obj, ensure_ascii=False, indent=1)
        body = {"message": msg, "content": base64.b64encode(payload.encode()).decode()}
        if sha:
            body["sha"] = sha
        code, txt = api("PUT", "/repos/{}/contents/{}".format(REPO, path), body)
        if code in (200, 201):
            return True
        log("PUT {} 未成功({}/{}) code={}".format(path, i, attempts, code))
        sha = None
        time.sleep(2)
    return False


# ------------------------------------------------------------------ 状态
def empty_state():
    return {"base": {}, "ids": {}, "first_seen": {}, "pushed": {},
            "pending": {}, "last_msg_id": 0, "updated": 0}


def normalize(raw):
    out = empty_state()
    if not isinstance(raw, dict):
        return out
    base = raw.get("base")
    if not isinstance(base, dict) or not base:
        base = raw.get("count") or {}
    for k, v in base.items():
        try:
            out["base"][str(k).lower()] = int(v)
        except (TypeError, ValueError):
            continue
    for k, v in (raw.get("ids") or {}).items():
        if isinstance(v, list):
            vals = []
            for x in v:
                try:
                    vals.append(int(x))
                except (TypeError, ValueError):
                    continue
            if vals:
                out["ids"][str(k).lower()] = vals
    for k, v in (raw.get("first_seen") or {}).items():
        try:
            out["first_seen"][str(k).lower()] = int(v)
        except (TypeError, ValueError):
            continue
    for k, v in (raw.get("pushed") or {}).items():
        try:
            out["pushed"][str(k).lower()] = int(v)
        except (TypeError, ValueError):
            continue
    if isinstance(raw.get("pending"), dict):
        out["pending"] = raw["pending"]
    try:
        out["last_msg_id"] = int(raw.get("last_msg_id") or 0)
    except (TypeError, ValueError):
        pass
    try:
        out["updated"] = int(raw.get("updated") or 0)
    except (TypeError, ValueError):
        pass
    for k in out["base"]:
        out["pushed"].setdefault(k, out["base"][k])
    return out


def union(a, b):
    out = empty_state()
    for k in set(a["base"]) | set(b["base"]) | set(a["ids"]) | set(b["ids"]):
        base = max(a["base"].get(k, 0), b["base"].get(k, 0))
        ids = sorted(set(a["ids"].get(k, [])) | set(b["ids"].get(k, [])))
        if base:
            out["base"][k] = base
        if ids:
            out["ids"][k] = ids
    for k in set(a["first_seen"]) | set(b["first_seen"]):
        vals = [x for x in (a["first_seen"].get(k), b["first_seen"].get(k)) if x]
        if vals:
            out["first_seen"][k] = min(vals)
    for k in set(a["pushed"]) | set(b["pushed"]):
        p = max(a["pushed"].get(k, 0), b["pushed"].get(k, 0))
        if p:
            out["pushed"][k] = p
    out["pending"] = dict(b["pending"])
    out["pending"].update(a["pending"])
    out["last_msg_id"] = max(a["last_msg_id"], b["last_msg_id"])
    out["updated"] = int(time.time())
    if len(out["base"]) > STATE_MAX:
        keep = sorted(out["base"], key=lambda k: out["first_seen"].get(k, 0))[-STATE_MAX:]
        for f in ("base", "ids", "first_seen", "pushed"):
            out[f] = {k: v for k, v in out[f].items() if k in keep}
    return out


def count_of(st, key):
    return int(st["base"].get(key, 0)) + len(st["ids"].get(key, []))


# ------------------------------------------------------------------ 文本
def detect_chain(text, address):
    m = re.search(r"[（(]([^）)\n]{1,10})[）)]", text or "")
    if m:
        tag = m.group(1).upper()
        for kw, ch in CHAIN_TAGS:
            if kw in tag:
                return ch
    up = (text or "").upper()
    if "ROBINHOOD" in up or "(RH)" in up or " RH " in up:
        return "robinhood"
    if "ELYSIUM" in up or "ELYS" in up:
        return "elysium"
    if "BSC" in up:
        return "bsc"
    if "SOL" in up:
        return "sol"
    # Tron 地址：34 位 base58、以 T 开头；GMGN 不覆盖，只用于正确标注链
    if len(address or "") == 34 and address.startswith("T"):
        return "tron"
    return "bsc" if address.startswith("0x") else "sol"


def parse_addrs(text):
    out, seen = [], set()
    for m in EVM_RE.finditer(text or ""):
        a = m.group(0)
        if a.lower() not in seen:
            seen.add(a.lower())
            out.append({"address": a, "kind": "evm"})
    for m in BASE58_RE.finditer(text or ""):
        a = m.group(0)
        if a.lower() not in seen:
            seen.add(a.lower())
            out.append({"address": a, "kind": "sol"})
    return out


def parse_fields(text):
    def grab(p):
        m = re.search(p, text or "")
        return m.group(1).strip() if m else ""
    name = grab(r"代币名称:\s*(.+?)(?:\n|$)")
    return {"name": re.sub(r"\s*[（(].*?[)）]\s*$", "", name),
            "symbol": grab(r"代币符号:\s*(.+?)(?:\n|$)"),
            "mcap": grab(r"当前市值:\s*(.+?)(?:\n|$)"),
            "holders": grab(r"持币地址:\s*(\d+)"),
            "created": grab(r"创建时间:\s*(.+?)(?:\n|$)")}


# ------------------------------------------------------- KOL 统计（GMGN 开放接口）
GMGN_API_KEY = (os.environ.get("GMGN_API_KEY") or "").strip()
GMGN_INFO_URL = "https://openapi.gmgn.ai/v1/token/info"
GMGN_TRADERS_URL = "https://openapi.gmgn.ai/v1/market/token_top_traders"
GMGN_TIMEOUT = 8
GMGN_KOL_CHAINS = ("sol", "bsc", "base", "eth", "arbitrum", "robinhood", "hyperevm", "arc", "stable")
KOL_TTL_OK = 900.0
KOL_TTL_FAIL = 120.0
# GMGN 免费档漏桶：5 权重/秒、容量 5；info 权重 1、top_traders 权重 5。
# 本地按 4.5 权重/秒记账留余量，额度不足先等补桶，避免 429。
KOL_RATE = 4.5
KOL_CAP = 5.0
KOL_WEIGHT_INFO = 1.0
KOL_WEIGHT_TRADERS = 5.0
KOL_DEFAULT_COOLDOWN = 60.0
KOL_MAX_WAIT = 4.0
_kol_cache = {}
_kol_ctl = {"blocked_until": 0.0, "logged": 0.0,
            "bucket": {"tokens": KOL_CAP, "ts": time.time()}}


def _kol_take(weight):
    b = _kol_ctl["bucket"]
    now = time.time()
    tokens = min(KOL_CAP, b["tokens"] + (now - b["ts"]) * KOL_RATE)
    need = (weight - tokens) / KOL_RATE
    if need > KOL_MAX_WAIT:
        return False
    if need > 0:
        time.sleep(need + 0.05)
        b["tokens"] = 0.0
        b["ts"] = time.time()
        return True
    b["tokens"] = tokens - weight
    b["ts"] = now
    return True


def _gmgn_get(url, params, weight=1.0):
    if not GMGN_API_KEY:
        return None
    if time.time() < _kol_ctl["blocked_until"]:
        return None
    import uuid
    if not _kol_take(weight):
        return None
    q = dict(params)
    q["timestamp"] = int(time.time())
    q["client_id"] = str(uuid.uuid4())
    req = urllib.request.Request(url + "?" + urllib.parse.urlencode(q), method="GET")
    req.add_header("X-APIKEY", GMGN_API_KEY)
    req.add_header("accept", "application/json")
    req.add_header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                               "(KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36")
    try:
        with urllib.request.urlopen(req, timeout=GMGN_TIMEOUT) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        if e.code == 429:
            try:
                reset_at = float(e.headers.get("X-RateLimit-Reset") or 0)
                wait = reset_at - time.time() if reset_at > 0 else 0.0
            except Exception:
                wait = 0.0
            if not (0.0 < wait <= 900.0):
                wait = KOL_DEFAULT_COOLDOWN
            _kol_ctl["blocked_until"] = time.time() + max(wait, 5.0)
            _kol_ctl["bucket"]["tokens"] = 0.0
            _kol_ctl["bucket"]["ts"] = time.time()
            if time.time() - _kol_ctl["logged"] > 300:
                _kol_ctl["logged"] = time.time()
                log("GMGN 限流 429：静默 {:.0f}s（按 reset 头）".format(
                    _kol_ctl["blocked_until"] - time.time()))
            return None
        raise


def _kol_lookup(chain, address):
    """返回 (KOL 人数, KOL 笔数, 上线小时, 24h 成交额 USD)；缺数据的项为 None。"""
    chain_l = (chain or "").lower()
    if not address or chain_l not in GMGN_KOL_CHAINS or not GMGN_API_KEY:
        return None, None, None, None
    ck = chain_l + ":" + address.lower()
    hit = _kol_cache.get(ck)
    if hit and len(hit) >= 5:
        ts, h, t, age, vol = hit
        ttl = KOL_TTL_OK if (h is not None or t is not None or age is not None) else KOL_TTL_FAIL
        if time.time() - ts < ttl:
            return h, t, age, vol
    if time.time() < _kol_ctl["blocked_until"]:
        return (hit[1], hit[2], hit[3], hit[4]) if hit and len(hit) >= 5 \
            else (None, None, None, None)
    holders = trades = age = vol = None
    got_info = False
    try:
        payload = _gmgn_get(GMGN_INFO_URL, {"chain": chain_l, "address": address},
                            weight=KOL_WEIGHT_INFO)
        if payload is None:
            return (hit[1], hit[2], hit[3], hit[4]) if hit and len(hit) >= 5 \
                else (None, None, None, None)
        got_info = True
        data = payload.get("data") or {}
        wt = data.get("wallet_tags_stat") or {}
        if wt.get("renowned_wallets") is not None:
            holders = int(wt["renowned_wallets"])
        ts_open = data.get("creation_timestamp") or data.get("open_timestamp")
        if ts_open:
            age = max(0.0, (time.time() - float(ts_open)) / 3600.0)
        pr = data.get("price") or {}
        if pr.get("volume_24h") is not None:
            try:
                vol = float(pr["volume_24h"])
            except (TypeError, ValueError):
                vol = None
    except Exception as e:
        log("KOL 人数查询失败：{} {}".format(type(e).__name__, str(e)[:60]))
    if got_info and holders is not None:
        try:
            payload = _gmgn_get(GMGN_TRADERS_URL, {"chain": chain_l, "address": address,
                                                   "tag": "renowned", "limit": 100,
                                                   "order_by": "amount_percentage",
                                                   "direction": "desc"},
                                weight=KOL_WEIGHT_TRADERS) or {}
            data = payload.get("data")
            rows = (data.get("list") if isinstance(data, dict) else data) or []
            trades = len(rows)
        except Exception as e:
            log("KOL 笔数查询失败：{} {}".format(type(e).__name__, str(e)[:60]))
    _kol_cache[ck] = (time.time(), holders, trades, age, vol)
    if len(_kol_cache) > 4000:
        _kol_cache.clear()
    return holders, trades, age, vol


def kol_stats(chain, address):
    h, t, _, _ = _kol_lookup(chain, address)
    return h, t


def fmt_usd(x):
    if x is None:
        return ""
    if x >= 1e9:
        return "${:.1f}B".format(x / 1e9)
    if x >= 1e6:
        return "${:.1f}M".format(x / 1e6)
    if x >= 1e3:
        return "${:.1f}K".format(x / 1e3)
    return "${:.0f}".format(x)


def fmt_age(hours):
    if hours is None:
        return ""
    if hours < 1:
        return "{:.0f}m".format(hours * 60)
    if hours < 24:
        return "{:.0f}h".format(hours)
    return "{:.0f}d".format(hours / 24)


def mcap_usd(text):
    m = re.search(r"([\d.]+)\s*([KMB])?", text or "", re.I)
    if not m:
        return (text or "").strip()
    try:
        n = float(m.group(1))
    except ValueError:
        return (text or "").strip()
    mult = {"": 1.0, "K": 1e3, "M": 1e6, "B": 1e9}.get((m.group(2) or "").upper(), 1.0)
    return fmt_usd(n * mult)


# ---------------------------------------------------------------- dbotx 模拟买入
# 触发条件（用户 2026-12-09 指定）：BSC 链、第 2 次出现、KOL >= 1 人
# 动作：模拟买入 1 BNB；止盈 +50% 全卖、止损 -50% 全卖
DBOTX_SWAP_URL = "https://api-bot-v1.dbotx.com/simulator/sim_swap_order"
DBOTX_BOUGHT_PATH = "cloud_dbotx_bought.json"
DBOTX_BUY_AMOUNT = 1.0
DBOTX_TP = 0.5
DBOTX_SL = 0.5
DBOTX_SLIPPAGE = 0.5
DBOTX_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
DBOTX_KEY = (os.environ.get("DBOTX_API_KEY") or "").strip()


def dbotx_buy(address, chain="bsc"):
    if not DBOTX_KEY:
        return False, "缺少 DBOTX_API_KEY"
    dc = "solana" if (chain or "").lower() == "sol" else (chain or "bsc").lower()
    body = json.dumps({
        "chain": dc, "pair": address, "walletId": "", "type": "buy",
        "amountOrPercent": DBOTX_BUY_AMOUNT,
        "stopEarnPercent": DBOTX_TP,
        "stopLossPercent": DBOTX_SL,
        "priorityFee": "", "gasFeeDelta": 5, "maxFeePerGas": 100,
        "slippage": DBOTX_SLIPPAGE,
    }).encode("utf-8")
    req = urllib.request.Request(DBOTX_SWAP_URL, data=body, method="POST")
    req.add_header("X-API-KEY", DBOTX_KEY)
    req.add_header("Content-Type", "application/json")
    req.add_header("accept", "application/json")
    req.add_header("User-Agent", DBOTX_UA)
    req.add_header("Origin", "https://dbotx.com")
    req.add_header("Referer", "https://dbotx.com/")
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            data = json.loads(r.read().decode("utf-8", "replace"))
        if data.get("err") is False:
            return True, str((data.get("res") or {}).get("id", ""))[:80]
        return False, str(data)[:200]
    except Exception as e:
        return False, "{} {}".format(type(e).__name__, str(e)[:120])


def dbotx_buy_once(address, chain="bsc"):
    """同一合约只买一次；买入记录写在仓库 cloud_dbotx_bought.json。"""
    low = address.lower()
    try:
        obj, sha = get_file(DBOTX_BOUGHT_PATH)
        if not isinstance(obj, dict):
            obj = {}
    except Exception:
        obj, sha = {}, None
    if low in obj:
        return True, "already bought"
    ok, info = dbotx_buy(address, chain)
    if ok:
        obj[low] = {"t": int(time.time()), "order": str(info)[:120]}
        try:
            put_file(DBOTX_BOUGHT_PATH, obj, "dbotx buy " + low[:12], sha)
        except Exception as e:
            log("dbotx 记录写入失败：{} {}".format(type(e).__name__, str(e)[:60]))
    return ok, info


def render(addr, fields, occurrence, kol=None, meta=None):
    label = CHAIN_LABEL.get((addr.get("chain") or "").lower(),
                            "BSC" if addr["kind"] == "evm" else "SOL")
    name = html.escape(fields.get("name") or fields.get("symbol") or "未知代币")
    sym = html.escape(fields.get("symbol") or "")
    lines = ["🍊 <b>橙子社区 · Token Info️</b>", "",
             "代币：<b>{}</b>".format(name) + ("（{}）".format(sym) if sym and sym != name else ""),
             "链：{}".format(label),
             "合约：<code>{}</code>".format(html.escape(addr["address"]))]
    if occurrence == 2 and meta:
        row = []
        age_txt = fmt_age(meta[0])
        vol_txt = fmt_usd(meta[1])
        if age_txt:
            row.append("上线 " + age_txt)
        if fields.get("mcap"):
            row.append("市值 " + mcap_usd(fields["mcap"]))
        if vol_txt:
            row.append("24h 成交额 " + vol_txt)
        if row:
            lines += ["", " | ".join(row)]
        if fields.get("holders"):
            lines.append("持有者：" + fields["holders"])
    else:
        detail = []
        if fields.get("mcap"):
            detail.append("市值 " + html.escape(fields["mcap"]))
        if fields.get("holders"):
            detail.append("持币 " + fields["holders"])
        if detail:
            lines += ["", " | ".join(detail)]
    if kol and (kol[0] is not None or kol[1] is not None):
        people = "—" if kol[0] is None else str(kol[0])
        trades = "—" if kol[1] is None else str(kol[1])
        lines.append("KOL：{} 人 · {} 笔".format(people, trades))
    lines += ["🔁 本合约第 <b>{}</b> 次出现".format(occurrence)]
    return "\n".join(lines)


# ------------------------------------------------------------------ 云锁
def lock_alive():
    """(是否有其他实例在跑, run_id, 是否已释放)"""
    try:
        obj, _ = get_file(LOCK_PATH)
        if not isinstance(obj, dict):
            return False, None, False
        beat = float(obj.get("beat") or 0)
        rid = str(obj.get("run_id") or "")
        released = bool(obj.get("released"))
        return ((time.time() - beat) < LOCK_MAX_AGE) and not released, rid, released
    except Exception:
        return False, None, False


def local_online():
    try:
        obj, _ = get_file(HB_PATH)
        ts = float((obj or {}).get("ts") or 0)
        age = time.time() - ts
        if age < -30:
            return None, ts
        return age <= LOCAL_HB_MAX_AGE, ts
    except Exception:
        return None, 0


def chain_next():
    if not PAT:
        log("缺少 GH_PAT，无法自链续跑（将依赖 cron 兜底）")
        return False
    code, txt = api("POST",
                    "/repos/{}/actions/workflows/{}/dispatches".format(REPO, WORKFLOW_FILE),
                    {"ref": "main"})
    if code in (201, 204):
        log("已触发下一轮云端运行")
        return True
    log("触发下一轮失败 code={} {}".format(code, txt[:200]))
    return False


async def resolve_source(client):
    """源群解析：用户名优先，失败则按会话列表的用户名/标题匹配。"""
    try:
        return await client.get_entity(SOURCE_GROUP)
    except Exception as e:
        log("按用户名解析源群失败：{} {}".format(type(e).__name__, str(e)[:80]))
    try:
        async for d in client.iter_dialogs(limit=500):
            ent = d.entity
            if (getattr(ent, "username", "") or "").lower() == SOURCE_GROUP.lower():
                log("源群按用户名命中（会话列表）：{}".format(getattr(ent, "title", "?")))
                return ent
            if "橙子社区" in (getattr(ent, "title", "") or ""):
                log("源群按标题命中：{}".format(getattr(ent, "title", "?")))
                return ent
    except Exception as e:
        log("源群会话列表扫描失败：{} {}".format(type(e).__name__, str(e)[:80]))
    raise RuntimeError("源群解析失败：{}".format(SOURCE_GROUP))


async def resolve_target(client):
    """目标群解析：链接/用户名 -> 会话列表按 id/标题匹配。"""
    if TARGET_SPEC:
        try:
            e = await client.get_entity(TARGET_SPEC)
            log("目标群解析成功（指定）：{}".format(getattr(e, "title", TARGET_SPEC)))
            return e
        except Exception as e:
            log("按指定值解析目标群失败：{} {}".format(type(e).__name__, str(e)[:80]))
    try:
        async for d in client.iter_dialogs(limit=500):
            ent = d.entity
            if getattr(ent, "id", None) == TARGET_ID:
                log("目标群按会话 id 命中：{}".format(getattr(ent, "title", "?")))
                return ent
            if TARGET_TITLE and (getattr(ent, "title", "") or "").strip() == TARGET_TITLE:
                log("目标群按标题命中：{}".format(TARGET_TITLE))
                return ent
    except Exception as e:
        log("会话列表扫描失败：{} {}".format(type(e).__name__, str(e)[:80]))
    raise RuntimeError("目标群解析失败（id={} title={}）".format(TARGET_ID, TARGET_TITLE))


# ------------------------------------------------------------------ 主流程
async def main():
    if not (API_ID and API_HASH and SESS and REPO):
        log("缺少必要环境变量，退出")
        return 2

    alive, rid, _ = lock_alive()
    if alive and rid and rid != RUN_ID:
        log("已有云端实例在跑（run_id={}），本轮立即退出".format(rid))
        return 0

    put_file(LOCK_PATH, {"run_id": RUN_ID, "beat": time.time(), "released": False},
             "cloud lock [skip ci]")
    await asyncio.sleep(8)
    try:
        obj, _ = get_file(LOCK_PATH)
        if isinstance(obj, dict) and str(obj.get("run_id") or "") not in ("", RUN_ID):
            log("抢锁失败（另一实例 {} 已占位），本轮退出".format(obj.get("run_id")))
            return 0
    except Exception:
        pass

    client = TelegramClient(StringSession(SESS), API_ID, API_HASH, proxy=None)
    await client.connect()
    if not await client.is_user_authorized():
        log("云端会话未授权，释放锁后退出")
        put_file(LOCK_PATH, {"run_id": RUN_ID, "beat": time.time(), "released": True},
                 "cloud lock released [skip ci]")
        return 2
    src = await resolve_source(client)
    tgt = await resolve_target(client)
    log("云端长驻启动 | 源群 {} | 目标群 {}(id={}) | run_id {}".format(
        getattr(src, "title", SOURCE_GROUP), getattr(tgt, "title", "?"),
        getattr(tgt, "id", "?"), RUN_ID))

    st = empty_state()
    dirty = False
    try:
        raw, _ = get_file(STATE_PATH)
        st = normalize(raw)
    except Exception as e:
        log("读取云端状态失败：{} {}".format(type(e).__name__, str(e)[:100]))

    def save(force=False):
        nonlocal dirty
        if not (dirty or force):
            return True
        def merge(remote):
            return union(st, normalize(remote))
        for i in range(1, 5):
            try:
                raw, sha = get_file(STATE_PATH)
            except Exception:
                raw, sha = None, None
            obj = merge(raw or {})
            if put_file(STATE_PATH, obj, "cloud state [skip ci]", sha=sha):
                st.clear()
                st.update(obj)
                dirty = False
                return True
            time.sleep(2)
        log("状态写入连续失败，稍后重试")
        return False

    # 首轮无水位：只立水位，不回补历史（避免一次性刷屏）
    if not st["last_msg_id"]:
        latest = await client.get_messages(src, limit=1)
        if latest:
            st["last_msg_id"] = latest[0].id
            dirty = True
            save()
            log("首轮建立水位 last_msg_id={}".format(st["last_msg_id"]))

    async def handle(addr, fields, msg_id, allow_push):
        key = addr["address"].lower()
        ids = st["ids"].setdefault(key, [])
        if msg_id in ids:
            return
        ids.append(msg_id)
        st["ids"][key] = ids
        st["first_seen"].setdefault(key, int(time.time()))
        occurrence = count_of(st, key)
        already = int(st["pushed"].get(key, 0))
        if occurrence < 2 or occurrence <= already:
            log("记录 {}（第 {} 次，已推 {}）".format(addr["address"], occurrence, already))
            return
        if not allow_push:
            log("记录 {}（第 {} 次，本机在线不推）".format(addr["address"], occurrence))
            return
        chain_v = addr.get("chain") or detect_chain("", addr["address"])
        kol4 = await asyncio.to_thread(_kol_lookup, chain_v, addr["address"])
        text = render(addr, fields, occurrence, kol=kol4[:2],
                      meta=(kol4[2], kol4[3]) if occurrence == 2 else None)
        for attempt in range(1, 4):
            try:
                await client.send_message(tgt, text, parse_mode="html",
                                          link_preview=False)
                st["pushed"][key] = occurrence
                st["pending"].pop(key, None)
                log("云端推送成功 第 {} 次：{}".format(occurrence, addr["address"]))
                chain_v = addr.get("chain") or detect_chain("", addr["address"])
                if occurrence == 2 and chain_v == "bsc":
                    holders = (kol or (None, None))[0]
                    if holders is not None and holders >= 1:
                        b_ok, b_info = await asyncio.to_thread(dbotx_buy_once, addr["address"], "bsc")
                        log("dbotx 模拟买入{}：{} BNB 止盈+50%/止损-50% → {}".format(
                            "成功" if b_ok else "失败", DBOTX_BUY_AMOUNT, b_info))
                    else:
                        log("dbotx 不买：KOL 人数 {} 不足 1".format(holders))
                return
            except Exception as e:
                log("云端推送失败({}/3)：{} {}".format(attempt, type(e).__name__, str(e)[:90]))
                await asyncio.sleep(3)
        st["pending"][key] = {"address": addr["address"], "kind": addr["kind"],
                              "chain": addr.get("chain"), "fields": fields,
                              "occurrence": occurrence, "msg_id": msg_id,
                              "ts": int(time.time()), "attempts": 1}

    started = time.time()
    last_lock = 0.0
    last_save = 0.0
    stale_streak = 0
    unknown_streak = 0
    while True:
        try:
            online, hb_ts = local_online()
            if online is None:
                unknown_streak += 1
                if unknown_streak >= UNKNOWN_TO_OFFLINE:
                    log("本机心跳连续 {} 轮读取失败，按离线处理".format(unknown_streak))
                    online = False
                else:
                    log("本机心跳读取失败（{}/{}），本轮不推送".format(
                        unknown_streak, UNKNOWN_TO_OFFLINE))
            else:
                unknown_streak = 0
            stale_streak = stale_streak + 1 if online is False else 0
            allow_push = (online is False and stale_streak >= STALE_CONFIRM)
            if online is False and stale_streak == STALE_CONFIRM:
                log("本机心跳已过期 {}s，连续 {} 轮确认离线，开始接管推送".format(
                    int(time.time() - hb_ts), stale_streak))
            if time.time() - last_lock > 120:
                put_file(LOCK_PATH,
                         {"run_id": RUN_ID, "beat": time.time(), "released": False},
                         "cloud lock [skip ci]")
                last_lock = time.time()

            got = await client.get_messages(src, min_id=st["last_msg_id"],
                                            limit=200) if st["last_msg_id"] else []
            if got:
                try:
                    raw_state, _ = get_file(STATE_PATH)
                except Exception as e:
                    log("处理前读取状态失败，本轮仍处理、由 save 兜底并集：{} {}".format(
                        type(e).__name__, str(e)[:80]))
                    raw_state = None
                if raw_state is not None:
                    st.update(union(st, normalize(raw_state)))
                wm_before = int(st["last_msg_id"])
                for m in sorted(got, key=lambda x: x.id):
                    if m.id <= st["last_msg_id"]:
                        continue
                    st["last_msg_id"] = m.id
                    dirty = True
                    if m.sender_id != TARGET_SENDER_ID:
                        continue
                    text = m.message or ""
                    for addr in parse_addrs(text):
                        addr["chain"] = detect_chain(text, addr["address"])
                        await handle(addr, parse_fields(text), m.id, allow_push=allow_push)
                if not save() and int(st["last_msg_id"]) != wm_before:
                    st["last_msg_id"] = wm_before
                    log("状态落盘失败，水位回退至 {}，下轮重新处理".format(wm_before))

            # 补推（仅本机确认离线时）
            if allow_push and st["pending"]:
                for key, rec in list(st["pending"].items()):
                    occ = int(rec.get("occurrence") or 0)
                    if occ and int(st["pushed"].get(key, 0)) >= occ:
                        st["pending"].pop(key, None)
                        dirty = True
                        log("云端跳过补推（第 {} 次已推过）：{}".format(
                            occ, rec.get("address")))
                        continue
                    addr = {"address": rec["address"], "kind": rec.get("kind", "evm"),
                            "chain": rec.get("chain")}
                    try:
                        chain_p = rec.get("chain") or detect_chain("", rec["address"])
                        kol4 = await asyncio.to_thread(_kol_lookup, chain_p, rec["address"])
                        await client.send_message(tgt,
                                                  render(addr, rec.get("fields") or {}, occ,
                                                         kol=kol4[:2],
                                                         meta=(kol4[2], kol4[3]) if occ == 2 else None),
                                                  parse_mode="html", link_preview=False)
                        st["pushed"][key] = max(int(st["pushed"].get(key, 0)), occ)
                        st["pending"].pop(key, None)
                        dirty = True
                        log("云端补推成功：{}".format(addr["address"]))
                    except Exception as e:
                        log("云端补推失败：{} {}".format(type(e).__name__, str(e)[:80]))
                        rec["attempts"] = int(rec.get("attempts", 0)) + 1
                        dirty = True
            if dirty and time.time() - last_save > 30:
                save()
                last_save = time.time()

            if time.time() - started > RUN_MINUTES * 60:
                log("本轮到达长驻时限，先释放互斥锁再触发下一轮")
                save(force=True)
                put_file(LOCK_PATH,
                         {"run_id": RUN_ID, "beat": time.time(), "released": True},
                         "cloud lock released [skip ci]")
                await asyncio.sleep(3)
                chain_next()
                break
        except Exception as e:
            log("循环异常：{} {}".format(type(e).__name__, str(e)[:120]))
        await asyncio.sleep(LOOP_SEC)

    try:
        await client.disconnect()
    except Exception:
        pass
    put_file(LOCK_PATH, {"run_id": RUN_ID, "beat": time.time(), "released": True},
             "cloud lock released [skip ci]")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
