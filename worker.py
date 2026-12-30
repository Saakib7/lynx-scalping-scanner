#!/usr/bin/env python3
"""LYNX scalping scanners — standalone GitHub Actions 6h-loop worker.

All three scanners in ONE stdlib-only process (no pip installs):
  1. OI spike + aggressive flow      (BloFin + Hyperliquid, ALL coins)
  2. OI flush / cascade PROXY + stage-2 absorption confirmation
  3. Displacement candle
Criteria identical to the Muse hook scanners (see scalping-alerts/README.md,
final 2026-12-30 thresholds). Polls bulk snapshots every 60s, runs max
~5h50m then exits cleanly so the next queued GitHub Actions run takes over
(auto-chain via workflow concurrency group — no manual restart).

MODE env: "shadow" (default; would-alerts logged to stdout only, NOTHING
posted) or "live" (posts Discord embeds). Webhooks come ONLY from env:
  DISCORD_WEBHOOK_OI_SPIKE / DISCORD_WEBHOOK_OI_FLUSH / DISCORD_WEBHOOK_DISPLACEMENT
Never hardcode webhook values in this file (repo is public).

State is in-memory only. On restart OI history rebuilds in ~5m (warmup,
logged), cooldown/hourly-cap state resets, pending absorption watches are
lost. Correctness does not depend on persisted state.
"""
import datetime, json, os, sys, time, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor

MODE = os.environ.get("MODE", "shadow").strip().lower()
LIVE = MODE == "live"
POLL_SEC = int(os.environ.get("POLL_SEC", "60"))
MAX_RUNTIME_SEC = int(os.environ.get("MAX_RUNTIME_SEC", str(5 * 3600 + 50 * 60)))
MAX_POLLS = int(os.environ.get("MAX_POLLS", "0"))  # 0 = until runtime cap (tests)
DHAKA = datetime.timezone(datetime.timedelta(hours=6))

WEBHOOK_ENV = {"oi_spike": "DISCORD_WEBHOOK_OI_SPIKE",
               "oi_flush": "DISCORD_WEBHOOK_OI_FLUSH",
               "displacement": "DISCORD_WEBHOOK_DISPLACEMENT"}
LABELS = {"oi_spike": "OI Spike", "oi_flush": "OI Flush (proxy)",
          "displacement": "Displacement"}

# ---------------- criteria (final 2026-12-30, do not drift) ----------------
OI_PCT, OI_USD = 2.0, 500_000
SPIKE_PRICE_PCT = 0.40            # raised 0.25->0.40 (0.25 = perp chop)
FLUSH_MAJORS = {"BTC", "ETH", "SOL", "XRP", "DOGE", "BNB"}
FLUSH_PRICE_MAJOR, FLUSH_PRICE_ALT = 0.50, 1.0
TAKER_SHARE, BLOFIN_TAKER_MIN_USD, HL_VOL_MULT_MIN = 0.65, 100_000, 2.0
DISP_CFG = {"blofin": dict(vol=6.0, atr=2.5, rng=0.6, min_vol=100_000),
            "hyperliquid": dict(vol=9.0, atr=3.0, rng=1.0, min_vol=500_000)}
# Liquid majors variant (Fred 2026-12-30 16:23, replay-tested 12 liquid coins,
# BloFin 3.5d/HL 7.3d): current 1.44+0.27/day, 3x+body>ATR 3.17+1.10,
# 4x+body>ATR 2.60+0.82 adopted liquid-only, other filters unchanged.
DISP_LIQUID = {"BTC", "ETH", "SOL", "XRP", "DOGE", "BNB",
               "HYPE", "LINK", "SUI", "AVAX", "LTC", "ADA"}
DISP_LIQUID_VOL = 4.0
SQUEEZE_FUNDING_GATE_PCT = 0.15
WORKER_VERSION = "2026-12-30-fred2"  # funding gate, invalidation, setup labels, liquid disp 4x
PREFILTER_PRICE_PCT, MAX_CANDLE_FETCHES = 0.45, 40
COOLDOWN, NEAR_COOLDOWN, HOURLY_CAP = 30 * 60, 15 * 60, 6
GAP_MIN_SEC, REF_CLEAN_MAX_AGE = 180, 390
BACKFILL_TOP_N, BACKFILL_CHUNK, BACKFILL_MIN_GAP_SEC = 100, 30, 600
BTC_TREND_PCT = 0.3

def log(obj):
    print(json.dumps(obj), flush=True)

def dhaka(ts):
    return datetime.datetime.fromtimestamp(ts, DHAKA).strftime("%Y-%m-%d %H:%M:%S Asia/Dhaka")

# ---------------- venue clients (public data, no credentials) ----------------
BLOFIN_BASE = "https://openapi.blofin.com/api/v1"
HL_URL = "https://api.hyperliquid.xyz/info"
STABLE_BASES = {"USDC", "USDT", "DAI", "FDUSD", "TUSD", "USDE", "PYUSD"}
HL_EXCLUDE = {"USDC", "USDT", "DAI", "FDUSD", "TUSD"}

def blofin_get(path, timeout=12):
    req = urllib.request.Request(BLOFIN_BASE + path, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        d = json.load(r)
    if str(d.get("code")) != "0":
        raise RuntimeError(f"BloFin code {d.get('code')} for {path}")
    return d.get("data", [])

def hl_post(body, timeout=12):
    req = urllib.request.Request(HL_URL, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)

_cv_map, _cv_at = {}, 0
def blofin_contract_values():
    global _cv_map, _cv_at
    if _cv_map and time.time() - _cv_at < 12 * 3600:
        return _cv_map
    rows = blofin_get("/market/instruments?instType=SWAP")
    _cv_map = {r["instId"]: float(r["contractValue"]) for r in rows}
    _cv_at = time.time()
    return _cv_map

def blofin_universe():
    tickers = {r["instId"]: r for r in blofin_get("/market/tickers?instType=SWAP")}
    out = []
    for r in blofin_get("/market/open-interest?instType=SWAP"):
        inst = r["instId"]
        if not inst.endswith("-USDT"):
            continue
        base = inst[:-5]
        if base in STABLE_BASES or "DOM" in base:
            continue
        t = tickers.get(inst)
        if not t:
            continue
        try:
            last = float(t["last"]); oi_ccy = float(r["openInterestCurrency"])
        except Exception:
            continue
        if last <= 0 or oi_ccy <= 0:
            continue
        out.append({"instId": inst, "base": base, "last": last,
                    "oi_usd": oi_ccy * last,
                    "vol_quote_24h": float(t.get("volCurrency24h") or 0) * last})
    out.sort(key=lambda x: -x["oi_usd"])
    return out

def hl_universe():
    meta, ctxs = hl_post({"type": "metaAndAssetCtxs"})
    out = []
    for m, c in zip(meta["universe"], ctxs):
        name = m["name"]
        if name in HL_EXCLUDE or "DOM" in name or ":" in name:
            continue
        try:
            mark = float(c["markPx"]); oi = float(c["openInterest"])
        except Exception:
            continue
        if mark <= 0 or oi <= 0:
            continue
        out.append({"instId": name, "base": name, "last": mark, "oi_usd": oi * mark,
                    "vol_quote_24h": float(c.get("dayNtlVlm") or 0),
                    "funding_8h": float(c.get("funding") or 0) * 8})  # HL hourly -> 8h
    out.sort(key=lambda x: -x["oi_usd"])
    return out

def blofin_taker_flow(inst, cv_map, limit=100):
    rows = blofin_get(f"/market/trades?instId={inst}&limit={limit}", timeout=10)
    cv = cv_map.get(inst)
    if not rows or not cv:
        return None
    buy = sell = 0.0; ts = []
    for r in rows:
        notional = float(r["size"]) * cv * float(r["price"])
        if r["side"] == "buy":
            buy += notional
        else:
            sell += notional
        ts.append(int(r["ts"]))
    total = buy + sell
    if total <= 0:
        return None
    return {"dominant_side": "buy" if buy >= sell else "sell",
            "dominant_usd": round(max(buy, sell)),
            "dominant_share": round(max(buy, sell) / total, 3),
            "buy_usd": round(buy), "sell_usd": round(sell),
            "window_sec": round((max(ts) - min(ts)) / 1000, 1), "trades": len(rows)}

def blofin_candles(inst, limit=40):
    rows = blofin_get(f"/market/candles?instId={inst}&bar=5m&limit={limit}", timeout=10)
    out = [{"ts": int(r[0]), "open": float(r[1]), "high": float(r[2]),
            "low": float(r[3]), "close": float(r[4]),
            "vol_quote": float(r[7]), "confirm": str(r[8])} for r in rows]
    out.sort(key=lambda x: x["ts"])
    return out

def hl_candles(coin, limit=40):
    now = int(time.time() * 1000)
    rows = hl_post({"type": "candleSnapshot",
                    "req": {"coin": coin, "interval": "5m",
                            "startTime": now - limit * 5 * 60 * 1000, "endTime": now}},
                   timeout=12)
    out = []
    for r in rows:
        close = float(r["c"])
        out.append({"ts": int(r["t"]), "open": float(r["o"]), "high": float(r["h"]),
                    "low": float(r["l"]), "close": close,
                    "vol_quote": float(r["v"]) * close,
                    "confirm": "1" if int(r["T"]) < now else "0"})
    out.sort(key=lambda x: x["ts"])
    return out

def candles(venue, inst, limit=40):
    return blofin_candles(inst, limit) if venue == "blofin" else hl_candles(inst, limit)

def hl_flow_confirmation(coin):
    """HL recentTrades is ~10 trades (thin); confirm aggression from last
    closed 5m candle volume multiple + close position. Labelled proxy."""
    cs = [c for c in hl_candles(coin, 30) if c["confirm"] == "1"]
    if len(cs) < 22:
        return None
    c = cs[-1]
    avg_vol = sum(x["vol_quote"] for x in cs[-21:-1]) / 20
    rng = c["high"] - c["low"]
    if avg_vol <= 0 or rng <= 0:
        return None
    close_pos = (c["close"] - c["low"]) / rng
    return {"dominant_side": "buy" if close_pos >= 0.5 else "sell",
            "dominant_share": round(max(close_pos, 1 - close_pos), 3),
            "dominant_usd": round(c["vol_quote"]),
            "vol_mult": round(c["vol_quote"] / avg_vol, 2),
            "method": "hl_5m_candle_volume_close_position"}

def blofin_funding_rate(inst):
    rows = blofin_get(f"/market/funding-rate?instId={inst}", timeout=10)
    return float(rows[0]["fundingRate"]) if rows else None

# ---------------- tags (flag only, never suppress) ----------------
def btc_15m_pct(hist_snaps, now, current_price):
    if not current_price:
        return None
    ref = None
    for s in hist_snaps or []:
        age = now - s[0]
        if 12 * 60 <= age <= 20 * 60 and (ref is None or abs(age - 900) < abs(now - ref[0] - 900)):
            ref = s
    if ref is None or not ref[2]:
        return None
    return (current_price - ref[2]) / ref[2] * 100

def btc_tag(coin, direction_sign, btc_pct):
    if coin == "BTC":
        return {}
    if btc_pct is None:
        return {"btc_15m_pct": None, "btc_trend_tag": "btc_neutral",
                "btc_trend_note": "insufficient BTC history yet (<12m); tagged neutral"}
    if abs(btc_pct) <= BTC_TREND_PCT:
        tag = "btc_neutral"
    elif (btc_pct > 0) == (direction_sign > 0):
        tag = "btc_tailwind"
    else:
        tag = "btc_headwind"
    return {"btc_15m_pct": round(btc_pct, 3), "btc_trend_tag": tag,
            "btc_ref": "blofin:BTC-USDT"}

def funding_fields(rate_8h, flow_dir):
    """Crowded flag |0.10%|; squeeze_fuel gated behind deep crowding
    |0.15%|/8h (Fred 2026-12-30). TAO -0.27% passes. Label only."""
    if rate_8h is None:
        return {"funding_8h_pct": None, "funding_flag": "unknown",
                "funding_interpretation": "funding_unavailable",
                "funding_deep_crowded": False, "squeeze_gate_passed": False}
    pct = rate_8h * 100
    flag = "crowded" if abs(pct) >= 0.10 else ("elevated" if abs(pct) >= 0.05 else "neutral")
    deep = abs(pct) >= SQUEEZE_FUNDING_GATE_PCT
    if flag == "neutral":
        interp = "neutral"
    else:
        with_flow = (1 if pct > 0 else -1) == flow_dir
        if flag == "crowded":
            interp = ("late_leverage_warning" if with_flow
                      else "squeeze_fuel" if deep else "crowded_against_flow")
        else:
            interp = "elevated_with_flow" if with_flow else "elevated_against_flow"
    return {"funding_8h_pct": round(pct, 4), "funding_flag": flag,
            "funding_interpretation": interp, "funding_deep_crowded": deep,
            "squeeze_gate_passed": bool(deep and flag == "crowded"),
            "squeeze_funding_gate_pct": SQUEEZE_FUNDING_GATE_PCT}

def candle_context(candles_list, direction_sign, ref_price=None, invalidation_for=None):
    cs = [c for c in (candles_list or []) if c.get("confirm", "1") == "1"]
    if not cs:
        return {}
    trig = cs[-1]
    prior12 = cs[-13:-1] or cs[:-1] or cs
    swing_high = max(c["high"] for c in prior12)
    swing_low = min(c["low"] for c in prior12)
    close = trig["close"]
    def move_pct(n):
        if len(cs) <= n or not cs[-1 - n]["close"]:
            return None
        return round((close - cs[-1 - n]["close"]) / cs[-1 - n]["close"] * 100, 3)
    window = cs[-60:]
    hi = max(c["high"] for c in window); lo = min(c["low"] for c in window)
    out = {"trigger_candle_ts": trig["ts"], "trigger_candle_open": trig["open"],
           "trigger_candle_high": trig["high"], "trigger_candle_low": trig["low"],
           "trigger_candle_close": close, "swing_high_12": swing_high,
           "swing_low_12": swing_low, "move_1h_pct": move_pct(12),
           "move_4h_pct": move_pct(48),
           "range_position_5h": round((close - lo) / (hi - lo), 3) if hi > lo else None,
           "invalidation_for": invalidation_for or ("long" if direction_sign > 0 else "short"),
           "invalidation_level": trig["low"] if direction_sign > 0 else trig["high"],
           "structural_invalidation": swing_low if direction_sign > 0 else swing_high}
    if ref_price:
        out["oi_buildup_start_price"] = ref_price
    return out

EXTENDED_4H_PCT, EXTENDED_1H_PCT = 15.0, 8.0

def setup_fields(direction_sign, funding_pct, move_1h_pct, move_4h_pct,
                 scanner="oi_spike"):
    ext_4h = (move_4h_pct or 0) * direction_sign
    ext_1h = (move_1h_pct or 0) * direction_sign
    extended = ext_4h >= EXTENDED_4H_PCT or ext_1h >= EXTENDED_1H_PCT
    deep = funding_pct is not None and abs(funding_pct) >= SQUEEZE_FUNDING_GATE_PCT
    if scanner == "oi_flush":
        label, disp = "exhaustion_fade", "[EXHAUSTION FADE]"
        reason = "OI flush proxy: forced closes exhausting, fade after absorption"
        if deep:
            reason += f"; funding {funding_pct}% deeply crowded (squeeze gate passed)"
    elif extended:
        label, disp = "exhaustion_late_chase", "[EXHAUSTION / LATE CHASE]"
        reason = (f"already extended {ext_4h:.1f}%/4h, {ext_1h:.1f}%/1h in direction "
                  f"(thresholds {EXTENDED_4H_PCT}%/4h, {EXTENDED_1H_PCT}%/1h)")
    elif deep:
        crowded_side = 1 if funding_pct > 0 else -1
        label, disp = "squeeze_candidate", "[SQUEEZE CANDIDATE]"
        reason = (f"funding {funding_pct}%/8h deeply crowded "
                  f"({'late crowded leverage, squeeze risk against flow' if crowded_side == direction_sign else 'crowded opposite side squeezed by flow'})")
    else:
        label, disp = "trend_continuation", "[TREND CONTINUATION]"
        reason = "not extended, funding not deeply crowded"
    return {"setup_label": label, "setup_tag": disp, "setup_reason": reason,
            "extended_move": bool(extended)}

def window_fields(ref_age):
    return {"window_minutes": round(ref_age / 60, 1),
            "gap_affected": ref_age > REF_CLEAN_MAX_AGE}

# ---------------- Discord (live mode only, env secrets) ----------------
def _fmt_usd(x):
    try:
        x = float(x)
    except Exception:
        return str(x)
    return f"${x/1e6:.2f}M" if abs(x) >= 1e6 else f"${x/1e3:.0f}k"

def build_embed(scanner_label, event):
    venues = event.get("venues") or [event]
    coin = event.get("coin", "?")
    both = event.get("strength") == "both_venues"
    title = f"{scanner_label}: {coin}" + (" — BOTH venues" if both
                                          else f" — {venues[0].get('venue','')}")
    fields = []
    for v in venues:
        lines = [f"Direction: {v.get('direction','-')}"]
        if v.get("setup_tag"):
            lines.append(f"{v['setup_tag']} {v.get('setup_reason','')}")
        if "oi_change_pct_5m" in v:
            lines.append(f"OI 5m: {v['oi_change_pct_5m']:+.2f}% ({_fmt_usd(v.get('oi_change_usd_5m',0))})")
        if "flow_dominant_share" in v:
            lines.append(f"Flow: {v.get('flow_dominant_side','')} {v['flow_dominant_share']*100:.0f}% "
                         f"({_fmt_usd(v.get('flow_dominant_usd',0))})")
        if "vol_mult" in v and "range_pct" in v:
            lines.append(f"Volume: {v['vol_mult']}x avg, candle {_fmt_usd(v.get('candle_vol_usd',0))}, "
                         f"range {v.get('range_pct')}% ({v.get('range_vs_atr')}x ATR)")
        if "price_change_pct_5m" in v:
            lines.append(f"Price 5m: {v['price_change_pct_5m']:+.2f}%")
        if v.get("alert_type") == "exhaustion_fade_watch":
            lines.append("Type: exhaustion-fade watch (not momentum)")
        if v.get("kind") == "absorption_confirmed_would_alert":
            lines.append(f"Absorption confirmed: reclaim {v.get('reclaim_pct_of_flush_body')}% "
                         f"of flush body, flush flow share {v.get('flush_direction_flow_share')}")
        if v.get("funding_flag") and v["funding_flag"] != "neutral":
            lines.append(f"Funding 8h: {v.get('funding_8h_pct')}% — {v['funding_flag']}, "
                         f"{v.get('funding_interpretation','')}")
        if v.get("btc_trend_tag") and v["btc_trend_tag"] != "btc_neutral":
            lines.append(f"BTC 15m: {v.get('btc_15m_pct')}% — {v['btc_trend_tag']}")
        if v.get("invalidation_level") is not None:
            lines.append(f"Invalidation ({v.get('invalidation_for','')}): {v['invalidation_level']} "
                         f"(trigger H/L {v.get('trigger_candle_high')}/{v.get('trigger_candle_low')}, "
                         f"swing12 {v.get('swing_high_12')}/{v.get('swing_low_12')})")
        if v.get("oi_buildup_start_price") is not None:
            lines.append(f"OI buildup start: {v['oi_buildup_start_price']}")
        lines.append(f"Price: {v.get('price', v.get('close', v.get('next_close','-')))}")
        fields.append({"name": str(v.get("venue", "venue")).title(),
                       "value": "\n".join(lines), "inline": True})
    now = datetime.datetime.now(DHAKA).strftime("%d %b %H:%M:%S Asia/Dhaka")
    return {"username": "LYNX Alerts",
            "embeds": [{"title": title, "color": 0xF59E0B if both else 0x3B82F6,
                        "fields": fields, "footer": {"text": f"LYNX Alerts • {now}"}}]}

def post_alerts(scanner_key, events):
    """Live only. One embed per event. Returns [{coin, ok, status}] — never the URL."""
    if not LIVE or not events:
        return []
    url = os.environ.get(WEBHOOK_ENV[scanner_key], "")
    if not url.startswith("https://"):
        return [{"coin": e.get("coin"), "ok": False, "status": "no_webhook_configured"}
                for e in events]
    results = []
    for e in events:
        payload = json.dumps(build_embed(LABELS[scanner_key], e)).encode()
        status = None
        for attempt in range(2):
            req = urllib.request.Request(url, data=payload,
                headers={"Content-Type": "application/json", "User-Agent": "LYNX-Alerts"})
            try:
                with urllib.request.urlopen(req, timeout=10) as r:
                    status = r.status
                break
            except urllib.error.HTTPError as ex:
                status = ex.code
                if ex.code == 429 and attempt == 0:
                    try:
                        wait = min(float(json.load(ex).get("retry_after", 2)), 5)
                    except Exception:
                        wait = 2
                    time.sleep(wait); continue
                break
            except Exception:
                status = "network_error"; break
        results.append({"coin": e.get("coin"), "ok": status in (200, 204), "status": status})
    return results

# ---------------- shared state ----------------
class State:
    def __init__(self):
        self.hist = {}            # "venue:inst" -> [[ts, oi_usd, price, vol24], ...]
        self.last_poll_ts = None
        self.gaps = []
        # per-scanner: cooldowns, near cooldowns, alert times (hourly cap)
        self.cd = {k: {} for k in ("oi_spike", "oi_flush", "displacement")}
        self.near_cd = {k: {} for k in ("oi_spike", "oi_flush")}
        self.alert_times = {k: [] for k in ("oi_spike", "oi_flush", "displacement")}
        self.pending_flush = []
        self.disp_seen = {}       # venue:inst -> last evaluated candle ts
        self.pending_backfill = None
        self.backfilled_keys = set()
        self.backfill_last_event = {}
        self.counts = {k: 0 for k in ("oi_spike", "oi_flush", "displacement",
                                       "absorption_confirmed")}

    def ref_snap(self, key, now):
        snaps = [s for s in self.hist.get(key, []) if now - s[0] <= 20 * 60]
        ref = None
        for s in snaps:
            age = now - s[0]
            if age >= 240 and (ref is None or abs(age - 300) < abs(now - ref[0] - 300)):
                ref = s
        return snaps, ref

def atr_fields(venue, inst, price, move_in_flow_dir_pct):
    """5m ATR(14) from PRIOR closed candles (excl. move candle). Logging only."""
    try:
        cs = [c for c in candles(venue, inst, 40) if c["confirm"] == "1"][:-1]
        if len(cs) < 15 or not price:
            return {}
        trs = [max(cs[i]["high"] - cs[i]["low"], abs(cs[i]["high"] - cs[i-1]["close"]),
                   abs(cs[i]["low"] - cs[i-1]["close"])) for i in range(1, len(cs))]
        atr = sum(trs[-14:]) / 14
        if atr <= 0:
            return {}
        atr_pct = atr / price * 100
        return {"atr14_5m": round(atr, 8), "atr_pct_of_price": round(atr_pct, 4),
                "price_move_atr_multiple": round(move_in_flow_dir_pct / atr_pct, 2)
                if atr_pct else None}
    except Exception:
        return {}

def context_fields(venue, inst, price, move_in_flow_dir_pct, trade_dir,
                   ref_price, funding_pct, scanner_key):
    try:
        cs = [c for c in candles(venue, inst, 60) if c["confirm"] == "1"]
    except Exception:
        cs = []
    out = {}
    if len(cs) >= 16 and price:
        prior = cs[:-1]
        trs = [max(prior[i]["high"] - prior[i]["low"],
                   abs(prior[i]["high"] - prior[i-1]["close"]),
                   abs(prior[i]["low"] - prior[i-1]["close"]))
               for i in range(1, len(prior))]
        atr = sum(trs[-14:]) / 14 if len(trs) >= 14 else 0
        if atr > 0:
            atr_pct = atr / price * 100
            out.update({"atr14_5m": round(atr, 8),
                        "atr_pct_of_price": round(atr_pct, 4),
                        "price_move_atr_multiple":
                            round(move_in_flow_dir_pct / atr_pct, 2) if atr_pct else None})
    inv_for = ("fade_long" if trade_dir > 0 else "fade_short") if scanner_key == "oi_flush" else None
    out.update(candle_context(cs, trade_dir, ref_price=ref_price,
                              invalidation_for=inv_for))
    out.update(setup_fields(trade_dir, funding_pct, out.get("move_1h_pct"),
                            out.get("move_4h_pct"), scanner=scanner_key))
    return out

def merge_and_cap(state, scanner_key, raw, now, merge_key):
    by = {}
    for a in raw:
        by.setdefault(merge_key(a), []).append(a)
    events, capped = [], []
    state.alert_times[scanner_key] = [t for t in state.alert_times[scanner_key]
                                      if now - t < 3600]
    for group in by.values():
        ev = ({"scanner": scanner_key, "kind": "would_alert", "coin": group[0]["coin"],
               "strength": "both_venues", "venues": group, "ts": now} if len(group) > 1
              else {**group[0], "kind": "would_alert", "strength": "single_venue"})
        if len(state.alert_times[scanner_key]) >= HOURLY_CAP:
            capped.append({**ev, "kind": "suppressed_hourly_cap"}); continue
        events.append(ev)
        state.alert_times[scanner_key].append(now)
        state.counts[scanner_key] += 1
    return events, capped

# ---------------- OI spike / flush ----------------
def price_threshold(mode, coin):
    if mode == "flush":
        return FLUSH_PRICE_MAJOR if coin in FLUSH_MAJORS else FLUSH_PRICE_ALT
    return SPIKE_PRICE_PCT

def oi_scan(state, mode, universes, cv_map, btc_pct, now):
    """mode: spike|flush. Returns (events, capped, near)."""
    key_name = f"oi_{mode}"
    raw, near = [], []
    for venue, uni in universes:
        if isinstance(uni, dict):
            continue
        for u in uni:
            key = f"{venue}:{u['instId']}"
            _snaps, ref = state.ref_snap(key, now)
            if ref is None:
                continue
            oi_chg = u["oi_usd"] - ref[1]
            oi_pct = oi_chg / ref[1] * 100 if ref[1] else 0
            price_pct = (u["last"] - ref[2]) / ref[2] * 100 if ref[2] else 0
            s_pct = oi_pct if mode == "spike" else -oi_pct
            s_usd = oi_chg if mode == "spike" else -oi_chg
            if not (s_pct >= OI_PCT / 2 and s_usd >= OI_USD / 2):
                continue
            payload = {"scanner": key_name, "venue": venue, "instId": u["instId"],
                       "coin": u["base"], "price": u["last"], "oi_usd": round(u["oi_usd"]),
                       "oi_change_pct_5m": round(oi_pct, 2),
                       "oi_change_usd_5m": round(oi_chg),
                       "price_change_pct_5m": round(price_pct, 3),
                       "ref_age_sec": now - ref[0], "ts": now,
                       **window_fields(now - ref[0]),
                       "price_threshold_pct": price_threshold(mode, u["base"])}
            if not (s_pct >= OI_PCT and s_usd >= OI_USD):
                if now - state.near_cd[key_name].get(key, 0) >= NEAR_COOLDOWN:
                    near.append({**payload, "kind": "near_miss_oi_only"})
                    state.near_cd[key_name][key] = now
                continue
            try:
                flow = (blofin_taker_flow(u["instId"], cv_map) if venue == "blofin"
                        else hl_flow_confirmation(u["instId"]))
            except Exception as e:
                near.append({**payload, "kind": "near_miss_flow_fetch_failed",
                             "error": str(e)[:120]})
                continue
            if not flow:
                continue
            payload.update({f"flow_{k}": v for k, v in flow.items()})
            flow_dir = 1 if flow["dominant_side"] == "buy" else -1
            price_ok = (price_pct * flow_dir) >= price_threshold(mode, u["base"])
            flow_ok = (flow["dominant_share"] >= TAKER_SHARE and
                       (flow["dominant_usd"] >= BLOFIN_TAKER_MIN_USD if venue == "blofin"
                        else flow.get("vol_mult", 0) >= HL_VOL_MULT_MIN))
            if mode == "spike":
                payload["direction"] = ("aggressive_buying_new_longs" if flow_dir > 0
                                        else "aggressive_selling_new_shorts")
            else:
                payload["direction"] = "long_flush" if price_pct < 0 else "short_squeeze"
                payload["alert_type"] = "exhaustion_fade_watch"
                payload["coin_tier"] = "major" if u["base"] in FLUSH_MAJORS else "alt"
                payload["note"] = ("exhaustion-fade watch, NOT momentum: forced closes "
                                   "exhausting; proxy = OI drop + displacement + flow, "
                                   "not liquidation prints")
            payload.update(btc_tag(u["base"], flow_dir, btc_pct))
            fr = None
            try:
                fr = (blofin_funding_rate(u["instId"]) if venue == "blofin"
                      else u.get("funding_8h"))
            except Exception:
                fr = None
            payload.update(funding_fields(fr, flow_dir))
            trade_dir = flow_dir if mode == "spike" else -flow_dir
            payload.update(context_fields(venue, u["instId"], u["last"],
                                          price_pct * flow_dir, trade_dir,
                                          ref[2], payload.get("funding_8h_pct"),
                                          f"oi_{mode}"))
            if price_ok and flow_ok and payload["gap_affected"]:
                if now - state.near_cd[key_name].get(key, 0) >= NEAR_COOLDOWN:
                    near.append({**payload, "kind": "gap_affected_candidate"})
                    state.near_cd[key_name][key] = now
                continue
            if price_ok and flow_ok:
                if now - state.cd[key_name].get(key, 0) < COOLDOWN:
                    near.append({**payload, "kind": "suppressed_cooldown"}); continue
                raw.append(payload)
                state.cd[key_name][key] = now
                if mode == "flush":
                    try:
                        cs = [c for c in candles(venue, u["instId"], 5)
                              if c["confirm"] == "1"]
                        if cs:
                            fc = cs[-1]
                            state.pending_flush.append({
                                "venue": venue, "instId": u["instId"], "coin": u["base"],
                                "direction": payload["direction"], "alert_ts": now,
                                "flush_candle_ts": fc["ts"], "flush_open": fc["open"],
                                "flush_close": fc["close"], "flush_high": fc["high"],
                                "flush_low": fc["low"]})
                    except Exception:
                        pass
            else:
                payload.update(kind="near_miss_unconfirmed",
                               price_ok=price_ok, flow_ok=flow_ok)
                if mode == "flush" and flow_ok and u["base"] not in FLUSH_MAJORS \
                        and 0.50 <= price_pct * flow_dir < 1.0:
                    payload["comparison"] = "passed_old_0.5_price_threshold_only"
                    payload["price_move_in_flow_dir_pct"] = round(price_pct * flow_dir, 3)
                if mode == "spike" and flow_ok and 0.25 <= price_pct * flow_dir < SPIKE_PRICE_PCT:
                    payload["comparison"] = "passed_old_0.25_price_threshold_only"
                    payload["price_move_in_flow_dir_pct"] = round(price_pct * flow_dir, 3)
                if now - state.near_cd[key_name].get(key, 0) >= NEAR_COOLDOWN:
                    near.append(payload)
                    state.near_cd[key_name][key] = now
    events, capped = merge_and_cap(state, key_name, raw, now, lambda a: a["coin"])
    return events, capped, near

def absorption_check(pending, cv_map, now):
    """Stage-2: next closed 5m candle reclaims >=50% of flush body AND
    flow in flush direction <50%. waiting|confirmed|rejected|expired."""
    if now - pending["alert_ts"] > 25 * 60:
        return "expired", None
    venue, inst = pending["venue"], pending["instId"]
    try:
        cs = candles(venue, inst, 10)
    except Exception:
        return "waiting", None
    nxt = [c for c in cs if c["confirm"] == "1" and c["ts"] > pending["flush_candle_ts"]]
    if not nxt:
        return "waiting", None
    c = nxt[0]
    fo, fc = pending["flush_open"], pending["flush_close"]
    body = abs(fo - fc)
    if pending["direction"] == "long_flush":
        reclaim_level = fc + 0.5 * body
        reclaim_ok = c["close"] >= reclaim_level
        reclaim_pct = (c["close"] - fc) / body * 100 if body else 0
    else:
        reclaim_level = fc - 0.5 * body
        reclaim_ok = c["close"] <= reclaim_level
        reclaim_pct = (fc - c["close"]) / body * 100 if body else 0
    if venue == "blofin":
        try:
            flow = blofin_taker_flow(inst, cv_map)
        except Exception:
            flow = None
        if not flow:
            return "waiting", None
        tot = flow["buy_usd"] + flow["sell_usd"]
        flush_share = (flow["sell_usd"] if pending["direction"] == "long_flush"
                       else flow["buy_usd"]) / tot if tot else 1.0
        flow_method = "blofin_taker_flow_recent_trades"
    else:
        rng = c["high"] - c["low"]
        if rng <= 0:
            return "waiting", None
        close_pos = (c["close"] - c["low"]) / rng
        flush_share = (1 - close_pos) if pending["direction"] == "long_flush" else close_pos
        flow_method = "hl_close_position_proxy"
    ev = {"scanner": "oi_flush", "coin": pending["coin"], "venue": venue,
          "instId": inst, "direction": pending["direction"],
          "alert_type": "exhaustion_fade_watch",
          "original_alert_ts": pending["alert_ts"],
          "flush_candle_ts": pending["flush_candle_ts"],
          "next_candle_ts": c["ts"], "next_close": c["close"],
          "reclaim_level": round(reclaim_level, 8),
          "reclaim_pct_of_flush_body": round(reclaim_pct, 1),
          "flush_direction_flow_share": round(flush_share, 3),
          "flow_method": flow_method, "ts": now,
          "check_delay_sec": now - pending["alert_ts"],
          "gap_affected": now - pending["alert_ts"] > 900,
          "setup_label": "exhaustion_fade", "setup_tag": "[EXHAUSTION FADE]",
          "invalidation_for": "fade_long" if pending["direction"] == "long_flush" else "fade_short",
          "invalidation_level": pending.get("flush_low") if pending["direction"] == "long_flush" else pending.get("flush_high"),
          "trigger_candle_high": pending.get("flush_high"),
          "trigger_candle_low": pending.get("flush_low")}
    if reclaim_ok and flush_share < 0.50:
        return "confirmed", {**ev, "kind": "absorption_confirmed_would_alert"}
    return "rejected", {**ev, "kind": "absorption_not_confirmed"}

# ---------------- displacement ----------------
def disp_evaluate(cs, venue, coin=None):
    cfg = dict(DISP_CFG[venue])
    liquid = coin in DISP_LIQUID
    if liquid:
        cfg['vol'] = DISP_LIQUID_VOL
    if len(cs) < 22:
        return None
    c, prev = cs[-1], cs[:-1]
    avg_vol = sum(x["vol_quote"] for x in prev[-20:]) / 20
    trs = [max(cs[i]["high"] - cs[i]["low"], abs(cs[i]["high"] - cs[i-1]["close"]),
               abs(cs[i]["low"] - cs[i-1]["close"])) for i in range(1, len(cs))]
    atr = sum(trs[-15:-1]) / 14 if len(trs) >= 15 else 0
    rng = c["high"] - c["low"]
    if avg_vol <= 0 or atr <= 0 or rng <= 0:
        return None
    vol_mult = c["vol_quote"] / avg_vol
    range_pct = rng / c["close"] * 100
    close_pos = (c["close"] - c["low"]) / rng
    direction = ("bullish_displacement" if close_pos >= 0.75 else
                 "bearish_displacement" if close_pos <= 0.25 else None)
    body = abs(c["close"] - c["open"])
    stats = {"candle_ts": c["ts"], "close": c["close"], "vol_mult": round(vol_mult, 2),
             "range_pct": round(range_pct, 3), "range_vs_atr": round(rng / atr, 2),
             "body_vs_atr": round(body / atr, 2),
             "close_position": round(close_pos, 2), "direction": direction,
             "candle_vol_usd": round(c["vol_quote"]),
             "coin_tier": "liquid_major" if liquid else "alt",
             "vol_threshold": cfg["vol"]}
    if direction:
        dir_sign = 1 if direction == "bullish_displacement" else -1
        stats.update(candle_context(cs, dir_sign))
        stats.update(setup_fields(dir_sign, None, stats.get("move_1h_pct"),
                                  stats.get("move_4h_pct"), scanner="displacement"))
    passes = (vol_mult >= cfg["vol"] and rng >= cfg["atr"] * atr
              and range_pct >= cfg["rng"] and bool(direction)
              and (body > atr if liquid else True))
    if passes and c["vol_quote"] >= cfg["min_vol"]:
        return stats
    if passes:
        stats = {**stats, "failed": "candle_volume_floor"}
        if venue == "blofin" and c["vol_quote"] >= 50_000:
            stats["comparison"] = "passed_old_50k_floor_only"
        return {"near": stats}
    return {"near": stats} if (vol_mult >= cfg["vol"] / 2
                               and range_pct >= cfg["rng"] / 2) else None

def disp_scan(state, universes, btc_pct, now):
    raw, near, stats = [], [], {}
    for venue, uni in universes:
        if isinstance(uni, dict):
            stats[venue] = uni; continue
        candidates, stale = [], 0
        for u in uni:
            key = f"{venue}:{u['instId']}"
            _snaps, ref = state.ref_snap(key, now)
            if ref and ref[2] > 0:
                if now - ref[0] > REF_CLEAN_MAX_AGE:
                    stale += 1; continue
                move = (u["last"] - ref[2]) / ref[2] * 100
                if abs(move) >= PREFILTER_PRICE_PCT:
                    candidates.append((abs(move), u, round(move, 3), now - ref[0]))
        candidates.sort(key=lambda x: -x[0])
        fetched = errors = 0
        for _m, u, move, ref_age in candidates[:MAX_CANDLE_FETCHES]:
            inst, key = u["instId"], f"{venue}:{u['instId']}"
            try:
                cs = [c for c in candles(venue, inst, 60) if c["confirm"] == "1"]
                fetched += 1
            except Exception:
                errors += 1; continue
            if not cs or state.disp_seen.get(key) == cs[-1]["ts"]:
                continue
            state.disp_seen[key] = cs[-1]["ts"]
            r = disp_evaluate(cs, venue, u["base"])
            if not r:
                continue
            if "near" in r:
                near.append({"venue": venue, "instId": inst, "coin": u["base"],
                             "prefilter_move_pct": move, **r["near"]}); continue
            payload = {"scanner": "displacement", "venue": venue, "instId": inst,
                       "coin": u["base"], "price": u["last"], **r, "ts": now,
                       "ref_age_sec": ref_age, **window_fields(ref_age)}
            dir_sign = 1 if r["direction"] == "bullish_displacement" else -1
            payload.update(btc_tag(u["base"], dir_sign, btc_pct))
            fr = None
            try:
                fr = (blofin_funding_rate(inst) if venue == "blofin"
                      else u.get("funding_8h"))
            except Exception:
                fr = None
            payload.update(funding_fields(fr, dir_sign))
            payload.update(setup_fields(dir_sign, payload.get("funding_8h_pct"),
                                        payload.get("move_1h_pct"),
                                        payload.get("move_4h_pct"),
                                        scanner="displacement"))
            if payload.get("coin_tier") == "liquid_major" and r["vol_mult"] < DISP_CFG[venue]["vol"]:
                payload["comparison"] = "new_liquid_4x_band"
            elif venue == "hyperliquid" and r["vol_mult"] < 12.0:
                payload["comparison"] = "new_9x_band_would_miss_at_12x"
            if now - state.cd["displacement"].get(key, 0) < COOLDOWN:
                near.append({**payload, "kind": "suppressed_cooldown"}); continue
            raw.append(payload)
            state.cd["displacement"][key] = now
        stats[venue] = {"scanned": len(uni), "candidates": len(candidates),
                        "candle_fetches": fetched, "fetch_errors": errors,
                        "stale_prefilter_skipped": stale}
    events, capped = merge_and_cap(state, "displacement", raw, now,
                                   lambda a: (a["coin"], a["candle_ts"]))
    return events, capped, near, stats

def process_backfill(state, universes, now):
    """After a >=10m gap (e.g. chain handover hiccup): evaluate closed 5m
    candles from the gap for top-100-by-volume coins/venue, chunked.
    Tagged backfill=true, logged only, never posted/counted vs cap."""
    pend = state.pending_backfill
    if not pend or not pend["queue"]:
        return [], None
    chunk, pend["queue"] = pend["queue"][:BACKFILL_CHUNK], pend["queue"][BACKFILL_CHUNK:]
    limit = min(320, int((pend["gap_end_ts"] - pend["gap_start_ts"]) * 1000 / 300_000) + 45)
    events, near_count, errors = [], 0, 0
    def work(item):
        venue, inst, base = item
        try:
            return item, [c for c in candles(venue, inst, limit) if c["confirm"] == "1"]
        except Exception:
            return item, None
    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(work, chunk))
    for (venue, inst, base), cs in results:
        pend["done"] += 1
        if cs is None:
            errors += 1; continue
        key = f"{venue}:{inst}"
        for i, c in enumerate(cs):
            if not (pend["gap_start_ts"] * 1000 < c["ts"] + 300_000
                    and c["ts"] < pend["gap_end_ts"] * 1000) or i < 21:
                continue
            r = disp_evaluate(cs[:i + 1], venue, base)
            if not r:
                continue
            if "near" in r:
                near_count += 1; continue
            bk = f"{key}:{c['ts']}"
            if bk in state.backfilled_keys:
                continue
            if c["ts"] - state.backfill_last_event.get(key, 0) < COOLDOWN * 1000:
                continue
            state.backfilled_keys.add(bk)
            state.backfill_last_event[key] = c["ts"]
            ev = {"scanner": "displacement", "kind": "backfill_would_alert",
                  "backfill": True, "venue": venue, "instId": inst, "coin": base,
                  "price": c["close"], **r, "ts": now,
                  "gap_start_ts": pend["gap_start_ts"], "gap_end_ts": pend["gap_end_ts"]}
            if r.get("coin_tier") == "liquid_major" and r["vol_mult"] < DISP_CFG[venue]["vol"]:
                ev["comparison"] = "new_liquid_4x_band"
            elif venue == "hyperliquid" and r["vol_mult"] < 12.0:
                ev["comparison"] = "new_9x_band_would_miss_at_12x"
            events.append(ev); pend["events_found"] += 1
    stats = {"gap_start_ts": pend["gap_start_ts"], "gap_end_ts": pend["gap_end_ts"],
             "queue_total": pend["total"], "done": pend["done"],
             "remaining": len(pend["queue"]), "chunk_events": len(events),
             "events_found_total": pend["events_found"],
             "near_misses_in_chunk": near_count, "fetch_errors": errors,
             "universe": f"top{BACKFILL_TOP_N}_by_24h_volume_per_venue"}
    if not pend["queue"]:
        state.pending_backfill = None
        stats["complete"] = True
    return events, stats

# ---------------- main loop ----------------
def fetch_universes():
    out = []
    for venue, fn in (("blofin", blofin_universe), ("hyperliquid", hl_universe)):
        try:
            out.append((venue, fn()))
        except Exception as e:
            out.append((venue, {"error": str(e)[:200]}))
    return out

def poll(state, poll_no):
    now = int(time.time())
    gap_event = None
    if state.last_poll_ts and now - state.last_poll_ts > GAP_MIN_SEC:
        gap_event = {"kind": "polling_gap", "gap_start_ts": state.last_poll_ts,
                     "gap_end_ts": now, "duration_sec": now - state.last_poll_ts}
        state.gaps.append(gap_event)
    state.last_poll_ts = now
    universes = fetch_universes()
    if gap_event and gap_event["duration_sec"] >= BACKFILL_MIN_GAP_SEC \
            and not state.pending_backfill:
        queue = []
        for venue, uni in universes:
            if isinstance(uni, dict):
                continue
            top = sorted(uni, key=lambda x: -x.get("vol_quote_24h", 0))[:BACKFILL_TOP_N]
            queue += [[venue, u["instId"], u["base"]] for u in top]
        state.pending_backfill = {"gap_start_ts": gap_event["gap_start_ts"],
                                  "gap_end_ts": gap_event["gap_end_ts"], "queue": queue,
                                  "total": len(queue), "done": 0, "events_found": 0}
    try:
        cv_map = blofin_contract_values()
    except Exception:
        cv_map = {}
    btc_now = None
    for venue, uni in universes:
        if venue == "blofin" and not isinstance(uni, dict):
            btc_now = next((u["last"] for u in uni if u["instId"] == "BTC-USDT"), None)
    btc_pct = btc_15m_pct(state.hist.get("blofin:BTC-USDT", []), now, btc_now)

    results = {}
    for mode in ("spike", "flush"):
        try:
            results[f"oi_{mode}"] = oi_scan(state, mode, universes, cv_map, btc_pct, now)
        except Exception as e:
            results[f"oi_{mode}"] = ([], [], [{"kind": "scanner_error",
                                               "error": str(e)[:200]}])
    try:
        disp_events, disp_capped, disp_near, disp_stats = disp_scan(
            state, universes, btc_pct, now)
    except Exception as e:
        disp_events, disp_capped, disp_near, disp_stats = [], [], [], {"error": str(e)[:200]}
    results["displacement"] = (disp_events, disp_capped, disp_near)

    # absorption stage-2 (does not count vs cap/cooldown)
    absorption, absorption_checks, still = [], [], []
    for pend in state.pending_flush:
        status, ev = absorption_check(pend, cv_map, now)
        if status == "waiting":
            still.append(pend)
        elif status == "confirmed":
            absorption.append(ev); state.counts["absorption_confirmed"] += 1
        elif status == "rejected":
            absorption_checks.append(ev)
    state.pending_flush = still

    backfill_events, backfill_stats = process_backfill(state, universes, now)

    # append snapshots AFTER scans (ref = ~5m-old snap, not current poll)
    for venue, uni in universes:
        if isinstance(uni, dict):
            continue
        for u in uni:
            key = f"{venue}:{u['instId']}"
            snaps = [s for s in state.hist.get(key, []) if now - s[0] <= 20 * 60]
            snaps.append([now, u["oi_usd"], u["last"], u.get("vol_quote_24h", 0)])
            state.hist[key] = snaps

    discord = {}
    for k, (events, _c, _n) in results.items():
        if events:
            log({"kind": "would_alerts" if not LIVE else "alerts", "scanner": k,
                 "mode": MODE, "ts": now, "time_dhaka": dhaka(now), "events": events})
            discord[k] = post_alerts(k, events)
    if absorption:
        log({"kind": "absorption_confirmed", "mode": MODE, "ts": now,
             "time_dhaka": dhaka(now), "events": absorption})
        discord["oi_flush_absorption"] = post_alerts("oi_flush", absorption)
    near_all = {k: v[2][:20] for k, v in results.items() if v[2]}
    if near_all or absorption_checks or backfill_events:
        log({"kind": "near_misses", "ts": now, "time_dhaka": dhaka(now),
             "near_misses": near_all, "absorption_checks": absorption_checks,
             "backfill_alerts": backfill_events, "backfill_stats": backfill_stats})
    uni_counts = {v: (len(u) if not isinstance(u, dict) else u) for v, u in universes}
    log({"kind": "heartbeat", "poll": poll_no, "ts": now, "time_dhaka": dhaka(now),
         "mode": MODE, "universe": uni_counts,
         "would_alerts_this_poll": {k: len(v[0]) for k, v in results.items()},
         "capped_this_poll": {k: len(v[1]) for k, v in results.items()},
         "absorption_confirmed_this_poll": len(absorption),
         "pending_flush": len(still), "gap_event": gap_event,
         "btc_15m_pct": round(btc_pct, 3) if btc_pct is not None else None,
         "disp_stats": disp_stats, "discord": discord,
         "totals": dict(state.counts)})

def main():
    start = time.time()
    state = State()
    log({"kind": "start", "version": WORKER_VERSION, "mode": MODE, "time_dhaka": dhaka(int(start)),
         "poll_sec": POLL_SEC, "max_runtime_sec": MAX_RUNTIME_SEC,
         "note": "warmup: OI history rebuilds ~5m after (re)start; "
                 "cooldown/cap state resets on restart",
         "webhooks_configured": {k: bool(os.environ.get(v)) for k, v in WEBHOOK_ENV.items()}})
    poll_no = 0
    while True:
        poll_no += 1
        t0 = time.time()
        try:
            poll(state, poll_no)
        except Exception as e:
            log({"kind": "poll_error", "poll": poll_no, "error": str(e)[:300]})
        if MAX_POLLS and poll_no >= MAX_POLLS:
            break
        elapsed = time.time() - start
        if elapsed + POLL_SEC > MAX_RUNTIME_SEC:
            break
        time.sleep(max(0, POLL_SEC - (time.time() - t0)))
    log({"kind": "exit", "reason": "runtime_cap_reached" if not MAX_POLLS else "max_polls",
         "polls": poll_no, "runtime_sec": round(time.time() - start),
         "time_dhaka": dhaka(int(time.time())), "totals": dict(state.counts),
         "gaps": state.gaps})

# ---------------- fabricated-data self-test (no network, no posting) ----------------
def selftest():
    assert MODE != "live" or True
    # displacement: 21 flat candles then a 10x-volume, wide, strong-close candle
    cs = [{"ts": i * 300000, "open": 100.0, "high": 100.2, "low": 99.8,
           "close": 100.0, "vol_quote": 10_000.0, "confirm": "1"} for i in range(21)]
    cs.append({"ts": 21 * 300000, "open": 100.0, "high": 102.0, "low": 99.9,
               "close": 101.9, "vol_quote": 200_000.0, "confirm": "1"})
    r = disp_evaluate(cs, "blofin")
    assert r and "near" not in r and r["direction"] == "bullish_displacement", r
    # embed formatting for each scanner shape
    spike = {"coin": "TAO", "strength": "single_venue", "venue": "hyperliquid",
             "direction": "aggressive_selling_new_shorts", "oi_change_pct_5m": 10.58,
             "oi_change_usd_5m": 2767775, "flow_dominant_side": "sell",
             "flow_dominant_share": 0.95, "flow_dominant_usd": 3124135,
             "price_change_pct_5m": -3.173, "funding_flag": "crowded",
             "funding_8h_pct": -0.27, "funding_interpretation": "late_leverage_warning",
             "btc_trend_tag": "btc_neutral", "price": 158.665}
    emb = build_embed("OI Spike", spike)
    assert emb["username"] == "LYNX Alerts" and "TAO" in emb["embeds"][0]["title"]
    assert "late_leverage_warning" in emb["embeds"][0]["fields"][0]["value"]
    flush = {"coin": "PEPE", "strength": "both_venues", "venues": [
        {"venue": "blofin", "direction": "long_flush",
         "alert_type": "exhaustion_fade_watch", "oi_change_pct_5m": -3.1,
         "oi_change_usd_5m": -900000, "price_change_pct_5m": -1.4, "price": 0.001},
        {"venue": "hyperliquid", "direction": "long_flush",
         "alert_type": "exhaustion_fade_watch", "oi_change_pct_5m": -2.8,
         "oi_change_usd_5m": -700000, "price_change_pct_5m": -1.2, "price": 0.001}]}
    emb2 = build_embed("OI Flush (proxy)", flush)
    assert "BOTH venues" in emb2["embeds"][0]["title"]
    assert len(emb2["embeds"][0]["fields"]) == 2
    # shadow never posts even with events + fake env
    os.environ["DISCORD_WEBHOOK_OI_SPIKE"] = "https://example.invalid/hook"
    if not LIVE:
        assert post_alerts("oi_spike", [spike]) == []
    # funding / btc tag logic
    assert funding_fields(-0.0027, -1)["funding_interpretation"] == "late_leverage_warning"
    assert funding_fields(-0.0027, -1)["squeeze_gate_passed"] is True  # TAO -0.27%
    assert funding_fields(0.0015, -1)["funding_interpretation"] == "squeeze_fuel"
    assert funding_fields(0.0012, -1)["funding_interpretation"] == "crowded_against_flow"
    assert funding_fields(0.0012, -1)["squeeze_gate_passed"] is False
    # setup labels: extended > squeeze > continuation; flush = exhaustion fade
    assert setup_fields(1, 0.01, 1, 16)["setup_label"] == "exhaustion_late_chase"
    assert setup_fields(-1, -0.27, -1, -3)["setup_label"] == "squeeze_candidate"
    assert setup_fields(1, 0.02, 0.5, 2)["setup_label"] == "trend_continuation"
    assert setup_fields(1, 0.2, 0, 0, scanner="oi_flush")["setup_tag"] == "[EXHAUSTION FADE]"
    # invalidation from trigger candle
    ctx = candle_context(cs, 1, ref_price=99.5)
    assert ctx["invalidation_level"] == 99.9 and ctx["oi_buildup_start_price"] == 99.5
    # liquid displacement 4x: 5x volume passes for BTC, fails 6x for alt
    cs2 = [{**c, "vol_quote": 30_000.0} for c in cs]; cs2[-1] = {**cs[-1], "vol_quote": 150_000.0}
    assert "near" not in disp_evaluate(cs2, "blofin", "BTC")
    assert "near" in disp_evaluate(cs2, "blofin", "PEPE")
    assert btc_tag("ETH", 1, -0.5)["btc_trend_tag"] == "btc_headwind"
    assert btc_tag("BTC", 1, -0.5) == {}
    # cap merge: 7 raw same-poll alerts -> 6 events + 1 capped
    st = State()
    raw = [{"coin": f"C{i}", "venue": "blofin"} for i in range(7)]
    ev, capped = merge_and_cap(st, "oi_spike", raw, int(time.time()), lambda a: a["coin"])
    assert len(ev) == 6 and len(capped) == 1, (len(ev), len(capped))
    print(json.dumps({"selftest": "ok", "disp_sample": r,
                      "spike_embed_title": emb["embeds"][0]["title"],
                      "flush_embed_title": emb2["embeds"][0]["title"]}))

if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    else:
        main()
