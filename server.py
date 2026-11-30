"""
Fall Alert Cloud Server  (Render)
- بيستقبل أحداث من الـ ESP-01:  POST /event  (نص CSV)
- بيبعت تنبيه Telegram لو الحدث FALL / SPO2 / HR
- بيعرض لوحة ويب (dashboard.html) على  /  وبتطلب المفتاح لعرض البيانات
- (اختياري) بيحفظ الأحداث في Supabase

صيغة الحدث (سطر واحد):  TYPE,prob,hr,spo2,lat,lon,fix
  TYPE: TELE (قياس دوري) | SUSP (اشتباه سقوط: بدأ عدّاد الإلغاء) | CANC (المستخدم ألغى)
        | FALL (سقوط مؤكد) | SPO2 | HR
  fix : 0 مفيش GPS | 1 GPS حي | 2 موقع تجريبي | 3 آخر موقع معروف (قديم)

Environment variables (من إعدادات Render، مش من الكود):
  API_KEY            مفتاح سري مشترك مع الـ ESP (إجباري)
  TELEGRAM_TOKEN     توكن البوت
  TELEGRAM_CHAT_ID   رقم المحادثة (ممكن أكتر من واحد مفصولين بفاصلة)
  SUPABASE_URL, SUPABASE_KEY   (اختياري)
"""
import collections
import hmac
import os
import pathlib
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, Response, jsonify, request

API_KEY = os.environ.get("API_KEY", "")
TG_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TG_CHATS = [c.strip() for c in os.environ.get("TELEGRAM_CHAT_ID", "").split(",") if c.strip()]
SB_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SB_KEY = os.environ.get("SUPABASE_KEY", "")
TZ = ZoneInfo("Africa/Cairo")

ALERT_TYPES = {"FALL", "SPO2", "HR"}             # بتتبعت تليجرام
ALL_TYPES = ALERT_TYPES | {"TELE", "SUSP", "CANC"}
SUSP_WINDOW_S = 30        # حالة "اشتباه" بتفضل 30 ثانية (عدّاد الإلغاء 20 ثانية + هامش)
FALL_HOLD_S = 600         # حالة "سقوط" بتفضل 10 دقايق أو لحد ما حد يضغط "تم الاطمئنان"
OFFLINE_S = 30            # الجهاز يعتبر غير متصل لو آخر حدث أقدم من كده
DEDUP_S = 30              # نفس التنبيه خلال 30 ثانية = إعادة إرسال، ما يتبعتش تليجرام تاني
SERIES_MAX = 360          # آخر ساعة من القياسات (قياس كل 10 ثواني)
CHART_WINDOW_S = 20 * 60
FIX_TEXT = {0: "Unavailable (no GPS fix)", 1: "Live GPS", 2: "Test location (Demo)",
            3: "Last known location (outdated)"}

app = Flask(__name__)
LOCK = threading.Lock()
LAST = {}                                     # آخر قيمة معروفة لكل مؤشر: {"hr": (قيمة, وقت), ...}
SERIES = collections.deque(maxlen=SERIES_MAX) # القياسات الدورية (TELE) للرسوم
HISTORY = collections.deque(maxlen=200)       # كل الأحداث ما عدا TELE (سقوط/اشتباه/إلغاء/تحذيرات)
LAST_SEEN = 0.0                               # وقت آخر حدث من الجهاز
ACK_TS = 0.0                                  # آخر مرة اتضغط "تم الاطمئنان"
_last_sb_tele = 0.0
TG_OK = {}                                    # آخر وقت تليجرام نجح لكل نوع تنبيه (لمنع التكرار)


# ---------------------------------------------------------------- Supabase (اختياري)
def _sb_headers():
    h = {"apikey": SB_KEY, "Content-Type": "application/json", "Prefer": "return=minimal"}
    if SB_KEY.startswith("eyJ"):              # مفتاح قديم (JWT)
        h["Authorization"] = "Bearer " + SB_KEY
    return h


def sb_insert(ev):
    if not (SB_URL and SB_KEY):
        return
    try:
        row = {"ts": datetime.fromtimestamp(ev["ts"], ZoneInfo("UTC")).isoformat(),
               "type": ev["type"], "prob": ev["prob"], "hr": ev["hr"], "spo2": ev["spo2"],
               "lat": ev["lat"], "lon": ev["lon"], "fix": ev["fix"]}
        requests.post(f"{SB_URL}/rest/v1/events", json=row, headers=_sb_headers(), timeout=8)
    except Exception as e:                    # التخزين مش لازم يوقّف الإنذار
        print("supabase insert failed:", e, flush=True)


def sb_load():
    if not (SB_URL and SB_KEY):
        return
    try:
        r = requests.get(f"{SB_URL}/rest/v1/events", headers=_sb_headers(), timeout=8,
                         params={"select": "*", "type": "neq.TELE", "order": "ts.desc", "limit": "50"})
        if r.status_code == 200:
            for row in reversed(r.json()):
                ts = datetime.fromisoformat(row["ts"].replace("Z", "+00:00")).timestamp()
                HISTORY.append({"ts": ts, "type": row["type"], "prob": row["prob"], "hr": row["hr"],
                                "spo2": row["spo2"], "lat": row["lat"], "lon": row["lon"],
                                "fix": row["fix"]})
            print(f"loaded {len(HISTORY)} history rows from supabase", flush=True)
        else:
            print("supabase load status", r.status_code, r.text[:200], flush=True)
    except Exception as e:
        print("supabase load failed:", e, flush=True)


# ---------------------------------------------------------------- Telegram
def _fmt_time(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M:%S")


def build_message(ev):
    t = ev["type"]
    head = {"FALL": "🚨 Fall Alert", "SPO2": "⚠️ Warning: Low Oxygen",
            "HR": "⚠️ Warning: Abnormal Heart Rate"}.get(t, "ℹ️ Message")
    lines = [head, f"Time: {_fmt_time(ev['ts'])}"]
    if t == "FALL":
        lines.append(f"Fall probability: {ev['prob'] * 100:.0f}%")
    lines.append(f"Heart rate: {ev['hr']:.0f} bpm  |  SpO2: {ev['spo2']:.0f}%")
    if ev["fix"] in (1, 2, 3):
        lines.append(f"Location: {FIX_TEXT[ev['fix']]}")
        lines.append(f"https://maps.google.com/?q={ev['lat']:.6f},{ev['lon']:.6f}")
    else:
        lines.append("Location: " + FIX_TEXT.get(ev["fix"], "Unavailable"))
    lines.append("— Automated message from a prototype device. Please check on the person.")
    return "\n".join(lines)


def send_telegram(text, lat=None, lon=None):
    """بيرجّع قائمة نتائج لكل chat. True لو وصلت لواحد على الأقل."""
    if not (TG_TOKEN and TG_CHATS):
        return False, ["telegram not configured"]
    results, ok_any = [], False
    base = f"https://api.telegram.org/bot{TG_TOKEN}"
    for chat in TG_CHATS:
        try:
            r = requests.post(base + "/sendMessage", json={"chat_id": chat, "text": text,
                              "disable_web_page_preview": True}, timeout=8)
            ok = r.status_code == 200
            if ok and lat is not None and lon is not None:
                requests.post(base + "/sendLocation", json={"chat_id": chat, "latitude": lat,
                              "longitude": lon}, timeout=8)
            ok_any = ok_any or ok
            results.append(f"{chat}: {'ok' if ok else r.status_code}")
        except Exception as e:
            results.append(f"{chat}: {type(e).__name__}")
    return ok_any, results


# ---------------------------------------------------------------- مساعدات
def _authorized(value):
    return bool(API_KEY) and hmac.compare_digest(value or "", API_KEY)


def parse_event(body):
    parts = body.strip().split(",")
    if len(parts) != 7 or parts[0] not in ALL_TYPES:
        raise ValueError("bad format")
    t = parts[0]
    prob, hr, spo2, lat, lon = (float(x) for x in parts[1:6])
    fix = int(parts[6])
    if not (0 <= prob <= 1) or not (-90 <= lat <= 90) or not (-180 <= lon <= 180) or fix not in (0, 1, 2, 3):
        raise ValueError("bad values")
    return {"ts": time.time(), "type": t, "prob": prob, "hr": hr, "spo2": spo2,
            "lat": lat, "lon": lon, "fix": fix}


# ---------------------------------------------------------------- Routes
def _day_start(now):
    d = datetime.fromtimestamp(now, TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    return d.timestamp()


def _last_of(types):
    for e in reversed(HISTORY):
        if e["type"] in types:
            return e
    return None


def compute_state(now):
    """طبيعي / اشتباه / سقوط. آخر حدث من (SUSP, CANC, FALL) هو اللي بيحدد."""
    e = _last_of({"SUSP", "CANC", "FALL"})
    if e is None:
        return {"name": "normal", "since": None}
    age = now - e["ts"]
    if e["type"] == "FALL" and e["ts"] > ACK_TS and age < FALL_HOLD_S:
        return {"name": "fall", "since": e["ts"]}
    if e["type"] == "SUSP" and age < SUSP_WINDOW_S:
        return {"name": "suspected", "since": e["ts"], "window": SUSP_WINDOW_S}
    return {"name": "normal", "since": e["ts"] if e["type"] == "CANC" else None}


def compute_stats(now):
    day = _day_start(now)
    today = [e for e in HISTORY if e["ts"] >= day]
    count = lambda t: sum(1 for e in today if e["type"] == t)
    hour = [s for s in SERIES if s["ts"] >= now - 3600]
    hrs = [s["hr"] for s in hour if s["hr"]]
    sps = [s["spo2"] for s in hour if s["spo2"]]
    return {"falls": count("FALL"), "suspected": count("SUSP"), "cancelled": count("CANC"),
            "vitals_alerts": count("SPO2") + count("HR"),
            "avg_hr": round(sum(hrs) / len(hrs)) if hrs else None,
            "min_spo2": round(min(sps)) if sps else None,
            "max_prob": round(max((s["prob"] for s in hour), default=0), 2) if hour else None}


@app.route("/health")
def health():
    return "ok"


@app.route("/event", methods=["POST"])
def event():
    global LAST_SEEN
    if not API_KEY:
        return "server not configured (API_KEY)", 500
    if not _authorized(request.headers.get("X-Key")):
        return "unauthorized", 401
    try:
        ev = parse_event(request.get_data(as_text=True)[:200])
    except (ValueError, UnicodeDecodeError):
        return "bad request", 400

    t = ev["type"]
    with LOCK:
        LAST_SEEN = ev["ts"]
        if ev["hr"] > 0:
            LAST["hr"] = (ev["hr"], ev["ts"])
        if ev["spo2"] > 0:
            LAST["spo2"] = (ev["spo2"], ev["ts"])
        if t in ("TELE", "SUSP", "FALL"):
            LAST["prob"] = (ev["prob"], ev["ts"])
        if ev["fix"] in (1, 2, 3):
            LAST["loc"] = {"lat": ev["lat"], "lon": ev["lon"], "fix": ev["fix"], "ts": ev["ts"]}
        if t == "TELE":
            SERIES.append({"ts": ev["ts"], "hr": ev["hr"] or None, "spo2": ev["spo2"] or None,
                           "prob": ev["prob"]})
        else:
            prev = _last_of({t}) if t in ALERT_TYPES else None
            is_retry = prev is not None and ev["ts"] - prev["ts"] < DEDUP_S
            if not is_retry:                       # إعادة الإرسال ما تتسجلش مرتين في السجل
                HISTORY.append(ev)
        duplicate = t in ALERT_TYPES and ev["ts"] - TG_OK.get(t, 0.0) < DEDUP_S   # تليجرام اتبعت فعلاً

    global _last_sb_tele
    if t != "TELE" or time.time() - _last_sb_tele > 60:
        if t == "TELE":
            _last_sb_tele = time.time()
        threading.Thread(target=sb_insert, args=(ev,), daemon=True).start()

    if t in ALERT_TYPES and not duplicate:
        has_loc = ev["fix"] in (1, 2, 3)
        ok, detail = send_telegram(build_message(ev), ev["lat"] if has_loc else None,
                                   ev["lon"] if has_loc else None)
        print(f"ALERT {t} prob={ev['prob']:.2f} telegram={detail}", flush=True)
        if not ok:
            return "telegram failed", 502
        TG_OK[t] = time.time()
    elif duplicate:
        print(f"duplicate {t} ignored (retry)", flush=True)
    return "OK"


@app.route("/api/events")
def api_events():
    if not _authorized(request.args.get("key")):
        return "unauthorized", 401
    now = time.time()
    with LOCK:
        vitals = {k: {"v": LAST[k][0], "ts": LAST[k][1]} for k in ("hr", "spo2", "prob") if k in LAST}
        series = [s for s in SERIES if s["ts"] >= now - CHART_WINDOW_S]
        history = list(HISTORY)[-40:][::-1]
        out = {"now": now, "online": bool(LAST_SEEN) and now - LAST_SEEN < OFFLINE_S,
               "last_seen": LAST_SEEN or None, "state": compute_state(now), "vitals": vitals,
               "loc": LAST.get("loc"), "series": series, "history": history,
               "stats": compute_stats(now), "threshold": 0.75, "chart_window": CHART_WINDOW_S}
    return jsonify(out)


@app.route("/api/ack", methods=["POST"])
def api_ack():
    """زرار "تم الاطمئنان" في اللوحة: بيرجّع الحالة لطبيعي بعد سقوط."""
    global ACK_TS
    if not _authorized(request.args.get("key")):
        return "unauthorized", 401
    with LOCK:
        ACK_TS = time.time()
    return jsonify({"ok": True})


@app.route("/test_telegram")
def test_telegram():
    if not _authorized(request.args.get("key")):
        return "unauthorized", 401
    ok, detail = send_telegram("✅ Test: the server can send Telegram messages.")
    return jsonify({"ok": ok, "detail": detail}), (200 if ok else 502)


@app.route("/")
def dashboard():
    page = pathlib.Path(__file__).with_name("dashboard.html").read_text(encoding="utf-8")
    return Response(page, mimetype="text/html")


sb_load()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
