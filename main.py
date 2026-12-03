import json, os
import asyncio
import threading
import logging
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import datetime, time as dt_time, timedelta, timezone
import time as time_module
from concurrent.futures import ThreadPoolExecutor
import re, html, hashlib
import urllib.request, urllib.parse
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime

import pandas as pd
import borsapy as bp
import pytz
import holidays

try:
    import websockets
except ImportError:
    websockets = None

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, BotCommand
from telegram.ext import Application, CommandHandler, MessageHandler, filters, ContextTypes, CallbackQueryHandler
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

# ==========================================
# --- AYARLAR ---
# ==========================================
BOT_TOKEN = os.environ.get("BOT_TOKEN")
TV_SESSION = os.environ.get("TV_SESSION")
TV_SESSION_SIGN = os.environ.get("TV_SESSION_SIGN")

CHAT_IDS_STR = os.environ.get("CHAT_IDS", "5066109900,8776376951")
try:
    CHAT_IDS = [int(cid.strip()) for cid in CHAT_IDS_STR.split(",")]
except ValueError:
    CHAT_IDS = [5066109900, 8776376951]

ADMIN_ID = CHAT_IDS[0] if CHAT_IDS else None

if not BOT_TOKEN:
    raise ValueError("❌ HATA: BOT_TOKEN bulunamadı!")

logging.basicConfig(format='%(asctime)s - %(levelname)s - %(message)s', level=logging.INFO, handlers=[logging.StreamHandler()])
logger = logging.getLogger(__name__)

DATA_DIR = os.getenv("DATA_DIR", "/tmp")
if DATA_DIR == "/tmp":
    logger.warning("⚠️ UYARI: DATA_DIR ayarlanmamış! Veriler /tmp klasörüne kaydedilecek ve her deploy'da SİLİNECEK! Lütfen Render'da Persistent Disk ekleyip DATA_DIR=/data olarak ayarlayın.")
else:
    logger.info(f"✅ Kalıcı veri dizini kullanılıyor: {DATA_DIR}")

KOSAN_AT_FILE = os.path.join(DATA_DIR, "kosan_at_trades.json")
TREND_TRACK_FILE = os.path.join(DATA_DIR, "trend_trackers.json")

last_error_time = {}
async def send_admin_alert(error_msg, error_key="general"):
    now = time_module.time()
    if error_key in last_error_time and (now - last_error_time[error_key]) < 900: return
    last_error_time[error_key] = now
    if ADMIN_ID:
        try: await bot_app.bot.send_message(chat_id=ADMIN_ID, text=f"🚨 <b>SİSTEM HATASI</b>\n{error_msg}", parse_mode="HTML")
        except Exception as e: logger.error(f"Admin uyarı gönderilemedi: {e}")

if TV_SESSION and TV_SESSION_SIGN:
    try:
        bp.set_tradingview_auth(session=TV_SESSION, session_sign=TV_SESSION_SIGN)
        logger.info("✅ Borsapy: TradingView canlı veri yetkisi alındı!")
    except Exception as e: logger.error(f"⚠️ TradingView Auth Hatası: {e}")
else: logger.info("ℹ️ TradingView çerezleri girilmedi. Gecikmeli veri.")

TIMEZONE = pytz.timezone("Europe/Istanbul")
TR_HOLIDAYS = holidays.Turkey(years=range(2024, 2031))

# ==========================================
# WHITE / RED LIST (VADELİ 1! OLARAK AYARLANDI)
# ==========================================
WHITE_LIST = ["EKGYO1!", "MGROS1!", "TRALT1!", "THYAO1!", "TRMET1!", "PGSUS1!", "KRDMD1!", "ODAS1!", "ALARK1!", "VESTL1!", "AKSEN1!", "TOASO1!", "ARCLK1!", "TTKOM1!", "SISE1!", "FROTO1!", "TKFEN1!", "HALKB1!", "GUBRF1!", "ASELS1!", "ASTOR1!", "PETKM1!", "KCHOL1!", "ISCTR1!"]
RED_LIST = ["EREGL1!", "SASA1!", "SAHOL1!", "AEFES1!", "AKBNK1!", "TAVHL1!", "GARAN1!", "SOKM1!", "ULKER1!", "BIMAS1!", "DOHOL1!", "TUPRS1!", "ENKAI1!", "XU030", "OYAKC1!", "BRSAN1!", "CIMSA1!", "VAKBN1!", "ENJSA1!", "TCELL1!", "YKBNK1!", "DOAS1!"]
ALL_SYMBOLS = WHITE_LIST + RED_LIST
BIST_STOCKS = [s for s in ALL_SYMBOLS if not s.startswith("XU")]

SECTORS = {"🏦 Bankacılık": ["GARAN", "YKBNK", "AKBNK", "ISCTR", "VAKBN", "HALKB"], "🏢 Holdingler": ["SAHOL", "KCHOL", "ALARK", "DOHOL"], "✈️ Havacılık": ["THYAO", "PGSUS", "TAVHL"], "⚡ Enerji": ["TUPRS", "AKSEN", "ENJSA", "ASTOR"], "🔩 Demir-Çelik & Metal": ["EREGL", "KRDMD", "BRSAN", "TRMET", "TRALT"], "🚗 Otomotiv": ["TOASO", "FROTO", "DOAS"], "🧪 Kimya": ["PETKM", "SASA", "GUBRF"], "🛒 Perakende": ["BIMAS", "MGROS", "SOKM"], "🏗️ İnşaat & Çimento": ["ENKAI", "TKFEN", "CIMSA", "OYAKC"], "📡 Telekomünikasyon": ["TCELL", "TTKOM"], "🛡️ Savunma": ["ASELS"], "🥤 Gıda & İçecek": ["AEFES", "ULKER"], "📺 Beyaz Eşya": ["ARCLK", "VESTL"], "🪟 Cam": ["SISE"], "🏘️ GYO": ["EKGYO"]}

# ==========================================
# SİNYAL PARAMETRELERİ
# ==========================================
TF_MINUTES = {"5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240, "1d": 1440, "1w": 10080}
KOSAN_RSI_PERIOD = 8; KOSAN_LONG_LEVEL = 75; KOSAN_SHORT_LEVEL = 35
SL_PCT = 1.5; WHITE_BASE_TP_PCT = 2.5; RED_BASE_TP_PCT = 1.5
WHITE_ZB_TP_PCT = 4.0; RED_ZB_TP_PCT = 3.0; ZB_LOOKBACK = 18; ZB_ORDER = 2; MAX_SIGNAL_LAG_MIN = 30

WHITE_PRIME_ALLOC = 100_000.0; WHITE_EARLY_ALLOC = 50_000.0; WHITE_OFF_ALLOC = 75_000.0
RED_PRIME_ALLOC = 50_000.0; RED_EARLY_ALLOC = 25_000.0; RED_OFF_ALLOC = 30_000.0

MARKET_OPEN_MSG_TIME = dt_time(9, 50); EARLY_WINDOW_START = dt_time(10, 0); EARLY_WINDOW_END = dt_time(11, 0); PRIME_START = dt_time(11, 0); PRIME_END = dt_time(17, 0); NO_NEW_ENTRY_AFTER = dt_time(17, 0)

KOSAN_AT_TRADES = {}; KOSAN_LAST_SIGNAL = {}
TREND_TRACKERS = {}
LATEST_PRICES = {}
KOSAN_DAILY_STATS = {"date": "", "signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0}
KOSAN_WEEKLY_STATS = {"week_key": "", "signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0}
STATE_LOCK = asyncio.Lock(); is_scanning = False; background_tasks = set()
DATA_CACHE = {}; CACHE_TTL = 60; EXECUTOR = ThreadPoolExecutor(max_workers=20); FETCH_SEM = asyncio.Semaphore(4)

# ==========================================
# YARDIMCI FONKSİYONLAR
# ==========================================
def is_arife(now): return now.month == 10 and now.day == 28
def is_trading_day(d): return d.weekday() <= 4 and d not in TR_HOLIDAYS
def is_market_open(now=None):
    now = now or datetime.now(TIMEZONE)
    if not is_trading_day(now.date()): return False
    if is_arife(now): return dt_time(9, 55) <= now.time() <= dt_time(13, 0)
    return dt_time(9, 55) <= now.time() <= dt_time(18, 10)
def get_real_lag_minutes(last_bar_time, tf):
    bar_close_time = last_bar_time + pd.Timedelta(minutes=TF_MINUTES.get(tf, 0)); now = datetime.now(TIMEZONE)
    if now < bar_close_time: return 0
    return int((now - bar_close_time).total_seconds() / 60)
def get_lag_emoji(minutes):
    if minutes <= 5: return "🟢"
    elif minutes <= 15: return "🟡"
    return "🔴"
def elapsed_text(entry_time):
    try: mins = int((datetime.now(TIMEZONE) - entry_time).total_seconds() // 60)
    except Exception: return "?"
    return f"{mins} dk" if mins < 60 else f"{mins // 60} sa {mins % 60} dk"
SCAN_TIME = None
def scan_txt():
    return (SCAN_TIME or datetime.now(TIMEZONE)).strftime("%H:%M")
def bar_txt(bar_time, tf):
    try: return f"{bar_time.strftime('%H:%M')}→{(bar_time + pd.Timedelta(minutes=TF_MINUTES[tf])).strftime('%H:%M')}"
    except Exception: return "?"
def closed_only(df, tf):
    if df is None or df.empty: return df
    now = datetime.now(TIMEZONE); close_t = df.index + pd.Timedelta(minutes=TF_MINUTES[tf]); mask = close_t <= now
    after_close = (df.index.date == now.date()) & (now.time() >= dt_time(18, 5)); return df[mask | after_close]

# ==========================================
# AKD MODÜLÜ (Veri Terminali WebSocket)
# ==========================================
# Render ortam değişkenleri:
#   AKD_WS_URL      -> (zorunlu) tarayıcıdan kopyalanan tam wss://...?init_data=... adresi
#   AKD_WS_ORIGIN   -> (opsiyonel) bağlantı reddedilirse Origin değeri (https://...)
#   AKD_BOFA_CODES  -> (opsiyonel) BofA'nın AKD'deki kurum kodu, virgülle birden fazla olabilir (varsayılan: MLB)
AKD_WS_URL = os.environ.get("AKD_WS_URL")
AKD_WS_ORIGIN = os.environ.get("AKD_WS_ORIGIN")
AKD_TIMEOUT = 10
AKD_COLLECT_SECS = 2
AKD_CACHE = {}; AKD_CACHE_TTL = 60
BOFA_CODES = {c.strip().upper() for c in os.environ.get("AKD_BOFA_CODES", "MLB").split(",") if c.strip()}
BOFA_STATE = {}

# Kurum kodu -> kısa ad. Bilinmeyen kodlar kodla gösterilir; eksikleri buraya ekleyebilirsin.
BROKER_NAMES = {"YKR": "Yapı Kr.", "AKM": "Ak Yat.", "GRM": "Garanti", "TAC": "Tacirler", "VKY": "Vakıf Yat.", "DZY": "Deniz Yat."}
for _c in BOFA_CODES: BROKER_NAMES[_c] = "BofA"

def akd_base(sym): return sym.replace("1!", "")

def _fmt_lot(n):
    a = abs(n)
    if a >= 1_000_000: return f"{n / 1_000_000:+.2f}M"
    if a >= 1_000: return f"{n / 1_000:+.0f}B"
    return f"{n:+d}"

def _is_bofa(r): return str(r.get("brokerage", "")).upper() in BOFA_CODES

try: AKD_WATCH_MINUTES = max(5, int(os.environ.get("AKD_WATCH_MINUTES", "10") or 10))
except ValueError: AKD_WATCH_MINUTES = 10
AKD_WATCH_PER_SYM = 4

def _akd_connect_kwargs():
    kw = {"open_timeout": 8, "max_size": 8_000_000}
    if AKD_WS_ORIGIN: kw["origin"] = AKD_WS_ORIGIN
    return kw

async def _akd_collect(ws, base, timeout):
    """Açık bir bağlantıda tek hisse için subscribe eder, akd_update mesajlarını birleştirir."""
    await ws.send(json.dumps({"type": "subscribe", "data": {"symbol": base}}))
    end = time_module.time() + timeout
    merged = {}; meta = None
    while time_module.time() < end:
        try: raw = await asyncio.wait_for(ws.recv(), timeout=max(0.5, end - time_module.time()))
        except asyncio.TimeoutError: break
        try: m = json.loads(raw)
        except Exception: continue
        d = m.get("data") or {}
        if m.get("type") == "market_update" and d.get("type") == "akd_update":
            inner = d.get("data") or {}
            if inner.get("symbol") == base and inner.get("rows"):
                for r in inner["rows"]:
                    if r.get("brokerage") and isinstance(r.get("net"), dict): merged[r["brokerage"]] = r
                meta = inner
                end = min(end, time_module.time() + AKD_COLLECT_SECS)
    try: await ws.send(json.dumps({"type": "unsubscribe", "data": {"symbol": base}}))
    except Exception: pass
    if not merged: return None
    return {"as_of": meta.get("as_of"), "sums": meta.get("sums") or {}, "rows": list(merged.values())}

async def _akd_handle_error(sym, e):
    msg = str(e)
    if AKD_WS_URL: msg = msg.replace(AKD_WS_URL, "***")
    code = getattr(getattr(e, "response", None), "status_code", None) or getattr(e, "status_code", None)
    tag = f"HTTP {code}" if code else type(e).__name__
    logger.warning(f"AKD hatası ({sym}): {type(e).__name__}: {msg} [{tag}]")
    err = (msg + " " + str(code or "")).lower()
    if code in (401, 403, 429) or any(k in err for k in ("401", "403", "forbidden", "unauthorized", "rejected", "invalid")):
        await send_admin_alert(f"🔑 <b>AKD bağlantısı reddedildi</b> [{tag}].\nAKD_WS_URL (init_data) süresi dolmuş, eksik kopyalanmış ya da sunucu engelliyor olabilir. Yeni adresi alıp Render ortam değişkenini güncelle. Sinyaller 'AKD alınamadı' notuyla devam ediyor.", "akd_auth")
        return f"bağlantı reddedildi [{tag}]"
    return f"bağlantı hatası [{tag}]"

async def fetch_akd(sym):
    """(akd_dict, hata_nedeni) döner. Başarılıysa hata_nedeni None."""
    base = akd_base(sym)
    if base.startswith("XU"): return None, "endeks"
    if not AKD_WS_URL: return None, "AKD_WS_URL ayarlı değil"
    if websockets is None: return None, "websockets kurulu değil"
    cached = AKD_CACHE.get(base)
    if cached and time_module.time() - cached[1] < AKD_CACHE_TTL: return cached[0], None
    try:
        async with websockets.connect(AKD_WS_URL, **_akd_connect_kwargs()) as ws:
            result = await _akd_collect(ws, base, AKD_TIMEOUT)
        if not result: return None, "zaman aşımı, AKD mesajı gelmedi"
        AKD_CACHE[base] = (result, time_module.time())
        return result, None
    except Exception as e:
        return None, await _akd_handle_error(sym, e)

def akd_top3(rows):
    buyers = sorted([r for r in rows if r["net"]["size"] > 0], key=lambda r: r["net"]["size"], reverse=True)[:3]
    sellers = sorted([r for r in rows if r["net"]["size"] < 0], key=lambda r: r["net"]["size"])[:3]
    return buyers, sellers

def bofa_update(base, rows):
    """BofA'nın net yönünü kaydeder; gün içinde yön değiştiyse flip bilgisini tutar."""
    row = next((r for r in rows if _is_bofa(r)), None)
    if not row: return
    size = row["net"]["size"]
    sign = 1 if size > 0 else (-1 if size < 0 else 0)
    if sign == 0: return
    now = datetime.now(TIMEZONE); today = now.date(); hhmm = now.strftime("%H:%M")
    st = BOFA_STATE.get(base)
    if not st or st["date"] != today:
        BOFA_STATE[base] = {"date": today, "sign": sign, "flip": None, "alerted": False}
    elif st["sign"] != sign:
        st["flip"] = {"from": st["sign"], "to": sign, "time": hhmm}
        st["sign"] = sign; st["alerted"] = False

def bofa_note(base, buyers, sellers):
    st = BOFA_STATE.get(base)
    if not st or not st.get("flip"): return ""
    if not any(_is_bofa(r) for r in buyers + sellers): return ""
    fl = st["flip"]; side = {1: "Alıcı", -1: "Satıcı"}
    return f"🔄 <b>BofA gün içinde {side[fl['from']]} → {side[fl['to']]} tarafına geçti</b> <i>({fl['time']} civarında fark edildi)</i>"

def format_akd(akd, direction, base, with_note=True):
    try:
        rows = akd.get("rows") or []
        pos_total = (akd.get("sums") or {}).get("pos") or 0
        bofa_update(base, rows)
        buyers, sellers = akd_top3(rows)
        if not buyers and not sellers: return ""
        name = lambda r: BROKER_NAMES.get(str(r["brokerage"]).upper(), r["brokerage"])
        def line(r):
            pct = f" %{abs(r['net']['size']) / pos_total * 100:.0f}" if pos_total else ""
            return f"{name(r)} {_fmt_lot(r['net']['size'])}{pct} (ort. {r['net']['cost']:.2f})"
        buy_sum = sum(r["net"]["size"] for r in buyers); sell_sum = abs(sum(r["net"]["size"] for r in sellers))
        out = [f"\n\n🏦 <b>AKD ({akd.get('as_of', '?')} itibarıyla)</b>"]
        if buyers: out.append("🟢 <b>Alıcı:</b> " + " | ".join(line(r) for r in buyers))
        if sellers: out.append("🔴 <b>Satıcı:</b> " + " | ".join(line(r) for r in sellers))
        if direction == "LONG": out.append(("✅ Alıcı tarafı ağır" if buy_sum > sell_sum else "⚠️ Satıcı tarafı ağır") + " <i>(ilk 3 kurum, günlük net)</i>")
        elif direction == "SHORT": out.append(("✅ Satıcı tarafı ağır" if sell_sum > buy_sum else "⚠️ Alıcı tarafı ağır") + " <i>(ilk 3 kurum, günlük net)</i>")
        if with_note:
            note = bofa_note(base, buyers, sellers)
            if note: out.append(note)
        return "\n".join(out)
    except Exception as e:
        logger.warning(f"AKD biçimlendirme hatası: {e}"); return ""

async def get_akd_text(sym, direction):
    base = akd_base(sym)
    if base.startswith("XU"): return ""
    try: akd, reason = await asyncio.wait_for(fetch_akd(sym), timeout=AKD_TIMEOUT + 6)
    except Exception as e:
        logger.warning(f"AKD alınamadı ({sym}): {e}"); akd, reason = None, "zaman aşımı"
    if not akd: return f"\n\n🏦 <b>AKD:</b> verisi alınamadı ⚠️ <i>({reason})</i>"
    txt = format_akd(akd, direction, base)
    return txt or "\n\n🏦 <b>AKD:</b> verisi alınamadı ⚠️ <i>(veri boş)</i>"

async def send_bofa_flip(sym, base, akd):
    st = BOFA_STATE[base]; fl = st["flip"]; side = {1: "ALICI", -1: "SATICI"}
    head = f"🔄 <b>BofA YÖN DEĞİŞTİRDİ - {sym}</b>\n{side[fl['from']]} ➜ <b>{side[fl['to']]}</b> <i>({fl['time']} civarında fark edildi)</i>"
    pos = KOSAN_AT_TRADES.get(sym); trk = TREND_TRACKERS.get(sym)
    pos_dir = (pos or trk or {}).get("direction")
    if pos_dir:
        aligned = (pos_dir == "LONG" and fl["to"] == 1) or (pos_dir == "SHORT" and fl["to"] == -1)
        head += f"\n📌 <b>{'Açık işlemin' if pos else 'Trend takibin'}:</b> {pos_dir} → " + ("✅ BofA yönünün lehine döndü" if aligned else "⚠️ BofA yönünün aleyhine döndü")
    else:
        head += "\nℹ️ <i>Açık işlemin yok; bilgi amaçlı BofA yön değişimi bildirimi.</i>"
    await send_all(head + format_akd(akd, None, base, with_note=False), pos.get("msg_ids") if pos else None)

async def akd_watch():
    """Tüm BIST listesinde BofA yön değişimini izler (açık pozisyonlar önce, tek bağlantı)."""
    if not AKD_WS_URL or websockets is None or not is_market_open(): return
    open_syms = [s for s in BIST_STOCKS if s in KOSAN_AT_TRADES or s in TREND_TRACKERS]
    ordered = open_syms + [s for s in BIST_STOCKS if s not in open_syms]
    try:
        async with websockets.connect(AKD_WS_URL, **_akd_connect_kwargs()) as ws:
            for sym in ordered:
                base = akd_base(sym)
                try:
                    akd = await _akd_collect(ws, base, AKD_WATCH_PER_SYM)
                    if not akd: continue
                    AKD_CACHE[base] = (akd, time_module.time())
                    rows = akd["rows"]; bofa_update(base, rows)
                    st = BOFA_STATE.get(base)
                    if not st or not st.get("flip") or st.get("alerted"): continue
                    buyers, sellers = akd_top3(rows)
                    if not any(_is_bofa(r) for r in buyers + sellers): continue
                    await send_bofa_flip(sym, base, akd)
                    st["alerted"] = True
                except websockets.exceptions.ConnectionClosed: raise
                except Exception as e: logger.warning(f"AKD izleme hatası ({sym}): {e}")
    except Exception as e:
        await _akd_handle_error("izleme", e)


# --- HAFTALIK FIBO SEVİYE HESABI VE UYARI KONTROLÜ ---
async def get_nearest_weekly_fibo_alert(sym, current_price, direction):
    try:
        df_w = await fetch_ohlc_async(sym, "1w", limit=10)
        if df_w is None or len(df_w) < 2: return ""
        
        prev_w = df_w.iloc[-2]
        pp = (prev_w['high'] + prev_w['low'] + prev_w['close']) / 3
        rng = prev_w['high'] - prev_w['low']
        
        # Sadece 0.5 ve 0.618 seviyelerine odaklanıyoruz
        target_levels = [0.5, 0.618]
        fib_prices = []
        for lvl in target_levels:
            fib_prices.append({"name": f"0.5 Destek", "price": pp - (rng * lvl), "type": "SUP"})
            fib_prices.append({"name": f"0.5 Direnç", "price": pp + (rng * lvl), "type": "RES"})
            fib_prices.append({"name": f"0.618 Destek", "price": pp - (rng * lvl), "type": "SUP"})
            fib_prices.append({"name": f"0.618 Direnç", "price": pp + (rng * lvl), "type": "RES"})
            
        # Fiyata %0.5'ten daha yakın olan seviyeleri bul
        alerts = []
        for f in fib_prices:
            dist_pct = abs(current_price - f["price"]) / current_price * 100
            if dist_pct < 0.5: # %0.5 yakınlık toleransı
                if direction == "LONG" and f["type"] == "SUP":
                    alerts.append(f"🎯 <b>FİBO UYARISI:</b> {f['name']} ({f['price']:.2f}) çok yakın! Tepki alımı gelebilir.")
                elif direction == "SHORT" and f["type"] == "RES":
                    alerts.append(f"🎯 <b>FİBO UYARISI:</b> {f['name']} ({f['price']:.2f}) çok yakın! Tepki satışı gelebilir.")
        
        if alerts:
            return "\n• " + "\n• ".join(alerts)
        return ""
    except Exception as e:
        logger.error(f"Fibo hesaplama hatası ({sym}): {e}")
        return ""

def save_trades():
    try:
        out_kosan = {}
        for k, v in KOSAN_AT_TRADES.items():
            t = v.copy()
            for f in ("entry_time", "last_bar"):
                if isinstance(t.get(f), (datetime, pd.Timestamp)): t[f] = t[f].isoformat()
            out_kosan[k] = t
        with open(KOSAN_AT_FILE + ".tmp", "w", encoding="utf-8") as f: json.dump(out_kosan, f, ensure_ascii=False, indent=2)
        os.replace(KOSAN_AT_FILE + ".tmp", KOSAN_AT_FILE)

        out_trend = {}
        for k, v in TREND_TRACKERS.items():
            t = v.copy()
            if isinstance(t.get("time"), (datetime, pd.Timestamp)): t["time"] = t["time"].isoformat()
            out_trend[k] = t
        with open(TREND_TRACK_FILE + ".tmp", "w", encoding="utf-8") as f: json.dump(out_trend, f, ensure_ascii=False, indent=2)
        os.replace(TREND_TRACK_FILE + ".tmp", TREND_TRACK_FILE)
    except Exception as e: logger.error(f"Trade kayıt hatası: {e}")

def _parse_dt(s):
    dt = datetime.fromisoformat(s); return TIMEZONE.localize(dt) if dt.tzinfo is None else dt

def load_trades():
    global KOSAN_AT_TRADES, TREND_TRACKERS
    if os.path.exists(KOSAN_AT_FILE):
        try:
            with open(KOSAN_AT_FILE, "r", encoding="utf-8") as f: loaded = json.load(f)
            for k, v in loaded.items():
                for fld in ("entry_time", "last_bar"):
                    if isinstance(v.get(fld), str): v[fld] = _parse_dt(v[fld])
                if "last_bar" not in v: v["last_bar"] = v["entry_time"]
                KOSAN_AT_TRADES[k] = v
            logger.info(f"✅ {len(KOSAN_AT_TRADES)} aktif Koşan At işlemi yüklendi.")
        except Exception as e: logger.error(f"Koşan At yükleme hatası: {e}")

    if os.path.exists(TREND_TRACK_FILE):
        try:
            with open(TREND_TRACK_FILE, "r", encoding="utf-8") as f: loaded = json.load(f)
            for k, v in loaded.items():
                if isinstance(v.get("time"), str): v["time"] = _parse_dt(v["time"])
                TREND_TRACKERS[k] = v
            logger.info(f"✅ {len(TREND_TRACKERS)} aktif Trend Takip işlemi yüklendi.")
        except Exception as e: logger.error(f"Trend yükleme hatası: {e}")

async def send_all(text, reply_ids=None):
    ids = {}
    for cid in CHAT_IDS:
        try:
            kw = {}
            if reply_ids and str(cid) in reply_ids: kw = {"reply_to_message_id": reply_ids[str(cid)], "allow_sending_without_reply": True}
            sent = await bot_app.bot.send_message(chat_id=cid, text=text, parse_mode="HTML", **kw); ids[str(cid)] = sent.message_id
        except Exception as e: logger.error(f"Telegram gönderim hatası ({cid}): {e}")
    return ids

def get_rsi(series, period=8):
    delta = series.diff(); gain = delta.where(delta > 0, 0); loss = -delta.where(delta < 0, 0)
    avg_gain = gain.ewm(alpha=1/period, adjust=False, min_periods=period).mean(); avg_loss = loss.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
    rs = avg_gain / avg_loss; return 100 - (100 / (1 + rs))

def fetch_ohlc(symbol, interval, limit=500):
    for attempt in range(3):
        try:
            df = bp.Ticker(symbol).history(period=f"{limit + 2} bar", interval=interval)
            if df is not None and not df.empty:
                df.columns = [str(c).lower() for c in df.columns]
                if not isinstance(df.index, pd.DatetimeIndex): df.index = pd.to_datetime(df.index)
                if df.index.tz is None: df.index = df.index.tz_localize(TIMEZONE)
                else: df.index = df.index.tz_convert(TIMEZONE)
                return df
        except Exception as e:
            logger.error(f"Veri çekme hatası ({symbol} {interval}): {e}"); time_module.sleep(2)
    return None

async def fetch_ohlc_async(symbol, interval, limit=500):
    cache_key = f"{symbol}_{interval}_{limit}"
    if cache_key in DATA_CACHE:
        cached_df, cache_time = DATA_CACHE[cache_key]
        if time_module.time() - cache_time < CACHE_TTL: return cached_df.copy()
    try:
        async with FETCH_SEM:
            await asyncio.sleep(0.3); loop = asyncio.get_running_loop()
            df = await asyncio.wait_for(loop.run_in_executor(EXECUTOR, fetch_ohlc, symbol, interval, limit), timeout=20.0)
            if df is not None: DATA_CACHE[cache_key] = (df, time_module.time())
            return df
    except asyncio.TimeoutError: logger.warning(f"Timeout: {symbol} {interval}"); return None
    except Exception as e: logger.error(f"Async Fetch Hatası ({symbol}): {e}"); return None

def is_white(symbol): return symbol in WHITE_LIST
def badge(symbol): return "⬜🏳️ WHITE LIST" if is_white(symbol) else "🟥🚩 RED LIST"
def is_prime(now_t): return PRIME_START <= now_t < PRIME_END
def is_early(now_t): return EARLY_WINDOW_START <= now_t < EARLY_WINDOW_END
def can_enter_now(now_t): return now_t < NO_NEW_ENTRY_AFTER

def get_alloc_and_label(symbol, now_t):
    white_flag = is_white(symbol)
    if is_prime(now_t): return (WHITE_PRIME_ALLOC if white_flag else RED_PRIME_ALLOC), "Verimli Saat (11:00-17:00)"
    if is_early(now_t): return (WHITE_EARLY_ALLOC if white_flag else RED_EARLY_ALLOC), "10:00-11:00 Dilimi"
    return (WHITE_OFF_ALLOC if white_flag else RED_OFF_ALLOC), "Saat Dışı"

def calc_sl_tp(avg_cost, direction, tp_pct):
    if direction == "LONG": return round(avg_cost * (1.0 - SL_PCT / 100.0), 4), round(avg_cost * (1.0 + tp_pct / 100.0), 4)
    return round(avg_cost * (1.0 + SL_PCT / 100.0), 4), round(avg_cost * (1.0 - tp_pct / 100.0), 4)

def record_exit(reason, tp_pct=0.0):
    for st in (KOSAN_DAILY_STATS, KOSAN_WEEKLY_STATS):
        if reason == "SL": st["sl"] += 1
        elif reason == "ZB_EXIT": st["zb_exit"] += 1
        elif reason == "TP":
            if abs(tp_pct - 4.0) < 1e-6: st["tp_4"] += 1
            elif abs(tp_pct - 3.0) < 1e-6: st["tp_3"] += 1
            elif abs(tp_pct - 2.5) < 1e-6: st["tp_2_5"] += 1
            elif abs(tp_pct - 1.5) < 1e-6: st["tp_1_5"] += 1

def _trend_record_close(sym, trade, exit_price, pnl, result):
    """Kapanan işlemi trend takibinin geçmişine yazar (2. aynı yönlü sinyalde TP vurgusu için)."""
    trk = TREND_TRACKERS.get(sym)
    if not trk or trk.get("direction") != trade["direction"]: return
    trk.setdefault("history", []).append({"dir": trade["direction"], "entry": float(trade["avg_cost"]), "exit": float(exit_price), "pnl": float(pnl), "result": result})
    trk["history"] = trk["history"][-5:]

def check_zeki_bey_series(rsi_series, idx, direction, lookback=18, order=2):
    min_needed = max(10, order * 2 + 3)
    if idx < min_needed: return False
    start_i = max(0, idx - (lookback - 1)); vals = rsi_series.iloc[start_i:idx + 1].dropna().values
    if len(vals) < min_needed: return False
    curr_val = float(vals[-1]); prev_val = float(vals[-2])
    def find_peaks(data, ord_n):
        peaks = []
        for i in range(ord_n, len(data) - ord_n):
            if data[i] == max(data[i - ord_n:i + ord_n + 1]): peaks.append(i)
        return peaks
    def find_troughs(data, ord_n):
        troughs = []
        for i in range(ord_n, len(data) - ord_n):
            if data[i] == min(data[i - ord_n:i + ord_n + 1]): troughs.append(i)
        return troughs
    if direction == "LONG":
        peaks = find_peaks(vals, order)
        if len(peaks) >= 2:
            p1, p2 = peaks[-2], peaks[-1]
            if p2 - p1 < order: return False
            slope = (vals[p2] - vals[p1]) / (p2 - p1)
            proj_curr = vals[p2] + slope * (len(vals) - 1 - p2); proj_prev = vals[p2] + slope * (len(vals) - 2 - p2)
            if prev_val <= proj_prev and curr_val > proj_curr: return True
    elif direction == "SHORT":
        troughs = find_troughs(vals, order)
        if len(troughs) >= 2:
            t1, t2 = troughs[-2], troughs[-1]
            if t2 - t1 < order: return False
            slope = (vals[t2] - vals[t1]) / (t2 - t1)
            proj_curr = vals[t2] + slope * (len(vals) - 1 - t2); proj_prev = vals[t2] + slope * (len(vals) - 2 - t2)
            if prev_val >= proj_prev and curr_val < proj_curr: return True
    return False

async def track_kosan(sym, df5, df_1h):
    trade = KOSAN_AT_TRADES[sym]; long = trade["direction"] == "LONG"; ids = trade.get("msg_ids")
    new = df5[df5.index > trade["last_bar"]]; closed = False; changed = False
    
    for ts, bar in new.iterrows():
        hi, lo, op = float(bar['high']), float(bar['low']), float(bar['open']); trade["last_bar"] = ts; changed = True
        sl_hit = lo <= trade["sl"] if long else hi >= trade["sl"]
        if sl_hit:
            exit_p = min(op, trade["sl"]) if long else max(op, trade["sl"])
            pnl = (exit_p - trade["avg_cost"]) / trade["avg_cost"] * 100 * (1 if long else -1)
            gap_txt = " (gap ile açılıştan)" if exit_p != trade["sl"] else ""
            reason = f"🛑 <b>STOP OLDU</b> ({exit_p:,.2f}){gap_txt}"; closed = True; exit_price = exit_p; break
            
        if trade["status"] == "WAITING_2ND":
            ema = float(bar['ema50'])
            if (long and lo <= ema) or ((not long) and hi >= ema):
                trade["entry2"] = ema
                prev_alloc = trade["allocated_tl"]
                add_alloc = prev_alloc / 2
                new_alloc = prev_alloc + add_alloc
                new_avg = ((trade["avg_cost"] * prev_alloc) + (ema * add_alloc)) / new_alloc
                
                trade["avg_cost"] = round(new_avg, 4)
                trade["allocated_tl"] = new_alloc
                trade["sl"], trade["tp"] = calc_sl_tp(trade["avg_cost"], trade["direction"], trade["tp_pct"])
                trade["status"] = "FULLY_ENTERED"
                save_trades()
                msg = (f"🔄 <b>{sym} - 2. GİRİŞ TETİKLENDİ ({add_alloc:,.0f} TL Eklendi)</b> 🔄\n"
                       f"Fiyat 5M EMA 50'ye ({ema:,.2f}) değdi.\n\n"
                       f"💰 <b>Toplam Tutar:</b> {trade['allocated_tl']:,.0f} TL\n"
                       f"💰 <b>Yeni Ortalama Maliyet:</b> {trade['avg_cost']:,.2f}\n"
                       f"🛑 <b>Yeni Stop (SL %{SL_PCT}):</b> {trade['sl']:,.2f}\n"
                       f"🎯 <b>Yeni TP (%{trade['tp_pct']}):</b> {trade['tp']:,.2f}")
                await send_all(msg, ids); continue
                
        tp_hit = hi >= trade["tp"] if long else lo <= trade["tp"]
        if tp_hit:
            pnl = (trade["tp"] - trade["avg_cost"]) / trade["avg_cost"] * 100 * (1 if long else -1)
            reason = f"🎯 <b>TP VURULDU (TAM KÂR)</b> ({trade['tp']:,.2f})"; closed = True; exit_price = trade["tp"]; break
            
    if closed:
        msg = (f"🚨 <b>{sym} İŞLEM KAPANDI</b> 🚨\n{reason}\n📊 <b>K/Z (ort. maliyete göre):</b> %{pnl:+.2f}\n🔎 <b>Tarama:</b> {scan_txt()} | <b>Tetikleyen 5M mum:</b> {bar_txt(ts, '5m')}\nYeni sinyaller aranıyor.")
        await send_all(msg, ids); _trend_record_close(sym, trade, exit_price, pnl, "TP" if "TP" in reason else "SL"); del KOSAN_AT_TRADES[sym]; save_trades()
        record_exit("TP" if "TP" in reason else "SL", trade["tp_pct"] if "TP" in reason else 0); return
        
    if df_1h is not None:
        if len(df_1h) > 20:
            rsi_series = get_rsi(df_1h['close'], 8); last_idx = len(df_1h) - 1
            
            if not trade.get("zb_teyit_sent", False):
                if check_zeki_bey_series(rsi_series, last_idx, trade["direction"], ZB_LOOKBACK, ZB_ORDER):
                    trade["zb_teyit_sent"] = True
                    msg = f"🕵️‍♂️ <b>ZEKİ BEY TEYİDİ - {sym}</b>\n1H RSI {trade['direction']} yönlü tepe/dip kırılımı gerçekleşti. İşlem teyit edildi."
                    await send_all(msg, ids)
                    save_trades()
                    
                    
    if changed: save_trades()

async def check_kosan_at(sym, xu_trend, df_1h_raw):
    try:
        has_trade = sym in KOSAN_AT_TRADES
        df_5m = await fetch_ohlc_async(sym, "5m", limit=500 if has_trade else 150)
        df_5m = closed_only(df_5m, "5m")
        if df_5m is None or len(df_5m) < 60: return
        df_5m = df_5m.copy(); df_5m['rsi'] = get_rsi(df_5m['close'], KOSAN_RSI_PERIOD); df_5m['ema50'] = df_5m['close'].ewm(span=50, adjust=False).mean()
        
        if has_trade:
            LATEST_PRICES[sym] = float(df_5m['close'].iloc[-1])
            await track_kosan(sym, df_5m, df_1h_raw); return
            
        if df_1h_raw is None or len(df_1h_raw) < 20: return
        df_1h = df_1h_raw.copy(); df_1h['rsi_1h'] = get_rsi(df_1h['close'], 14)
        
        df_15m = None
        if not is_white(sym):
            df_15m_raw = await fetch_ohlc_async(sym, "15m", limit=150)
            if df_15m_raw is not None and not df_15m_raw.empty:
                df_15m = df_15m_raw.copy()
                df_15m['rsi15_8'] = get_rsi(df_15m['close'], 8)
        
        df = pd.merge_asof(df_5m[['open', 'high', 'low', 'close', 'rsi', 'ema50']].sort_index(), df_1h[['rsi_1h']].sort_index(), left_index=True, right_index=True, direction='backward')
        if df_15m is not None:
            df = pd.merge_asof(df.sort_index(), df_15m[['rsi15_8']].sort_index(), left_index=True, right_index=True, direction='backward')
        
        df = df.dropna()
        if len(df) < 2: return
        bar_time = df.index[-1]
        if KOSAN_LAST_SIGNAL.get(sym) == bar_time: return
        lag_dk = get_real_lag_minutes(bar_time, "5m")
        if lag_dk > MAX_SIGNAL_LAG_MIN: return
        now_t = datetime.now(TIMEZONE).time()
        if not can_enter_now(now_t): return
        curr, prev = df.iloc[-1], df.iloc[-2]
        
        long_cond = (prev['rsi'] <= KOSAN_LONG_LEVEL and curr['rsi'] > KOSAN_LONG_LEVEL and curr['close'] > curr['ema50'] and curr['rsi_1h'] > 50 and xu_trend == 1)
        short_cond = (prev['rsi'] >= KOSAN_SHORT_LEVEL and curr['rsi'] < KOSAN_SHORT_LEVEL and curr['close'] < curr['ema50'] and curr['rsi_1h'] < 50 and xu_trend == -1)
        
        if not is_white(sym):
            long_cond = long_cond and (curr.get('rsi15_8', 0) > 60)
            short_cond = short_cond and (curr.get('rsi15_8', 100) < 40)
            
        if not (long_cond or short_cond): return
        direction = "LONG" if long_cond else "SHORT"; entry = float(curr['close'])
        LATEST_PRICES[sym] = entry
        tp_pct = WHITE_BASE_TP_PCT if is_white(sym) else RED_BASE_TP_PCT
        alloc_tl, saat_etiket = get_alloc_and_label(sym, now_t); sl, tp = calc_sl_tp(entry, direction, tp_pct)
        xu_text = "📈 <b>Yukarı</b>" if xu_trend == 1 else "📉 <b>Aşağı</b>"; dir_emoji = "📈" if long_cond else "📉"
        
        msg = (f"🐎 <b>KOŞAN AT SİNYALİ ({direction}) - {sym} [5M]</b> 🐎\n"
               f"{badge(sym)} | <i>{saat_etiket}</i>\n"
               f"✅ <b>1. Giriş: {alloc_tl:,.0f} TL</b>\n\n"
               f"{dir_emoji} <b>Yön:</b> {direction}\n"
               f"📊 <b>1H RSI(14):</b> {curr['rsi_1h']:.1f} | <b>5M RSI(8):</b> {curr['rsi']:.1f}\n"
               + (f"⏱ <b>15M RSI(8):</b> {curr['rsi15_8']:.1f} (Red List Filtresi)\n" if not is_white(sym) else "")
               + f"🌍 <b>Endeks (XU30):</b> {xu_text}\n\n"
               f"💰 <b>1. Giriş (Sinyal):</b> {entry:,.2f}\n"
               f"⏳ <b>2. Giriş Bekleniyor:</b> 5M EMA 50 ({curr['ema50']:,.2f})\n"
               f"🛑 <b>İlk Stop (SL %{SL_PCT}):</b> {sl:,.2f}\n"
               f"🎯 <b>TP (%{tp_pct}):</b> {tp:,.2f}\n\n"
               f"⏱ <b>Veri Gecikmesi:</b> {get_lag_emoji(lag_dk)} {lag_dk} dk\n"
               f"🔎 <b>Tarama:</b> {scan_txt()} | <b>Sinyal mumu (5M):</b> {bar_txt(bar_time, '5m')}")
        
        zeki_sent = False
        if df_1h_raw is not None and len(df_1h_raw) > 20:
            rsi_series = get_rsi(df_1h_raw['close'], 8); last_idx = len(df_1h_raw) - 1
            zb_signal = check_zeki_bey_series(rsi_series, last_idx, direction, ZB_LOOKBACK, ZB_ORDER)
            if zb_signal:
                msg += (f"\n\n🕵️‍♂️ <b>Zeki Bey Özel Sinyali!</b>\n1H RSI tepe/dip kırılımı gerçekleşti."); zeki_sent = True
        
        # --- AKD (alınamazsa "AKD verisi alınamadı" notu düşer) ---
        msg += await get_akd_text(sym, direction)
                
        # --- AKILLI TREND TAKİP SİNYAL MANTIĞI ---
        trend_msg = ""; highlight_banner = ""
        if sym not in TREND_TRACKERS:
            TREND_TRACKERS[sym] = {"direction": direction, "count": 1, "entry": entry, "time": datetime.now(TIMEZONE), "history": []}
            trend_msg = f"\n\n📌 <b>1. SİNYAL (Trend Başlangıcı)</b>\n• Ters sinyal gelene kadar takip edilebilir."
        else:
            trk = TREND_TRACKERS[sym]
            if trk["direction"] == direction:
                trk["count"] += 1
                # Geçmişi kontrol et
                history_str = ""
                if "history" in trk and trk["history"]:
                    history_str = "\n\n📜 <b>Geçmiş İşlemler:</b>\n"
                    for h in trk["history"]:
                        res_icon = "✅" if h["result"] == "TP" else "❌"
                        history_str += f"{res_icon} {h['dir']} Giriş: {h['entry']:.2f} | Çıkış: {h['exit']:.2f} (%{h['pnl']:+.2f})\n"
                
                # Son işlemin sonucuna göre akıllı yorum
                last_result_msg = ""
                if "history" in trk and trk["history"]:
                    last_trade = trk["history"][-1]
                    if last_trade["result"] == "TP":
                        last_result_msg = f"🔥 <b>MOMENTUM KAZANILDI:</b> Önceki işlem TP oldu!"
                    elif last_trade["result"] == "SL":
                        last_result_msg = f"⚠️ <b>TREND HENÜZ BAŞLAMADI:</b> Önceki işlem SL oldu."
                
                if trk.get("history") and trk["history"][-1]["result"] == "TP":
                    highlight_banner = f"🟢🟢🟢 <b>{trk['count']}. {direction} SİNYALİ — ÖNCEKİ İŞLEM TP OLDU, TREND DEVAM EDİYOR!</b> 🟢🟢🟢"
                # Fibo Uyarısını çek
                fibo_alert = await get_nearest_weekly_fibo_alert(sym, entry, direction)
                
                trend_msg = f"\n\n➕ <b>TREND EKLEMESİ ({direction} #{trk['count']})</b>\n• İlk Giriş: {trk['entry']:,.2f} | Şu An: {entry:,.2f}\n• {last_result_msg}"
                if history_str: trend_msg += history_str
                if fibo_alert: trend_msg += "\n" + fibo_alert
                
            else:
                # Yön değişti, geçmişi sıfırla
                trend_msg = f"\n\n🔄 <b>TREND DÖNÜŞÜ ({trk['direction']} -> {direction})</b>\n• Yeni {direction} başlangıcı: {entry:,.2f}"
                TREND_TRACKERS[sym] = {"direction": direction, "count": 1, "entry": entry, "time": datetime.now(TIMEZONE), "history": []}
        
        msg += trend_msg
        if highlight_banner: msg = highlight_banner + "\n\n" + msg
                
        ids = await send_all(msg)
        KOSAN_LAST_SIGNAL[sym] = bar_time
        KOSAN_AT_TRADES[sym] = {"symbol": sym, "direction": direction, "entry1": entry, "entry2": None, "avg_cost": entry, "sl": sl, "tp": tp, "tp_pct": tp_pct, "status": "WAITING_2ND", "zeki_sent": zeki_sent, "zb_teyit_sent": False, "zb_exit_sent": False, "entry_time": datetime.now(TIMEZONE), "last_bar": bar_time, "msg_ids": ids, "allocated_tl": alloc_tl}
        save_trades(); KOSAN_DAILY_STATS["signals"] += 1; KOSAN_WEEKLY_STATS["signals"] += 1
    except Exception as e: logger.error(f"Koşan At hatası ({sym}): {e}")

async def generate_market_summary(session_name):
    try:
        df_30m, df_1h = await asyncio.gather(fetch_ohlc_async("XU030", "30m", limit=500), fetch_ohlc_async("XU030", "1h", limit=500))
        if df_30m is None or df_1h is None: return
        today = datetime.now(TIMEZONE).date(); df_today = df_30m[df_30m.index.date == today]
        if df_today.empty: return
        if "Sabah" in session_name: session_df = df_today.between_time('09:55', '14:00'); time_str = "09:55 - 14:00"
        else: session_df = df_today.between_time('14:01', '18:05'); time_str = "14:01 - 18:05"
        if session_df.empty: return
        open_price = session_df['open'].iloc[0]; close_price = session_df['close'].iloc[-1]; high_price = session_df['high'].max(); low_price = session_df['low'].min()
        pct_change = ((close_price - open_price) / open_price) * 100; dist_to_high = ((high_price - close_price) / high_price) * 100; dist_to_low = ((close_price - low_price) / low_price) * 100
        if dist_to_high < 0.2: close_status = "🟢 Zirvede Kapattı (Güçlü)"
        elif dist_to_low < 0.2: close_status = "🔴 Dipte Kapattı (Zayıf)"
        else: close_status = "⚪ Orta Bölgede Kapattı"
        session_vol = session_df['volume'].sum(); past_vols = []
        for i in range(1, 4):
            past_date = today - pd.Timedelta(days=i); past_df = df_30m[df_30m.index.date == past_date]
            if not past_df.empty:
                if "Sabah" in session_name: p_vol = past_df.between_time('09:55', '14:00')['volume'].sum()
                else: p_vol = past_df.between_time('14:01', '17:54')['volume'].sum()
                past_vols.append(p_vol)
        avg_3d_vol = sum(past_vols) / len(past_vols) if past_vols else session_vol
        vol_change = ((session_vol - avg_3d_vol) / avg_3d_vol) * 100 if avg_3d_vol > 0 else 0
        if vol_change > 10: vol_status = f"🟢 Son 3 günün %{vol_change:.1f} ÜZERİNDE (Hacimli)"
        elif vol_change < -10: vol_status = f"🔴 Son 3 günün %{abs(vol_change):.1f} ALTINDA (Sessiz)"
        else: vol_status = "⚪ Normal Seviyede"
        stock_changes = {}; green_count = 0; red_count = 0
        def _inner_change(s):
            try:
                h = bp.Ticker(s).history(period="5d", interval="1d")
                if h is None or h.empty: return s, None
                h.columns = [str(c).lower() for c in h.columns]
                if len(h) >= 2: return s, ((h['close'].iloc[-1] - h['close'].iloc[-2]) / h['close'].iloc[-2]) * 100
            except Exception: pass
            return s, None
        sem_summary = asyncio.Semaphore(8)
        async def limited_change(s):
            async with sem_summary: return await asyncio.to_thread(_inner_change, s)
        results = await asyncio.gather(*[limited_change(s) for s in BIST_STOCKS])
        for sym, change in results:
            if change is None: continue
            stock_changes[sym] = change
            if change > 0: green_count += 1
            else: red_count += 1
        sector_lines = []
        for sector_name, stocks in SECTORS.items():
            sector_stocks = [s for s in stocks if s in stock_changes]
            if not sector_stocks: continue
            greens = sum(1 for s in sector_stocks if stock_changes[s] > 0); reds = len(sector_stocks) - greens
            avg_chg = sum(stock_changes[s] for s in sector_stocks) / len(sector_stocks)
            emoji = "🟢" if greens > reds else ("🔴" if reds > greens else "⚪")
            sector_lines.append((avg_chg, f"{emoji} {sector_name}: {greens}Y/{reds}K (Ort: %{avg_chg:+.2f})"))
        sector_lines.sort(key=lambda x: x[0], reverse=True); sector_text = "\n".join([line for _, line in sector_lines])
        rsi_1h = get_rsi(df_1h['close'], 8).iloc[-1]; ema50_30m = df_30m['close'].ewm(span=50, adjust=False).mean().iloc[-1]
        trend_status = "🟢 EMA 50 Üzerinde" if close_price > ema50_30m else "🔴 EMA 50 Altında"
        best_sector = sector_lines[0][1].split(":")[0] if sector_lines else ""; worst_sector = sector_lines[-1][1].split(":")[0] if sector_lines else ""
        if pct_change > 0 and vol_change > 0 and green_count > red_count: yorum = f"Alıcılar baskın. Özellikle {best_sector} sektörü öne çıkıyor. Long işlemler ön planda olabilir."
        elif pct_change < 0 and vol_change > 0 and red_count > green_count: yorum = f"Satıcılar baskın. {best_sector} sektörü direniyor ama genel görünüm zayıf. Short işlemler düşünülebilir."
        elif green_count > red_count and pct_change < 0: yorum = f"Endeks düşse de hisselerin çoğu yeşil. {best_sector} öne çıkıyor. Dönüş sinyali olabilir."
        elif red_count > green_count and pct_change > 0: yorum = f"Endeks yükselse de hisselerin çoğu kırmızı. {worst_sector} zayıf. Yükseliş inandırıcı değil."
        else: yorum = "Piyasa kararsız. Yön netleşene kadar beklemede kalmak mantıklı."
        msg = (f"🏛️ <b>BIST 30 (XU030) — {session_name} Özeti</b>\n⏱ ({time_str} Arası)\n\n📈 <b>Fiyat:</b> {close_price:,.2f} (%{pct_change:+.2f})\n📍 <b>Kapanış:</b> {close_status}\n\n📊 <b>Hacim:</b> {vol_status}\n\n🌡️ <b>Piyasa Genişliği:</b> {green_count} Yeşil / {red_count} Kırmızı\n\n🧭 <b>Trend:</b> 1H RSI: {rsi_1h:.1f} | 30m EMA 50: {ema50_30m:,.2f} ({trend_status})\n\n🏭 <b>Sektör Performansı:</b>\n{sector_text}\n\n💡 <b>Yorum:</b> {yorum}")
        await send_all(msg)
    except Exception as e: logger.error(f"Özet fonksiyonu hatası: {e}")

def build_positions_text():
    if not KOSAN_AT_TRADES and not TREND_TRACKERS:
        return "📭 Açık pozisyon bulunmuyor."
    
    lines = ["📋 <b>AÇIK POZİSYONLAR</b>\n"]
    
    if KOSAN_AT_TRADES:
        lines.append("🐎 <b>Koşan At (TP/SL'li):</b>")
        for sym, pos in list(KOSAN_AT_TRADES.items()):
            cur_p = LATEST_PRICES.get(sym, pos["avg_cost"]); is_long = pos["direction"] == "LONG"
            pnl_pct = ((cur_p - pos["avg_cost"]) / pos["avg_cost"]) * 100.0 * (1.0 if is_long else -1.0)
            icon = "🟢" if pnl_pct >= 0 else "🔴"
            lines.append(f"{icon} <b>{sym}</b> | <b>{pos['direction']}</b>\n   • Maliyet: <code>{pos['avg_cost']:.2f}</code> | Aktif: <code>{cur_p:.2f}</code> | K/Z: <b>%{pnl_pct:+.2f}</b>\n   • SL: <code>{pos['sl']:.2f}</code> | TP: <code>%{pos['tp_pct']:.1f}</code> ({pos['tp']:.2f})")
        lines.append("")
        
    if TREND_TRACKERS:
        lines.append("📈 <b>Trend Takip (Ters Sinyale Kadar):</b>")
        for sym, trk in list(TREND_TRACKERS.items()):
            cur_p = LATEST_PRICES.get(sym, trk["entry"]); is_long = trk["direction"] == "LONG"
            pnl_pct = ((cur_p - trk["entry"]) / trk["entry"]) * 100.0 * (1.0 if is_long else -1.0)
            icon = "🟢" if pnl_pct >= 0 else "🔴"
            lines.append(f"{icon} <b>{sym}</b> | <b>{trk['direction']} #{trk['count']}</b>\n   • İlk Giriş: <code>{trk['entry']:.2f}</code> | Aktif: <code>{cur_p:.2f}</code> | Toplam Kâr: <b>%{pnl_pct:+.2f}</b>")
            
    return "\n\n".join(lines).strip()

async def analyze_symbol(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    text = update.message.text.upper().replace("/", "").strip()
    if not text.isalnum() or len(text) < 2 or len(text) > 10: return
    if text in ["START", "HELP", "YARDIM", "TARA", "OZET", "POZLAR", "POZ"]: return
    if text not in ALL_SYMBOLS: await update.message.reply_text(f"❌ '{text}' tarama listesinde bulunamadı."); return
    await update.message.reply_text(f"🔍 {text} analiz ediliyor, lütfen bekleyin...")
    try:
        df_30m, df_1h, df_4h, df_1d = await asyncio.gather(fetch_ohlc_async(text, "30m", limit=500), fetch_ohlc_async(text, "1h", limit=500), fetch_ohlc_async(text, "4h", limit=500), fetch_ohlc_async(text, "1d", limit=500))
        if df_1h is None or df_4h is None: await update.message.reply_text("❌ Veri çekilemedi."); return
        msg = f"🤖 <b>{text} — Kapsamlı Analiz</b>\n"
        price = df_1h['close'].iloc[-1]; rsi_1h = get_rsi(df_1h['close'], 8).iloc[-1]
        trend_1h = "🟢 Yukarı" if price > df_1h['close'].ewm(span=200, adjust=False).mean().iloc[-1] else "🔴 Aşağı"
        msg += f"\n📊 <b>1 Saatlik (1H)</b>\n• Fiyat: {price:,.2f}\n• RSI(8): {rsi_1h:.1f}\n• Trend: {trend_1h} (EMA 200)\n"
        rsi_4h = get_rsi(df_4h['close'], 8).iloc[-1]
        trend_4h = "🟢 Yukarı" if price > df_4h['close'].ewm(span=200, adjust=False).mean().iloc[-1] else "🔴 Aşağı"
        msg += f"\n📊 <b>4 Saatlik (4H)</b>\n• RSI(8): {rsi_4h:.1f}\n• Trend: {trend_4h} (EMA 200)\n"
        if df_1d is not None: msg += f"\n📊 <b>Günlük (1D)</b>\n• RSI(14): {get_rsi(df_1d['close'], 14).iloc[-1]:.1f}\n"
        if df_30m is not None:
            ema50_30m = df_30m['close'].ewm(span=50, adjust=False).mean().iloc[-1]
            msg += f"\n⚓ <b>30 Dakikalık (30M)</b>\n• EMA 50: {ema50_30m:,.2f}\n"
        if text in KOSAN_AT_TRADES:
            t = KOSAN_AT_TRADES[text]
            msg += (f"\n🐎 <b>Açık Koşan At ({t['direction']})</b>\n• Ort. maliyet: {t['avg_cost']:,.2f}\n• SL: {t['sl']:,.2f} | TP: {t['tp']:,.2f}\n")
        if text in TREND_TRACKERS:
            t = TREND_TRACKERS[text]
            cur_p = LATEST_PRICES.get(text, t["entry"]); is_long = t["direction"] == "LONG"
            pnl = ((cur_p - t["entry"])/t["entry"])*100 * (1 if is_long else -1)
            msg += (f"\n📈 <b>Açık Trend Takip ({t['direction']} #{t['count']})</b>\n• İlk Giriş: {t['entry']:,.2f}\n• Toplam K/Z: %{pnl:+.2f}\n")
        await update.message.reply_text(msg, parse_mode="HTML")
    except Exception as e: logger.error(f"Analiz hatası: {e}"); await update.message.reply_text(f"❌ Analiz hatası: {e}")

# ==========================================
# KOMUTLAR
# ==========================================
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    
    keyboard = [
        [InlineKeyboardButton("🔄 Anında Tarama", callback_data="btn_tara")],
        [InlineKeyboardButton("📋 Açık Pozisyonlar", callback_data="btn_pozlar"), InlineKeyboardButton("📊 Piyasa Özeti", callback_data="btn_ozet")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    msg = (
        "✅ <b>Sistem çalışıyor (Vadeli 1!).</b>\n\n"
        "📌 <b>Kullanılabilir Komutlar:</b>\n"
        "• Analiz: <code>/ASELS1!</code> (veya hisse adı)\n"
        "• Anında Tarama: <code>/tara</code>\n"
        "• Açık Pozisyonlar: <code>/pozlar</code> veya <code>/poz</code>\n"
        "• Piyasa Özeti: <code>/ozet</code>\n\n"
        "👇 <i>Aşağıdaki butonları kullanarak da işlem yapabilirsiniz.</i>"
    )
    await update.message.reply_text(msg, reply_markup=reply_markup, parse_mode="HTML")

async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    msg = ("🤖 <b>Yardım Menüsü</b>\n\n"
           "• Hisse analizi: <code>/ASELS1!</code>\n"
           "• Anında tarama: <code>/tara</code>\n"
           "• Açık pozisyonlar: <code>/pozlar</code> veya <code>/poz</code>\n"
           "• Piyasa Özeti: <code>/ozet</code>\n\n"
           "Sistem <b>Koşan At</b> ve <b>Trend Takip</b> sinyallerini takip eder (17:00 sonrası işlem yok).")
    await update.message.reply_text(msg, parse_mode="HTML")

async def cmd_pozlar(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    if not KOSAN_AT_TRADES and not TREND_TRACKERS:
        await update.message.reply_text("📭 Açık pozisyon bulunmuyor.")
        return
    try:
        text = build_positions_text()
        await update.message.reply_text(text, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Pozlar çekilirken eşzamanlılık hatası: {e}")
        await update.message.reply_text("⚠️ Pozisyonlar listelenirken anlık bir yoğunluk oluştu, lütfen tekrar deneyin.")

async def cmd_tara(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    if is_scanning: await update.message.reply_text("⏳ Şu an arka planda bir tarama devam ediyor. Lütfen bitmesini bekleyin..."); return
    await update.message.reply_text("🔄 Manuel tarama başlatıldı...")
    async def run_manual_scan(): await tick(force=True); await send_all("✅ Tarama tamamlandı. Sinyal koşulu oluştuysa mesajınız gelmiştir.")
    task = asyncio.create_task(run_manual_scan()); background_tasks.add(task); task.add_done_callback(background_tasks.discard)

async def cmd_akd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """/akd ASELS -> hissenin AKD tablosunu kurum KODLARIYLA gösterir (BofA kodunu bulmak için)."""
    if update.effective_chat.id not in CHAT_IDS: return
    if not ctx.args: await update.message.reply_text("Kullanım: <code>/akd ASELS</code>", parse_mode="HTML"); return
    sym = ctx.args[0].upper().replace("1!", "")
    await update.message.reply_text(f"🏦 {sym} AKD çekiliyor...")
    akd, reason = await fetch_akd(sym)
    if not akd: await update.message.reply_text(f"⚠️ AKD verisi alınamadı ({reason})"); return
    rows = sorted(akd["rows"], key=lambda r: r["net"]["size"], reverse=True)[:40]
    lines = [f"🏦 <b>{sym} AKD ({akd.get('as_of', '?')})</b>", "<i>Kod | net lot | ort. maliyet</i>"]
    for r in rows:
        lines.append(f"<code>{r['brokerage']}</code> {_fmt_lot(r['net']['size'])} ({r['net']['cost']:.2f})")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")

async def cmd_ozet(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    await update.message.reply_text("⏳ Piyasa özeti hazırlanıyor, lütfen bekleyin...")
    now = datetime.now(TIMEZONE); session_name = "Sabah" if now.time() < dt_time(14, 0) else "Öğleden Sonra"
    await generate_market_summary(session_name)

# --- CALLBACK BUTON YÖNETİCİSİ ---
async def button_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.message: return
    if query.message.chat.id not in CHAT_IDS: return
    await query.answer()
    
    if query.data == "btn_tara":
        if is_scanning: 
            await query.message.reply_text("⏳ Şu an arka planda bir tarama devam ediyor.")
            return
        await query.message.reply_text("🔄 Manuel tarama başlatıldı...")
        async def run_manual_scan(): await tick(force=True); await send_all("✅ Tarama tamamlandı. Sinyal koşulu oluştuysa mesajınız gelmiştir.")
        task = asyncio.create_task(run_manual_scan()); background_tasks.add(task); task.add_done_callback(background_tasks.discard)
    elif query.data == "btn_pozlar":
        try:
            text = build_positions_text()
            await query.message.reply_text(text, parse_mode="HTML")
        except Exception as e:
            logger.error(f"Buton pozlar hatası: {e}")
            await query.message.reply_text("⚠️ Pozisyonlar listelenirken anlık bir yoğunluk oluştu, lütfen tekrar deneyin.")
    elif query.data == "btn_ozet":
        await query.message.reply_text("⏳ Piyasa özeti hazırlanıyor...")
        now = datetime.now(TIMEZONE); session_name = "Sabah" if now.time() < dt_time(14, 0) else "Öğleden Sonra"
        await generate_market_summary(session_name)

async def weekly_summary_and_cleanup():
    msg = (f"🗓️ <b>HAFTALIK İŞLEM ÖZETİ</b>\n• Koşan At Tetiklenen Sinyal: <b>{KOSAN_WEEKLY_STATS['signals']}</b>\n• %4 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_4']}</b>\n• %3 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_3']}</b>\n• %2.5 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_2_5']}</b>\n• %1.5 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_1_5']}</b>\n• SL Sayısı: <b>{KOSAN_WEEKLY_STATS['sl']}</b>")
    await send_all(msg)
    async with STATE_LOCK:
        KOSAN_AT_TRADES.clear(); KOSAN_LAST_SIGNAL.clear(); DATA_CACHE.clear()
        TREND_TRACKERS.clear()
        KOSAN_DAILY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        KOSAN_WEEKLY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        save_trades()
    await send_all("🧹 <b>Haftalık Genel Temizlik Yapıldı</b>\nTüm pozisyonlar (Trend Takip Dahil) ve istatistikler sıfırlandı. Pazartesi yeni sinyallerle başlanacak.")

async def tick(force=False):
    global is_scanning, SCAN_TIME
    if not force and not is_market_open(): return
    if is_scanning: return
    is_scanning = True
    SCAN_TIME = datetime.now(TIMEZONE)
    logger.info(f"🔄 Tarama başladı. (Zaman: {datetime.now(TIMEZONE).strftime('%H:%M')})")
    df_1h_cache = {}
    try:
        sem = asyncio.Semaphore(10)
        async def fetch_1h(s):
            async with sem:
                df = await fetch_ohlc_async(s, "1h", limit=150)
                if df is not None: df_1h_cache[s] = df
                return s
        await asyncio.gather(*[fetch_1h(s) for s in ALL_SYMBOLS])
    except Exception as e: logger.error(f"1H toplu veri çekme hatası: {e}")
    try:
        xu_trend = 0
        try:
            df_xu = df_1h_cache.get("XU030")
            if df_xu is not None and len(df_xu) > 50:
                xu_ema50 = df_xu['close'].ewm(span=50, adjust=False).mean().iloc[-1]
                xu_trend = 1 if df_xu['close'].iloc[-1] > xu_ema50 else -1
        except Exception as e: logger.error(f"XU030 endeks verisi çekilemedi: {e}")
        
        async def run_kosan_branch():
            sem_kosan = asyncio.Semaphore(10)
            async def work_kosan(sym):
                async with sem_kosan:
                    try:
                        df_1h = df_1h_cache.get(sym)
                        if df_1h is None: return False
                        await check_kosan_at(sym, xu_trend, df_1h); return True
                    except Exception as e: logger.error(f"Koşan At tarama hatası ({sym}): {e}"); return False
            return await asyncio.gather(*[work_kosan(s) for s in ALL_SYMBOLS])
        
        kosan_res = await run_kosan_branch()
        failed = kosan_res.count(False)
        if failed >= 15: await send_admin_alert(f"⚠️ <b>Tarama Sorunu</b>\n{failed}/{len(ALL_SYMBOLS)} hisse için veri alınamadı.", "scan_fail")
    finally: is_scanning = False

async def clear_daily_state():
    async with STATE_LOCK:
        summary_msg = (f"📊 <b>GÜNLÜK İŞLEM ÖZETİ</b>\n"
                       f"• Koşan At Sinyal: <b>{KOSAN_DAILY_STATS['signals']}</b>\n"
                       f"• %4 TP: <b>{KOSAN_DAILY_STATS['tp_4']}</b>\n"
                       f"• %3 TP: <b>{KOSAN_DAILY_STATS['tp_3']}</b>\n"
                       f"• %2.5 TP: <b>{KOSAN_DAILY_STATS['tp_2_5']}</b>\n"
                       f"• %1.5 TP: <b>{KOSAN_DAILY_STATS['tp_1_5']}</b>\n"
                       f"• SL: <b>{KOSAN_DAILY_STATS['sl']}</b>\n"
                       f"• ZB Çıkış: <b>{KOSAN_DAILY_STATS['zb_exit']}</b>")
        await send_all(summary_msg)
        
        DATA_CACHE.clear(); LATEST_PRICES.clear(); AKD_CACHE.clear(); BOFA_STATE.clear()
        KOSAN_DAILY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        save_trades()
    await send_all("🧹 <b>Gün Sonu Temizliği</b>\nSaat 18:30 oldu. Günlük istatistikler sıfırlandı. <b>Açık pozisyonlar (Trend Takip Dahil) korunuyor ve yarın takip edilecek.</b>")

async def market_open_scan():
    await send_all("🟢 09:50 - Çalışmaya hazır, borsanın açılması bekleniyor...")
    await send_all("Sistem her zaman senin için çalışıyor, kazanmak istiyorsan sadece sistemle kal... MZB 😉")

# ==========================================
# HABER MODÜLÜ
# ==========================================
SEEN_FILE = os.path.join(DATA_DIR, "haber_seen.json")
MAX_PER_RUN = 5; MAX_AGE_HOURS = 6; SUMMARY_SENTENCES = 3; SUMMARY_MAX_CHARS = 320; SEEN_KEEP = 3000

FEEDS = [
    ("AA Güncel",  "https://www.aa.com.tr/tr/rss/default?cat=guncel"),
    ("AA Ekonomi", "https://www.aa.com.tr/tr/rss/default?cat=ekonomi"),
]
USE_GOOGLE_NEWS = True
GOOGLE_QUERIES = ["Erdoğan borsa OR faiz OR piyasa OR yatırımcı", "Mehmet Şimşek faiz OR borsa OR piyasa OR para politikası", "SPK Başkanı borsa OR hisse OR fon", "CHP OR AK Parti dava borsa OR piyasa", "Trump OR ABD başkanı Erdoğan OR Türkiye OR F-35", "Trump İran OR Hürmüz"]

# YENİ: Yabancı liderler ve Trump eklendi
ENTITIES = [
    ("Erdoğan", r"erdoğan|cumhurbaşkanı(?! yardımcısı)"),
    ("Şimşek", r"mehmet şimşek|bakan şimşek|hazine ve maliye bakanı"),
    ("SPK Başkanı", r"spk başkan\w*|sermaye piyasası kurulu başkan\w*"),
    ("Merkez Bankası", r"merkez bankası başkan\w*|tcmb başkan\w*"),
    ("Devlet yetkilisi", r"\bbakan\b|\bbakanı\b|cumhurbaşkanı yardımcısı|\bbakanlığı\b"),
    ("Parti davası", r"(chp|ak parti|mhp|dem parti|iyi parti|siyasi parti)\w*.{0,60}dava|dava.{0,60}(chp|ak parti|mhp|dem parti|iyi parti|siyasi parti)|mutlak butlan|kapatma davası|kurultay davası"),
    ("ABD Başkanı", r"trump|abd başkanı|biden|harris"),
    ("Yabancı Lider", r"putin|macron|merkel|şi cinping|ab lideri|başbakan")
]
# YENİ: F-35, Türkiye, İran, Hürmüz eklendi
KEYWORDS = [
    ("SPK", r"\bspk\b"), ("borsa", r"\bborsa\w{0,6}"), ("BIST", r"\bbist\b"), ("para politikası", r"para politika\w*"),
    ("faiz", r"\bfaiz\w{0,5}"), ("yatırımcı", r"\byatırımc\w{0,6}"), ("piyasa", r"\bpiyasa\w{0,6}"),
    ("hisse", r"\bhisse\w{0,6}"), ("fon", r"\bfon(?:u|lar\w*|un\w*)?\b"), ("sermaye piyasası", r"sermaye piyasası"),
    ("Türkiye/Erdoğan", r"erdoğan|türkiye|cumhurbaşkanı erdoğan"),
    ("F-35", r"f-35|f35"),
    ("İran", r"iran"),
    ("Hürmüz", r"hürmüz|hormuz")
]

def tr_lower(s: str) -> str: return s.replace("İ", "i").replace("I", "ı").lower()
def _http_get(url: str, timeout: int = 12) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; BorsaBot/1.0)"})
    with urllib.request.urlopen(req, timeout=timeout) as r: return r.read()
def _strip_html(s: str) -> str:
    s = html.unescape(s or ""); s = re.sub(r"<[^>]+>", " ", s); s = html.unescape(s)
    return re.sub(r"\s+", " ", s).strip()
def _summary(text: str, title: str) -> str:
    text = _strip_html(text)
    if not text: return ""
    sentences = re.split(r"(?<=[.!?])\s+", text)
    out, total = [], 0
    for sent in sentences:
        sent = sent.strip()
        if not sent or sent.lower() == title.strip().lower(): continue
        if total + len(sent) > SUMMARY_MAX_CHARS and out: break
        out.append(sent); total += len(sent)
        if len(out) >= SUMMARY_SENTENCES: break
    res = " ".join(out)
    return res[:SUMMARY_MAX_CHARS - 1] + "…" if len(res) > SUMMARY_MAX_CHARS else res
def _parse_rss(xml_bytes: bytes, label: str, is_google: bool = False):
    root = ET.fromstring(xml_bytes); items = []
    for it in root.iter("item"):
        title = _strip_html(it.findtext("title") or ""); link = (it.findtext("link") or "").strip()
        if not title or not link: continue
        src = label; src_el = it.find("source")
        if is_google and src_el is not None and (src_el.text or "").strip():
            src = src_el.text.strip(); title = re.sub(r"\s+-\s+" + re.escape(src) + r"\s*$", "", title)
        pub = None; pd_txt = it.findtext("pubDate")
        if pd_txt:
            try:
                pub = parsedate_to_datetime(pd_txt)
                if pub.tzinfo is None: pub = pub.replace(tzinfo=timezone.utc)
            except Exception: pub = None
        desc = "" if is_google else (it.findtext("description") or "")
        items.append({"title": title, "link": link, "desc": desc, "pub": pub, "source": src, "is_google": is_google})
    return items
def _fetch_feed(label: str, url: str, is_google: bool = False):
    try: return _parse_rss(_http_get(url), label, is_google)
    except Exception as e:
        logger.warning(f"Haber kaynağı okunamadı ({label}): {e}"); return []
def match_item(item):
    text = tr_lower(item["title"] + " " + _strip_html(item["desc"]))
    ents = [name for name, pat in ENTITIES if re.search(pat, text)]
    kws = [name for name, pat in KEYWORDS if re.search(pat, text)]
    return ents, kws
# YENİ: Akıllı Tekilleştirme (Sadece kelime sırasına bakmaz, aynı haberi farklı sitelerden gelse bile yakalar)
def _norm_title_hash(title: str) -> str:
    t = re.sub(r"[^\w]+", " ", tr_lower(title)).strip()
    stopwords = {"ve", "ile", "bir", "bu", "da", "de", "için", "olan", "sonra", "kadar", "daha", "en", "çok", "az", "ama", "fakat", "veya", "ya", "ki", "mi", "mı", "mu", "mü", "the", "and", "to", "of", "in", "on", "at", "for", "a", "an", "is", "are", "was", "were", "be", "been"}
    words = [w for w in t.split() if w not in stopwords and len(w) > 2]
    words.sort()
    sig = " ".join(words[:6])
    if not sig: sig = t
    return "t:" + hashlib.md5(sig.encode("utf-8")).hexdigest()
def _load_seen():
    if not os.path.exists(SEEN_FILE): return None
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f: return list(json.load(f).get("seen", []))
    except Exception: return []
def _save_seen(seen_list):
    try:
        with open(SEEN_FILE + ".tmp", "w", encoding="utf-8") as f: json.dump({"seen": seen_list[-SEEN_KEEP:]}, f, ensure_ascii=False)
        os.replace(SEEN_FILE + ".tmp", SEEN_FILE)
    except Exception as e: logger.error(f"Haber kayıt hatası: {e}")
def build_message(item, ents, kws):
    esc = lambda s: html.escape(s, quote=False)
    summ = _summary(item["desc"], item["title"])
    lines = [f"📰 <b>HABER</b> | {esc(item['source'])}", f"<b>{esc(item['title'])}</b>"]
    if summ: lines.append(esc(summ))
    lines.append(f"🏷 {esc(', '.join(ents))} • {esc(', '.join(kws))}")
    lines.append(f"🔗 <a href=\"{html.escape(item['link'], quote=True)}\">Habere git</a>")
    return "\n".join(lines)

async def haber_tara(send_fn):
    try:
        sources = [(l, u, False) for l, u in FEEDS]
        if USE_GOOGLE_NEWS:
            for q in GOOGLE_QUERIES:
                url = "https://news.google.com/rss/search?q=" + urllib.parse.quote_plus(q + " when:1d") + "&hl=tr&gl=TR&ceid=TR:tr"
                sources.append(("Google Haberler", url, True))
        results = await asyncio.gather(*[asyncio.to_thread(_fetch_feed, l, u, g) for l, u, g in sources])
        seen_list = _load_seen(); first_run = seen_list is None
        seen_list = seen_list or []; seen = set(seen_list)
        cutoff = datetime.now(timezone.utc) - timedelta(hours=MAX_AGE_HOURS)
        all_items = [i for r in results for i in r]
        all_items.sort(key=lambda i: i["pub"] or datetime.now(timezone.utc), reverse=True)
        sent = 0; new_marks = []
        for it in all_items:
            keys = [it["link"], _norm_title_hash(it["title"])]
            if any(k in seen for k in keys): continue
            if first_run: new_marks += keys; seen.update(keys); continue
            if it["pub"] and it["pub"] < cutoff: new_marks += keys; seen.update(keys); continue
            ents, kws = match_item(it)
            if not (ents and kws): new_marks += keys; seen.update(keys); continue
            if sent >= MAX_PER_RUN: continue
            await send_fn(build_message(it, ents, kws))
            sent += 1; new_marks += keys; seen.update(keys)
        if new_marks or first_run: _save_seen(seen_list + new_marks)
        if first_run: logger.info(f"📰 Haber modülü ilk çalıştırma: {len(new_marks)//2} mevcut haber sessizce işaretlendi.")
        elif sent: logger.info(f"📰 {sent} haber gönderildi.")
    except Exception as e: logger.error(f"Haber tarama hatası: {e}")

async def task_morning_summary(): await generate_market_summary("Sabah")
async def task_afternoon_summary(): await generate_market_summary("Öğleden Sonra")
async def task_haber(): await haber_tara(send_all)

async def post_init(application: Application) -> None:
    commands = [
        BotCommand("start", "Sistemi başlat ve menüyü göster"),
        BotCommand("tara", "Anında tarama yap"),
        BotCommand("pozlar", "Açık pozisyonları göster"),
        BotCommand("ozet", "Piyasa özetini göster"),
        BotCommand("akd", "Hissenin AKD tablosunu kurum koduyla göster")
    ]
    await application.bot.set_my_commands(commands)

bot_app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()

async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error(f"🚨 Telegram Hatası: {context.error}")
    if update and update.effective_chat:
        try: await context.bot.send_message(chat_id=update.effective_chat.id, text="⚠️ Beklenmeyen bir hata oluştu, lütfen tekrar deneyin.")
        except Exception: pass

bot_app.add_error_handler(error_handler)
auth_filter = filters.User(user_id=CHAT_IDS)
bot_app.add_handler(CommandHandler("start", cmd_start, filters=auth_filter))
bot_app.add_handler(CommandHandler(["help", "yardim", "durum"], cmd_help, filters=auth_filter))
bot_app.add_handler(CommandHandler("tara", cmd_tara, filters=auth_filter))
bot_app.add_handler(CommandHandler(["pozlar", "poz"], cmd_pozlar, filters=auth_filter))
bot_app.add_handler(CommandHandler("ozet", cmd_ozet, filters=auth_filter))
bot_app.add_handler(CommandHandler("akd", cmd_akd, filters=auth_filter))
bot_app.add_handler(CallbackQueryHandler(button_callback))
bot_app.add_handler(MessageHandler(filters.TEXT & auth_filter, analyze_symbol))

class DummyHandler(BaseHTTPRequestHandler):
    def do_GET(self): self.send_response(200); self.end_headers(); self.wfile.write(b"Alive")
    def do_HEAD(self): self.send_response(200); self.end_headers()
    def log_message(self, format, *args): return
def run_dummy_server(): HTTPServer(("0.0.0.0", int(os.environ.get("PORT", 8080))), DummyHandler).serve_forever()

async def main():
    load_trades(); threading.Thread(target=run_dummy_server, daemon=True).start()
    await bot_app.initialize(); await bot_app.start(); await bot_app.updater.start_polling(drop_pending_updates=True)
    sched = AsyncIOScheduler(timezone=TIMEZONE, job_defaults={'coalesce': True, 'max_instances': 1, 'misfire_grace_time': 60})
    
    sched.add_job(market_open_scan, CronTrigger(day_of_week="mon-fri", hour=9, minute=50, timezone=TIMEZONE))
    sched.add_job(tick, CronTrigger(day_of_week="mon-fri", hour=9, minute=56, timezone=TIMEZONE))
    sched.add_job(tick, CronTrigger(day_of_week="mon-fri", hour="10-17", minute="1-59/5", timezone=TIMEZONE))
    sched.add_job(tick, CronTrigger(day_of_week="mon-fri", hour=18, minute=10, timezone=TIMEZONE), kwargs={'force': True})
    
    sched.add_job(clear_daily_state, CronTrigger(day_of_week="mon-fri", hour=18, minute=30, timezone=TIMEZONE))
    sched.add_job(weekly_summary_and_cleanup, CronTrigger(day_of_week="fri", hour=18, minute=40, timezone=TIMEZONE))
    
    sched.add_job(task_morning_summary, CronTrigger(day_of_week="mon-fri", hour=14, minute=15, timezone=TIMEZONE))
    sched.add_job(task_afternoon_summary, CronTrigger(day_of_week="mon-fri", hour=18, minute=15, timezone=TIMEZONE))
    
    sched.add_job(task_haber, CronTrigger(hour="8-23", minute="*/10", timezone=TIMEZONE))
    sched.add_job(akd_watch, CronTrigger(day_of_week="mon-fri", hour="10-17", minute=f"3-58/{AKD_WATCH_MINUTES}", timezone=TIMEZONE))
    
    sched.start()
    logger.info("✅ Bot çalışıyor. Vadeli + Akıllı Trend Takip + Haftalık Fibo + Gelişmiş Haber + AKD (BofA izleme) modülü entegre edildi.")
    while True: await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(main())
