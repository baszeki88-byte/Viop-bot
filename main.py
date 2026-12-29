import json, os
import asyncio
import threading
import logging
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import datetime, time as dt_time
import time as time_module
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import borsapy as bp
import pytz
import holidays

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
ROC_TRACK_FILE = os.path.join(DATA_DIR, "roc_trackers.json")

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
# WHITE / RED LIST (VADELİ 1!)
# ==========================================
WHITE_LIST = ["EKGYO1!", "MGROS1!", "TRALT1!", "THYAO1!", "TRMET1!", "PGSUS1!", "KRDMD1!", "ODAS1!", "ALARK1!", "AKSEN1!", "TOASO1!", "ARCLK1!", "TTKOM1!", "SISE1!", "FROTO1!", "TKFEN1!", "HALKB1!", "GUBRF1!", "ASELS1!", "PETKM1!", "KCHOL1!", "ISCTR1!"]
RED_LIST = ["EREGL1!", "SASA1!", "SAHOL1!", "AEFES1!", "AKBNK1!", "TAVHL1!", "GARAN1!", "SOKM1!", "ULKER1!", "BIMAS1!", "DOHOL1!", "TUPRS1!", "ENKAI1!", "OYAKC1!", "BRSAN1!", "CIMSA1!", "VAKBN1!", "ENJSA1!", "TCELL1!", "YKBNK1!", "DOAS1!"]
ALL_SYMBOLS = WHITE_LIST + RED_LIST
BIST_STOCKS = [s for s in ALL_SYMBOLS if not s.startswith("XU")]

SECTORS = {"🏦 Bankacılık": ["GARAN", "YKBNK", "AKBNK", "ISCTR", "VAKBN", "HALKB"], "🏢 Holdingler": ["SAHOL", "KCHOL", "ALARK", "DOHOL"], "✈️ Havacılık": ["THYAO", "PGSUS", "TAVHL"], "⚡ Enerji": ["TUPRS", "AKSEN", "ENJSA"], "🔩 Demir-Çelik & Metal": ["EREGL", "KRDMD", "BRSAN", "TRMET", "TRALT"], "🚗 Otomotiv": ["TOASO", "FROTO", "DOAS"], "🧪 Kimya": ["PETKM", "SASA", "GUBRF"], "🛒 Perakende": ["BIMAS", "MGROS", "SOKM"], "🏗️ İnşaat & Çimento": ["ENKAI", "TKFEN", "CIMSA", "OYAKC"], "📡 Telekomünikasyon": ["TCELL", "TTKOM"], "🛡️ Savunma": ["ASELS"], "🥤 Gıda & İçecek": ["AEFES", "ULKER"], "📺 Beyaz Eşya": ["ARCLK"], "🪟 Cam": ["SISE"], "🏘️ GYO": ["EKGYO"]}

# ==========================================
# SİNYAL PARAMETRELERİ
# ==========================================
TF_MINUTES = {"5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240, "1d": 1440, "1w": 10080}
KOSAN_RSI_PERIOD = 8; KOSAN_LONG_LEVEL = 75; KOSAN_SHORT_LEVEL = 35
SL_PCT = 2.0; WHITE_BASE_TP_PCT = 3.0; RED_BASE_TP_PCT = 2.0
TREND_RSI_LONG_MIN = 55; TREND_RSI_SHORT_MAX = 45

# 4H Divergence (Uyumsuzluk) uyarı parametreleri
DIV_LOOKBACK = 40
DIV_ORDER = 3
DIV_FRESH_BARS = 8
DIV_COOLDOWN_HOURS = 4
DIV_ROC_PERIOD = 50

WHITE_ZB_TP_PCT = 4.0; RED_ZB_TP_PCT = 3.0; ZB_LOOKBACK = 18; ZB_ORDER = 2; MAX_SIGNAL_LAG_MIN = 30

WHITE_PRIME_ALLOC = 100_000.0; WHITE_EARLY_ALLOC = 50_000.0; WHITE_OFF_ALLOC = 75_000.0
RED_PRIME_ALLOC = 50_000.0; RED_EARLY_ALLOC = 25_000.0; RED_OFF_ALLOC = 30_000.0

MARKET_OPEN_MSG_TIME = dt_time(9, 50); EARLY_WINDOW_START = dt_time(10, 0); EARLY_WINDOW_END = dt_time(11, 0); PRIME_START = dt_time(11, 0); PRIME_END = dt_time(17, 0); NO_NEW_ENTRY_AFTER = dt_time(17, 0)

KOSAN_AT_TRADES = {}; KOSAN_LAST_SIGNAL = {}
TREND_TRACKERS = {}
DIVERGENCE_LAST = {}
ROC_TRACKERS = {}
LATEST_PRICES = {}
KOSAN_DAILY_STATS = {"date": "", "signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_2_0": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0}
KOSAN_WEEKLY_STATS = {"week_key": "", "signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_2_0": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0}
STATE_LOCK = asyncio.Lock(); is_scanning = False; background_tasks = set()
DATA_CACHE = {}; CACHE_TTL = 60
EXECUTOR = ThreadPoolExecutor(max_workers=20)
FETCH_SEM = asyncio.Semaphore(4)

# 4H izole veri çekimi için ayrı havuz ve semaphore
DIV_EXECUTOR = ThreadPoolExecutor(max_workers=4)
DIV_FETCH_SEM = asyncio.Semaphore(2)
ROC_4H_CACHE = {}
ROC_4H_CACHE_TTL = 900  # 15 dakika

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

# --- HAFTALIK FIBO SEVİYE HESABI VE UYARI KONTROLÜ ---
async def get_nearest_weekly_fibo_alert(sym, current_price, direction):
    try:
        df_w = await fetch_ohlc_async(sym, "1w", limit=10)
        if df_w is None or len(df_w) < 2: return ""
        
        prev_w = df_w.iloc[-2]
        pp = (prev_w['high'] + prev_w['low'] + prev_w['close']) / 3
        rng = prev_w['high'] - prev_w['low']
        
        target_levels = [0.5, 0.618]
        fib_prices = []
        for lvl in target_levels:
            fib_prices.append({"name": f"0.5 Destek", "price": pp - (rng * lvl), "type": "SUP"})
            fib_prices.append({"name": f"0.5 Direnç", "price": pp + (rng * lvl), "type": "RES"})
            fib_prices.append({"name": f"0.618 Destek", "price": pp - (rng * lvl), "type": "SUP"})
            fib_prices.append({"name": f"0.618 Direnç", "price": pp + (rng * lvl), "type": "RES"})
            
        alerts = []
        for f in fib_prices:
            dist_pct = abs(current_price - f["price"]) / current_price * 100
            if dist_pct < 0.5:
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

        out_roc = {}
        for k, v in ROC_TRACKERS.items():
            t = v.copy()
            for fld in ("alert_time", "zero_time", "bar_time"):
                if isinstance(t.get(fld), (datetime, pd.Timestamp)):
                    t[fld] = t[fld].isoformat()
            out_roc[k] = t
        with open(ROC_TRACK_FILE + ".tmp", "w", encoding="utf-8") as f: json.dump(out_roc, f, ensure_ascii=False, indent=2)
        os.replace(ROC_TRACK_FILE + ".tmp", ROC_TRACK_FILE)
    except Exception as e: logger.error(f"Trade kayıt hatası: {e}")

def _parse_dt(s):
    dt = datetime.fromisoformat(s); return TIMEZONE.localize(dt) if dt.tzinfo is None else dt

def load_trades():
    global KOSAN_AT_TRADES, TREND_TRACKERS, ROC_TRACKERS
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

    if os.path.exists(ROC_TRACK_FILE):
        try:
            with open(ROC_TRACK_FILE, "r", encoding="utf-8") as f: loaded = json.load(f)
            for k, v in loaded.items():
                for fld in ("alert_time", "zero_time", "bar_time"):
                    if isinstance(v.get(fld), str): v[fld] = _parse_dt(v[fld])
                ROC_TRACKERS[k] = v
            logger.info(f"✅ {len(ROC_TRACKERS)} aktif ROC Uyumsuzluk takibi yüklendi.")
        except Exception as e: logger.error(f"ROC takip yükleme hatası: {e}")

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

# ==========================================
# VERİ ÇEKME KATMANI (SADECE BORSAPY / TRADINGVIEW)
# ==========================================
def _map_limit_to_valid_period(interval, limit):
    iv = str(interval).lower()
    lim = int(limit or 150)
    if iv in ("1m", "2m", "3m", "5m", "15m", "30m"):
        if lim <= 80: return "5d"
        if lim <= 250: return "1mo"
        if lim <= 600: return "3mo"
        return "6mo"
    if iv in ("1h", "60m"):
        if lim <= 40: return "1mo"
        if lim <= 160: return "3mo"
        if lim <= 450: return "6mo"
        return "1y"
    if iv in ("4h", "240m"):
        if lim <= 180: return "6mo"
        if lim <= 350: return "1y"
        return "2y"
    if iv == "1d":
        if lim <= 5: return "1mo"
        if lim <= 20: return "3mo"
        if lim <= 120: return "6mo"
        if lim <= 250: return "1y"
        return "2y"
    if iv in ("1w", "1wk"):
        if lim <= 10: return "6mo"
        if lim <= 30: return "1y"
        return "2y"
    return "1y"

def normalize_ohlc_df(df):
    df = df.copy()
    df.columns = [str(c).lower() for c in df.columns]
    if not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index)
    if df.index.tz is None:
        df.index = df.index.tz_localize(TIMEZONE)
    else:
        df.index = df.index.tz_convert(TIMEZONE)
    return df

def _fetch_bp_raw(symbol, bp_interval, period, tail_limit=None):
    """Sadece borsapy/TradingView'den ham veri çeker. Geçersiz interval/period göndermez."""
    for attempt in range(3):
        try:
            df = bp.Ticker(symbol).history(period=period, interval=bp_interval)
            if df is not None and not df.empty:
                df = normalize_ohlc_df(df)
                if tail_limit:
                    df = df.tail(tail_limit)
                return df
        except Exception as e:
            logger.error(f"Veri çekme hatası ({symbol} {bp_interval} {period}): {e}")
            time_module.sleep(2)
    return None

def _resample_1h_to_4h(df1h, limit=None):
    """TradingView 1H verisini BIST seansına uygun 4H barlarına çevirir:
    10:00-14:00 (10:00 etiketli) ve 14:00-18:00 (14:00 etiketli)."""
    if df1h is None or df1h.empty:
        return None
    df = normalize_ohlc_df(df1h)
    req_cols = {"open", "high", "low", "close"}
    if not req_cols.issubset(set(df.columns)):
        return None

    times = df.index.time
    mask_morning = (times >= dt_time(9, 45)) & (times < dt_time(14, 0))
    mask_afternoon = (times >= dt_time(14, 0)) & (times < dt_time(18, 0))
    df = df[mask_morning | mask_afternoon]
    if df.empty:
        return None

    buckets = []
    for ts in df.index:
        d = ts.date()
        tt = ts.time()
        bdt = datetime.combine(d, dt_time(10, 0) if tt < dt_time(14, 0) else dt_time(14, 0))
        buckets.append(TIMEZONE.localize(bdt))

    df = df.copy()
    df["_bucket"] = buckets
    agg = {"open": "first", "high": "max", "low": "min", "close": "last"}
    if "volume" in df.columns:
        agg["volume"] = "sum"

    ohlc = df.groupby("_bucket").agg(agg)
    ohlc.index = pd.DatetimeIndex(ohlc.index, tz=TIMEZONE)
    ohlc = ohlc.dropna(subset=["open", "high", "low", "close"])
    if limit:
        ohlc = ohlc.tail(limit)
    return ohlc if not ohlc.empty else None

def fetch_ohlc(symbol, interval, limit=500):
    iv = str(interval).lower()

    # 4H / 240m asla doğrudan borsapy'ye gönderilmez (Yahoo fallback / delisted hatasını önler).
    # TradingView'den 1H çekilip yerelde 4H'ya resample edilir.
    if iv in ("4h", "240m"):
        if limit <= 180:
            p_1h = "6mo"
        elif limit <= 350:
            p_1h = "1y"
        else:
            p_1h = "2y"
        df1h = _fetch_bp_raw(symbol, "1h", p_1h)
        if df1h is None:
            return None
        return _resample_1h_to_4h(df1h, limit=limit + 2)

    # 1w -> borsapy/TradingView'de 1wk olarak geçer
    bp_interval = "1wk" if iv in ("1w", "1wk") else interval
    period = _map_limit_to_valid_period(iv, limit)
    return _fetch_bp_raw(symbol, bp_interval, period, tail_limit=limit + 2)

async def fetch_ohlc_async(symbol, interval, limit=500):
    cache_key = f"{symbol}_{interval}_{limit}"
    if cache_key in DATA_CACHE:
        cached_df, cache_time = DATA_CACHE[cache_key]
        if time_module.time() - cache_time < CACHE_TTL: return cached_df.copy()
    try:
        async with FETCH_SEM:
            await asyncio.sleep(0.3); loop = asyncio.get_running_loop()
            df = await asyncio.wait_for(loop.run_in_executor(EXECUTOR, fetch_ohlc, symbol, interval, limit), timeout=25.0)
            if df is not None: DATA_CACHE[cache_key] = (df, time_module.time())
            return df
    except asyncio.TimeoutError: logger.warning(f"Timeout: {symbol} {interval}"); return None
    except Exception as e: logger.error(f"Async Fetch Hatası ({symbol}): {e}"); return None

async def fetch_4h_isolated(symbol, limit=150):
    """Koşan At veri havuzundan tamamen bağımsız 4H veri çekimi.
    Sadece borsapy/TradingView 1H çekilir ve yerelde 4H'ya resample edilir.
    Hata durumunda (None, hata_metni) döner."""
    cache_key = f"4H_{symbol}_{limit}"
    if cache_key in ROC_4H_CACHE:
        cached_df, cache_time = ROC_4H_CACHE[cache_key]
        if time_module.time() - cache_time < ROC_4H_CACHE_TTL:
            return cached_df.copy(), None

    async with DIV_FETCH_SEM:
        await asyncio.sleep(0.25)
        loop = asyncio.get_running_loop()

        def _work():
            min_needed = 92
            period_1h = "6mo" if limit <= 180 else ("1y" if limit <= 350 else "2y")
            try:
                df1h = _fetch_bp_raw(symbol, "1h", period_1h)
                if df1h is None or df1h.empty:
                    return None, f"1h verisi alınamadı (period={period_1h})"
                ohlc = _resample_1h_to_4h(df1h, limit=limit + 2)
                if ohlc is None or ohlc.empty:
                    return None, "1h->4h resample boş döndü"
                if len(ohlc) < min_needed:
                    return None, f"1h->4h resample yetersiz ({len(ohlc)} bar, min {min_needed})"
                return ohlc, None
            except Exception as e:
                return None, f"1h->4h: {e}"

        try:
            df4h, err = await asyncio.wait_for(loop.run_in_executor(DIV_EXECUTOR, _work), timeout=30.0)
            if df4h is not None:
                ROC_4H_CACHE[cache_key] = (df4h, time_module.time())
                return df4h.copy(), None
            return None, err
        except asyncio.TimeoutError:
            return None, "4H (1h resample) timeout (30 sn)"
        except Exception as e:
            return None, str(e)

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
            elif abs(tp_pct - 2.0) < 1e-6: st["tp_2_0"] += 1
            elif abs(tp_pct - 1.5) < 1e-6: st["tp_1_5"] += 1

def _trend_record_close(sym, trade, exit_price, pnl, result):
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

# --- 4H DIVERGENCE (UYUMSUZLUK) UYARISI + SIFIR KESİŞİM TAKİBİ ---
async def check_divergence_4h(sym, df_4h_raw):
    try:
        if df_4h_raw is None or len(df_4h_raw) < 90: return
        df = closed_only(df_4h_raw, "4h")
        if df is None or len(df) < 90: return
        df = df.copy()
        df['roc_50'] = df['close'].pct_change(DIV_ROC_PERIOD) * 100
        df = df.dropna(subset=['close', 'roc_50'])
        if len(df) < 20: return
        last_closed_bar = df.index[-1]
        now = datetime.now(TIMEZONE)
        curr_roc = float(df['roc_50'].iloc[-1])
        curr_price = float(df['close'].iloc[-1])

        # 1) Mevcut ROC takipçisi varsa güncel değerleri ve sıfır kesişimini kontrol et
        if sym in ROC_TRACKERS:
            trk = ROC_TRACKERS[sym]
            prev_roc = float(trk.get("last_roc", trk.get("alert_roc", curr_roc)))
            changed_trk = False

            if trk.get("current_roc") != curr_roc or trk.get("current_price") != curr_price:
                trk["current_roc"] = curr_roc
                trk["current_price"] = curr_price
                changed_trk = True

            if not trk.get("zero_notified", False):
                crossed_up = (trk["direction"] == "LONG" and prev_roc <= 0 and curr_roc > 0)
                crossed_down = (trk["direction"] == "SHORT" and prev_roc >= 0 and curr_roc < 0)

                if crossed_up or crossed_down:
                    if crossed_up:
                        title = "📈 <b>YÜKSELEN TREND BAŞLADI</b>"
                        desc = "Bullish uyumsuzluk sonrası ROC(50) sıfırın üstüne geçti."
                        status = "Yükselen trend başladı"
                    else:
                        title = "📉 <b>DÜŞEN TREND BAŞLADI</b>"
                        desc = "Bearish uyumsuzluk sonrası ROC(50) sıfırın altına indi."
                        status = "Düşen trend başladı"

                    reply_msg = (
                        f"{title} — {sym}\n"
                        f"{desc}\n\n"
                        f"• Uyarı ROC(50): {trk.get('alert_roc', 0.0):+.2f} | Fiyat: {trk.get('alert_price', 0.0):,.2f}\n"
                        f"• Güncel ROC(50): {curr_roc:+.2f} | Fiyat: {curr_price:,.2f}\n"
                        f"• Kesişim mumu (4H): {last_closed_bar.strftime('%d.%m %H:%M')}\n"
                        f"⏰ Saat: {now.strftime('%H:%M')}"
                    )
                    await send_all(reply_msg, reply_ids=trk.get("msg_ids"))
                    trk["zero_notified"] = True
                    trk["zero_time"] = now
                    trk["status"] = status
                    changed_trk = True

            trk["last_roc"] = curr_roc
            if changed_trk:
                save_trades()

        # 2) Yeni uyumsuzluk uyarısı kontrolü
        state = DIVERGENCE_LAST.get(sym)
        if state and state.get("bar_time") == last_closed_bar:
            return

        look = df.iloc[-DIV_LOOKBACK:]
        if len(look) < 15: return
        price_vals = look['close'].values
        roc_vals = look['roc_50'].values
        n = len(price_vals)

        def find_peaks(data, order):
            peaks = []
            for i in range(order, len(data) - order):
                if data[i] == max(data[i - order:i + order + 1]): peaks.append(i)
            return peaks
        def find_troughs(data, order):
            troughs = []
            for i in range(order, len(data) - order):
                if data[i] == min(data[i - order:i + order + 1]): troughs.append(i)
            return troughs

        alert_dir = None
        alert_msg = None

        peaks = find_peaks(price_vals, DIV_ORDER)
        if len(peaks) >= 2:
            p1, p2 = peaks[-2], peaks[-1]
            if (n - 1 - p2) <= DIV_FRESH_BARS:
                if (price_vals[p2] > price_vals[p1] and roc_vals[p2] < roc_vals[p1] and roc_vals[p1] > 0):
                    alert_dir = "SHORT"
                    t1 = look.index[p1]; t2 = look.index[p2]
                    alert_msg = (
                        f"⚠️ <b>UYUMSUZLUK UYARISI (Bearish) — {sym}</b>\n\n"
                        f"4H grafikte fiyat yükseliyor ama ROC momentumu zayıflıyor:\n"
                        f"• Tepe 1 ({t1.strftime('%d.%m %H:%M')}): Fiyat {price_vals[p1]:,.2f} | ROC(50) {roc_vals[p1]:+.2f}\n"
                        f"• Tepe 2 ({t2.strftime('%d.%m %H:%M')}): Fiyat {price_vals[p2]:,.2f} | ROC(50) {roc_vals[p2]:+.2f}\n"
                        f"• Şu an: Fiyat {price_vals[-1]:,.2f} | ROC(50) {roc_vals[-1]:+.2f}\n\n"
                        f"📉 Fiyat yeni tepe yaptı ama ROC aynı güçte değil.\n"
                        f"💡 Yakında SHORT sinyali oluşabilir.\n"
                        f"<i>(Bu bir sinyal değildir, sadece uyarıdır.)</i>\n"
                        f"⏰ Saat: {now.strftime('%H:%M')}"
                    )

        if alert_dir is None:
            troughs = find_troughs(price_vals, DIV_ORDER)
            if len(troughs) >= 2:
                t1i, t2i = troughs[-2], troughs[-1]
                if (n - 1 - t2i) <= DIV_FRESH_BARS:
                    if (price_vals[t2i] < price_vals[t1i] and roc_vals[t2i] > roc_vals[t1i] and roc_vals[t1i] < 0):
                        alert_dir = "LONG"
                        tt1 = look.index[t1i]; tt2 = look.index[t2i]
                        alert_msg = (
                            f"⚠️ <b>UYUMSUZLUK UYARISI (Bullish) — {sym}</b>\n\n"
                            f"4H grafikte fiyat düşüyor ama ROC satış baskısı zayıflıyor:\n"
                            f"• Dip 1 ({tt1.strftime('%d.%m %H:%M')}): Fiyat {price_vals[t1i]:,.2f} | ROC(50) {roc_vals[t1i]:+.2f}\n"
                            f"• Dip 2 ({tt2.strftime('%d.%m %H:%M')}): Fiyat {price_vals[t2i]:,.2f} | ROC(50) {roc_vals[t2i]:+.2f}\n"
                            f"• Şu an: Fiyat {price_vals[-1]:,.2f} | ROC(50) {roc_vals[-1]:+.2f}\n\n"
                            f"📈 Fiyat yeni dip yaptı ama ROC daha güçlü.\n"
                            f"💡 Yakında LONG sinyali oluşabilir.\n"
                            f"<i>(Bu bir sinyal değildir, sadece uyarıdır.)</i>\n"
                            f"⏰ Saat: {now.strftime('%H:%M')}"
                        )

        if alert_dir:
            if state and state.get("direction") == alert_dir and state.get("time") and (now - state.get("time")).total_seconds() < DIV_COOLDOWN_HOURS * 3600:
                DIVERGENCE_LAST[sym] = {"direction": state.get("direction"), "time": state.get("time"), "bar_time": last_closed_bar}
                return

            ids = await send_all(alert_msg)
            DIVERGENCE_LAST[sym] = {"direction": alert_dir, "time": now, "bar_time": last_closed_bar}

            ROC_TRACKERS[sym] = {
                "symbol": sym,
                "direction": alert_dir,
                "type": "Bullish" if alert_dir == "LONG" else "Bearish",
                "alert_roc": float(roc_vals[-1]),
                "alert_price": float(price_vals[-1]),
                "last_roc": float(roc_vals[-1]),
                "current_roc": float(roc_vals[-1]),
                "current_price": float(price_vals[-1]),
                "alert_time": now,
                "bar_time": last_closed_bar,
                "msg_ids": ids,
                "zero_notified": False,
                "status": "Sıfır bekleniyor",
            }
            save_trades()
        else:
            DIVERGENCE_LAST[sym] = {"direction": state.get("direction") if state else None,
                                    "time": state.get("time") if state else now,
                                    "bar_time": last_closed_bar}
    except Exception as e:
        logger.error(f"Divergence hatası ({sym}): {e}")

async def track_kosan(sym, df5, df_1h):
    trade = KOSAN_AT_TRADES[sym]; long = trade["direction"] == "LONG"; ids = trade.get("msg_ids")
    new = df5[df5.index > trade["last_bar"]]; closed = False; changed = False
    exit_price = 0
    
    for ts, bar in new.iterrows():
        hi, lo, op = float(bar['high']), float(bar['low']), float(bar['open'])
        trade["last_bar"] = ts; changed = True
        
        sl_hit = lo <= trade["sl"] if long else hi >= trade["sl"]
        if sl_hit:
            exit_p = min(op, trade["sl"]) if long else max(op, trade["sl"])
            pnl = (exit_p - trade["avg_cost"]) / trade["avg_cost"] * 100 * (1 if long else -1)
            gap_txt = " (gap ile açılıştan)" if exit_p != trade["sl"] else ""
            reason = f"🛑 <b>STOP OLDU</b> ({exit_p:,.2f}){gap_txt}"; closed = True; exit_price = exit_p; break
                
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
                    zb_tp_pct = WHITE_ZB_TP_PCT if is_white(sym) else RED_ZB_TP_PCT
                    tp_updated_msg = ""
                    if trade["tp_pct"] < zb_tp_pct:
                        trade["tp_pct"] = zb_tp_pct
                        _, new_tp = calc_sl_tp(trade["avg_cost"], trade["direction"], trade["tp_pct"])
                        trade["tp"] = new_tp
                        tp_updated_msg = f"\n🎯 <b>Yeni TP:</b> %{zb_tp_pct} ({new_tp:,.2f})"
                    
                    msg = f"🕵️‍♂️ <b>ZEKİ BEY TEYİDİ - {sym}</b>\n1H RSI {trade['direction']} yönlü tepe/dip kırılımı gerçekleşti. İşlem teyit edildi.{tp_updated_msg}"
                    await send_all(msg, ids)
                    save_trades()
                    
    if changed: save_trades()

async def check_kosan_at(sym, df_1h_raw, df_4h_raw=None):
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
        
        # Koşan At: sadece 1H RSI(14) + 5M RSI(8)/EMA(50). ROC kullanılmıyor.
        # df_1h_raw açık (kapanmamış) 1H mumunu içerir; merge_asof ile güncel 1H RSI kullanılır.
        df = pd.merge_asof(df_5m[['open', 'high', 'low', 'close', 'rsi', 'ema50']].sort_index(), df_1h[['rsi_1h']].sort_index(), left_index=True, right_index=True, direction='backward')
        
        df = df.dropna()
        if len(df) < 2: return
        bar_time = df.index[-1]
        if KOSAN_LAST_SIGNAL.get(sym) == bar_time: return
        lag_dk = get_real_lag_minutes(bar_time, "5m")
        if lag_dk > MAX_SIGNAL_LAG_MIN: return
        now_t = datetime.now(TIMEZONE).time()
        if not can_enter_now(now_t): return
        curr, prev = df.iloc[-1], df.iloc[-2]
        
        long_cond = (prev['rsi'] <= KOSAN_LONG_LEVEL and curr['rsi'] > KOSAN_LONG_LEVEL and curr['close'] > curr['ema50'] 
                     and curr['rsi_1h'] > TREND_RSI_LONG_MIN)
        short_cond = (prev['rsi'] >= KOSAN_SHORT_LEVEL and curr['rsi'] < KOSAN_SHORT_LEVEL and curr['close'] < curr['ema50'] 
                      and curr['rsi_1h'] < TREND_RSI_SHORT_MAX)
        
        if not (long_cond or short_cond): return
        direction = "LONG" if long_cond else "SHORT"; entry = float(curr['close'])
        LATEST_PRICES[sym] = entry
        tp_pct = WHITE_BASE_TP_PCT if is_white(sym) else RED_BASE_TP_PCT
        alloc_tl, saat_etiket = get_alloc_and_label(sym, now_t); sl, tp = calc_sl_tp(entry, direction, tp_pct)
        dir_emoji = "📈" if long_cond else "📉"
        
        msg = (f"🐎 <b>KOŞAN AT SİNYALİ ({direction}) - {sym} [5M]</b> 🐎\n"
               f"{badge(sym)} | <i>{saat_etiket}</i>\n"
               f"✅ <b>1. Giriş: {alloc_tl:,.0f} TL</b>\n\n"
               f"{dir_emoji} <b>Yön:</b> {direction}\n"
               f"📊 <b>1H RSI(14):</b> {curr['rsi_1h']:.1f} | <b>5M RSI(8):</b> {curr['rsi']:.1f}\n\n"
               f"💰 <b>Giriş (Sinyal):</b> {entry:,.2f}\n"
               f"🛑 <b>Stop (SL %{SL_PCT}):</b> {sl:,.2f}\n"
               f"🎯 <b>TP (%{tp_pct}):</b> {tp:,.2f}\n\n"
               f"⏱ <b>Veri Gecikmesi:</b> {get_lag_emoji(lag_dk)} {lag_dk} dk\n"
               f"🔎 <b>Tarama:</b> {scan_txt()} | <b>Sinyal mumu (5M):</b> {bar_txt(bar_time, '5m')}")
        
        zeki_sent = False
        if df_1h_raw is not None and len(df_1h_raw) > 20:
            rsi_series = get_rsi(df_1h_raw['close'], 8); last_idx = len(df_1h_raw) - 1
            zb_signal = check_zeki_bey_series(rsi_series, last_idx, direction, ZB_LOOKBACK, ZB_ORDER)
            if zb_signal:
                msg += (f"\n\n🕵️‍♂️ <b>Zeki Bey Özel Sinyali!</b>\n1H RSI tepe/dip kırılımı gerçekleşti."); zeki_sent = True
        
        trend_msg = ""; highlight_banner = ""
        if sym not in TREND_TRACKERS:
            TREND_TRACKERS[sym] = {"direction": direction, "count": 1, "entry": entry, "time": datetime.now(TIMEZONE), "history": []}
            trend_msg = f"\n\n📌 <b>1. SİNYAL (Trend Başlangıcı)</b>\n• Ters sinyal gelene kadar takip edilebilir."
        else:
            trk = TREND_TRACKERS[sym]
            if trk["direction"] == direction:
                trk["count"] += 1
                history_str = ""
                if "history" in trk and trk["history"]:
                    history_str = "\n\n📜 <b>Geçmiş İşlemler:</b>\n"
                    for h in trk["history"]:
                        res_icon = "✅" if h["result"] == "TP" else "❌"
                        history_str += f"{res_icon} {h['dir']} Giriş: {h['entry']:.2f} | Çıkış: {h['exit']:.2f} (%{h['pnl']:+.2f})\n"
                
                last_result_msg = ""
                if "history" in trk and trk["history"]:
                    last_trade = trk["history"][-1]
                    if last_trade["result"] == "TP":
                        last_result_msg = f"🔥 <b>MOMENTUM KAZANILDI:</b> Önceki işlem TP oldu!"
                    elif last_trade["result"] == "SL":
                        last_result_msg = f"⚠️ <b>TREND HENÜZ BAŞLAMADI:</b> Önceki işlem SL oldu."
                
                if trk.get("history") and trk["history"][-1]["result"] == "TP":
                    highlight_banner = f"🤑🤑🟢🟢🟢 <b>{trk['count']}. {direction} SİNYALİ — ÖNCEKİ İŞLEM TP OLDU, TREND DEVAM EDİYOR!</b> 🟢🟢🟢🤑🤑"
                fibo_alert = await get_nearest_weekly_fibo_alert(sym, entry, direction)
                
                trend_msg = f"\n\n➕ <b>TREND EKLEMESİ ({direction} #{trk['count']})</b>\n• İlk Giriş: {trk['entry']:,.2f} | Şu An: {entry:,.2f}\n• {last_result_msg}"
                if history_str: trend_msg += history_str
                if fibo_alert: trend_msg += "\n" + fibo_alert
                
            else:
                trend_msg = f"\n\n🔄 <b>TREND DÖNÜŞÜ ({trk['direction']} -> {direction})</b>\n• Yeni {direction} başlangıcı: {entry:,.2f}"
                TREND_TRACKERS[sym] = {"direction": direction, "count": 1, "entry": entry, "time": datetime.now(TIMEZONE), "history": []}
        
        msg += trend_msg
        if highlight_banner: msg = highlight_banner + "\n\n" + msg
                
        ids = await send_all(msg)
        KOSAN_LAST_SIGNAL[sym] = bar_time
        KOSAN_AT_TRADES[sym] = {"symbol": sym, "direction": direction, "avg_cost": entry, "sl": sl, "tp": tp, "tp_pct": tp_pct, "zeki_sent": zeki_sent, "zb_teyit_sent": False, "zb_exit_sent": False, "entry_time": datetime.now(TIMEZONE), "last_bar": bar_time, "msg_ids": ids, "allocated_tl": alloc_tl}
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

def build_positions_chunks():
    if not KOSAN_AT_TRADES and not TREND_TRACKERS and not ROC_TRACKERS:
        return ["📭 Açık pozisyon bulunmuyor."]
    
    chunks = []
    current_chunk = "📋 <b>AÇIK POZİSYONLAR</b>\n\n"
    
    if KOSAN_AT_TRADES:
        current_chunk += "🐎 <b>Koşan At (TP/SL'li):</b>\n"
        for sym, pos in list(KOSAN_AT_TRADES.items()):
            cur_p = LATEST_PRICES.get(sym, pos["avg_cost"]); is_long = pos["direction"] == "LONG"
            pnl_pct = ((cur_p - pos["avg_cost"]) / pos["avg_cost"]) * 100.0 * (1.0 if is_long else -1.0)
            icon = "🟢" if pnl_pct >= 0 else "🔴"
            pos_text = f"{icon} <b>{sym}</b> | <b>{pos['direction']}</b>\n   • Maliyet: <code>{pos['avg_cost']:.2f}</code> | Aktif: <code>{cur_p:.2f}</code> | K/Z: <b>%{pnl_pct:+.2f}</b>\n   • SL: <code>{pos['sl']:.2f}</code> | TP: <code>%{pos['tp_pct']:.1f}</code> ({pos['tp']:.2f})\n\n"
            
            if len(current_chunk) + len(pos_text) > 3500:
                chunks.append(current_chunk.strip())
                current_chunk = "📋 <b>AÇIK POZİSYONLAR (Devam)</b>\n\n" + pos_text
            else:
                current_chunk += pos_text
        current_chunk += "\n"
        
    if TREND_TRACKERS:
        trend_header = "📈 <b>Trend Takip (Ters Sinyale Kadar):</b>\n"
        if len(current_chunk) + len(trend_header) > 3500:
            chunks.append(current_chunk.strip())
            current_chunk = "📋 <b>AÇIK POZİSYONLAR (Devam)</b>\n\n" + trend_header
        else:
            current_chunk += trend_header

        for sym, trk in list(TREND_TRACKERS.items()):
            cur_p = LATEST_PRICES.get(sym, trk["entry"]); is_long = trk["direction"] == "LONG"
            pnl_pct = ((cur_p - trk["entry"]) / trk["entry"]) * 100.0 * (1.0 if is_long else -1.0)
            icon = "🟢" if pnl_pct >= 0 else "🔴"
            pos_text = f"{icon} <b>{sym}</b> | <b>{trk['direction']} #{trk['count']}</b>\n   • İlk Giriş: <code>{trk['entry']:.2f}</code> | Aktif: <code>{cur_p:.2f}</code> | Toplam Kâr: <b>%{pnl_pct:+.2f}</b>\n\n"
            
            if len(current_chunk) + len(pos_text) > 3500:
                chunks.append(current_chunk.strip())
                current_chunk = "📋 <b>AÇIK POZİSYONLAR (Devam)</b>\n\n" + pos_text
            else:
                current_chunk += pos_text

    if ROC_TRACKERS:
        roc_header = "⚠️ <b>4H ROC(50) Uyumsuzluk Takibi (Haftalık Temizlik):</b>\n"
        if len(current_chunk) + len(roc_header) > 3500:
            chunks.append(current_chunk.strip())
            current_chunk = "📋 <b>AÇIK POZİSYONLAR (Devam)</b>\n\n" + roc_header
        else:
            current_chunk += roc_header

        for sym, trk in list(ROC_TRACKERS.items()):
            alert_roc = float(trk.get("alert_roc", 0.0))
            curr_roc = float(trk.get("current_roc", alert_roc))
            alert_price = float(trk.get("alert_price", 0.0))
            curr_price = float(trk.get("current_price", alert_price))
            dir_txt = "Bullish (LONG)" if trk.get("direction") == "LONG" else "Bearish (SHORT)"
            status = trk.get("status", "Sıfır bekleniyor")
            icon = "✅" if trk.get("zero_notified") else ("📈" if trk.get("direction") == "LONG" else "📉")
            pos_text = (
                f"{icon} <b>{sym}</b> | <b>{dir_txt}</b>\n"
                f"   • Uyarı ROC(50): <code>{alert_roc:+.2f}</code> | Güncel ROC(50): <code>{curr_roc:+.2f}</code>\n"
                f"   • Uyarı Fiyat: <code>{alert_price:.2f}</code> | Güncel: <code>{curr_price:.2f}</code>\n"
                f"   • Durum: <b>{status}</b>\n\n"
            )
            if len(current_chunk) + len(pos_text) > 3500:
                chunks.append(current_chunk.strip())
                current_chunk = "📋 <b>AÇIK POZİSYONLAR (Devam)</b>\n\n" + pos_text
            else:
                current_chunk += pos_text

    if current_chunk.strip():
        chunks.append(current_chunk.strip())
        
    return chunks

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
        if text in ROC_TRACKERS:
            t = ROC_TRACKERS[text]
            dir_txt = "Bullish (LONG)" if t.get("direction") == "LONG" else "Bearish (SHORT)"
            msg += (f"\n⚠️ <b>4H ROC Uyumsuzluk Takibi</b>\n• Yön: {dir_txt}\n"
                    f"• Uyarı ROC(50): {t.get('alert_roc', 0.0):+.2f} | Güncel: {t.get('current_roc', 0.0):+.2f}\n"
                    f"• Durum: {t.get('status', 'Sıfır bekleniyor')}\n")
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
    try:
        chunks = build_positions_chunks()
        for chunk in chunks:
            await update.message.reply_text(chunk, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Pozlar çekilirken eşzamanlılık hatası: {e}")
        await update.message.reply_text("⚠️ Pozisyonlar listelenirken anlık bir yoğunluk oluştu, lütfen tekrar deneyin.")

async def cmd_tara(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    if is_scanning: await update.message.reply_text("⏳ Şu an arka planda bir tarama devam ediyor. Lütfen bitmesini bekleyin..."); return
    await update.message.reply_text("🔄 Manuel tarama başlatıldı...")
    async def run_manual_scan(): await tick(force=True); await send_all("✅ Tarama tamamlandı. Sinyal koşulu oluştuysa mesajınız gelmiştir.")
    task = asyncio.create_task(run_manual_scan()); background_tasks.add(task); task.add_done_callback(background_tasks.discard)

async def cmd_ozet(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.id not in CHAT_IDS: return
    await update.message.reply_text("⏳ Piyasa özeti hazırlanıyor, lütfen bekleyin...")
    now = datetime.now(TIMEZONE); session_name = "Sabah" if now.time() < dt_time(14, 0) else "Öğleden Sonra"
    await generate_market_summary(session_name)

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
            chunks = build_positions_chunks()
            for chunk in chunks:
                await query.message.reply_text(chunk, parse_mode="HTML")
        except Exception as e:
            logger.error(f"Buton pozlar hatası: {e}")
            await query.message.reply_text("⚠️ Pozisyonlar listelenirken anlık bir yoğunluk oluştu, lütfen tekrar deneyin.")
    elif query.data == "btn_ozet":
        await query.message.reply_text("⏳ Piyasa özeti hazırlanıyor...")
        now = datetime.now(TIMEZONE); session_name = "Sabah" if now.time() < dt_time(14, 0) else "Öğleden Sonra"
        await generate_market_summary(session_name)

async def weekly_summary_and_cleanup():
    msg = (f"🗓️ <b>HAFTALIK İŞLEM ÖZETİ</b>\n• Koşan At Tetiklenen Sinyal: <b>{KOSAN_WEEKLY_STATS['signals']}</b>\n• %4 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_4']}</b>\n• %3 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_3']}</b>\n• %2.5 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_2_5']}</b>\n• %2 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_2_0']}</b>\n• %1.5 TP Sayısı: <b>{KOSAN_WEEKLY_STATS['tp_1_5']}</b>\n• SL Sayısı: <b>{KOSAN_WEEKLY_STATS['sl']}</b>")
    await send_all(msg)
    async with STATE_LOCK:
        KOSAN_AT_TRADES.clear(); KOSAN_LAST_SIGNAL.clear(); DATA_CACHE.clear()
        TREND_TRACKERS.clear()
        DIVERGENCE_LAST.clear()
        ROC_TRACKERS.clear()
        ROC_4H_CACHE.clear()
        KOSAN_DAILY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_2_0": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        KOSAN_WEEKLY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_2_0": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        save_trades()
    await send_all("🧹 <b>Haftalık Genel Temizlik Yapıldı</b>\nTüm pozisyonlar (Trend Takip ve ROC Uyumsuzluk Takibi Dahil) ve istatistikler sıfırlandı. Pazartesi yeni sinyallerle başlanacak.")

async def run_divergence_branch():
    """4H ROC(50) uyumsuzluk uyarılarını Koşan At'tan bağımsız çalıştırır.
    4H verisi (1h'den resample) alınamayan hisseler varsa sessiz atlamaz, açık hata mesajı gönderir."""
    errors = []
    async def work_div(sym):
        try:
            df4h, err = await fetch_4h_isolated(sym, limit=150)
            if df4h is None:
                errors.append((sym, err or "4H verisi alınamadı"))
                return False
            if len(df4h) < 90:
                errors.append((sym, f"Yetersiz 4H verisi ({len(df4h)} bar, min 90)"))
                return False
            await check_divergence_4h(sym, df4h)
            return True
        except Exception as e:
            logger.error(f"4H divergence tarama hatası ({sym}): {e}")
            errors.append((sym, str(e)))
            return False

    res = await asyncio.gather(*[work_div(s) for s in ALL_SYMBOLS])
    failed = res.count(False)
    if failed > 0:
        sample = "; ".join([f"{s}: {e}" for s, e in errors[:3]])
        msg = (
            f"🚨 <b>SİSTEM HATASI</b>\n"
            f"⚠️ <b>4H Veri / Uyumsuzluk Sorunu</b>\n"
            f"{failed}/{len(ALL_SYMBOLS)} hisse için 4H verisi (1h resample) alınamadı.\n"
            f"🔎 <b>Örnek hata:</b> {sample}"
        )
        await send_all(msg)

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
                # 1H açık (kapanmamış) mum dahil — Koşan At için gerekli
                df_1h = await fetch_ohlc_async(s, "1h", limit=150)
                if df_1h is not None: df_1h_cache[s] = df_1h
                return s
        await asyncio.gather(*[fetch_1h(s) for s in ALL_SYMBOLS])
    except Exception as e: logger.error(f"1H toplu veri çekme hatası: {e}")
    try:
        async def run_kosan_branch():
            sem_kosan = asyncio.Semaphore(10)
            async def work_kosan(sym):
                async with sem_kosan:
                    try:
                        df_1h = df_1h_cache.get(sym)
                        if df_1h is None: return False
                        await check_kosan_at(sym, df_1h, None); return True
                    except Exception as e: logger.error(f"Koşan At tarama hatası ({sym}): {e}"); return False
            return await asyncio.gather(*[work_kosan(s) for s in ALL_SYMBOLS])
        
        kosan_res = await run_kosan_branch()
        failed = kosan_res.count(False)
        if failed >= 15: await send_admin_alert(f"⚠️ <b>Tarama Sorunu</b>\n{failed}/{len(ALL_SYMBOLS)} hisse için veri alınamadı.", "scan_fail")

        # 4H Uyumsuzluk taraması Koşan At'tan bağımsız izole dal
        await run_divergence_branch()
    finally: is_scanning = False

async def clear_daily_state():
    async with STATE_LOCK:
        summary_msg = (f"📊 <b>GÜNLÜK İŞLEM ÖZETİ</b>\n"
                       f"• Koşan At Sinyal: <b>{KOSAN_DAILY_STATS['signals']}</b>\n"
                       f"• %4 TP: <b>{KOSAN_DAILY_STATS['tp_4']}</b>\n"
                       f"• %3 TP: <b>{KOSAN_DAILY_STATS['tp_3']}</b>\n"
                       f"• %2.5 TP: <b>{KOSAN_DAILY_STATS['tp_2_5']}</b>\n"
                       f"• %2 TP: <b>{KOSAN_DAILY_STATS['tp_2_0']}</b>\n"
                       f"• %1.5 TP: <b>{KOSAN_DAILY_STATS['tp_1_5']}</b>\n"
                       f"• SL: <b>{KOSAN_DAILY_STATS['sl']}</b>\n"
                       f"• ZB Çıkış: <b>{KOSAN_DAILY_STATS['zb_exit']}</b>")
        await send_all(summary_msg)
        
        DATA_CACHE.clear(); LATEST_PRICES.clear()
        KOSAN_DAILY_STATS.update({"signals": 0, "tp_4": 0, "tp_3": 0, "tp_2_5": 0, "tp_2_0": 0, "tp_1_5": 0, "sl": 0, "zb_exit": 0})
        save_trades()
    await send_all("🧹 <b>Gün Sonu Temizliği</b>\nSaat 18:30 oldu. Günlük istatistikler sıfırlandı. <b>Açık pozisyonlar (Trend Takip ve 4H ROC Uyumsuzluk Takibi Dahil) korunuyor ve yarın takip edilecek.</b>")

async def market_open_scan():
    await send_all("🟢 09:50 - Çalışmaya hazır, borsanın açılması bekleniyor...")
    await send_all("Sistem her zaman senin için çalışıyor, kazanmak istiyorsan sadece sistemle kal... MZB 😉")

async def task_morning_summary(): await generate_market_summary("Sabah")
async def task_afternoon_summary(): await generate_market_summary("Öğleden Sonra")

async def post_init(application: Application) -> None:
    commands = [
        BotCommand("start", "Sistemi başlat ve menüyü göster"),
        BotCommand("tara", "Anında tarama yap"),
        BotCommand("pozlar", "Açık pozisyonları göster"),
        BotCommand("ozet", "Piyasa özetini göster")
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
    
    sched.start()
    logger.info("✅ Bot çalışıyor. Veri kaynağı: sadece borsapy/TradingView. 4H uyumsuzluk 1H->4H resample ile izole çalışıyor.")
    while True: await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(main())