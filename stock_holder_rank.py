# -*- coding: utf-8 -*-
"""
每週大股東籌碼強勢榜 Top20｜400 / 1000 張｜TDCC 優先、PSCNet 備援
=====================================================

部署重點：
1. 由 TDCC 官方 HTTPS 入口讀取最新一期全市場資料，並接續 Google Sheet 已保存的比例歷史。
2. TDCC 暫不可用或缺可比較歷史時，使用 PSCNet / MoneyDJ Stock-Chip0007 備援。
   PSCNet 使用原有 API 網址快取，抓取進度分批保存到 Google Sheet。股價由 yfinance 提供。
3. Google Sheet 使用原本程式設定：
   - SHEET_NAME 預設：台股注意股資料庫_V33
   - HOLDER_HISTORY_SHEET_NAME 預設：每週大戶排行紀錄
4. 另外在同一份 Google Sheet 寫入：
   - 上市400張比例歷史
   - 上櫃400張比例歷史
   - 上市1000張比例歷史
   - 上櫃1000張比例歷史
   - PSCNet_API快取
5. 圖片排版沿用原本程式的白底雙欄格式。
6. 連2 / 連3 / 連4 與方向反轉判斷：
   - 400 張、1000 張分開計算，不互相混用。
   - 同一門檻、同一市場、同一方向連續進入 Top20 才標記連N。
   - 若本週由增加榜切到減少榜，標記「買→賣」；反之標記「賣→買」。
   - 方向反轉標記優先於連N。

GitHub Actions 建議 secrets：
- DISCORD_WEBHOOK_URL_TEST
- GOOGLE_SERVICE_ACCOUNT_JSON
  或 GOOGLE_SERVICE_ACCOUNT_JSON_BASE64

必要套件：
pip install requests pandas yfinance selenium webdriver-manager gspread matplotlib wcwidth beautifulsoup4
"""

import argparse
import os
import re
import json
import time
import base64
import unicodedata
import zlib
from collections import Counter
from contextlib import ExitStack
from io import StringIO, BytesIO
from itertools import zip_longest
from pathlib import Path
from datetime import date, datetime, time as day_time, timedelta, timezone
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from email.utils import parsedate_to_datetime
from threading import Condition, Lock, local
from urllib.parse import urljoin, urlsplit

import requests
import pandas as pd
import yfinance as yf
from bs4 import BeautifulSoup

try:
    import gspread
except Exception:
    gspread = None

from wcwidth import wcwidth

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches
import matplotlib.patheffects as pe
from matplotlib import font_manager

from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from webdriver_manager.chrome import ChromeDriverManager


# ================= 設定區 =================

DISCORD_WEBHOOK_URL = (
    os.getenv("DISCORD_WEBHOOK_URL_TEST")
    or os.getenv("DISCORD_WEBHOOK_URL")
    or ""
)

SHEET_NAME = os.getenv("SHEET_NAME", "台股注意股資料庫_V33")
SERVICE_KEY_FILE = os.getenv("SERVICE_KEY_FILE", "service_key.json")

HOLDER_HISTORY_SHEET_NAME = os.getenv("HOLDER_HISTORY_SHEET_NAME", "每週大戶排行紀錄")
LISTED_RATIO_SHEET_NAME = os.getenv("LISTED_RATIO_SHEET_NAME", "上市400張比例歷史")
OTC_RATIO_SHEET_NAME = os.getenv("OTC_RATIO_SHEET_NAME", "上櫃400張比例歷史")
LISTED_RATIO_1000_SHEET_NAME = os.getenv("LISTED_RATIO_1000_SHEET_NAME", "上市1000張比例歷史")
OTC_RATIO_1000_SHEET_NAME = os.getenv("OTC_RATIO_1000_SHEET_NAME", "上櫃1000張比例歷史")
API_CACHE_SHEET_NAME = os.getenv("API_CACHE_SHEET_NAME", "PSCNet_API快取")

TOP_N = int(os.getenv("TOP_N", "20"))
HISTORY_INITIAL_WEEKS = int(os.getenv("HISTORY_INITIAL_WEEKS", "5"))
HISTORY_EXTEND_WEEKS = int(os.getenv("HISTORY_EXTEND_WEEKS", "12"))

MAX_WORKERS = int(os.getenv("PSCNET_MAX_WORKERS", os.getenv("MAX_WORKERS", "2")))
PSCNET_REQUEST_INTERVAL_SEC = float(os.getenv("PSCNET_REQUEST_INTERVAL_SEC", "3.34"))
PSCNET_MAX_ATTEMPTS = 3
PSCNET_MAX_COOLDOWN_SEC = 900
PSCNET_THROTTLE_EVENT_LIMIT = 3
PSCNET_CONSECUTIVE_UPSTREAM_LIMIT = 8
PSCNET_PROGRESS_SHEET_NAME = os.getenv("PSCNET_PROGRESS_SHEET_NAME", "PSCNet_持股下載進度")
PSCNET_PROGRESS_BATCH = 25
PSCNET_PROGRESS_ROWS = 10001
PSCNET_PROGRESS_COLUMNS = ("上市資料期別", "上市快照", "上櫃資料期別", "上櫃快照")
PSCNET_PROGRESS_FIELDS = ("資料日期", "400張以上", "1000張以上", "總股東人數")
PSCNET_TDCC_RECHECK_SEC = 600
TDCC_ENDPOINTS = (
    ("OpenAPI", "https://openapi.tdcc.com.tw/v1/opendata/1-5"),
    ("開放資料 CSV", "https://opendata.tdcc.com.tw/getOD.ashx?id=1-5"),
    ("集保服務網 CSV", "https://smart.tdcc.com.tw/opendata/getOD.ashx?id=1-5"),
)
TDCC_HOSTS = {urlsplit(url).hostname for _, url in TDCC_ENDPOINTS}
TDCC_REQUIRED_COLUMNS = ("資料日期", "證券代號", "持股分級", "人數", "股數")
TAIPEI_TZ = timezone(timedelta(hours=8))
PRICE_WORKERS = int(os.getenv("PRICE_WORKERS", "18"))
# Selenium 在 GitHub runner 上太多執行緒容易只有部分 worker 成功。
# 預設改成 2 個 worker，穩定性優先；要加速可在 GitHub env 調高。
MAX_DISCOVER_WORKERS = int(os.getenv("MAX_DISCOVER_WORKERS", "2"))
DISCOVER_TIMEOUT_SEC = int(os.getenv("DISCOVER_TIMEOUT_SEC", "22"))

# 快取補齊最多重跑幾輪。第一輪若只補到一半，第二輪會自動補剩下的。
DISCOVER_MAX_ROUNDS = int(os.getenv("DISCOVER_MAX_ROUNDS", "3"))

# API 快取允許缺漏檔數。超過就直接停止，不推播不完整圖片。
MAX_ALLOWED_MISSING_API = int(os.getenv("MAX_ALLOWED_MISSING_API", "30"))

# requests 抓資料允許錯誤檔數。超過就停止，避免漏太多股票仍推播。
MAX_ALLOWED_REQUEST_ERRORS = int(os.getenv("MAX_ALLOWED_REQUEST_ERRORS", "80"))

# 若 Google Sheet 尚無 API 快取，是否用 Selenium headless 補快取。
DISCOVER_MISSING_API = os.getenv("DISCOVER_MISSING_API", "1") != "0"

# GitHub Actions 偶發 DNS 解析失敗時使用，避免 isin.twse.com.tw 短暫失敗直接中斷。
STOCK_LIST_RETRY_TIMES = int(os.getenv("STOCK_LIST_RETRY_TIMES", "5"))
STOCK_LIST_RETRY_SLEEP = float(os.getenv("STOCK_LIST_RETRY_SLEEP", "8"))

# 本機備援快取；GitHub 上主要會以 Google Sheet 的 PSCNet_API快取為準。
LOCAL_API_CACHE_FILE = Path(os.getenv("LOCAL_API_CACHE_FILE", "pscnet_chip0007_api_cache.json"))

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

HDR = {
    "User-Agent": USER_AGENT,
    "Accept": "*/*",
    "Referer": "https://pscnetsecrwd.moneydj.com/",
}

ISIN_URLS = {
    "上市": "https://isin.twse.com.tw/isin/C_public.jsp?strMode=2",
    "上櫃": "https://isin.twse.com.tw/isin/C_public.jsp?strMode=4",
}

PSCNET_PAGE_URL = (
    "https://pscnetsecrwd.moneydj.com/b2brwd/page/1000/chip/0007"
    "?sym=AS{code}&symidxq={code}.{suffix}&symidbsr={code}&_ts={ts}"
)


# ================= 圖片樣式設定：社群圖卡優化版 =================

WATERMARK_TEXT = "股市艾斯\n台股DC討論群"
TOPRIGHT_WATERMARK_TEXT = "By 股市艾斯出品-轉傳請註明"
DISCLAIMER_TEXT = "資訊分享非投資建議 投資請自行評估風險"
WATERMARK_ALPHA = 0.065
WATERMARK_FONT_SIZE = 124
WATERMARK_ROTATION = 18
TOPRIGHT_WATERMARK_ALPHA = 0.72
TOPRIGHT_WATERMARK_FONT_SIZE = 11
TOPRIGHT_DISCLAIMER_FONT_SIZE = 10
STREAK_NOTE_TEXT = "標記：連2／連3…＝同方向連續上榜；買→賣／賣→買＝相較上週榜單方向反轉"

IMG_BG = "#F6F8FB"
CARD_BG = "#FFFFFF"
CARD_BORDER = "#C9D5E3"
HEADER_BG = "#F3F7FC"
TEXT_MAIN = "#111827"
TEXT_DARK = "#061D3D"
TEXT_NAVY = "#0B2E5B"
TEXT_MUTED = "#475569"
TEXT_RED = "#D92323"
TEXT_GREEN = "#16803C"
ACCENT_LISTED = "#2563EB"
ACCENT_OTC = "#16803C"
ACCENT_NAVY = "#061D3D"
ROW_ALT = "#FAFCFF"
TOP1_BG = "#FFF4D9"
TOP2_BG = "#EEF4FF"
TOP3_BG = "#FFF0E6"
TOP1_BORDER = "#E7B84B"
TOP2_BORDER = "#AFC4EA"
TOP3_BORDER = "#E3A678"
TOP1_BADGE = "#F4C95D"
TOP2_BADGE = "#C9D2E3"
TOP3_BADGE = "#E6BA8A"

CJK_FONT_PATH = None
CJK_BOLD_FONT_PATH = None


# ================= 基本工具 =================

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


_ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")


def clean_cell(s) -> str:
    s = "" if s is None else str(s)
    s = s.replace("\xa0", " ")
    s = _ZERO_WIDTH_RE.sub("", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def clean_text(x):
    return clean_cell(x)


def to_float(x, default=0.0):
    try:
        return float(str(x).replace(",", "").replace("%", "").strip())
    except Exception:
        return default


def to_int(x, default=0):
    try:
        return int(float(str(x).replace(",", "").strip()))
    except Exception:
        return default


def normalize_date_str(raw_date):
    s = "" if raw_date is None else str(raw_date).strip()
    digits = re.sub(r"\D", "", s)

    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"
    if len(digits) == 4:
        return f"{datetime.now().year}-{digits[:2]}-{digits[2:]}"

    dt = pd.to_datetime(s, errors="coerce")
    if not pd.isna(dt):
        return dt.strftime("%Y-%m-%d")

    return s if s else "未知日期"


def date_sort_key(x):
    dt = pd.to_datetime(str(x), errors="coerce")
    return pd.Timestamp.min if pd.isna(dt) else dt


def parse_latest_trade_date(raw_date):
    s = "" if raw_date is None else str(raw_date).strip()
    digits = re.sub(r"\D", "", s)
    year_now = datetime.now().year

    try:
        if len(digits) == 4:
            return datetime(year_now, int(digits[:2]), int(digits[2:]))
        if len(digits) == 8:
            return datetime(int(digits[:4]), int(digits[4:6]), int(digits[6:]))
    except Exception:
        pass

    dt = pd.to_datetime(s, errors="coerce")
    if not pd.isna(dt):
        return dt.to_pydatetime()
    return datetime.now()


def fmt_change(x):
    s = str(x)
    s = s.replace("%", "").replace(",", "")
    s = re.sub(r"\s+", "", s)
    v = pd.to_numeric(s, errors="coerce")
    return "-" if pd.isna(v) else f"{v:.2f}"


def split_code_name(raw):
    raw_str = clean_cell(raw)
    match = re.match(r"(\d{4})\s*(.*)", raw_str)
    if match:
        code = clean_cell(match.group(1))
        name = clean_cell(match.group(2).strip())
    else:
        code = clean_cell(raw_str[:4])
        name = clean_cell(raw_str[4:].strip())
    name = name.replace("卅卅", "碁")
    return code, name


def visual_len(s) -> int:
    s = clean_cell(s)
    w = 0
    for ch in s:
        cw = wcwidth(ch)
        if cw > 0:
            w += cw
    return w


def truncate_to_width(s, max_w: int) -> str:
    s = clean_cell(s)
    w = 0
    out = []
    for ch in s:
        cw = wcwidth(ch)
        if cw < 0:
            continue
        if w + cw > max_w:
            break
        out.append(ch)
        w += cw
    return "".join(out)


def pad_visual(s, target_w: int, align="left") -> str:
    s = truncate_to_width(s, target_w)
    diff = max(0, target_w - visual_len(s))
    full_spaces = diff // 2
    half_spaces = diff % 2
    padding = "\u3000" * full_spaces + " " * half_spaces
    return padding + s if align == "right" else s + padding


def to_fullwidth(s):
    res = []
    for char in str(s):
        code = ord(char)
        if 0x21 <= code <= 0x7E:
            res.append(chr(code + 0xFEE0))
        elif code == 0x20:
            res.append(chr(0x3000))
        else:
            res.append(char)
    return "".join(res)


# ================= Google Sheet 連線 =================

HOLDER_HISTORY_HEADERS = [
    "資料日期", "榜單類型", "市場", "排名", "代號", "名稱", "類別",
    "現價", "週漲跌", "總增減%", "寫入時間", "門檻"
]

API_CACHE_HEADERS = ["代號", "suffix", "api_url", "更新時間"]


def prepare_service_key_file():
    """
    GitHub Actions 可使用：
    - GOOGLE_SERVICE_ACCOUNT_JSON：完整 JSON 內容
    - GOOGLE_SERVICE_ACCOUNT_JSON_BASE64：base64 後的 JSON
    """
    raw_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
    raw_b64 = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON_BASE64", "").strip()

    if raw_json:
        Path(SERVICE_KEY_FILE).write_text(raw_json, encoding="utf-8")
        return

    if raw_b64:
        decoded = base64.b64decode(raw_b64).decode("utf-8")
        Path(SERVICE_KEY_FILE).write_text(decoded, encoding="utf-8")


def connect_google_sheet():
    prepare_service_key_file()

    log(f"準備連線 Google Sheet：{SHEET_NAME}")
    if gspread is None:
        raise RuntimeError("gspread 未安裝，無法連線 Google Sheet。")
    if not os.path.exists(SERVICE_KEY_FILE):
        raise FileNotFoundError(
            f"找不到 {SERVICE_KEY_FILE}。請在 GitHub Secrets 設定 GOOGLE_SERVICE_ACCOUNT_JSON "
            "或將 service_key.json 放在專案根目錄。"
        )

    gc = gspread.service_account(filename=SERVICE_KEY_FILE)
    sh = gc.open(SHEET_NAME)
    log(f"Google Sheet 連線成功：{SHEET_NAME}")
    return sh


def get_or_create_ws(sh, title, headers, rows=2000, cols=None):
    cols = cols or max(20, len(headers) + 10)

    try:
        ws = sh.worksheet(title)
        log(f"已找到工作表：{title}")
    except Exception:
        ws = sh.add_worksheet(title=title, rows=rows, cols=cols)
        log(f"已建立新工作表：{title}")

    values = ws.get_all_values()
    if not values:
        ws.update(values=[headers], range_name="A1")
        log(f"已初始化欄位：{title}")
    elif headers and values[0][:len(headers)] != headers:
        # 只強制修正固定欄位的工作表；比例歷史表會自己整張覆蓋。
        if title in [HOLDER_HISTORY_SHEET_NAME, API_CACHE_SHEET_NAME]:
            ws.update(values=[headers], range_name="A1")
            log(f"已修正欄位：{title}")

    return ws


def open_optional_worksheet(sh, title):
    try:
        return sh.worksheet(title)
    except gspread.exceptions.WorksheetNotFound:
        return None


def overwrite_ws(ws, headers, rows):
    values = [headers] + rows
    ws.clear()
    if values:
        ws.update(values=values, range_name="A1", value_input_option="USER_ENTERED")


def read_records(ws):
    try:
        return ws.get_all_records()
    except Exception:
        return []



def requests_get_with_retry(url, headers=None, timeout=30, retries=5, sleep_sec=5, label="request"):
    last_err = None

    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers=headers or {}, timeout=timeout)
            resp.raise_for_status()
            return resp
        except Exception as e:
            last_err = e
            log(f"⚠️ {label} 失敗 {attempt}/{retries}：{repr(e)}")
            if attempt < retries:
                time.sleep(sleep_sec * attempt)

    raise last_err


def stock_list_from_ratio_sheet(ws, market):
    """
    當 ISIN 網站 DNS 暫時失敗時，優先從 Google Sheet 既有的
    上市/上櫃400張比例歷史表還原股票清單。
    """
    try:
        values = ws.get_all_values()
    except Exception:
        return pd.DataFrame()

    if not values or len(values) < 2:
        return pd.DataFrame()

    headers = [clean_text(x) for x in values[0]]
    need = ["代號", "股名"]
    if not all(c in headers for c in need):
        return pd.DataFrame()

    idx_code = headers.index("代號")
    idx_name = headers.index("股名")
    idx_cat = headers.index("類別") if "類別" in headers else None

    rows = []
    for row in values[1:]:
        code = clean_text(row[idx_code] if idx_code < len(row) else "").replace("'", "")
        name = clean_text(row[idx_name] if idx_name < len(row) else "")
        category = clean_text(row[idx_cat] if idx_cat is not None and idx_cat < len(row) else "-")

        if not re.fullmatch(r"[0-9]{1,4}", code):
            continue
        code = code.zfill(4)
        if not name:
            name = code

        rows.append({
            "代號": code,
            "股名": name.replace("卅卅", "碁"),
            "市場": market,
            "suffix": "TW" if market == "上市" else "TWO",
            "類別": category if category and category != "nan" else "-",
        })

    out = pd.DataFrame(rows).drop_duplicates(subset=["代號", "市場"]) if rows else pd.DataFrame()
    if not out.empty:
        log(f"✅ 從 {market}400張比例歷史 還原股票清單：{len(out)} 檔")
    return out


def stock_list_from_api_cache(cache, market):
    """
    第二層 fallback：從 PSCNet_API快取還原代號清單。
    這種方式沒有股名/類別，只能先讓程式不中斷；後續 ISIN 恢復後會補回名稱。
    """
    suffix = "TW" if market == "上市" else "TWO"
    rows = []

    for key in cache.keys():
        if "." not in key:
            continue
        code, key_suffix = key.split(".", 1)
        code = clean_text(code)
        key_suffix = clean_text(key_suffix)

        if key_suffix != suffix:
            continue
        if not (len(code) == 4 and code.isdigit()):
            continue

        rows.append({
            "代號": code,
            "股名": code,
            "市場": market,
            "suffix": suffix,
            "類別": "-",
        })

    out = pd.DataFrame(rows).drop_duplicates(subset=["代號", "市場"]) if rows else pd.DataFrame()
    if not out.empty:
        log(f"✅ 從 PSCNet_API快取 還原 {market} 股票清單：{len(out)} 檔")
    return out


def fetch_stock_list_one_market_with_fallback(market, ratio_ws, api_cache):
    try:
        return fetch_isin_stock_list(market)
    except Exception as e:
        log(f"⚠️ {market} ISIN 股票清單抓取失敗，啟用 Google Sheet fallback：{repr(e)}")

        fallback = stock_list_from_ratio_sheet(ratio_ws, market)
        if fallback is not None and not fallback.empty:
            return fallback

        fallback = stock_list_from_api_cache(api_cache, market)
        if fallback is not None and not fallback.empty:
            return fallback

        raise RuntimeError(
            f"{market} 股票清單抓取失敗，且 Google Sheet 沒有可用 fallback。"
            f" 原始錯誤：{repr(e)}"
        )


# ================= 股票清單 =================

def fetch_isin_stock_list(market):
    url = ISIN_URLS[market]
    log(f"抓取 {market} 股票清單...")

    resp = requests_get_with_retry(
        url,
        headers={"User-Agent": USER_AGENT},
        timeout=30,
        retries=STOCK_LIST_RETRY_TIMES,
        sleep_sec=STOCK_LIST_RETRY_SLEEP,
        label=f"{market} ISIN股票清單"
    )
    resp.encoding = "cp950"

    tables = pd.read_html(StringIO(resp.text))
    df = tables[0]

    rows = []
    for _, r in df.iterrows():
        cell = clean_text(r.iloc[0] if len(r) > 0 else "")
        if not cell:
            continue

        if "\u3000" in cell:
            code, name = cell.split("\u3000", 1)
            code, name = clean_text(code), clean_text(name)
        else:
            m = re.match(r"^(\d{4})\s+(.+)$", cell)
            if not m:
                continue
            code, name = m.group(1), clean_text(m.group(2))

        if not (len(code) == 4 and code.isdigit()):
            continue

        category = "-"
        try:
            category = clean_text(r.iloc[4])
        except Exception:
            pass

        if any(k in name for k in ["ETF", "ETN", "指數", "受益", "債", "期貨"]):
            continue

        rows.append({
            "代號": code,
            "股名": name.replace("卅卅", "碁"),
            "市場": market,
            "suffix": "TW" if market == "上市" else "TWO",
            "類別": category if category and category != "nan" else "-",
        })

    out = pd.DataFrame(rows).drop_duplicates(subset=["代號", "市場"])
    log(f"{market} 股票清單筆數：{len(out)}")
    return out


def fetch_all_stock_list(listed_ratio_ws=None, otc_ratio_ws=None, api_cache=None):
    api_cache = api_cache or {}
    listed = fetch_stock_list_one_market_with_fallback("上市", listed_ratio_ws, api_cache)
    otc = fetch_stock_list_one_market_with_fallback("上櫃", otc_ratio_ws, api_cache)

    out = pd.concat([listed, otc], ignore_index=True)
    out = out.drop_duplicates(subset=["代號", "市場"]).reset_index(drop=True)
    log(f"股票清單合計：{len(out)} 檔")
    return out


# ================= PSCNet / MoneyDJ API 快取 =================

def local_load_api_cache():
    if not LOCAL_API_CACHE_FILE.exists():
        return {}
    try:
        return json.loads(LOCAL_API_CACHE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def local_save_api_cache(cache):
    try:
        LOCAL_API_CACHE_FILE.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        log(f"⚠️ 本機 API 快取寫入失敗：{e}")


def load_api_cache_from_sheet(ws):
    cache = {}

    records = read_records(ws)
    for r in records:
        code = str(r.get("代號", "")).strip().replace("'", "")
        suffix = str(r.get("suffix", "")).strip().upper()
        api_url = str(r.get("api_url", "")).strip()
        if code and suffix and api_url:
            if code.isascii() and code.isdigit() and len(code) < 4:
                padded = code.zfill(4)
                if is_correct_stock_chip0007_url(api_url, padded):
                    code = padded
            cache[f"{code}.{suffix}"] = api_url

    # 本機 cache 作為補充
    local_cache = local_load_api_cache()
    for k, v in local_cache.items():
        if k not in cache and v:
            cache[k] = v

    log(f"讀取 API 快取：{len(cache)} 筆")
    return cache


def save_api_cache_to_sheet(ws, cache):
    rows = []
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    for key, api_url in sorted(cache.items()):
        if "." in key:
            code, suffix = key.split(".", 1)
        else:
            code, suffix = key, ""
        rows.append([code, suffix, api_url, now])

    overwrite_ws(ws, API_CACHE_HEADERS, rows)
    local_save_api_cache(cache)
    log(f"API 快取已寫入 Google Sheet：{len(rows)} 筆")


def make_pscnet_page_url(code, suffix):
    return PSCNET_PAGE_URL.format(code=code, suffix=suffix, ts=int(time.time() * 1000))


def is_correct_stock_chip0007_url(url, code):
    u = str(url).lower()
    return (
        "twstockdata.xdjjson" in u
        and "x=stock-chip0007" in u
        and f"a=as{code}".lower() in u
    )


def make_discovery_driver():
    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--disable-gpu")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--no-sandbox")
    options.add_argument("--window-size=1400,1000")
    options.add_argument("--disable-popup-blocking")
    options.add_argument("--disable-application-cache")
    options.add_argument("--disk-cache-size=0")
    options.add_argument("--media-cache-size=0")
    options.add_argument(f"user-agent={USER_AGENT}")
    options.set_capability("goog:loggingPrefs", {"performance": "ALL", "browser": "ALL"})

    driver = webdriver.Chrome(
        service=Service(ChromeDriverManager().install()),
        options=options,
    )
    driver.set_page_load_timeout(45)

    try:
        driver.execute_cdp_cmd("Network.enable", {})
        driver.execute_cdp_cmd("Network.setCacheDisabled", {"cacheDisabled": True})
    except Exception:
        pass

    return driver


def drain_discovery_logs(driver):
    try:
        driver.get_log("performance")
    except Exception:
        pass


def collect_discovery_urls(driver):
    urls = []
    try:
        logs = driver.get_log("performance")
    except Exception:
        return urls

    for item in logs:
        try:
            msg = json.loads(item.get("message", "{}")).get("message", {})
            method = msg.get("method", "")
            params = msg.get("params", {})

            if method == "Network.requestWillBeSent":
                url = params.get("request", {}).get("url", "")
            elif method == "Network.responseReceived":
                url = params.get("response", {}).get("url", "")
            else:
                url = ""

            if url:
                urls.append(url)
        except Exception:
            pass

    return list(dict.fromkeys(urls))


def chunk_list(items, n_chunks):
    if not items:
        return []
    n_chunks = max(1, min(n_chunks, len(items)))
    chunks = [[] for _ in range(n_chunks)]
    for i, item in enumerate(items):
        chunks[i % n_chunks].append(item)
    return chunks


def discover_cache_worker(worker_id, metas):
    found = {}
    errors = []
    driver = None

    try:
        driver = make_discovery_driver()

        for idx, meta in enumerate(metas, start=1):
            code = str(meta["代號"])
            suffix = str(meta["suffix"])
            key = f"{code}.{suffix}"
            page_url = make_pscnet_page_url(code, suffix)

            try:
                if idx == 1 or idx % 25 == 0:
                    log(f"[API快取Worker {worker_id}] 進度 {idx}/{len(metas)}：{code} {meta.get('股名','')}")

                driver.get("about:blank")
                time.sleep(0.08)
                drain_discovery_logs(driver)
                driver.get(page_url)

                deadline = time.time() + DISCOVER_TIMEOUT_SEC
                hit_url = ""

                while time.time() < deadline:
                    urls = collect_discovery_urls(driver)
                    for u in urls:
                        if is_correct_stock_chip0007_url(u, code):
                            hit_url = u
                            break
                    if hit_url:
                        break
                    time.sleep(0.35)

                if hit_url:
                    found[key] = hit_url
                else:
                    errors.append({
                        "代號": code,
                        "股名": meta.get("股名", ""),
                        "市場": meta.get("市場", ""),
                        "錯誤": "找不到 Stock-Chip0007 API URL",
                    })

            except Exception as e:
                errors.append({
                    "代號": code,
                    "股名": meta.get("股名", ""),
                    "市場": meta.get("市場", ""),
                    "錯誤": repr(e),
                })

    finally:
        if driver is not None:
            try:
                driver.quit()
            except Exception:
                pass

    return found, errors


def get_missing_api_metas(stock_df, cache):
    metas = [r.to_dict() for _, r in stock_df.iterrows()]
    missing = []

    for meta in metas:
        code = str(meta["代號"])
        suffix = str(meta["suffix"])
        key = f"{code}.{suffix}"
        url = cache.get(key, "")
        if not url or not is_correct_stock_chip0007_url(url, code):
            missing.append(meta)

    return missing


def ensure_api_cache_threaded(stock_df, cache, api_ws):
    """
    補 Stock-Chip0007 API 快取。

    修正版重點：
    1. 不再只跑一輪。
    2. 每一輪都重新計算缺少哪些股票。
    3. 若 GitHub runner 某些 Chrome worker 不穩，只要下一輪還能補，就會繼續補。
    4. 若最後仍缺太多，直接 raise，避免漏抓太多股票還推播。
    """
    all_errors = []

    if not DISCOVER_MISSING_API:
        missing = get_missing_api_metas(stock_df, cache)
        if missing:
            log(f"API 快取缺 {len(missing)} 檔，但 DISCOVER_MISSING_API=0，略過補快取。")
            if len(missing) > MAX_ALLOWED_MISSING_API:
                raise RuntimeError(
                    f"API 快取缺 {len(missing)} 檔，超過允許上限 {MAX_ALLOWED_MISSING_API}，停止推播。"
                )
            return cache, [{"錯誤": f"API快取缺 {len(missing)} 檔"}]
        log(f"API 快取完整可用：{len(cache)} 筆")
        return cache, []

    total_stocks = len(stock_df)

    for round_idx in range(1, DISCOVER_MAX_ROUNDS + 1):
        missing = get_missing_api_metas(stock_df, cache)
        missing_count = len(missing)

        if missing_count == 0:
            log(f"API 快取完整可用：{len(cache)} / {total_stocks} 筆")
            return cache, all_errors

        if missing_count <= MAX_ALLOWED_MISSING_API:
            log(
                f"API 快取仍缺 {missing_count} 檔，但低於允許上限 "
                f"{MAX_ALLOWED_MISSING_API}，繼續後續抓取。"
            )
            return cache, all_errors

        workers = max(1, min(MAX_DISCOVER_WORKERS, missing_count))
        log(
            f"API 快取不足：缺 {missing_count}/{total_stocks} 檔，"
            f"第 {round_idx}/{DISCOVER_MAX_ROUNDS} 輪用 {workers} 個執行緒補快取"
        )

        chunks = chunk_list(missing, workers)
        round_found = 0
        round_errors = []

        with ThreadPoolExecutor(max_workers=len(chunks)) as ex:
            futures = {
                ex.submit(discover_cache_worker, i + 1, chunk): i + 1
                for i, chunk in enumerate(chunks)
                if chunk
            }

            for fut in as_completed(futures):
                worker_id = futures[fut]
                try:
                    found, errors = fut.result()
                    cache.update(found)
                    round_found += len(found)
                    round_errors.extend(errors)
                    all_errors.extend(errors)
                    save_api_cache_to_sheet(api_ws, cache)
                    log(f"[API快取Worker {worker_id}] 完成：新增 {len(found)}，錯誤 {len(errors)}")
                except Exception as e:
                    err = {"錯誤": f"API快取Worker {worker_id} 失敗：{repr(e)}"}
                    round_errors.append(err)
                    all_errors.append(err)
                    log(f"⚠️ [API快取Worker {worker_id}] 失敗：{repr(e)}")

        save_api_cache_to_sheet(api_ws, cache)

        after_missing = len(get_missing_api_metas(stock_df, cache))
        coverage = (total_stocks - after_missing) / total_stocks * 100 if total_stocks else 0

        log(
            f"第 {round_idx} 輪 API 快取補完：新增 {round_found}，"
            f"目前快取 {len(cache)}，仍缺 {after_missing}，覆蓋率 {coverage:.2f}%"
        )

        # 這一輪完全沒有新增，表示繼續重試也可能卡住，直接跳出檢查門檻。
        if round_found == 0:
            log("⚠️ 本輪沒有新增任何 API 快取，停止重試並進行完整度檢查。")
            break

    final_missing = get_missing_api_metas(stock_df, cache)
    final_missing_count = len(final_missing)

    if final_missing_count > MAX_ALLOWED_MISSING_API:
        sample = ", ".join(
            f"{m.get('代號','')} {m.get('股名','')}" for m in final_missing[:20]
        )
        raise RuntimeError(
            f"API 快取仍缺 {final_missing_count} 檔，超過允許上限 {MAX_ALLOWED_MISSING_API}，"
            f"為避免漏抓太多股票，停止推播。缺漏範例：{sample}"
        )

    log(f"API 快取補齊完成，目前快取 {len(cache)}，仍缺 {final_missing_count} 檔。")
    return cache, all_errors


# ================= PSCNet JSON 解析 =================

class PSCNetError(Exception):
    def __init__(self, kind, detail="", *, upstream=False):
        super().__init__(f"{kind} ({detail})" if detail else kind)
        self.kind = kind
        self.upstream = upstream


class PSCNetPacer:
    def __init__(self, interval):
        self.interval = interval
        self.next_request = 0.0
        self.cooldown_until = 0.0
        self.throttle_events = 0
        self.stop_reason = ""
        self.condition = Condition()

    def wait(self, delay=0):
        retry_at = time.monotonic() + delay
        with self.condition:
            while not self.stop_reason:
                now = time.monotonic()
                due = max(retry_at, self.next_request, self.cooldown_until)
                if now >= due:
                    self.next_request = now + self.interval
                    return
                self.condition.wait(due - now)
            raise PSCNetError("已停止", self.stop_reason)

    def cool_down(self, seconds, kind, *, throttled=False):
        with self.condition:
            if self.stop_reason:
                return
            now = time.monotonic()
            new_event = now >= self.cooldown_until
            if throttled and new_event:
                self.throttle_events += 1
            if self.throttle_events >= PSCNET_THROTTLE_EVENT_LIMIT:
                self.stop(f"已收到 {self.throttle_events} 次限流訊號，最近為 {kind}")
            elif seconds is not None and seconds > PSCNET_MAX_COOLDOWN_SEC:
                self.stop(f"{kind} Retry-After={seconds:.0f} 秒")
            else:
                if seconds is None:
                    if not new_event:
                        return
                    seconds = 120 * 2 ** max(0, self.throttle_events - 1)
                if new_event:
                    log(f"PSCNet {kind}，全體暫停請求 {seconds:.1f} 秒")
                self.cooldown_until = max(self.cooldown_until, now + seconds)
            self.condition.notify_all()

    def stop(self, reason):
        with self.condition:
            if not self.stop_reason:
                self.stop_reason = reason
            self.condition.notify_all()


def pscnet_retry_after(value):
    if not value:
        return None
    try:
        if value.strip().isascii() and value.strip().isdigit():
            return float(value.strip())
        timestamp = parsedate_to_datetime(value)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return max(0, (timestamp - datetime.now(timezone.utc)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return None


def classify_pscnet_transport_error(exc):
    if isinstance(exc, requests.exceptions.Timeout):
        return PSCNetError("連線等候逾時", type(exc).__name__, upstream=True)
    if isinstance(exc, requests.exceptions.SSLError):
        return PSCNetError("TLS 錯誤", upstream=True)
    if isinstance(exc, requests.exceptions.ConnectionError):
        cause_types = {type(exc).__name__}
        cause = exc
        while cause.__cause__ is not None or cause.__context__ is not None:
            cause = cause.__cause__ or cause.__context__
            cause_types.add(type(cause).__name__)
        kind = "DNS 解析失敗" if cause_types & {"NameResolutionError", "gaierror"} else "連線失敗"
        return PSCNetError(kind, upstream=True)
    return PSCNetError("HTTP 傳輸錯誤", type(exc).__name__, upstream=True)


def pscnet_is_throttle_notice(content):
    preview = content[:4096].decode("utf-8", errors="replace").lower()
    return any(marker in preview for marker in (
        "access denied (too many requests)", "appreciate your patience",
        "hold on for a moment", "請稍候", "請稍後",
    ))


def requests_get_json(url, session, pacer, *, attempts=PSCNET_MAX_ATTEMPTS):
    delay = 0
    for attempt in range(attempts):
        pacer.wait(delay)
        retryable = True
        delay = 2 ** (attempt + 1)
        started = time.monotonic()
        try:
            response = session.get(url, headers=HDR, timeout=(8, 25))
        except requests.exceptions.RequestException as exc:
            error = classify_pscnet_transport_error(exc)
            retryable = isinstance(exc, (requests.exceptions.ConnectionError, requests.exceptions.Timeout,
                                         requests.exceptions.ChunkedEncodingError))
            retryable = retryable and not isinstance(exc, requests.exceptions.SSLError)
        else:
            status = response.status_code
            content_type = response.headers.get("Content-Type", "未提供").split(";", 1)[0][:80]
            elapsed = time.monotonic() - started
            detail = f"{content_type}，{len(response.content):,} bytes，{elapsed:.2f} 秒"
            if 200 <= status < 300:
                try:
                    return json.loads(response.content.decode("utf-8-sig"))
                except UnicodeDecodeError:
                    try:
                        response.encoding = response.apparent_encoding
                        return json.loads(response.text)
                    except (UnicodeError, ValueError):
                        pass
                except ValueError:
                    pass
            retry_after = pscnet_retry_after(response.headers.get("Retry-After"))
            if status == 429 or pscnet_is_throttle_notice(response.content):
                kind = "HTTP 429" if status == 429 else f"HTTP {status} 限流提示"
                error = PSCNetError(kind, detail, upstream=True)
                pacer.cool_down(retry_after, kind, throttled=True)
            elif 200 <= status < 300:
                is_html = content_type.lower() == "text/html" or response.content.lstrip().startswith(b"<")
                kind = "HTML 回應" if is_html else "非 JSON 回應"
                raise PSCNetError(kind, f"HTTP {status}，{detail}", upstream=True)
            else:
                retryable = status in {408, 425, 500, 502, 503, 504}
                error = PSCNetError(f"HTTP {status}", detail, upstream=retryable or status in {401, 403})
                if retryable and retry_after is not None:
                    pacer.cool_down(retry_after, error.kind)

        if not retryable or pacer.stop_reason or attempt + 1 == attempts:
            raise error


def get_result_rows(data):
    if isinstance(data, list):
        if not data:
            return []
        data = data[0]

    rs = data.get("ResultSet") if isinstance(data, dict) else None
    result = rs.get("Result") if isinstance(rs, dict) else None
    if not isinstance(result, list) or any(not isinstance(row, dict) for row in result):
        raise PSCNetError("JSON 結構異常", "預期 ResultSet.Result 與 V1–V4", upstream=True)
    if result and not any({"V1", "V2", "V3", "V4"} <= row.keys() for row in result):
        raise PSCNetError("JSON 結構異常", "找不到 V1–V4 欄位", upstream=True)
    return result


def normalize_level_text(level):
    s = clean_text(level)
    s = s.replace(",", "")
    s = s.replace("股", "")
    s = re.sub(r"\s+", "", s)
    return s


def is_normal_level(level):
    s = normalize_level_text(level)
    if not s:
        return False
    if "差異" in s or "調整" in s or "合計" in s:
        return False
    return bool(re.search(r"\d", s))


def is_total_holder_level(level):
    s = normalize_level_text(level)
    return bool(s) and "合計" not in s


def is_threshold_up_level(level, threshold_lots):
    """判斷股權分級是否落在指定張數以上；1 張 = 1,000 股。"""
    s = normalize_level_text(level)
    if not s:
        return False
    if "差異" in s or "調整" in s or "合計" in s:
        return False

    # TDCC / MoneyDJ 公開級距是「400,001 股以上」「1,000,001 股以上」的概念。
    min_shares = int(threshold_lots) * 1000 + 1

    m = re.search(r"(\d+)以上", s)
    if m:
        return int(m.group(1)) >= min_shares

    m = re.search(r"(\d+)-(\d+)", s)
    if m:
        return int(m.group(1)) >= min_shares

    return False


def is_400_up_level(level):
    return is_threshold_up_level(level, 400)


def is_1000_up_level(level):
    return is_threshold_up_level(level, 1000)


def parse_pscnet_json_one_stock(meta, data):
    result = get_result_rows(data)
    grouped = {}

    for row in result:
        date = normalize_date_str(row.get("V1", ""))
        level = clean_text(row.get("V2", ""))

        if not date or not level:
            continue

        people = to_int(row.get("V3", 0))
        shares = to_float(row.get("V4", 0))

        if date not in grouped:
            grouped[date] = {
                "代號": meta["代號"],
                "股名": meta["股名"],
                "市場": meta["市場"],
                "suffix": meta["suffix"],
                "類別": meta.get("類別", "-"),
                "資料日期": date,
                "總股東人數": 0,
                "正常分級總股數": 0.0,
                "400張以上股數": 0.0,
                "1000張以上股數": 0.0,
            }

        if is_total_holder_level(level):
            grouped[date]["總股東人數"] += people

        if is_normal_level(level):
            grouped[date]["正常分級總股數"] += shares

        if is_400_up_level(level):
            grouped[date]["400張以上股數"] += shares

        if is_1000_up_level(level):
            grouped[date]["1000張以上股數"] += shares

    rows = []
    for rec in grouped.values():
        try:
            datetime.fromisoformat(rec["資料日期"])
        except ValueError:
            continue
        total_shares = rec["正常分級總股數"]
        over_400_shares = rec["400張以上股數"]
        over_1000_shares = rec["1000張以上股數"]

        if total_shares <= 0:
            continue

        over_400_pct = round(over_400_shares / total_shares * 100, 2)
        under_400_pct = round(100 - over_400_pct, 2)
        over_1000_pct = round(over_1000_shares / total_shares * 100, 2)
        under_1000_pct = round(100 - over_1000_pct, 2)

        rows.append({
            "代號": rec["代號"],
            "股名": rec["股名"],
            "市場": rec["市場"],
            "suffix": rec["suffix"],
            "類別": rec["類別"],
            "資料日期": rec["資料日期"],
            "400張以上": over_400_pct,
            "400張未滿": under_400_pct,
            "1000張以上": over_1000_pct,
            "1000張未滿": under_1000_pct,
            "總股東人數": rec["總股東人數"],
        })

    return rows


def fetch_pscnet_stock(meta, cache, session, pacer, *, attempts=PSCNET_MAX_ATTEMPTS):
    code = str(meta["代號"])
    url = cache.get(f"{code}.{meta['suffix']}", "")
    if not url or not is_correct_stock_chip0007_url(url, code):
        raise PSCNetError("API 網址快取缺漏或無效")
    data = requests_get_json(url, session, pacer, attempts=attempts)
    rows = parse_pscnet_json_one_stock(meta, data)
    if not rows:
        raise PSCNetError("空資料或無可用週資料")
    return rows


def make_pscnet_pacer():
    if not 0 < PSCNET_REQUEST_INTERVAL_SEC < float("inf"):
        raise ValueError("PSCNET_REQUEST_INTERVAL_SEC 必須是大於 0 的有限秒數")
    return PSCNetPacer(PSCNET_REQUEST_INTERVAL_SEC)


def pscnet_progress_slot(meta):
    # 股票清單只接受四碼數字。以代號直接定位，平行的 runner 也不必競爭新增列。
    return int(meta["代號"]) + 2, 0 if meta["suffix"] == "TW" else 2


class PSCNetProgress:
    def __init__(self, ws, stock_df, expected_date, tdcc_date, read_only):
        self.ws = ws
        self.read_only = read_only
        self.now = datetime.now(TAIPEI_TZ)
        self.expected_date = expected_date
        self.tdcc_date = tdcc_date
        target = date.fromisoformat(tdcc_date or expected_date) if tdcc_date or expected_date else holder_target_week(self.now)
        self.key = "v1/" + (target - timedelta(days=target.weekday())).isoformat()
        self.rows_by_slot = {}
        self.pending = []
        if ws is None:
            return
        values = ws.get("A1:D")
        if not values or (not any(values[0]) and len(values) == 1):
            return
        if list(values[0]) != list(PSCNET_PROGRESS_COLUMNS):
            raise RuntimeError(f"{PSCNET_PROGRESS_SHEET_NAME} 欄位不符，無法安全接續")
        for meta in stock_df.to_dict("records"):
            row, col = pscnet_progress_slot(meta)
            if row > len(values) or len(values[row - 1]) <= col + 1 or values[row - 1][col] != self.key:
                continue
            try:
                compact = json.loads(zlib.decompress(base64.b64decode(values[row - 1][col + 1], validate=True)))
                rows = self.restore_rows(meta, compact)
                if self.is_usable(rows):
                    self.rows_by_slot[row, col] = rows
            except (TypeError, ValueError, zlib.error):
                log(f"PSCNet 進度資料無法還原：{meta['代號']} {meta['suffix']}，將重新抓取")

    def is_usable(self, rows):
        if len(rows) < 2:
            return False
        dates = {row["資料日期"] for row in rows}
        if self.tdcc_date:
            maximum = date.fromisoformat(self.tdcc_date)
            return any(0 < (maximum - date.fromisoformat(day)).days <= 17 for day in dates)
        try:
            require_current_holder_date(max(dates), self.expected_date, self.now)
        except RuntimeError:
            return False
        return len(dates) >= 2

    def restore_rows(self, meta, compact):
        if not isinstance(compact, list) or len(compact) > 100:
            raise ValueError("PSCNet 進度格式無效")
        rows = []
        for entry in compact:
            if not isinstance(entry, list) or len(entry) != len(PSCNET_PROGRESS_FIELDS):
                raise ValueError("PSCNet 進度週資料無效")
            day, over_400, over_1000, holders = entry
            date.fromisoformat(day)
            if not 0 <= over_1000 <= over_400 <= 100 or not isinstance(holders, int) or holders < 0:
                raise ValueError("PSCNet 進度比例無效")
            rows.append({**meta, **dict(zip(PSCNET_PROGRESS_FIELDS, entry)),
                         "400張未滿": round(100 - over_400, 2), "1000張未滿": round(100 - over_1000, 2)})
        return rows

    def record(self, meta, rows):
        if self.read_only or self.ws is None or not self.is_usable(rows):
            return
        row, col = pscnet_progress_slot(meta)
        compact = [[entry[name] for name in PSCNET_PROGRESS_FIELDS] for entry in rows]
        payload = base64.b64encode(zlib.compress(json.dumps(compact, separators=(",", ":")).encode())).decode("ascii")
        start, end = "AB" if col == 0 else "CD"
        self.pending.append({"range": f"{start}{row}:{end}{row}", "values": [[self.key, payload]]})
        if len(self.pending) >= PSCNET_PROGRESS_BATCH:
            self.flush()

    def flush(self):
        if not self.pending:
            return
        batch = self.pending
        self.pending = []
        # 寫入相同股票格可重試，避免短暫 Google API 問題讓整輪進度消失或重複。
        for attempt in range(3):
            try:
                self.ws.batch_update(batch, value_input_option="RAW")
            except Exception as error:
                if attempt == 2:
                    raise RuntimeError(f"PSCNet 續跑進度寫入失敗，停止本輪：{error}") from error
                time.sleep(2 ** attempt)
            else:
                log(f"PSCNet 已保存 {len(batch)} 檔下載進度")
                return


def open_pscnet_progress(sh, stock_df, expected_date, tdcc_date, dry_run):
    ws = open_optional_worksheet(sh, PSCNET_PROGRESS_SHEET_NAME)
    if not dry_run:
        if ws is None:
            try:
                ws = sh.add_worksheet(title=PSCNET_PROGRESS_SHEET_NAME, rows=PSCNET_PROGRESS_ROWS, cols=4)
            except gspread.exceptions.APIError:
                ws = open_optional_worksheet(sh, PSCNET_PROGRESS_SHEET_NAME)
                if ws is None:
                    raise
        headings = ws.get("A1:D1")
        has_headings = bool(headings and any(headings[0]))
        if has_headings and list(headings[0]) != list(PSCNET_PROGRESS_COLUMNS):
            raise RuntimeError(f"{PSCNET_PROGRESS_SHEET_NAME} 欄位不符，無法安全接續")
        if ws.row_count < PSCNET_PROGRESS_ROWS or ws.col_count < 4:
            ws.resize(rows=max(ws.row_count, PSCNET_PROGRESS_ROWS), cols=max(ws.col_count, 4))
        if not has_headings:
            ws.update(values=[list(PSCNET_PROGRESS_COLUMNS)], range_name="A1:D1", value_input_option="RAW")
    return PSCNetProgress(ws, stock_df, expected_date, tdcc_date, dry_run)


class TDCCSnapshotReady(Exception):
    def __init__(self, histories, data_date):
        super().__init__(data_date)
        self.histories = histories
        self.data_date = data_date


def fetch_pscnet_history_all(stock_df, cache, progress=None, recheck_tdcc=None):
    markets = [group.to_dict("records") for _, group in stock_df.groupby("市場", sort=False)]
    metas = (meta for group in zip_longest(*markets) for meta in group if meta is not None)
    pacer = make_pscnet_pacer()
    worker = local()
    resumed = progress.rows_by_slot if progress is not None else {}
    if resumed:
        metas = (meta for meta in metas if pscnet_progress_slot(meta) not in resumed)
    out_rows = [row for rows in resumed.values() for row in rows]
    errors = []
    failure_counts = Counter()
    success_counts = Counter(rows[0]["市場"] for rows in resumed.values())

    def one(meta):
        if not hasattr(worker, "session"):
            with session_lock:
                worker.session = sessions.enter_context(requests.Session())
        return fetch_pscnet_stock(meta, cache, worker.session, pacer)

    total = len(stock_df)
    workers = max(1, MAX_WORKERS)
    done = len(resumed)
    consecutive_upstream = 0
    next_tdcc_check = time.monotonic() + PSCNET_TDCC_RECHECK_SEC
    log(f"PSCNet 抓取歷史：{total} 檔，已接續 {done} 檔，剩餘 {total - done} 檔，"
        f"worker={workers}，全體間隔 {pacer.interval:g} 秒")

    with ExitStack() as sessions, ThreadPoolExecutor(max_workers=workers) as executor:
        session_lock = Lock()
        pending = {executor.submit(one, meta): meta for _, meta in zip(range(workers), metas)}
        try:
            while pending and not pacer.stop_reason:
                finished, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in finished:
                    meta = pending.pop(future)
                    market = meta["市場"]
                    done += 1
                    try:
                        rows = future.result()
                        out_rows.extend(rows)
                        success_counts[market] += 1
                        consecutive_upstream = 0
                        if progress is not None:
                            progress.record(meta, rows)
                    except PSCNetError as error:
                        consecutive_upstream = consecutive_upstream + 1 if error.upstream else 0
                        failure_counts[market, error.kind] += 1
                        if failure_counts[market, error.kind] == 1:
                            log(f"PSCNet {market} {meta['代號']} {meta['股名']}：{error}")
                        errors.append({"代號": meta["代號"], "股名": meta["股名"], "市場": market,
                                       "錯誤類型": error.kind, "錯誤": str(error)})
                    if done % 100 == 0 or done == total:
                        log(f"PSCNet 進度 {done}/{total}，資料列 {len(out_rows)}，錯誤 {len(errors)}")
                    if len(errors) > MAX_ALLOWED_REQUEST_ERRORS:
                        pacer.stop(f"已確認 {len(errors)} 檔失敗，超過上限 {MAX_ALLOWED_REQUEST_ERRORS}")
                    if consecutive_upstream >= PSCNET_CONSECUTIVE_UPSTREAM_LIMIT:
                        pacer.stop(f"連續 {consecutive_upstream} 檔上游請求失敗")
                    if recheck_tdcc is not None and not pacer.stop_reason and time.monotonic() >= next_tdcc_check:
                        recheck_tdcc()
                        next_tdcc_check = time.monotonic() + PSCNET_TDCC_RECHECK_SEC
                    if not pacer.stop_reason and (next_meta := next(metas, None)) is not None:
                        pending[executor.submit(one, next_meta)] = next_meta
        finally:
            stop_reason = pacer.stop_reason
            pacer.stop("本輪抓取結束")
            for future in pending:
                future.cancel()
            if progress is not None:
                progress.flush()

    for market, count in stock_df["市場"].value_counts(sort=False).items():
        detail = "、".join(f"{kind} {n}" for (m, kind), n in failure_counts.most_common() if m == market)
        log(f"PSCNet {market} 成功 {success_counts[market]}/{count}；失敗分類：{detail or '無'}")
    if stop_reason or done < total:
        reason = stop_reason or "股票清單含缺少市場的代號"
        raise RuntimeError(f"PSCNet 停止抓取：{reason}，已確認 {done}/{total} 檔結果。停止推播。")
    if not out_rows:
        raise RuntimeError("PSCNet 沒有抓到可用歷史資料，停止推播。")

    return pd.DataFrame(out_rows), pd.DataFrame(errors)


def validate_pscnet_rank_coverage(stock_df, history):
    periods = {}
    missing = 0
    for market, expected in stock_df.groupby("市場", sort=False):
        data = history.loc[history["市場"] == market, ["代號", "資料日期"]]
        dates = sorted(data["資料日期"].unique(), reverse=True)[:2]
        if len(dates) != 2:
            raise RuntimeError(f"PSCNet {market} 缺少可比較的兩期資料，停止推播。")
        periods[market] = dates
        date_counts = data.loc[data["資料日期"].isin(dates)].groupby("代號")["資料日期"].nunique()
        complete = int((date_counts == 2).sum())
        missing += len(expected) - complete
        log(f"PSCNet {market} {dates[0]} / {dates[1]} 兩期齊全 {complete}/{len(expected)} 檔")
        if not complete:
            raise RuntimeError(f"PSCNet {market} 沒有股票同時具有兩期資料，停止推播。")

    if periods.get("上市") != periods.get("上櫃") or "上市" not in periods:
        raise RuntimeError("PSCNet 上市與上櫃的最近兩期資料日期不同或缺漏，停止推播。")
    if missing > MAX_ALLOWED_REQUEST_ERRORS:
        raise RuntimeError(f"PSCNet 有 {missing} 檔缺少最近兩期資料，超過上限 {MAX_ALLOWED_REQUEST_ERRORS}，停止推播。")


def holder_target_week(now):
    today = now.date()
    monday = today - timedelta(days=today.weekday())
    if today.weekday() < 4 or (today.weekday() == 4 and now.time() < day_time(13, 30)):
        monday -= timedelta(days=7)
    return monday


def require_current_holder_date(data_date, expected_date=None, now=None):
    now = now or datetime.now(TAIPEI_TZ)
    actual = date.fromisoformat(data_date)
    today = now.date()
    if actual > today:
        raise RuntimeError(f"資料日期 {actual} 晚於台灣當日 {today}")
    if expected_date:
        if actual != date.fromisoformat(expected_date):
            raise RuntimeError(f"資料日期 {actual} 與指定期別 {expected_date} 不符")
        return

    monday = holder_target_week(now)
    if actual < monday:
        raise RuntimeError(f"資料仍停在 {actual}，需 {monday} 起的統計期別")


def check_pscnet_backup_freshness(stock_df, cache, expected_date):
    # 各市場少量抽查。只有兩個市場的樣本都成功且全部過期，才跳過全市場重抓。
    pacer = make_pscnet_pacer()
    dates = []
    candidates = {"上市": ["2330", "2317"], "上櫃": ["6488", "5347"]}
    with requests.Session() as session:
        for market, preferred in candidates.items():
            pool = stock_df[stock_df["市場"].eq(market)].to_dict("records")
            pool.sort(key=lambda row: row["代號"] not in preferred)
            probes = [row for row in pool if cache.get(f"{row['代號']}.{row['suffix']}")][:2]
            if len(probes) < 2:
                return
            for meta in probes:
                try:
                    rows = fetch_pscnet_stock(meta, cache, session, pacer, attempts=1)
                except PSCNetError as error:
                    log(f"PSCNet 備援抽查 {meta['代號']}：{error}")
                    if pacer.throttle_events or pacer.stop_reason:
                        raise RuntimeError("PSCNet 備援抽查出現限流，停止推播。") from error
                    return
                latest = max(row["資料日期"] for row in rows)
                dates.append(latest)
                log(f"PSCNet 備援抽查 {market} {meta['代號']} 最近資料 {latest}")
                try:
                    require_current_holder_date(latest, expected_date)
                except RuntimeError:
                    continue
                return
    raise RuntimeError(f"PSCNet 備援的上市、上櫃樣本仍為舊期（最近 {max(dates)}），停止推播。")


def fetch_tdcc_response(url):
    # requests 預設會跟著 HTTPS → HTTP 的轉址走。集保入口返回首頁時改試下一個端點。
    for _ in range(3):
        response = requests.get(url, headers={"Accept": "text/csv, application/json, */*",
                                              "User-Agent": USER_AGENT, "Referer": "https://data.gov.tw/dataset/11452",
                                              "Cache-Control": "no-cache", "Pragma": "no-cache"},
                                timeout=(5, 25), allow_redirects=False)
        if response.status_code not in {301, 302, 303, 307, 308}:
            response.raise_for_status()
            return response
        location = response.headers.get("Location")
        target = urlsplit(urljoin(url, location)) if location else urlsplit("")
        if (target.scheme != "https" or target.hostname not in TDCC_HOSTS
                or target.port not in {None, 443} or target.username or target.path in {"", "/"}):
            endpoint = target.hostname or "未知目的地"
            scheme = target.scheme.upper() or "未知協定"
            raise RuntimeError(f"HTTP {response.status_code} 轉址至 {scheme} {endpoint}{target.path or '/'}，略過該入口")
        url = target.geturl()
    raise RuntimeError("集保 HTTPS 轉址次數超過上限")


def parse_tdcc_snapshot(content):
    raw = content.removeprefix(b"\xef\xbb\xbf").lstrip()
    if raw.startswith((b"[", b"{")):
        payload = json.loads(raw)
        fields = None
        if isinstance(payload, dict):
            fields = payload.get("fields")
            payload = next((payload[key] for key in ("data", "Data", "records", "Records", "result", "Result")
                            if isinstance(payload.get(key), list)), None)
        if not isinstance(payload, list) or not payload:
            raise RuntimeError("API 沒有可讀取的集保資料列")
        if isinstance(fields, list) and isinstance(payload[0], list):
            frame = pd.DataFrame(payload, columns=fields)
        else:
            frame = pd.DataFrame(payload)
        file_type = "JSON"
    else:
        if raw.startswith(b"<"):
            raise RuntimeError("回應為網頁，沒有集保 CSV")
        try:
            frame = pd.read_csv(BytesIO(content), encoding="utf-8-sig", dtype=str)
        except UnicodeDecodeError:
            frame = pd.read_csv(BytesIO(content), encoding="cp950", dtype=str)
        file_type = "CSV"

    aliases = {"資料日期": ("日期", "Date", "DataDate", "資料年月日"),
               "證券代號": ("股票代號", "證券代碼", "SecuritiesCode", "SecurityCode", "StockCode", "Symbol"),
               "持股分級": ("分級", "HoldingLevel", "ShareholdingLevel", "Level"),
               "人數": ("股東人數", "股東戶數", "People", "Holders"),
               "股數": ("持有股數", "Shares", "ShareCount")}
    frame.columns = [str(col).strip().lstrip("\ufeff") for col in frame.columns]
    renamed = {}
    for column, alternatives in aliases.items():
        if column not in frame:
            match = next((key for key in alternatives if key in frame), None)
            if match:
                renamed[match] = column
    frame = frame.rename(columns=renamed)
    if frame.empty or not set(TDCC_REQUIRED_COLUMNS).issubset(frame.columns):
        raise RuntimeError(f"{file_type} 為空或缺少必要欄位，收到：{', '.join(frame.columns[:10])}")
    frame = frame[list(TDCC_REQUIRED_COLUMNS)].astype("string")
    raw_dates = frame["資料日期"].dropna().str.strip().str.replace(r"[-/]", "", regex=True).unique()
    if len(raw_dates) != 1 or frame["資料日期"].isna().any() or not re.fullmatch(r"[0-9]{8}", raw_dates[0]):
        raise RuntimeError(f"{file_type} 缺少單一有效資料日期")
    data_date = datetime.strptime(raw_dates[0], "%Y%m%d").date().isoformat()
    codes = frame["證券代號"].str.strip()
    short = codes.str.fullmatch(r"[0-9]{1,3}", na=False)
    frame["證券代號"] = codes.mask(short, codes.str.zfill(4))
    return frame, data_date, file_type


def read_tdcc_snapshot_file(path, expected_date=None):
    path = Path(path)
    try:
        frame, data_date, file_type = parse_tdcc_snapshot(path.read_bytes())
        if file_type != "CSV":
            raise RuntimeError("指定的檔案須為集保 CSV")
        require_current_holder_date(data_date, expected_date)
    except (OSError, ValueError, RuntimeError) as error:
        raise RuntimeError(f"TDCC 檔案 {path.name} 無法使用：{error}") from error
    log(f"TDCC 本地 CSV {path.name}，資料日期 {data_date}，共 {len(frame):,} 列")
    return frame, data_date


def find_bundled_tdcc_snapshot(directory, expected_date=None):
    # 帶日期的原始集保檔可和程式一起部署。舊檔會自動跳過並改查官方網路來源。
    for path in sorted(directory.glob("tdcc-????-??-??.csv"), reverse=True):
        file_date = path.stem.removeprefix("tdcc-")
        try:
            require_current_holder_date(file_date, expected_date)
            return read_tdcc_snapshot_file(path, file_date)
        except (ValueError, RuntimeError) as error:
            log(f"TDCC 略過 {path.name}：{error}")
    return None


def download_tdcc_snapshot(expected_date=None, stock_df=None):
    # 各入口更新時間不同，OpenAPI 有時比 CSV 慢。還不是本週資料時，再查一份 CSV，取日期較新的。
    today = datetime.now(TAIPEI_TZ).date()
    this_monday = (today - timedelta(days=today.weekday())).isoformat()
    best = None
    failures = []
    for label, url in TDCC_ENDPOINTS:
        log(f"TDCC 嘗試 {label}")
        try:
            response = fetch_tdcc_response(url)
            frame, data_date, file_type = parse_tdcc_snapshot(response.content)
            require_current_holder_date(data_date, expected_date)
            log(f"TDCC {label} 收到 {file_type}，資料日期 {data_date}，共 {len(frame):,} 列")
            if best is None or data_date > best[1]:
                best = (frame if stock_df is None else build_tdcc_history(frame, data_date, stock_df)), data_date
            if expected_date or data_date >= this_monday or file_type == "CSV":
                break
            log(f"TDCC {label} 還不是本週資料，再查其他入口有沒有更新的")
        except (requests.exceptions.RequestException, ValueError, RuntimeError) as error:
            reason = f"{label}：{error}"
            failures.append(reason)
            log(f"TDCC {reason}")
    if best is None:
        raise RuntimeError("；".join(failures))
    return best


def build_tdcc_history(snapshot, data_date, stock_df):
    frame = snapshot[["證券代號", "持股分級", "人數", "股數"]].rename(columns={"證券代號": "代號"}).copy()
    frame["代號"] = frame["代號"].str.strip()
    frame = frame[frame["代號"].isin(stock_df["代號"])]
    for col in ("持股分級", "人數", "股數"):
        frame[col] = pd.to_numeric(frame[col].str.replace(",", "", regex=False), errors="coerce")

    levels = list(range(1, 16))
    normal = frame[frame["持股分級"].isin(levels) & frame["股數"].ge(0) & frame["人數"].ge(0)]
    duplicates = normal.loc[normal.duplicated(["代號", "持股分級"], keep=False), "代號"]
    normal = normal[~normal["代號"].isin(duplicates)]
    shares = normal.pivot(index="代號", columns="持股分級", values="股數").reindex(columns=levels).dropna()
    totals = shares.sum(axis=1)
    shares = shares[totals.gt(0)]
    totals = totals.reindex(shares.index)
    ratios = pd.DataFrame({"400張以上": (shares[[12, 13, 14, 15]].sum(axis=1) / totals * 100).map(lambda x: round(x, 2)),
                           "1000張以上": (shares[15] / totals * 100).map(lambda x: round(x, 2))})
    ratios["400張未滿"] = (100 - ratios["400張以上"]).round(2)
    ratios["1000張未滿"] = (100 - ratios["1000張以上"]).round(2)
    ratios["總股東人數"] = frame[frame["持股分級"].isin(range(1, 17))].groupby("代號")["人數"].sum()
    ratios["資料日期"] = data_date
    history = stock_df.merge(ratios, left_on="代號", right_index=True, how="inner")
    for market in ("上市", "上櫃"):
        expected = int(stock_df["市場"].eq(market).sum())
        matched = int(history["市場"].eq(market).sum())
        log(f"TDCC {market} {data_date} 完整分級 {matched}/{expected} 檔")
        if not matched:
            raise RuntimeError(f"TDCC 缺少 {market} 資料")
    missing = len(stock_df) - len(history)
    if missing > MAX_ALLOWED_REQUEST_ERRORS:
        raise RuntimeError(f"TDCC {missing} 檔分級缺漏，超過上限 {MAX_ALLOWED_REQUEST_ERRORS}")
    return history


def check_pscnet_codes(codes):
    sh = connect_google_sheet()
    cache = load_api_cache_from_sheet(sh.worksheet(API_CACHE_SHEET_NAME))
    pacer = make_pscnet_pacer()
    failed = False
    with requests.Session() as session:
        for requested in dict.fromkeys(code.strip().upper() for code in codes):
            ticker, _, suffix = requested.partition(".")
            keys = [key for key in (f"{ticker}.TW", f"{ticker}.TWO") if key in cache]
            if suffix:
                keys = [requested]
            if not keys:
                log(f"PSCNet {requested}：API 網址快取缺漏")
                failed = True
            for key in keys:
                code, suffix = key.split(".", 1)
                market = "上市" if suffix == "TW" else "上櫃"
                meta = {"代號": code, "股名": code, "suffix": suffix, "市場": market}
                try:
                    rows = fetch_pscnet_stock(meta, cache, session, pacer, attempts=1)
                    dates = sorted(row["資料日期"] for row in rows)
                    log(f"PSCNet {key}：成功，{len(dates)} 期，最近資料日 {dates[-1]}")
                except PSCNetError as error:
                    log(f"PSCNet {key}：{error}")
                    failed = True
                if pacer.throttle_events or pacer.stop_reason:
                    log("PSCNet 探測已收到限流回應，停止其餘探測。")
                    return 1
    return int(failed)


# ================= 歷史比例表與排名 =================

def identify_date_columns(df):
    base_cols = {
        "代號", "股名", "類別", "與上週相比增減%", "總股東人數",
        "最新400張未滿", "最新1000張未滿"
    }
    cols = []
    for c in df.columns:
        if c in base_cols:
            continue
        d = pd.to_datetime(str(c), errors="coerce")
        if not pd.isna(d):
            cols.append(c)
    return cols


def read_saved_ratio_history(values):
    if not values or len(values) < 2 or "代號" not in values[0]:
        return pd.DataFrame()
    headers = values[0]
    frame = pd.DataFrame(values[1:]).reindex(columns=range(len(headers)))
    frame.columns = headers
    frame = frame.loc[:, ~frame.columns.duplicated()].copy()
    frame["代號"] = frame["代號"].fillna("").map(lambda code: str(code).strip().lstrip("'"))
    digits = frame["代號"].str.fullmatch(r"[0-9]{1,4}")
    frame.loc[digits, "代號"] = frame.loc[digits, "代號"].str.zfill(4)
    frame = frame[frame["代號"].ne("")].drop_duplicates("代號").set_index("代號")
    result = frame.reindex(columns=["股名", "類別"]).replace("", pd.NA)
    for column in identify_date_columns(frame):
        normalized = date_sort_key(column).date().isoformat()
        text = frame[column].astype("string").str.strip().str.rstrip("%").str.replace(",", "", regex=False)
        metric = pd.to_numeric(text, errors="coerce")
        result[normalized] = result[normalized].combine_first(metric) if normalized in result else metric
    return result


def merge_ratio_history(fresh, prior, threshold):
    if fresh.empty:
        return fresh
    fresh = fresh.set_index("代號")
    metrics = [f"最新{threshold}張未滿", "總股東人數"]
    columns = sorted(identify_date_columns(fresh), reverse=True)
    latest = columns[0]
    if not prior.empty:
        prior_dates = identify_date_columns(prior)
        if prior_dates and max(prior_dates) > latest:
            raise RuntimeError(f"Google Sheet 已有較新的 {max(prior_dates)} 期，收到 {latest}")
        fresh = fresh.combine_first(prior)
        columns = sorted(identify_date_columns(fresh), reverse=True)

    fresh = fresh.reindex(columns=["股名", "類別", "與上週相比增減%", *metrics, *columns])
    if len(columns) > 1:
        fresh["與上週相比增減%"] = (
            pd.to_numeric(fresh[columns[0]], errors="coerce") - pd.to_numeric(fresh[columns[1]], errors="coerce")
        ).round(2)
    return fresh.reset_index().sort_values("與上週相比增減%", ascending=False, na_position="last").reset_index(drop=True)


def build_current_histories(history, stock_df, saved, source):
    result = {400: {}, 1000: {}}
    periods = set()
    complete_by_market = {}
    for (threshold, market), prior in saved.items():
        fresh = build_ratio_history_from_long(history, market, threshold)
        merged = merge_ratio_history(fresh, prior, threshold)
        dates = tuple(identify_date_columns(merged)[:2])
        if len(dates) != 2:
            raise RuntimeError(f"{market} {threshold} 張榜缺少可比較的兩期資料")
        current, previous = map(date.fromisoformat, dates)
        if current.isocalendar()[:2] == previous.isocalendar()[:2] or not 1 <= (current - previous).days <= 17:
            raise RuntimeError(f"{market} {threshold} 張榜的 {current} / {previous} 不是可比較的相鄰週期")
        periods.add(dates)
        universe = set(stock_df.loc[stock_df["市場"] == market, "代號"])
        current_rows = merged[merged["代號"].isin(universe)]
        complete_codes = set(current_rows.dropna(subset=list(dates))["代號"])
        complete_by_market[market] = complete_by_market.get(market, universe) & complete_codes
        result[threshold][market] = merged
    if len(periods) != 1:
        raise RuntimeError("上市、上櫃或 400／1000 張歷史的比較期別不同")
    missing = 0
    for market, complete in complete_by_market.items():
        expected = int(stock_df["市場"].eq(market).sum())
        log(f"{source} {market} 兩期、兩榜齊全 {len(complete)}/{expected} 檔")
        if not complete:
            raise RuntimeError(f"{market} 沒有可比較的股票")
        missing += expected - len(complete)
        for threshold in result:
            table = result[threshold][market]
            table.loc[~table["代號"].isin(complete), "與上週相比增減%"] = pd.NA
    if missing > MAX_ALLOWED_REQUEST_ERRORS:
        raise RuntimeError(f"{missing} 檔缺少兩期可比較資料，超過上限 {MAX_ALLOWED_REQUEST_ERRORS}")
    return result, next(iter(periods))[0]


def build_ratio_history_from_long(history_long_df, market, threshold=400):
    if history_long_df is None or history_long_df.empty:
        return pd.DataFrame()

    metric_col = f"{int(threshold)}張以上"
    under_col = f"{int(threshold)}張未滿"
    latest_under_col = f"最新{int(threshold)}張未滿"

    if metric_col not in history_long_df.columns or under_col not in history_long_df.columns:
        return pd.DataFrame()

    df = history_long_df[history_long_df["市場"] == market].copy()
    if df.empty:
        return pd.DataFrame()

    df["資料日期"] = df["資料日期"].map(normalize_date_str)
    df["_date"] = pd.to_datetime(df["資料日期"], errors="coerce")
    df = df.dropna(subset=["_date"])

    date_cols = sorted(df["資料日期"].dropna().unique(), key=lambda x: date_sort_key(x), reverse=True)
    if not date_cols:
        return pd.DataFrame()

    latest_date = date_cols[0]

    pivot = df.pivot_table(
        index=["代號", "股名", "類別"],
        columns="資料日期",
        values=metric_col,
        aggfunc="first"
    ).reset_index()

    latest_info = df[df["資料日期"] == latest_date].copy()
    under_map = dict(zip(latest_info["代號"].astype(str), latest_info[under_col]))
    holder_map = dict(zip(latest_info["代號"].astype(str), latest_info["總股東人數"]))

    pivot["代號"] = pivot["代號"].astype(str)
    pivot[latest_under_col] = pivot["代號"].map(under_map)
    pivot["總股東人數"] = pivot["代號"].map(holder_map)

    if len(date_cols) >= 2:
        latest_col = date_cols[0]
        prev_col = date_cols[1]
        pivot["與上週相比增減%"] = (
            pd.to_numeric(pivot[latest_col], errors="coerce")
            - pd.to_numeric(pivot[prev_col], errors="coerce")
        ).round(2)
    else:
        pivot["與上週相比增減%"] = pd.NA

    keep_cols = ["代號", "股名", "類別", "與上週相比增減%", latest_under_col, "總股東人數"] + date_cols
    out = pivot[[c for c in keep_cols if c in pivot.columns]].copy()
    out = out.sort_values("與上週相比增減%", ascending=False, na_position="last").reset_index(drop=True)
    return out


def build_rank_from_history(hist, market, rank_type="增加"):
    if hist is None or hist.empty:
        return pd.DataFrame()

    df = hist.copy()
    df["總增減"] = pd.to_numeric(df["與上週相比增減%"], errors="coerce")
    df = df.dropna(subset=["總增減"])

    if df.empty:
        return pd.DataFrame()

    date_cols = identify_date_columns(df)
    date_cols = sorted(date_cols, key=lambda x: date_sort_key(x), reverse=True)
    latest_date = date_cols[0] if date_cols else ""

    if rank_type == "減少":
        df = df[df["總增減"] < 0]
        ascending = True
    else:
        df = df[df["總增減"] > 0]
        ascending = False

    if df.empty:
        return pd.DataFrame()

    out = df.sort_values(["總增減", "代號"], ascending=[ascending, True]).head(TOP_N).copy().reset_index(drop=True)
    out["市場"] = market
    out["suffix"] = ".TW" if market == "上市" else ".TWO"
    out["最新日期"] = latest_date
    out["股票代號/名稱"] = out["代號"].astype(str) + " " + out["股名"].astype(str)
    out["榜單類型"] = rank_type

    return out


def build_top_from_history(hist, market):
    return build_rank_from_history(hist, market, "增加")


def build_bottom_from_history(hist, market):
    return build_rank_from_history(hist, market, "減少")


def sheet_values_from_df(df):
    if df is None or df.empty:
        return [], []
    df = df.astype(object)
    df = df.where(pd.notna(df), "")
    headers = list(df.columns)
    rows = df.astype(str).values.tolist()
    return headers, rows


def write_ratio_history_sheet(ws, hist, previous_values):
    headers, rows = sheet_values_from_df(hist)
    if not headers:
        return
    ticker = headers.index("代號")
    for row in rows:
        row[ticker] = "'" + row[ticker]
    values = [headers] + rows
    height = max(len(values), len(previous_values))
    width = max(len(headers), max(map(len, previous_values), default=0))
    values = [row + [""] * (width - len(row)) for row in values]
    values.extend([[""] * width for _ in range(height - len(values))])
    if height > ws.row_count or width > ws.col_count:
        ws.resize(rows=max(height, ws.row_count), cols=max(width, ws.col_count))
    ws.update(values=values, range_name="A1", value_input_option="USER_ENTERED")


# ================= 股價資訊 =================

def get_week_price_info(code, market_suffix, latest_date_str):
    try:
        ref_date = parse_latest_trade_date(latest_date_str)
        week_start = ref_date - timedelta(days=ref_date.weekday())
        fetch_start = week_start - timedelta(days=15)
        fetch_end = week_start + timedelta(days=7)

        ticker = f"{code}{market_suffix}"
        df = yf.Ticker(ticker).history(
            start=fetch_start.strftime("%Y-%m-%d"),
            end=fetch_end.strftime("%Y-%m-%d"),
            auto_adjust=True
        )

        if df.empty or "Close" not in df.columns:
            return "-", "-"

        df = df.dropna(subset=["Close"])

        try:
            df.index = df.index.tz_localize(None)
        except Exception:
            pass

        past_df = df[df.index < week_start]
        current_week_df = df[df.index >= week_start]

        if past_df.empty or current_week_df.empty:
            return "-", "-"

        prev_close = float(past_df["Close"].iloc[-1])
        current_close = float(current_week_df["Close"].iloc[-1])

        if prev_close <= 0:
            return f"{current_close:.1f}", "-"

        week_pct = ((current_close - prev_close) / prev_close) * 100
        arrow = "▲" if week_pct > 0 else "▼" if week_pct < 0 else "—"

        return f"{current_close:.1f}", f"{arrow}{abs(week_pct):.1f}%"

    except Exception as e:
        print(f"⚠️ 股價資料取得失敗 ({code}{market_suffix}): {e}")
        return "-", "-"


def add_price_info(df):
    if df is None or df.empty:
        return df

    out = df.copy()
    metas = [r.to_dict() for _, r in out.iterrows()]
    price_map = {}

    def one(meta):
        code = str(meta["代號"])
        suffix = str(meta["suffix"])
        return code, get_week_price_info(code, suffix, str(meta["最新日期"]))

    with ThreadPoolExecutor(max_workers=PRICE_WORKERS) as ex:
        futures = {ex.submit(one, meta): meta for meta in metas}
        for fut in as_completed(futures):
            try:
                code, result = fut.result()
                price_map[str(code)] = result
            except Exception:
                pass

    out["現價"] = out["代號"].astype(str).map(lambda c: price_map.get(c, ("-", "-"))[0])
    out["週漲跌"] = out["代號"].astype(str).map(lambda c: price_map.get(c, ("-", "-"))[1])

    return out


# ================= 大戶排行歷史紀錄與連續上榜 =================

def normalize_history_date(raw_date):
    return normalize_date_str(raw_date)


def parse_history_pct(x, invalid_value=None):
    try:
        s = str(x).replace("%", "").replace(",", "")
        s = re.sub(r"\s+", "", s)
        return float(s)
    except Exception:
        return invalid_value


def _normalize_threshold_value(x):
    s = clean_cell(x)
    if not s:
        return "400"  # 舊版歷史列沒有門檻欄，一律視為 400 張。
    digits = re.sub(r"\D", "", s)
    return digits or "400"


def rows_to_append_values(rows):
    return [[r.get(h, "") for h in HOLDER_HISTORY_HEADERS] for r in rows]


def append_history_rows(ws, rows):
    if ws is None:
        raise RuntimeError("工作表物件為空，無法寫入每週大戶排行紀錄。")
    if not rows:
        return 0

    existing_records = ws.get_all_records()
    existing_keys = set()

    for r in existing_records:
        existing_keys.add((
            str(r.get("資料日期", "")).strip(),
            str(r.get("榜單類型", "")).strip(),
            str(r.get("市場", "")).strip(),
            str(r.get("代號", "")).replace("'", "").strip(),
            _normalize_threshold_value(r.get("門檻", "")),
        ))

    new_rows = []
    for r in rows:
        key = (
            str(r.get("資料日期", "")).strip(),
            str(r.get("榜單類型", "")).strip(),
            str(r.get("市場", "")).strip(),
            str(r.get("代號", "")).replace("'", "").strip(),
            _normalize_threshold_value(r.get("門檻", "")),
        )
        if key not in existing_keys:
            new_rows.append(r)
            existing_keys.add(key)

    if new_rows:
        ws.append_rows(rows_to_append_values(new_rows), value_input_option="USER_ENTERED")
    return len(new_rows)


def build_rank_rows_for_date(hist, market, date_idx, rank_type="增加", top_n=20, threshold=400):
    if hist is None or hist.empty:
        return []

    date_cols = identify_date_columns(hist)
    date_cols = sorted(date_cols, key=lambda x: date_sort_key(x), reverse=True)

    if len(date_cols) < date_idx + 2:
        return []

    cur_col = date_cols[date_idx]
    prev_col = date_cols[date_idx + 1]
    rank_date = normalize_history_date(cur_col)

    df = hist.copy()
    df["_diff"] = (
        pd.to_numeric(df[cur_col], errors="coerce")
        - pd.to_numeric(df[prev_col], errors="coerce")
    ).round(2)
    df = df.dropna(subset=["_diff"])

    # 「增加」只取正增減、「減少」只取負增減，與壓縮檔 select_board() 一致。
    if rank_type == "增加":
        df = df[df["_diff"] > 0]
        ascending = False
    else:
        df = df[df["_diff"] < 0]
        ascending = True

    top_df = df.sort_values(["_diff", "代號"], ascending=[ascending, True]).head(top_n).copy()

    write_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []

    for rank, (_, row) in enumerate(top_df.iterrows(), start=1):
        rows.append({
            "資料日期": rank_date,
            "榜單類型": rank_type,
            "市場": market,
            "排名": rank,
            "代號": str(row.get("代號", "")),
            "名稱": str(row.get("股名", "")),
            "類別": str(row.get("類別", "-")),
            "現價": "-",
            "週漲跌": "-",
            "總增減%": f"{float(row['_diff']):+.2f}%",
            "寫入時間": write_time,
            "門檻": str(int(threshold)),
        })

    return rows


def backfill_holder_history_from_ratio(ws, threshold_hist_map, weeks):
    """
    用比例歷史表回補最近幾週 Top20。
    400 / 1000 張、增加 / 減少四種榜單完全分開保存。
    """
    log(f"正在用 PSCNet 歷史資料回補最近 {weeks} 週 Top20 紀錄（400 / 1000 張、增 / 減）...")

    all_rows = []
    for threshold, market_map in threshold_hist_map.items():
        for market, hist in market_map.items():
            for i in range(1, weeks):  # 本週由 current rows 寫入；這裡回補前幾週。
                all_rows.extend(build_rank_rows_for_date(hist, market, i, "增加", TOP_N, threshold))
                all_rows.extend(build_rank_rows_for_date(hist, market, i, "減少", TOP_N, threshold))

    added = append_history_rows(ws, all_rows)
    log(f"歷史 Top20 回補完成，新增 {added} 筆。")


def build_current_history_rows(df, display_date, rank_type, market, threshold=400):
    if df is None or df.empty:
        return []
    history_date = normalize_history_date(display_date)
    write_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rows = []

    for idx, row in df.reset_index(drop=True).iterrows():
        code, name = split_code_name(row.get("股票代號/名稱", ""))
        if not code:
            code = str(row.get("代號", ""))
            name = str(row.get("股名", ""))

        rows.append({
            "資料日期": history_date,
            "榜單類型": rank_type,
            "市場": market,
            "排名": idx + 1,
            "代號": code,
            "名稱": name,
            "類別": clean_cell(row.get("類別", "-")),
            "現價": clean_cell(row.get("現價", "-")),
            "週漲跌": clean_cell(row.get("週漲跌", "-")),
            "總增減%": f"{float(row.get('總增減', 0)):+.2f}%",
            "寫入時間": write_time,
            "門檻": str(int(threshold)),
        })
    return rows


def append_current_rank_history(ws, listed_df, otc_df, display_date, rank_type, threshold=400):
    rows = []
    rows.extend(build_current_history_rows(listed_df, display_date, rank_type, "上市", threshold))
    rows.extend(build_current_history_rows(otc_df, display_date, rank_type, "上櫃", threshold))
    added = append_history_rows(ws, rows)
    log(f"每週 {threshold} 張大戶{rank_type}排行本週紀錄新增 {added} 筆。")


def compute_history_badge_maps(ws):
    """
    回傳：
      streak_map[(threshold, rank_type, market, code)] = 連續週數
      reversal_map[(threshold, rank_type, market, code)] = 買→賣 / 賣→買

    連續上榜與反轉皆依「實際存在的相鄰週資料」判定，
    避免資料日期因假日、來源更新日等因素不是剛好相差 7 天時漏判。
    """
    streak_map = {}
    reversal_map = {}
    if ws is None:
        return streak_map, reversal_map

    records = ws.get_all_records()
    if not records:
        return streak_map, reversal_map

    df = pd.DataFrame(records)
    required_cols = {"資料日期", "榜單類型", "市場", "代號"}
    if not required_cols.issubset(df.columns):
        return streak_map, reversal_map

    if "門檻" not in df.columns:
        df["門檻"] = "400"
    df["門檻"] = df["門檻"].map(_normalize_threshold_value)
    df["資料日期"] = df["資料日期"].astype(str).str.strip()
    df["榜單類型"] = df["榜單類型"].astype(str).str.strip()
    df["市場"] = df["市場"].astype(str).str.strip()
    df["代號"] = df["代號"].astype(str).str.replace("'", "", regex=False).str.strip()
    df["_date"] = pd.to_datetime(df["資料日期"], errors="coerce")
    df = df.dropna(subset=["_date"])
    df = df[(df["資料日期"] != "") & (df["代號"] != "")]

    for (threshold, market), group in df.groupby(["門檻", "市場"]):
        dates = [pd.Timestamp(d).normalize() for d in sorted(group["_date"].dt.normalize().unique().tolist(), reverse=True)]
        if not dates:
            continue
        latest = dates[0]

        # 每個方向依實際存在的相鄰週資料判定連續上榜。
        for rank_type in ("增加", "減少"):
            direction_group = group[group["榜單類型"] == rank_type].copy()
            if direction_group.empty:
                continue
            date_code_map = {
                pd.Timestamp(d).normalize(): set(direction_group[direction_group["_date"].dt.normalize() == pd.Timestamp(d).normalize()]["代號"].tolist())
                for d in direction_group["_date"].dt.normalize().unique()
            }
            current_codes = date_code_map.get(latest, set())
            for code in current_codes:
                streak = 1
                for prev_date in dates[1:]:
                    if code in date_code_map.get(prev_date, set()):
                        streak += 1
                    else:
                        break
                if streak >= 2:
                    streak_map[(threshold, rank_type, market, code)] = streak

        # 本週方向反轉：以前一個實際存在的週資料判定。
        if len(dates) >= 2:
            prev = dates[1]
            latest_group = group[group["_date"].dt.normalize() == latest]
            prev_group = group[group["_date"].dt.normalize() == prev]
            if not prev_group.empty:
                prev_inc = set(prev_group[prev_group["榜單類型"] == "增加"]["代號"].tolist())
                prev_dec = set(prev_group[prev_group["榜單類型"] == "減少"]["代號"].tolist())
                cur_inc = set(latest_group[latest_group["榜單類型"] == "增加"]["代號"].tolist())
                cur_dec = set(latest_group[latest_group["榜單類型"] == "減少"]["代號"].tolist())
                for code in cur_inc & prev_dec:
                    reversal_map[(threshold, "增加", market, code)] = "賣→買"
                for code in cur_dec & prev_inc:
                    reversal_map[(threshold, "減少", market, code)] = "買→賣"

    return streak_map, reversal_map


def apply_history_labels(df, market, rank_type, threshold, streak_map, reversal_map):
    if df is None or df.empty:
        return df

    df = df.copy()
    new_names = []
    threshold_key = str(int(threshold))

    for _, row in df.iterrows():
        code, name = split_code_name(row.get("股票代號/名稱", ""))
        if not code:
            code = str(row.get("代號", ""))
            name = str(row.get("股名", ""))

        key = (threshold_key, rank_type, market, code)
        reversal = reversal_map.get(key, "")
        streak = streak_map.get(key, 1)
        badge = reversal or (f"連{streak}" if streak >= 2 else "")
        new_names.append(f"{code} {name}" + (f"  {badge}" if badge else ""))

    df["股票代號/名稱"] = new_names
    return df


# ================= 圖片排版：沿用原始程式 =================

def load_cjk_font(bold=False):
    global CJK_FONT_PATH, CJK_BOLD_FONT_PATH

    regular_paths = [
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJKtc-Regular.otf",
        "/usr/share/fonts/noto-cjk/NotoSansCJKtc-Regular.otf",
        "/usr/local/share/fonts/NotoSansCJKtc-Regular.otf",
        "C:/Windows/Fonts/msjh.ttc",
        "/System/Library/Fonts/PingFang.ttc",
    ]
    bold_paths = [
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Black.ttc",
        "/usr/share/fonts/noto-cjk/NotoSansCJKtc-Bold.otf",
        "/usr/local/share/fonts/NotoSansCJKtc-Bold.otf",
        "C:/Windows/Fonts/msjhbd.ttc",
        "/System/Library/Fonts/PingFang.ttc",
    ]

    paths = bold_paths if bold else regular_paths
    for path in paths:
        if os.path.exists(path):
            font_manager.fontManager.addfont(path)
            if bold:
                CJK_BOLD_FONT_PATH = path
            else:
                CJK_FONT_PATH = path
            return font_manager.FontProperties(fname=path)

    return font_manager.FontProperties(family="DejaVu Sans")


FONT_PROP = load_cjk_font(True)
FONT_BOLD = load_cjk_font(True)

try:
    sans_list = []
    for font_path in [CJK_FONT_PATH, CJK_BOLD_FONT_PATH]:
        if font_path:
            try:
                sans_list.append(font_manager.FontProperties(fname=font_path).get_name())
            except Exception:
                pass
    sans_list.extend([
        "Noto Sans CJK TC",
        "Noto Sans CJK JP",
        "Microsoft JhengHei",
        "PingFang TC",
        "DejaVu Sans",
    ])
    plt.rcParams["font.family"] = "sans-serif"
    plt.rcParams["font.sans-serif"] = list(dict.fromkeys(sans_list))
    plt.rcParams["axes.unicode_minus"] = False
except Exception as e:
    print(f"⚠️ matplotlib 字型設定失敗: {e}")


def draw_text(ax, x, y, text, size=14, color=TEXT_MAIN, weight="normal",
              ha="left", va="center", bold=False, alpha=1.0):
    txt = ax.text(
        x, y, clean_cell(text),
        transform=ax.transAxes,
        ha=ha, va=va,
        fontsize=size,
        fontweight=weight,
        fontproperties=FONT_BOLD if bold else FONT_PROP,
        color=color,
        alpha=alpha,
        zorder=5
    )

    # Discord 預覽圖會先縮圖，較細的中文字容易糊在一起。
    # 這裡統一加上很淡的描邊，讓未點開圖片時也比較清楚。
    stroke_fg = "#0B1F3A" if str(color).upper() in {"#FFFFFF", "WHITE"} else "#FFFFFF"
    stroke_lw = 1.10 if size >= 16 else 0.90
    txt.set_path_effects([
        pe.withStroke(linewidth=stroke_lw, foreground=stroke_fg, alpha=0.82)
    ])
    return txt


def _shorten_text(text, max_chars):
    text = clean_cell(text)
    if len(text) <= max_chars:
        return text
    return text[:max_chars - 1] + "…"


def _split_streak_badge(text):
    # 保留原函式名稱，讓版型相關程式完全不用重寫；現在同時支援方向反轉標記。
    text = clean_cell(text)
    match = re.search(r"\s*(連\d+|買→賣|賣→買)$", text)
    if match:
        badge = match.group(1)
        base_text = clean_cell(text[:match.start()].strip())
        return base_text, badge
    return text, ""


def _rank_summary(df):
    if df is None or df.empty:
        return "無資料", "-", TEXT_MUTED

    row = df.reset_index(drop=True).iloc[0]
    code, name = split_code_name(row.get("股票代號/名稱", ""))
    name, _ = _split_streak_badge(name)
    change_str = fmt_change(row.get("總增減", 0))

    try:
        change_val = float(change_str)
        change_text = f"{change_val:+.2f}%"
        change_color = TEXT_RED if change_val > 0 else TEXT_GREEN if change_val < 0 else TEXT_MUTED
    except Exception:
        change_text = "-"
        change_color = TEXT_MUTED

    label = f"{code} {name}".strip() if code or name else "無資料"
    return label, change_text, change_color


def _draw_kpi_card(ax, x, y, w, h, title, main_value, sub_value, accent, sub_color=None):
    sub_color = sub_color or accent

    ax.add_patch(patches.FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.006,rounding_size=0.018",
        linewidth=1.25, edgecolor=accent, facecolor=CARD_BG,
        transform=ax.transAxes, zorder=2
    ))
    ax.add_patch(patches.FancyBboxPatch(
        (x + 0.012, y + h - 0.028), 0.060, 0.010,
        boxstyle="round,pad=0.001,rounding_size=0.006",
        linewidth=0, facecolor=accent,
        transform=ax.transAxes, zorder=3
    ))
    draw_text(ax, x + 0.022, y + h - 0.045, title,
              size=13.5, color=TEXT_MUTED, weight="bold", bold=True)
    draw_text(ax, x + 0.022, y + h * 0.48, _shorten_text(main_value, 16),
              size=18.5, color=TEXT_DARK, weight="bold", bold=True)
    draw_text(ax, x + 0.022, y + 0.026, sub_value,
              size=15.0, color=sub_color, weight="bold", bold=True)


def draw_rank_table(ax, df, title, accent, x_left, y_top, card_w, card_h, top_n=20):
    title_h = 0.072
    header_gap = 0.012
    header_h = 0.054
    inner_pad_x = 0.014
    inner_w = card_w - inner_pad_x * 2
    row_h = (card_h - title_h - header_gap - header_h - 0.024) / max(top_n, 1)

    card_shape = patches.FancyBboxPatch(
        (x_left, y_top - card_h), card_w, card_h,
        boxstyle="round,pad=0.006,rounding_size=0.018",
        linewidth=1.25, edgecolor=CARD_BORDER, facecolor=CARD_BG,
        transform=ax.transAxes, zorder=1
    )
    ax.add_patch(card_shape)

    # 標題列維持原版：整條矩形裁切到卡片外框，確保圓角完全貼齊。
    card_pad = 0.006
    band_left = x_left - card_pad
    band_w = card_w + card_pad * 2
    band_top = y_top + card_pad
    band_h = title_h + card_pad

    title_band = patches.Rectangle(
        (band_left, band_top - band_h), band_w, band_h,
        linewidth=0, facecolor=ACCENT_NAVY,
        transform=ax.transAxes, zorder=2
    )
    title_band.set_clip_path(card_shape)
    ax.add_patch(title_band)

    accent_bar = patches.Rectangle(
        (band_left, band_top - band_h), 0.009, band_h,
        linewidth=0, facecolor=accent,
        transform=ax.transAxes, zorder=3
    )
    accent_bar.set_clip_path(card_shape)
    ax.add_patch(accent_bar)

    title_center_y = band_top - band_h / 2
    draw_text(ax, x_left + 0.026, title_center_y, title,
              size=20, color="#FFFFFF", weight="bold", bold=True)
    draw_text(ax, x_left + card_w - 0.020, title_center_y, f"TOP {top_n}",
              size=15.0, color="#FFFFFF", weight="bold", bold=True, ha="right")

    # 排版改回壓縮檔的做法：
    # 不再另外切一個超窄的 badge 欄位，而是把「連N / 買→賣 / 賣→買」接在股名右側。
    # 原本「股名 + badge」總寬為 0.277 + 0.042 = 0.319，現在只是合併成同一格，
    # 因此類別、現價、週漲跌、總增減%的起始位置完全不變。
    col_rel = [0.058, 0.083, 0.319, 0.135, 0.115, 0.140, 0.150]
    labels = ["排名", "代號", "股名", "類別", "現價", "週漲跌", "總增減%"]
    aligns = ["center", "center", "left", "left", "center", "center", "right"]

    x0 = x_left + inner_pad_x
    col_x = [x0]
    acc = 0
    for w in col_rel[:-1]:
        acc += w
        col_x.append(x0 + inner_w * acc)

    header_top = y_top - title_h - header_gap
    ax.add_patch(patches.Rectangle(
        (x_left, header_top - header_h), card_w, header_h,
        linewidth=0, facecolor=HEADER_BG,
        transform=ax.transAxes, zorder=2
    ))
    ax.plot([x_left, x_left + card_w], [header_top, header_top],
            transform=ax.transAxes, color="#E6EDF5", linewidth=0.9, zorder=3)
    ax.plot([x_left, x_left + card_w], [header_top - header_h, header_top - header_h],
            transform=ax.transAxes, color=CARD_BORDER, linewidth=0.8, zorder=3)

    for i, label in enumerate(labels):
        cell_x = col_x[i]
        cell_w = inner_w * col_rel[i]
        if aligns[i] == "center":
            tx, ha = cell_x + cell_w / 2, "center"
        elif aligns[i] == "right":
            tx, ha = cell_x + cell_w - 0.010, "right"
        else:
            tx, ha = cell_x + 0.010, "left"

        draw_text(ax, tx, header_top - header_h / 2, label, size=14.2,
                  color=TEXT_NAVY, weight="bold", ha=ha, bold=True)

    if df is None or df.empty:
        draw_text(ax, x_left + card_w / 2, header_top - header_h - row_h / 2,
                  "無資料", size=15.2, color=TEXT_MUTED, ha="center", bold=True)
        return

    # Matplotlib 的實際字寬會依中文字型而異；這裡直接用 renderer 量測，
    # 讓 badge 真正緊貼在股名右側，同時遇到長股名時只縮短股名，不壓縮 badge。
    ax.figure.canvas.draw()
    renderer = ax.figure.canvas.get_renderer()

    def _text_width_axes(text, size, bold=False):
        if not text:
            return 0.0
        tmp = ax.text(
            0, 0, clean_cell(text),
            transform=ax.transAxes,
            fontsize=size,
            fontweight="bold" if bold else "normal",
            fontproperties=FONT_BOLD if bold else FONT_PROP,
            alpha=0.0,
        )
        bbox = tmp.get_window_extent(renderer=renderer)
        tmp.remove()
        p0 = ax.transAxes.inverted().transform((bbox.x0, bbox.y0))
        p1 = ax.transAxes.inverted().transform((bbox.x1, bbox.y0))
        return max(0.0, p1[0] - p0[0])

    def _fit_text_width(text, max_width, size, bold=False):
        text = clean_cell(text)
        if not text or max_width <= 0:
            return ""
        if _text_width_axes(text, size, bold) <= max_width:
            return text
        ellipsis = "…"
        lo, hi = 0, len(text)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            candidate = text[:mid] + ellipsis
            if _text_width_axes(candidate, size, bold) <= max_width:
                lo = mid
            else:
                hi = mid - 1
        return (text[:lo] + ellipsis) if lo > 0 else ellipsis

    df = df.head(top_n).reset_index(drop=True)
    for i in range(top_n):
        y = header_top - header_h - i * row_h
        if i < len(df):
            row = df.iloc[i]
            code, name = split_code_name(row["股票代號/名稱"])
            name, streak_badge = _split_streak_badge(name)
            category = clean_cell(row.get("類別", "-"))
            price = clean_cell(row.get("現價", "-"))
            week_chg = clean_cell(row.get("週漲跌", "-"))
            change_str = fmt_change(row["總增減"])
            try:
                change_val = float(change_str)
            except Exception:
                change_val = 0.0
        else:
            code, name, category, price, week_chg, change_val = "", "", "", "", "", 0.0
            streak_badge = ""
            change_str = "-"

        if i == 0:
            bg, edge, lw = TOP1_BG, TOP1_BORDER, 1.20
        elif i == 1:
            bg, edge, lw = TOP2_BG, TOP2_BORDER, 1.05
        elif i == 2:
            bg, edge, lw = TOP3_BG, TOP3_BORDER, 1.05
        else:
            bg, edge, lw = ("#FFFFFF" if i % 2 == 0 else ROW_ALT), "#E8EDF3", 0.45

        ax.add_patch(patches.Rectangle(
            (x_left, y - row_h), card_w, row_h,
            linewidth=lw, edgecolor=edge if edge else "none", facecolor=bg,
            transform=ax.transAxes, zorder=2
        ))
        ax.plot([x_left + 0.012, x_left + card_w - 0.012], [y - row_h, y - row_h],
                transform=ax.transAxes, color="#E8EDF3", linewidth=0.55, zorder=3)

        if "▲" in week_chg:
            week_color = TEXT_RED
        elif "▼" in week_chg:
            week_color = TEXT_GREEN
        else:
            week_color = TEXT_MUTED

        chg_color = TEXT_RED if change_val > 0 else TEXT_GREEN if change_val < 0 else TEXT_MUTED
        chg_display = f"{change_val:+.2f}%" if change_str != "-" else "-"

        name_weight = "bold" if i < 3 else "normal"
        name_size = 16.8 if i < 3 else 14.9

        # 排名
        rank_cell_x = col_x[0]
        rank_cell_w = inner_w * col_rel[0]
        rank_center_x = rank_cell_x + rank_cell_w / 2
        rank_center_y = y - row_h / 2
        if i < 3:
            badge_color = [TOP1_BADGE, TOP2_BADGE, TOP3_BADGE][i]
            ax.add_patch(patches.Circle(
                (rank_center_x, rank_center_y), row_h * 0.305,
                transform=ax.transAxes, facecolor=badge_color,
                edgecolor="white", linewidth=1.2, zorder=4
            ))
            draw_text(ax, rank_center_x, rank_center_y, f"{i+1:02d}", size=12.6,
                      color="#6B4A12" if i == 0 else TEXT_DARK,
                      weight="bold", ha="center", bold=True)
        else:
            draw_text(ax, rank_center_x, rank_center_y, f"{i+1:02d}", size=11.6,
                      color=TEXT_MUTED, weight="bold", ha="center", bold=True)

        # 代號
        code_x = col_x[1] + inner_w * col_rel[1] / 2
        draw_text(ax, code_x, y - row_h / 2, code, size=14.8,
                  color=TEXT_DARK, weight="bold", ha="center", bold=True)

        # 股名 + inline badge（壓縮檔版型）
        name_cell_x = col_x[2]
        name_cell_w = inner_w * col_rel[2]
        name_left = name_cell_x + 0.010
        name_right = name_cell_x + name_cell_w - 0.008

        badge_text = clean_cell(streak_badge)
        badge_size = 10.8
        badge_gap = 0.006
        badge_pad_x = 0.010
        badge_w = 0.0
        if badge_text:
            badge_w = _text_width_axes(badge_text, badge_size, True) + badge_pad_x * 2

        max_name_w = max(0.0, name_right - name_left - (badge_w + badge_gap if badge_text else 0.0))
        fitted_name = _fit_text_width(name, max_name_w, name_size, name_weight == "bold")

        draw_text(ax, name_left, y - row_h / 2, fitted_name, size=name_size,
                  color=TEXT_MAIN, weight=name_weight, ha="left",
                  bold=(name_weight == "bold"))

        if badge_text:
            actual_name_w = _text_width_axes(fitted_name, name_size, name_weight == "bold")
            badge_x = name_left + actual_name_w + badge_gap
            badge_h = row_h * 0.52
            badge_y = y - row_h / 2 - badge_h / 2

            # 完全照壓縮檔語意：連N 用中性灰藍；方向反轉用對應方向淡色底。
            if badge_text == "賣→買":
                badge_face = "#FBE5E3"
                badge_text_color = TEXT_RED
            elif badge_text == "買→賣":
                badge_face = "#E3F1E9"
                badge_text_color = TEXT_GREEN
            else:
                badge_face = "#EEF2F7"
                badge_text_color = TEXT_NAVY

            ax.add_patch(patches.FancyBboxPatch(
                (badge_x, badge_y), badge_w, badge_h,
                boxstyle="round,pad=0.001,rounding_size=0.0045",
                linewidth=0, facecolor=badge_face,
                transform=ax.transAxes, zorder=7
            ))
            ax.text(
                badge_x + badge_w / 2, y - row_h / 2, badge_text,
                transform=ax.transAxes,
                ha="center", va="center",
                fontsize=badge_size,
                fontweight="bold",
                fontproperties=FONT_BOLD,
                color=badge_text_color,
                zorder=8
            )

        # 其餘欄位維持原本位置 / 字級 / 顏色
        tail_values = [
            _shorten_text(category, 6),
            price,
            week_chg,
            chg_display,
        ]
        tail_colors = [TEXT_MUTED, TEXT_MAIN, week_color, chg_color]
        tail_weights = ["normal", "bold", "bold", "bold"]
        tail_sizes = [12.4, 13.3, 14.5, 15.4]

        for offset, value in enumerate(tail_values, start=3):
            cell_x = col_x[offset]
            cell_w = inner_w * col_rel[offset]
            if aligns[offset] == "center":
                tx, ha = cell_x + cell_w / 2, "center"
            elif aligns[offset] == "right":
                tx, ha = cell_x + cell_w - 0.010, "right"
            else:
                tx, ha = cell_x + 0.010, "left"

            idx = offset - 3
            draw_text(ax, tx, y - row_h / 2, value, size=tail_sizes[idx],
                      color=tail_colors[idx], weight=tail_weights[idx], ha=ha,
                      bold=(tail_weights[idx] == "bold"))

def build_rank_image(listed_df, otc_df, display_date, main_title="每週大股東籌碼強勢榜  Top 20", threshold=400):
    top_n = 20
    fig_w = 19.4
    fig_h = 12.8

    fig, ax = plt.subplots(figsize=(fig_w, fig_h), facecolor=IMG_BG)
    fig.subplots_adjust(left=0, right=1, top=1, bottom=0)
    ax.set_position([0, 0, 1, 1])
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.set_axis_off()

    is_decrease_rank = "減少" in str(main_title)
    theme_color = TEXT_GREEN if is_decrease_rank else TEXT_RED
    theme_bg = "#EFFAF2" if is_decrease_rank else "#FFF2F2"

    # Header 背景卡片
    ax.add_patch(patches.FancyBboxPatch(
        (0.020, 0.875), 0.960, 0.104,
        boxstyle="round,pad=0.006,rounding_size=0.020",
        linewidth=1.0, edgecolor="#D9E2EE", facecolor="#FFFFFF",
        transform=ax.transAxes, zorder=1
    ))
    ax.add_patch(patches.FancyBboxPatch(
        (0.040, 0.952), 0.090, 0.011,
        boxstyle="round,pad=0.001,rounding_size=0.007",
        linewidth=0, facecolor=theme_color,
        transform=ax.transAxes, zorder=2
    ))
    draw_text(ax, 0.040, 0.915, main_title,
              size=34, color=TEXT_DARK, weight="bold", ha="left", bold=True)
    draw_text(ax, 0.042, 0.880, f"資料統計日期：{display_date}　｜　上市 / 上櫃各 TOP {top_n}",
              size=16.0, color=TEXT_NAVY, weight="bold", ha="left", bold=True)

    ax.add_patch(patches.FancyBboxPatch(
        (0.792, 0.899), 0.160, 0.045,
        boxstyle="round,pad=0.004,rounding_size=0.018",
        linewidth=0, facecolor=theme_bg,
        transform=ax.transAxes, zorder=2
    ))
    draw_text(ax, 0.872, 0.921, f"股權分散｜{int(threshold)}張以上比例", size=16.2,
              color=theme_color, weight="bold", ha="center", bold=True)

    # 不顯示額外摘要卡，讓畫面回到單純排名表格。
    card_y_top = 0.842
    card_h = 0.790
    gap = 0.020
    card_w = (0.960 - gap) / 2
    left_x = 0.020
    right_x = left_x + card_w + gap

    draw_rank_table(
        ax,
        listed_df.reset_index(drop=True) if listed_df is not None else None,
        "上市排行",
        ACCENT_LISTED,
        left_x,
        card_y_top,
        card_w,
        card_h,
        top_n=top_n,
    )
    draw_rank_table(
        ax,
        otc_df.reset_index(drop=True) if otc_df is not None else None,
        "上櫃排行",
        ACCENT_OTC,
        right_x,
        card_y_top,
        card_w,
        card_h,
        top_n=top_n,
    )

    ax.text(
        0.5, 0.45, WATERMARK_TEXT,
        transform=ax.transAxes,
        ha="center", va="center",
        fontsize=WATERMARK_FONT_SIZE,
        fontweight="bold",
        fontproperties=FONT_BOLD,
        color="#2C3440",
        alpha=WATERMARK_ALPHA,
        rotation=WATERMARK_ROTATION,
        linespacing=1.18,
        zorder=4
    )


    ax.add_patch(patches.FancyBboxPatch(
        (0.020, 0.012), 0.960, 0.028,
        boxstyle="round,pad=0.004,rounding_size=0.010",
        linewidth=0.8, edgecolor="#D9E2EE", facecolor="#FFFFFF",
        transform=ax.transAxes, zorder=4
    ))
    draw_text(ax, 0.034, 0.026, STREAK_NOTE_TEXT,
              size=12.2, color=TEXT_MUTED, ha="left")
    draw_text(ax, 0.965, 0.026, clean_cell(TOPRIGHT_WATERMARK_TEXT) + "｜" + clean_cell(DISCLAIMER_TEXT),
              size=12.2, color=TEXT_MUTED, weight="bold", ha="right", va="center", bold=True)

    buf = BytesIO()
    plt.savefig(buf, format="png", dpi=180, facecolor=fig.get_facecolor())
    plt.close(fig)
    buf.seek(0)
    return buf


# ================= Discord 文字格式 =================

def format_rank_block(df, title):
    if df is None or df.empty:
        return f"{title} ❌ **無資料**\n\n"

    msg = f"{title}\n"
    msg += "```text\n"

    W_RANK = 4
    W_CODE = 6
    W_NAME = 12
    W_CAT = 10
    W_PRICE = 8
    W_WEEK = 9
    W_CHANGE = 10
    GAP = " "

    h_rank = pad_visual("排名", W_RANK)
    h_code = pad_visual("代號", W_CODE)
    h_name = pad_visual("股名", W_NAME)
    h_cat = pad_visual("類別", W_CAT)
    h_price = pad_visual("現價", W_PRICE, align="left")
    h_week = pad_visual("週漲跌", W_WEEK, align="left")
    h_chg = pad_visual("總增減%", W_CHANGE, align="left")

    msg += f"{h_rank}{GAP}{h_code}{GAP}{h_name}{GAP}{h_cat}{GAP}{h_price}{GAP}{h_week}{GAP}{h_chg}\n"
    total_width = W_RANK + W_CODE + W_NAME + W_CAT + W_PRICE + W_WEEK + W_CHANGE + (len(GAP) * 6)
    msg += "=" * total_width + "\n"

    for i, row in df.reset_index(drop=True).iterrows():
        raw_str = clean_cell(row["股票代號/名稱"])
        code, name = split_code_name(raw_str)

        name = name.replace("卅卅", "碁")
        category = clean_cell(row.get("類別", "-"))
        price = clean_cell(row.get("現價", "-"))
        week_chg = clean_cell(row.get("週漲跌", "-"))

        change_str = fmt_change(row["總增減"])
        if change_str != "-":
            try:
                change_str = f"{float(change_str):+.2f}%"
            except Exception:
                pass

        full_name = to_fullwidth(name)

        s_rank = pad_visual(f"{i+1:02d}", W_RANK)
        s_code = pad_visual(code, W_CODE)
        s_name = pad_visual(full_name, W_NAME, align="left")
        s_cat = pad_visual(category, W_CAT, align="left")
        s_price = pad_visual(price, W_PRICE, align="left")
        s_week = pad_visual(week_chg, W_WEEK, align="left")
        s_chg = pad_visual(change_str, W_CHANGE, align="left")

        msg += f"{s_rank}{GAP}{s_code}{GAP}{s_name}{GAP}{s_cat}{GAP}{s_price}{GAP}{s_week}{GAP}{s_chg}\n"

    msg += "```\n"
    return msg


def send_discord_image(listed_df, otc_df, display_date, title_text, image_filename, threshold=400):
    if not DISCORD_WEBHOOK_URL:
        log("⚠️ 找不到 DISCORD_WEBHOOK_URL_TEST / DISCORD_WEBHOOK_URL，略過 Discord 推播。")
        return

    image_buf = build_rank_image(
        listed_df.reset_index(drop=True) if listed_df is not None else None,
        otc_df.reset_index(drop=True) if otc_df is not None else None,
        display_date,
        main_title=title_text,
        threshold=threshold,
    )

    files = {"file": (image_filename, image_buf, "image/png")}
    data = {
        "content": "📊 **" + title_text.replace("  Top 20", "") + "**\n> 📅 **資料統計日期：" + str(display_date) + "**"
    }

    response = requests.post(DISCORD_WEBHOOK_URL, data=data, files=files, timeout=30)
    if response.status_code in (200, 204):
        log(f"✅ Discord 圖片推播完成：{image_filename}")
        return

    log(f"❌ Discord 圖片推播失敗: {response.status_code}，改用文字推播")
    content = "📊 **" + title_text.replace("  Top 20", "") + "**\n"
    content += "> 📅 **資料統計日期：" + str(display_date) + "**\n\n"
    content += format_rank_block(listed_df.reset_index(drop=True), "🟦 **【上市排行】**")
    content += format_rank_block(otc_df.reset_index(drop=True), "🟩 **【上櫃排行】**")
    fallback = requests.post(DISCORD_WEBHOOK_URL, json={"content": content}, timeout=30)
    if fallback.status_code in (200, 204):
        log("✅ Discord 文字備援推播完成！")
    else:
        log(f"❌ Discord 文字備援推播失敗: {fallback.status_code}")


# ================= 主流程 =================

def push_rank_to_dc(dry_run=False, expected_date=None, tdcc_file=None):
    start = time.time()
    log("=" * 100)
    log("啟動：每週大股東籌碼強勢榜 Top20｜400 / 1000 張｜TDCC 優先、PSCNet 備援")
    log("=" * 100)

    if dry_run:
        log("乾跑模式：唯讀 Google Sheet，略過 Selenium 快取補寫與 Discord 推播。")

    if tdcc_file is not None:
        local_snapshot, tdcc_date = read_tdcc_snapshot_file(tdcc_file, expected_date)
        bundled = None
    else:
        bundled = find_bundled_tdcc_snapshot(Path(__file__).resolve().parent, expected_date)

    sh = connect_google_sheet()
    ratio_titles = {(400, "上市"): LISTED_RATIO_SHEET_NAME, (400, "上櫃"): OTC_RATIO_SHEET_NAME,
                    (1000, "上市"): LISTED_RATIO_1000_SHEET_NAME, (1000, "上櫃"): OTC_RATIO_1000_SHEET_NAME}
    ratio_sheets = {key: open_optional_worksheet(sh, title) for key, title in ratio_titles.items()}
    previous = {key: ws.get_all_values() if ws is not None else [] for key, ws in ratio_sheets.items()}
    saved = {key: read_saved_ratio_history(values) for key, values in previous.items()}
    api_ws = None
    cache = {}
    if tdcc_file is None:
        api_ws = open_optional_worksheet(sh, API_CACHE_SHEET_NAME)
        cache = load_api_cache_from_sheet(api_ws) if api_ws is not None else local_load_api_cache()
    stock_df = fetch_all_stock_list(ratio_sheets[400, "上市"], ratio_sheets[400, "上櫃"], cache)

    tdcc_history = hist_map = None
    cache_errors = pscnet_errors = ()
    source = "TDCC"
    if tdcc_file is not None:
        source = "TDCC 本地 CSV"
        tdcc_history = build_tdcc_history(local_snapshot, tdcc_date, stock_df)
        hist_map, display_date = build_current_histories(tdcc_history, stock_df, saved, source)
    else:
        try:
            if bundled is not None:
                try:
                    snapshot, tdcc_date = bundled
                    tdcc_history = build_tdcc_history(snapshot, tdcc_date, stock_df)
                    source = "TDCC 隨附官方 CSV"
                except RuntimeError as error:
                    log(f"TDCC 隨附官方 CSV 資料不足：{error}")
            if tdcc_history is None:
                tdcc_history, tdcc_date = download_tdcc_snapshot(expected_date, stock_df)
        except RuntimeError:
            log("TDCC 的 HTTPS 入口均未取得本期完整資料，使用 PSCNet 備援。")
        else:
            try:
                hist_map, display_date = build_current_histories(tdcc_history, stock_df, saved, source)
            except RuntimeError as error:
                log(f"TDCC 歷史暫無法成榜：{error}。使用 PSCNet 補歷史。")

    if hist_map is None:
        history_for = tdcc_date if tdcc_history is not None else None
        progress = open_pscnet_progress(sh, stock_df, expected_date, history_for, dry_run)
        if history_for is None and not progress.rows_by_slot:
            check_pscnet_backup_freshness(stock_df, cache, expected_date)
        if not dry_run and len(progress.rows_by_slot) < len(stock_df):
            if api_ws is None:
                api_ws = get_or_create_ws(sh, API_CACHE_SHEET_NAME, API_CACHE_HEADERS, rows=2500, cols=4)
            to_fetch = [pscnet_progress_slot(meta) not in progress.rows_by_slot for meta in stock_df.to_dict("records")]
            cache, cache_errors = ensure_api_cache_threaded(stock_df.loc[to_fetch], cache, api_ws)

        def recheck_tdcc():
            log("PSCNet 備援期間重新檢查集保官方資料")
            try:
                new_tdcc, _ = download_tdcc_snapshot(expected_date, stock_df)
                new_histories, new_date = build_current_histories(new_tdcc, stock_df, saved, "TDCC")
            except RuntimeError as error:
                log(f"TDCC 尚未可成榜，接著抓 PSCNet：{error}")
                return
            log(f"TDCC 已取得 {new_date}，切回官方來源")
            raise TDCCSnapshotReady(new_histories, new_date)

        try:
            history_long, pscnet_errors = fetch_pscnet_history_all(
                stock_df, cache, progress=progress, recheck_tdcc=recheck_tdcc if history_for is None else None
            )
        except TDCCSnapshotReady as ready:
            hist_map, display_date = ready.histories, ready.data_date
            source = "TDCC"
        else:
            if history_for is None:
                source = "PSCNet"
                validate_pscnet_rank_coverage(stock_df, history_long)
                require_current_holder_date(history_long["資料日期"].max(), expected_date)
            else:
                source = "TDCC（PSCNet 補歷史）"
                older = history_long[history_long["資料日期"].lt(history_for)]
                history_long = pd.concat([tdcc_history, older], ignore_index=True)
            hist_map, display_date = build_current_histories(history_long, stock_df, saved, source)

    require_current_holder_date(display_date, expected_date)
    log(f"本期資料採用 {source}，資料日期 {display_date}")
    if dry_run:
        log(f"乾跑完成：{source} {display_date} 可成榜，PSCNet 抓取錯誤 {len(pscnet_errors)} 檔。")
        return

    history_ws = get_or_create_ws(sh, HOLDER_HISTORY_SHEET_NAME, HOLDER_HISTORY_HEADERS, rows=6000)

    log("寫入上市 / 上櫃 400張、1000張比例歷史到 Google Sheet...")
    for (threshold, market), ws in ratio_sheets.items():
        if ws is None:
            ws = sh.add_worksheet(title=ratio_titles[threshold, market], rows=2500, cols=80)
        write_ratio_history_sheet(ws, hist_map[threshold][market], previous[threshold, market])

    boards = {}
    for threshold in (400, 1000):
        listed_hist = hist_map[threshold]["上市"]
        otc_hist = hist_map[threshold]["上櫃"]

        listed_inc = add_price_info(build_top_from_history(listed_hist, "上市"))
        otc_inc = add_price_info(build_top_from_history(otc_hist, "上櫃"))
        listed_dec = add_price_info(build_bottom_from_history(listed_hist, "上市"))
        otc_dec = add_price_info(build_bottom_from_history(otc_hist, "上櫃"))

        boards[(threshold, "增加", "上市")] = listed_inc
        boards[(threshold, "增加", "上櫃")] = otc_inc
        boards[(threshold, "減少", "上市")] = listed_dec
        boards[(threshold, "減少", "上櫃")] = otc_dec

    # 用合併後的比例歷史補最近幾週，append_history_rows 會自動去重。
    # 這能讓舊版只有 400 張 / 增加榜歷史的 Sheet 自動補上 1000 張與減少榜，
    # 之後才有足夠資料判斷「買→賣 / 賣→買」。
    backfill_holder_history_from_ratio(history_ws, hist_map, HISTORY_INITIAL_WEEKS)

    for threshold in (400, 1000):
        for rank_type in ("增加", "減少"):
            append_current_rank_history(
                history_ws,
                boards[(threshold, rank_type, "上市")],
                boards[(threshold, rank_type, "上櫃")],
                display_date, rank_type, threshold
            )

    streak_map, reversal_map = compute_history_badge_maps(history_ws)

    # 若已有很長連續紀錄，再多補到 HISTORY_EXTEND_WEEKS；不改原本連N顯示邏輯。
    max_streak = max(streak_map.values()) if streak_map else 0
    if max_streak >= HISTORY_INITIAL_WEEKS:
        backfill_holder_history_from_ratio(history_ws, hist_map, HISTORY_EXTEND_WEEKS)
        streak_map, reversal_map = compute_history_badge_maps(history_ws)

    for threshold in (400, 1000):
        for rank_type in ("增加", "減少"):
            for market in ("上市", "上櫃"):
                boards[(threshold, rank_type, market)] = apply_history_labels(
                    boards[(threshold, rank_type, market)],
                    market, rank_type, threshold, streak_map, reversal_map
                )

    # 圖卡版型完全沿用原本 stock_holder_rank：每個門檻各自輸出增加榜 / 減少榜。
    for threshold in (400, 1000):
        send_discord_image(
            boards[(threshold, "增加", "上市")],
            boards[(threshold, "增加", "上櫃")],
            display_date,
            f"每週{threshold}張大股東籌碼強勢榜  Top 20",
            f"weekly_holder_{threshold}_rank_increase.png",
            threshold=threshold,
        )
        send_discord_image(
            boards[(threshold, "減少", "上市")],
            boards[(threshold, "減少", "上櫃")],
            display_date,
            f"每週{threshold}張大股東籌碼減少榜  Top 20",
            f"weekly_holder_{threshold}_rank_decrease.png",
            threshold=threshold,
        )

    elapsed = time.time() - start
    log("=" * 100)
    log("完成：400 / 1000 張大股東籌碼強勢榜 / 減少榜 Top20")
    log(f"資料日期：{display_date}")
    log(f"API快取錯誤數：{len(cache_errors)}")
    log(f"PSCNet requests錯誤數：{len(pscnet_errors)}")
    log(f"耗時：{elapsed:.2f} 秒")
    log("=" * 100)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="每週大股東籌碼排行")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--pscnet-check", nargs="+", metavar="CODE", help="少量代號探測，唯讀現有 API 快取")
    modes.add_argument("--tdcc-check", action="store_true", help="檢查集保 HTTPS 入口與資料日期")
    modes.add_argument("--dry-run", action="store_true", help="抓取全市場並驗證資料，唯讀 Google Sheet")
    parser.add_argument("--expected-date", type=date.fromisoformat, help="指定資料基準日 YYYY-MM-DD")
    parser.add_argument("--tdcc-file", type=Path, default=os.getenv("TDCC_SNAPSHOT_FILE") or None,
                        help="使用已下載的集保 CSV（不從網路抓持股資料）")
    args = parser.parse_args()
    expected = args.expected_date.isoformat() if args.expected_date else None
    if args.pscnet_check:
        raise SystemExit(check_pscnet_codes(args.pscnet_check))
    if args.tdcc_check:
        try:
            if args.tdcc_file is None:
                bundled = find_bundled_tdcc_snapshot(Path(__file__).resolve().parent, expected)
                if bundled is None:
                    download_tdcc_snapshot(expected)
            else:
                read_tdcc_snapshot_file(args.tdcc_file, expected)
        except RuntimeError as error:
            if args.tdcc_file is not None:
                log(str(error))
            raise SystemExit(1)
    else:
        push_rank_to_dc(dry_run=args.dry_run, expected_date=expected, tdcc_file=args.tdcc_file)
