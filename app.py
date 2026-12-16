import os
import sys
import json
import uuid
import base64
import gzip
import time
import hashlib
import urllib3
import requests
import binascii
import asyncio
import aiohttp
import threading
import pickle
import random
from io import BytesIO
from datetime import datetime, timezone
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
from google.protobuf import json_format
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder
from google.protobuf.json_format import MessageToJson
from flask import Flask, request, jsonify
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    import orjson
    def _json_loads(s): return orjson.loads(s)
    def _json_dumps(o): return orjson.dumps(o).decode('utf-8')
    JSON_FAST = True
except ImportError:
    def _json_loads(s): return json.loads(s)
    def _json_dumps(o): return json.dumps(o)
    JSON_FAST = False

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)

import MajoRLoGinrEs_pb2
import like_pb2
import like_count_pb2
import uid_generator_pb2

# ============================================================
# INLINED FreeFire.proto DESCRIPTOR
# ============================================================
_ff_sym_db = _symbol_database.Default()
_FF_DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(
    base64.b64decode("Cg5GcmVlRmlyZS5wcm90byJjCghMb2dpblJlcRIPCgdvcGVuX2lkGBYgASgJEhQKDG9wZW5faWRfdHlwZRgXIAEoCRITCgtsb2dpbl90b2tlbhgdIAEoCRIbChNvcmlnbl9wbGF0Zm9ybV90eXBlGGMgASgJIl0KEEJsYWNrbGlzdEluZm9SZXMSHgoKYmFuX3JlYXNvbhgBIAEoDjIKLkJhblJlYXNvbhIXCg9leHBpcmVfZHVyYXRpb24YAiABKA0SEAoIYmFuX3RpbWUYAyABKA0iZgoOTG9naW5RdWV1ZUluZm8SDQoFYWxsb3cYASABKAgSFgoOcXVldWVfcG9zaXRpb24YAiABKA0SFgoObmVlZF93YWl0X3NlY3MYAyABKA0SFQoNcXVldWVfaXNfZnVsbBgEIAEoCCKgAwoITG9naW5SZXMSEgoKYWNjb3VudF9pZBgBIAEoBBITCgtsb2NrX3JlZ2lvbhgCIAEoCRITCgtub3RpX3JlZ2lvbhgDIAEoCRIRCglpcF9yZWdpb24YBCABKAkSGQoRYWdvcmFfZW52aXJvbm1lbnQYBSABKAkSGQoRbmV3X2FjdGl2ZV9yZWdpb24YBiABKAkSGQoRcmVjb21tZW5kX3JlZ2lvbnMYByADKAkSDQoFdG9rZW4YCCABKAkSCwoDdHRsGAkgASgNEhIKCnNlcnZlcl91cmwYCiABKAkSFgoOZW11bGF0b3Jfc2NvcmUYCyABKA0SJAoJYmxhY2tsaXN0GAwgASgLMhEuQmxhY2tsaXN0SW5mb1JlcxIjCgpxdWV1ZV9pbmZvGA0gASgLMg8uTG9naW5RdWV1ZUluZm8SDgoGdHBfdXJsGA4gASgJEhUKDWFwcF9zZXJ2ZXJfaWQYDyABKA0SDwoHYW5vX3VybBgQIAEoCRIPCgdpcF9jaXR5GBEgASgJEhYKDmlwX3N1YmRpdmlzaW9uGBIgASgJKqgBCglCYW5SZWFzb24SFgoSQkFOX1JFQVNPTl9VTktOT1dOEAASGwoXQkFOX1JFQVNPTl9JTl9HQU1FX0FVVE8QARIVChFCQU5fUkVBU09OX1JFRlVORBACEhUKEUJBTl9SRUFTT05fT1RIRVJTEAMSFgoSQkFOX1JFQVNPTl9TS0lOTU9EEAQSIAobQkFOX1JFQVNPTl9JTl9HQU1FX0FVVE9fTkVXEPYHYgZwcm90bzM=")
)
_ff_globals = {}
_builder.BuildMessageAndEnumDescriptors(_FF_DESCRIPTOR, _ff_globals)
_builder.BuildTopDescriptorsAndMessages(_FF_DESCRIPTOR, "FreeFire_pb2", _ff_globals)
FFLoginReq = _ff_globals["LoginReq"]
FFLoginRes = _ff_globals["LoginRes"]

app = Flask(__name__)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ============================================================
# 🔑 API KEY CONFIGURATION (নিজের কী এখানে বসান বা ENV-এ দিন)
# ============================================================
KEY_LIKE1 = os.environ.get("KEY_LIKE1", "ZISAN !")

# ============================================================
# ⚡ SAFE CONCURRENCY & RATE-LIMIT TUNING (Guest Account Safe)
# ============================================================
MAX_CONCURRENT_TOKENS   = 2    # নিরাপদ JWT/MajorLogin কনকারেন্সি (Rate-limit এড়াতে)
MAX_CONCURRENT_LIKES    = 20   # নিরাপদ Like কনকারেন্সি

REQUEST_JITTER_MIN      = 0.08 # স্বাভাবিক মাইক্রো-ডিলে (সেকেন্ড)
REQUEST_JITTER_MAX      = 0.25

TOKEN_TIMEOUT_TOTAL     = 12
TOKEN_MAX_ATTEMPTS      = 3
TOKEN_RETRY_SLEEP       = 0.55
FAILED_TOKEN_COOLDOWN   = 300  # সাময়িক এরর হলে ৫ মিনিট কুলডাউন

OAUTH_TIMEOUT_TOTAL     = 8
LIKE_TIMEOUT_TOTAL      = 6
LIKE_TIMEOUT_CONNECT    = 3

CHECK_BATCH_SIZE        = 5
TOKEN_EXPIRY_HOURS      = 5

# ============================================================
# CONFIG — MajorLogin & Regional Game Servers
# ============================================================
MajorLoginHost  = "loginbp.ppmainecoonghj.com"
MajorLoginPath  = "/MajorLogin"
FreeFireVersion = "OB56"  # Verified working version with current MajorLogin payload

GUEST_OAUTH_PRIMARY  = "https://ffmconnect.live.gop.garenanow.com/oauth/guest/token/grant"
CLIENT_ID            = 100067
CLIENT_SECRET        = "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3"

AES_KEY = base64.b64decode("WWcmdGMlREV1aDYlWmNeOA==")
AES_IV  = base64.b64decode("Nm95WkRyMjJFM3ljaGpNJQ==")

REGIONAL_CLIENTS = {
    "BD":  ["https://clientbp.ppmainecoonghj.com", "https://clientbp.ggblueshark.com"],
    "SG":  ["https://client.sg.freefiremobile.com", "https://clientbp.ppmainecoonghj.com"],
    "IND": ["https://client.ind.freefiremobile.com"],
    "BR":  ["https://client.us.freefiremobile.com"],
    "US":  ["https://client.us.freefiremobile.com"],
    "SAC": ["https://client.us.freefiremobile.com"],
    "NA":  ["https://client.us.freefiremobile.com"],
    "ME":  ["https://clientbp.ggblueshark.com", "https://clientbp.ppmainecoonghj.com"],
    "VN":  ["https://client.vn.freefiremobile.com"],
    "PK":  ["https://client.pk.freefiremobile.com", "https://clientbp.ppmainecoonghj.com"],
    "ID":  ["https://client.id.freefiremobile.com"],
    "RU":  ["https://client.ru.freefiremobile.com"],
    "TH":  ["https://client.th.freefiremobile.com"],
    "TW":  ["https://client.tw.freefiremobile.com"],
    "EU":  ["https://client.eu.freefiremobile.com"],
}

# ============================================================
# DEVICE FINGERPRINT POOL (প্রতিটি গেস্ট অ্যাকাউন্টের জন্য ইউনিক প্রোফাইল)
# ============================================================
DEVICE_PROFILES = [
    ("realme RMX3710", "Dalvik/2.1.0 (Linux; U; Android 13; RMX3710 Build/TP1A.220905.001)"),
    ("Samsung SM-A065F", "Dalvik/2.1.0 (Linux; U; Android 14; SM-A065F Build/UP1A.231005.007)"),
    ("OPPO CPH2095", "Dalvik/2.1.0 (Linux; U; Android 14; CPH2095 Build/RKQ1.211119.001)"),
    ("Xiaomi 2201117TY", "Dalvik/2.1.0 (Linux; U; Android 13; 2201117TY Build/TKQ1.221114.001)"),
    ("vivo V2111", "Dalvik/2.1.0 (Linux; U; Android 12; V2111 Build/SP1A.210812.003)"),
    ("Infinix X6833B", "Dalvik/2.1.0 (Linux; U; Android 13; Infinix X6833B Build/TP1A.220624.014)"),
]

def _get_account_fingerprint(seed_key: str):
    h = hashlib.sha256(f"xenon_fp_{seed_key}".encode()).hexdigest()
    dev_idx = int(h[:4], 16) % len(DEVICE_PROFILES)
    model, user_agent = DEVICE_PROFILES[dev_idx]
    return {"model": model, "user_agent": user_agent}

# ============================================================
# GLOBAL EXECUTORS & SESSIONS
# ============================================================
MAJOR_LOGIN_EXECUTOR = ThreadPoolExecutor(
    max_workers=MAX_CONCURRENT_TOKENS * 2,
    thread_name_prefix="xenon_majorlogin",
)

_major_login_session = requests.Session()
_major_login_session.verify = False
_adapter = HTTPAdapter(
    pool_connections=MAX_CONCURRENT_TOKENS * 2,
    pool_maxsize=MAX_CONCURRENT_TOKENS * 2,
    max_retries=Retry(total=0),
)
_major_login_session.mount("https://", _adapter)
_major_login_session.mount("http://", _adapter)

# ============================================================
# STORAGE / CACHE & BANNED ACCOUNT TRACKING
# ============================================================
_default_storage = "/tmp" if os.environ.get("VERCEL") else os.path.join(BASE_DIR, "data")
STORAGE_DIR = os.environ.get("STORAGE_DIR", _default_storage)
os.makedirs(STORAGE_DIR, exist_ok=True)

# TOKEN_CACHE[uid] = {"token": str, "expires_at": datetime, "version": str, "server_url": str, "lock_region": str}
TOKEN_CACHE = {}
FAILED_TOKENS = {}
BANNED_ACCOUNTS = {}
ACCOUNT_DIAGNOSTICS = {}
TOKEN_LOCK = threading.Lock()

tracker = defaultdict(lambda: [0, 0])
liked_cache = defaultdict(set)
TRACKER_LOCK = threading.Lock()
ACTIVE_TARGET_LOCKS = defaultdict(threading.Lock)

def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

def mark_account_banned(uid: str, reason: str, server: str = "BD", ban_code: int = 0):
    with TOKEN_LOCK:
        BANNED_ACCOUNTS[uid] = {
            "uid": uid,
            "reason": reason,
            "server": server,
            "ban_code": ban_code,
            "detected_at": _now_iso()
        }
        TOKEN_CACHE.pop(uid, None)
        FAILED_TOKENS.pop(uid, None)
        ACCOUNT_DIAGNOSTICS[uid] = {
            "status": "BANNED",
            "detail": reason,
            "updated_at": _now_iso()
        }
    print(f"🚫 [XENON BAN-CHECKER] Account {uid} ({server}) marked BANNED: {reason}")

def record_account_diag(uid: str, status: str, detail: str):
    with TOKEN_LOCK:
        ACCOUNT_DIAGNOSTICS[uid] = {
            "status": status,
            "detail": detail,
            "updated_at": _now_iso()
        }

def save_data():
    try:
        os.makedirs(STORAGE_DIR, exist_ok=True)
        with TRACKER_LOCK:
            with open(f'{STORAGE_DIR}/tracker_data.pkl', 'wb') as f:
                pickle.dump(dict(tracker), f)
            with open(f'{STORAGE_DIR}/liked_cache.pkl', 'wb') as f:
                pickle.dump({k: list(v) for k, v in liked_cache.items()}, f)
        with TOKEN_LOCK:
            with open(f'{STORAGE_DIR}/token_cache.pkl', 'wb') as f:
                pickle.dump(dict(TOKEN_CACHE), f)
            with open(f'{STORAGE_DIR}/failed_tokens.pkl', 'wb') as f:
                pickle.dump(dict(FAILED_TOKENS), f)
            with open(f'{STORAGE_DIR}/banned_accounts.json', 'w', encoding='utf-8') as f:
                json.dump(BANNED_ACCOUNTS, f, indent=2)
    except Exception as e:
        print(f"[XENON] Warning saving cache: {e}")

def load_data():
    global tracker, liked_cache, TOKEN_CACHE, FAILED_TOKENS, BANNED_ACCOUNTS
    try:
        os.makedirs(STORAGE_DIR, exist_ok=True)
        if os.path.exists(f'{STORAGE_DIR}/tracker_data.pkl'):
            with open(f'{STORAGE_DIR}/tracker_data.pkl', 'rb') as f:
                tracker.update(pickle.load(f))
        if os.path.exists(f'{STORAGE_DIR}/liked_cache.pkl'):
            with open(f'{STORAGE_DIR}/liked_cache.pkl', 'rb') as f:
                for k, v in pickle.load(f).items():
                    liked_cache[k] = set(v)
        if os.path.exists(f'{STORAGE_DIR}/token_cache.pkl'):
            with open(f'{STORAGE_DIR}/token_cache.pkl', 'rb') as f:
                TOKEN_CACHE.update(pickle.load(f))
        if os.path.exists(f'{STORAGE_DIR}/failed_tokens.pkl'):
            with open(f'{STORAGE_DIR}/failed_tokens.pkl', 'rb') as f:
                FAILED_TOKENS.update(pickle.load(f))
        if os.path.exists(f'{STORAGE_DIR}/banned_accounts.json'):
            with open(f'{STORAGE_DIR}/banned_accounts.json', 'r', encoding='utf-8') as f:
                BANNED_ACCOUNTS.update(json.load(f))
        print(f"✅ [XENON] Loaded {len(TOKEN_CACHE)} active tokens | {len(BANNED_ACCOUNTS)} banned accounts isolated")
    except Exception as e:
        print(f"[XENON] Error loading cache: {e}")

# ============================================================
# LOAD ACCOUNTS (TXT format: uid:password, skipping banned)
# ============================================================
def load_accounts(server_name, include_banned=False):
    try:
        filename = "account_ind.txt" if server_name in {"IND", "BR", "US", "SAC", "NA"} else "account_bd.txt"
        filepath = os.path.join(BASE_DIR, filename)

        if not os.path.exists(filepath):
            print(f"⚠️ [XENON] Account file not found: {filename}")
            return []

        accounts = []
        seen_uids = set()
        skipped_banned = 0

        with TOKEN_LOCK:
            banned_set = set(BANNED_ACCOUNTS.keys())

        with open(filepath, "r", encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                if ':' in line:
                    parts = line.split(':', 1)
                    uid, password = parts[0].strip(), parts[1].strip()
                    if uid and password and uid.isdigit() and uid not in seen_uids:
                        seen_uids.add(uid)
                        if not include_banned and uid in banned_set:
                            skipped_banned += 1
                            continue
                        accounts.append({"uid": uid, "password": password})

        print(f"[XENON] Loaded {len(accounts)} active accounts from {filename} (skipped {skipped_banned} banned)")
        return accounts
    except Exception as e:
        print(f"[XENON] Error loading accounts: {e}")
        return []

# ============================================================
# CRYPTO & DYNAMIC PROTOBUF PARSER
# ============================================================
def aes_cbc_encrypt_bytes(plaintext: bytes) -> bytes:
    cipher = AES.new(AES_KEY, AES.MODE_CBC, AES_IV)
    return cipher.encrypt(pad(plaintext, AES.block_size))

def _try_parse_ff_login_res(data: bytes):
    try:
        msg = FFLoginRes()
        msg.ParseFromString(data)
        if msg.account_id and msg.account_id > 0:
            return json_format.MessageToDict(msg, preserving_proto_field_name=True)
    except Exception:
        pass
    return None

def _try_parse_major_login_res(data: bytes):
    try:
        m = MajoRLoGinrEs_pb2.MajorLoginRes()
        m.ParseFromString(data)
        if m.account_id > 0 or m.token or m.blacklist.ban_reason > 0 or m.blacklist.expire_duration > 0:
            return {
                "account_id": m.account_id,
                "lock_region": m.lock_region,
                "noti_region": m.noti_region,
                "token": m.token,
                "server_url": m.server_url,
                "blacklist": {
                    "ban_reason": m.blacklist.ban_reason,
                    "expire_duration": m.blacklist.expire_duration,
                    "ban_time": m.blacklist.ban_time,
                } if (m.blacklist.ban_reason > 0 or m.blacklist.expire_duration > 0) else {}
            }
    except Exception:
        pass
    return None

def extract_login_res_dynamic(raw: bytes) -> dict:
    for parser in (_try_parse_ff_login_res, _try_parse_major_login_res):
        parsed = parser(raw)
        if parsed:
            return parsed

    idx = 0
    while True:
        idx = raw.find(b"\x08", idx)
        if idx == -1:
            break
        for parser in (_try_parse_ff_login_res, _try_parse_major_login_res):
            parsed = parser(raw[idx:])
            if parsed:
                return parsed
        idx += 1

    jwt_marker = raw.find(b"eyJhbGciOiJIUzI1NiIs")
    if jwt_marker != -1:
        for i in range(jwt_marker - 1, max(jwt_marker - 300, -1), -1):
            if raw[i] == 0x42:
                for parser in (_try_parse_ff_login_res, _try_parse_major_login_res):
                    parsed = parser(raw[i:])
                    if parsed:
                        return parsed
                break
        end_idx = jwt_marker
        while end_idx < len(raw) and (33 <= raw[end_idx] <= 126):
            end_idx += 1
        candidate_jwt = raw[jwt_marker:end_idx].decode("ascii", errors="ignore")
        if candidate_jwt.count(".") == 2:
            return {"token": candidate_jwt, "account_id": 0}

    return {}

def decode_jwt(token: str) -> dict:
    try:
        if not token or not isinstance(token, str):
            return {}
        parts = token.split(".")
        if len(parts) != 3:
            return {}
        payload_b64 = parts[1] + "=" * (-len(parts[1]) % 4)
        raw = base64.urlsafe_b64decode(payload_b64)
        return _json_loads(raw.decode("utf-8"))
    except Exception:
        return {}

def build_clean_login_req_payload(access_token: str, open_id: str) -> bytes:
    req_msg = FFLoginReq()
    req_msg.open_id = str(open_id)
    req_msg.open_id_type = "4"
    req_msg.login_token = str(access_token)
    req_msg.orign_platform_type = "4"
    return aes_cbc_encrypt_bytes(req_msg.SerializeToString())

# ============================================================
# MAJOR LOGIN — Direct JWT + Ban Detection (OB55 Primary, OB56 Fallback)
# ============================================================
async def _async_oauth(session, uid, password, server="BD"):
    form_payload = {
        "uid": str(uid),
        "password": str(password),
        "response_type": "token",
        "client_type": "2",
        "client_secret": CLIENT_SECRET,
        "client_id": str(CLIENT_ID),
    }
    form_headers = {
        "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "Connection": "Keep-Alive",
        "Accept-Encoding": "gzip",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    try:
        async with session.post(
            GUEST_OAUTH_PRIMARY, data=form_payload, headers=form_headers,
            timeout=aiohttp.ClientTimeout(total=OAUTH_TIMEOUT_TOTAL, connect=3)
        ) as r:
            text_body = await r.text()
            if r.status == 200:
                j = _json_loads(text_body)
                if j.get("access_token") and j.get("open_id"):
                    return j.get("access_token"), j.get("open_id"), "ok", False
                code = j.get("code")
                if code == 0 and isinstance(j.get("data"), dict):
                    d = j["data"]
                    if d.get("access_token") and d.get("open_id"):
                        return d.get("access_token"), d.get("open_id"), "ok", False
                err_msg = j.get("msg") or j.get("error") or f"code_{code}"
                is_perm_bad = str(code) in {"1002", "1004", "1005", "1006", "2001", "2003"} or "auth_error" in str(err_msg).lower() or "ban" in str(err_msg).lower()
                return None, None, f"oauth_code_{code}:{err_msg}", is_perm_bad
            else:
                is_perm_bad = (r.status == 400 and ("1002" in text_body or "auth_error" in text_body))
                return None, None, f"oauth_http_{r.status}", is_perm_bad
    except asyncio.TimeoutError:
        return None, None, "oauth_timeout", False
    except Exception as e:
        return None, None, f"oauth_err:{e}", False

def _sync_major_login(access_token, open_id, uid_seed=None):
    """Uses verified OB55 LoginReq first (fast, zero 500 error), with OB56 fallback"""
    encrypted_body = build_clean_login_req_payload(access_token, open_id)
    last_err = "unknown"

    for rel_ver, play_ver in [("OB55", "1.132.1"), ("OB56", "1.132.4")]:
        try:
            headers = {
                "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
                "Accept": "*/*",
                "Accept-Encoding": "deflate, gzip",
                "X-Ga-Sv": "1789534056",
                "Authorization": "Bearer",
                "X-Ga": "v1 1",
                "Releaseversion": rel_ver,
                "Content-Type": "application/x-www-form-urlencoded",
                "X-Unity-Version": "2018.4.12f1",
                "PlAy_VeR": play_ver,
                "Ob_VeR": rel_ver,
            }
            r = _major_login_session.post(
                f"https://{MajorLoginHost}{MajorLoginPath}",
                data=encrypted_body,
                headers=headers,
                timeout=TOKEN_TIMEOUT_TOTAL,
            )
            raw = r.content
            if r.headers.get("Content-Encoding") == "gzip" and raw[:2] == b"\x1f\x8b":
                with gzip.GzipFile(fileobj=BytesIO(raw)) as f:
                    raw = f.read()

            if r.status_code in (200, 201) and raw:
                return raw, rel_ver, None

            last_err = f"major_http_{r.status_code}_{rel_ver}"
        except Exception as e:
            last_err = f"major_err_{rel_ver}:{e}"

    return None, None, last_err

async def generate_jwt_token(session, uid, password, server="BD"):
    loop = asyncio.get_running_loop()
    last_reason = "unknown"

    for attempt in range(TOKEN_MAX_ATTEMPTS):
        at, oid, oauth_status, is_perm_bad = await _async_oauth(session, uid, password, server=server)
        if not at or not oid:
            last_reason = oauth_status
            if is_perm_bad:
                mark_account_banned(uid, f"Invalid/Blocked Guest Account ({oauth_status})", server=server)
                return None, f"BANNED: {oauth_status}"
            if attempt < TOKEN_MAX_ATTEMPTS - 1:
                await asyncio.sleep(TOKEN_RETRY_SLEEP * (attempt + 1))
            continue

        raw, used_ver, err = await loop.run_in_executor(
            MAJOR_LOGIN_EXECUTOR, _sync_major_login, at, oid, uid
        )
        if not raw:
            last_reason = err or "empty_major_response"
            if attempt < TOKEN_MAX_ATTEMPTS - 1:
                await asyncio.sleep(TOKEN_RETRY_SLEEP * (attempt + 1))
            continue

        msg = extract_login_res_dynamic(raw)
        if not msg:
            last_reason = f"parse_failed_{used_ver} (len={len(raw)})"
            if attempt < TOKEN_MAX_ATTEMPTS - 1:
                await asyncio.sleep(TOKEN_RETRY_SLEEP * (attempt + 1))
            continue

        bl = msg.get("blacklist") or {}
        ban_reason = bl.get("ban_reason")
        expire_dur = bl.get("expire_duration", 0)
        if ban_reason and str(ban_reason) not in {"0", "BAN_REASON_UNKNOWN"}:
            ban_msg = f"MajorLogin Blacklist (reason={ban_reason}, duration={expire_dur}s)"
            mark_account_banned(uid, ban_msg, server=server)
            return None, f"BANNED: {ban_msg}"

        token = msg.get("token", "")
        if not token:
            last_reason = f"no_jwt_token_in_res_{used_ver}"
            if attempt < TOKEN_MAX_ATTEMPTS - 1:
                await asyncio.sleep(TOKEN_RETRY_SLEEP * (attempt + 1))
            continue

        server_url = msg.get("server_url") or msg.get("serverUrl") or ""
        lock_region = msg.get("lock_region") or msg.get("lockRegion") or msg.get("noti_region") or msg.get("notiRegion") or server

        try:
            payload = decode_jwt(token)
            exp = payload.get("exp", int(time.time()) + (TOKEN_EXPIRY_HOURS * 3600))
            if not lock_region and payload.get("lock_region"):
                lock_region = payload["lock_region"]
        except Exception:
            exp = int(time.time()) + (TOKEN_EXPIRY_HOURS * 3600)

        expires_at = datetime.fromtimestamp(exp, tz=timezone.utc)
        with TOKEN_LOCK:
            TOKEN_CACHE[uid] = {
                "token": token,
                "expires_at": expires_at,
                "version": used_ver,
                "server_url": server_url,
                "lock_region": str(lock_region).upper()
            }
            FAILED_TOKENS.pop(uid, None)
        record_account_diag(uid, "ACTIVE", f"JWT valid ({used_ver}, region={lock_region}, srv={server_url or 'default'})")
        print(f"✅ [XENON JWT] UID {uid}: Token ready ({used_ver} | region={lock_region} | srv={server_url})")
        return token, "ACTIVE"

    with TOKEN_LOCK:
        FAILED_TOKENS[uid] = {'timestamp': time.time(), 'reason': last_reason}
    record_account_diag(uid, "FAILED", last_reason)
    return None, last_reason

# ============================================================
# ⚡ SAFE TWO-PHASE BATCH JWT GENERATION (With Retry for All Accounts)
# ============================================================
async def generate_tokens_batch(accounts, server="BD", ignore_cooldown=False):
    if not accounts:
        return {}

    now_ts = time.time()
    eligible_accounts = []
    with TOKEN_LOCK:
        for acc in accounts:
            if acc['uid'] in BANNED_ACCOUNTS:
                continue
            if not ignore_cooldown:
                fail_info = FAILED_TOKENS.get(acc['uid'])
                if fail_info and (now_ts - fail_info.get('timestamp', 0)) < FAILED_TOKEN_COOLDOWN:
                    continue
            eligible_accounts.append(acc)

    if not eligible_accounts:
        print("⚠️ [XENON] No eligible accounts outside cooldown/ban list.")
        return {}

    total = len(eligible_accounts)
    print(f"🔥 [XENON] {total} accounts → Safe 2-phase JWT gen (OAuth + MajorLogin + BanCheck)")

    oauth_results = {}
    sem_oauth = asyncio.Semaphore(MAX_CONCURRENT_TOKENS)

    connector_oauth = aiohttp.TCPConnector(
        limit=MAX_CONCURRENT_TOKENS * 2,
        limit_per_host=MAX_CONCURRENT_TOKENS * 2,
        ttl_dns_cache=1800,
        enable_cleanup_closed=True,
        force_close=False,
        keepalive_timeout=60,
    )

    start = time.time()

    async with aiohttp.ClientSession(connector=connector_oauth) as session:
        async def do_oauth(acc):
            async with sem_oauth:
                await asyncio.sleep(random.uniform(REQUEST_JITTER_MIN, REQUEST_JITTER_MAX))
                at, oid, status_msg, is_perm_bad = await _async_oauth(session, acc['uid'], acc['password'], server=server)
                if at and oid:
                    oauth_results[acc['uid']] = (at, oid)
                elif is_perm_bad:
                    mark_account_banned(acc['uid'], f"Invalid/Blocked ({status_msg})", server=server)
                else:
                    record_account_diag(acc['uid'], "OAUTH_FAIL", status_msg)
                return (acc['uid'], at, oid, is_perm_bad)

        tasks = [asyncio.create_task(do_oauth(acc)) for acc in eligible_accounts]
        failed_oauth_uids = []
        for fut in asyncio.as_completed(tasks):
            try:
                uid, at, oid, is_perm_bad = await fut
                if not (at and oid) and not is_perm_bad:
                    failed_oauth_uids.append(uid)
            except Exception:
                pass

        if failed_oauth_uids:
            uid_to_acc = {acc['uid']: acc for acc in eligible_accounts}
            retry_tasks = [
                asyncio.create_task(do_oauth(uid_to_acc[uid]))
                for uid in failed_oauth_uids if uid in uid_to_acc
            ]
            for fut in asyncio.as_completed(retry_tasks):
                try:
                    await fut
                except Exception:
                    pass

    if not oauth_results:
        print("❌ [XENON] No OAuth success across batch")
        return {}

    tokens = {}
    sem_major = asyncio.Semaphore(MAX_CONCURRENT_TOKENS)
    loop = asyncio.get_running_loop()

    async def do_major(uid, at, oid):
        async with sem_major:
            last_err = "major_login_failed"
            for attempt in range(TOKEN_MAX_ATTEMPTS):
                try:
                    await asyncio.sleep(random.uniform(REQUEST_JITTER_MIN, REQUEST_JITTER_MAX) * (attempt + 1))
                    raw, used_ver, err = await loop.run_in_executor(
                        MAJOR_LOGIN_EXECUTOR, _sync_major_login, at, oid, uid
                    )
                    if raw:
                        msg = extract_login_res_dynamic(raw)
                        if msg:
                            bl = msg.get("blacklist") or {}
                            ban_reason = bl.get("ban_reason")
                            expire_dur = bl.get("expire_duration", 0)
                            if ban_reason and str(ban_reason) not in {"0", "BAN_REASON_UNKNOWN"}:
                                ban_msg = f"MajorLogin Blacklist (reason={ban_reason}, duration={expire_dur}s)"
                                mark_account_banned(uid, ban_msg, server=server)
                                return False
                            token = msg.get("token", "")
                            if token:
                                server_url = msg.get("server_url") or msg.get("serverUrl") or ""
                                lock_region = msg.get("lock_region") or msg.get("lockRegion") or msg.get("noti_region") or msg.get("notiRegion") or server
                                try:
                                    payload = decode_jwt(token)
                                    exp = payload.get("exp", int(time.time()) + (TOKEN_EXPIRY_HOURS * 3600))
                                    if not lock_region and payload.get("lock_region"):
                                        lock_region = payload["lock_region"]
                                except Exception:
                                    exp = int(time.time()) + (TOKEN_EXPIRY_HOURS * 3600)

                                expires_at = datetime.fromtimestamp(exp, tz=timezone.utc)
                                with TOKEN_LOCK:
                                    TOKEN_CACHE[uid] = {
                                        "token": token,
                                        "expires_at": expires_at,
                                        "version": used_ver,
                                        "server_url": server_url,
                                        "lock_region": str(lock_region).upper()
                                    }
                                    FAILED_TOKENS.pop(uid, None)
                                record_account_diag(uid, "ACTIVE", f"JWT valid ({used_ver}, region={lock_region})")
                                tokens[uid] = token
                                return True
                    last_err = err or f"parse_failed_{used_ver}"
                except Exception as e:
                    last_err = str(e)

            with TOKEN_LOCK:
                FAILED_TOKENS[uid] = {'timestamp': time.time(), 'reason': last_err}
            record_account_diag(uid, "FAILED", last_err)
            return False

    major_tasks = [
        asyncio.create_task(do_major(uid, at, oid))
        for uid, (at, oid) in oauth_results.items()
    ]
    for fut in asyncio.as_completed(major_tasks):
        try:
            await fut
        except Exception:
            pass

    total_elapsed = round(time.time() - start, 2)
    print(f"🎉 [XENON] Generated {len(tokens)}/{total} JWT tokens in {total_elapsed}s")
    return tokens

# ============================================================
# SERVER URL RESOLVER (Uses MajorLogin server_url + Regional Fallbacks)
# ============================================================
def _get_candidate_base_urls(server_name: str, token_meta: dict = None):
    urls = []
    if token_meta:
        srv = (token_meta.get("server_url") or "").strip().rstrip("/")
        if srv and srv.startswith("http"):
            urls.append(srv)
        t_reg = (token_meta.get("lock_region") or "").strip().upper()
        if t_reg in REGIONAL_CLIENTS:
            for u in REGIONAL_CLIENTS[t_reg]:
                if u not in urls:
                    urls.append(u)

    s_upper = (server_name or "BD").strip().upper()
    if s_upper in REGIONAL_CLIENTS:
        for u in REGIONAL_CLIENTS[s_upper]:
            if u not in urls:
                urls.append(u)

    for fallback in ("https://clientbp.ppmainecoonghj.com", "https://clientbp.ggblueshark.com"):
        if fallback not in urls:
            urls.append(fallback)
    return urls

# ============================================================
# AES / PROTOBUF PAYLOAD BUILDERS (GetPlayerPersonalShow & LikeProfile)
# ============================================================
def encrypt_message(plaintext: bytes) -> str:
    cipher = AES.new(AES_KEY, AES.MODE_CBC, AES_IV)
    padded = pad(plaintext, AES.block_size)
    return binascii.hexlify(cipher.encrypt(padded)).decode('utf-8')

def enc_uid_payload(uid, mode: int = 1) -> str:
    message = uid_generator_pb2.uid_generator()
    message.krishna_ = int(uid)
    message.teamXdarks = mode
    return encrypt_message(message.SerializeToString())

def enc_like_proto_payload(uid, region: str = "BD") -> str:
    msg = like_pb2.like()
    msg.uid = int(uid)
    msg.region = str(region)
    return encrypt_message(msg.SerializeToString())

def decode_protobuf(binary):
    try:
        items = like_count_pb2.Info()
        items.ParseFromString(binary)
        return items
    except Exception:
        return None

def get_player_info(uid: str, server_name: str, token_meta: dict):
    """Fetches player info using exact matching ReleaseVersion + server_url fallback"""
    token = token_meta["token"]
    rel_ver = token_meta.get("version") or FreeFireVersion
    base_urls = _get_candidate_base_urls(server_name, token_meta)

    # Try standard mode=1 and jwt_info_gen mode=7 payloads
    encrypted_variants = [enc_uid_payload(uid, 1), enc_uid_payload(uid, 7)]

    for base_url in base_urls:
        url = f"{base_url}/GetPlayerPersonalShow"
        for enc_hex in encrypted_variants:
            headers = {
                'User-Agent': "Dalvik/2.1.0 (Linux; U; Android 14; CPH2095 Build/RKQ1.211119.001)",
                'Authorization': f"Bearer {token}",
                'Content-Type': "application/x-www-form-urlencoded",
                'X-Unity-Version': "2018.4.11f1",
                'X-GA': "v1 1",
                'ReleaseVersion': rel_ver,
            }
            try:
                r = requests.post(url, data=bytes.fromhex(enc_hex), headers=headers, verify=False, timeout=8)
                if r.status_code == 200 and len(r.content) > 10:
                    parsed = decode_protobuf(r.content)
                    if parsed and parsed.AccountInfo.UID > 0:
                        return parsed, base_url, enc_hex
                else:
                    print(f"⚠️ [XENON GetPlayerInfo] {url} ({rel_ver}) -> HTTP {r.status_code}, len={len(r.content)}")
            except Exception as e:
                print(f"⚠️ [XENON GetPlayerInfo] {url} exception: {e}")

    return None, None, None

# ============================================================
# SAFE LIKE SENDING (Matching Token Version + Resolved Base URL)
# ============================================================
async def send_like(session, encrypted_like_hex, token_meta, target_url, uid_seed):
    try:
        fp = _get_account_fingerprint(uid_seed)
        edata = bytes.fromhex(encrypted_like_hex)
        rel_ver = token_meta.get("version") or FreeFireVersion
        headers = {
            'User-Agent': fp["user_agent"],
            'Authorization': f"Bearer {token_meta['token']}",
            'Content-Type': "application/x-www-form-urlencoded",
            'X-Unity-Version': "2018.4.11f1",
            'X-GA': "v1 1",
            'ReleaseVersion': rel_ver,
        }
        async with session.post(
            target_url, data=edata, headers=headers,
            timeout=aiohttp.ClientTimeout(total=LIKE_TIMEOUT_TOTAL, connect=LIKE_TIMEOUT_CONNECT)
        ) as response:
            body = await response.read()
            if response.status != 200:
                print(f"⚠️ [XENON LikeProfile] UID {uid_seed} ({rel_ver}) -> HTTP {response.status}, len={len(body)}")
            return response.status
    except Exception as e:
        print(f"⚠️ [XENON LikeProfile] UID {uid_seed} exception: {e}")
        return 500

async def send_likes_batch(target_uid, encrypted_like_hex, accounts_with_meta, default_like_url, server="BD"):
    if not accounts_with_meta:
        return 0, 0
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_LIKES)
    successful = 0
    failed = 0
    connector = aiohttp.TCPConnector(
        limit=MAX_CONCURRENT_LIKES * 2,
        limit_per_host=MAX_CONCURRENT_LIKES * 2,
        ttl_dns_cache=1800,
        enable_cleanup_closed=True,
        force_close=False,
        keepalive_timeout=60,
        use_dns_cache=True,
    )
    async with aiohttp.ClientSession(connector=connector) as session:
        async def send_one(acc, meta):
            nonlocal successful, failed
            await asyncio.sleep(random.uniform(REQUEST_JITTER_MIN, REQUEST_JITTER_MAX))
            acc_srv = (meta.get("server_url") or "").strip().rstrip("/")
            like_url = f"{acc_srv}/LikeProfile" if acc_srv.startswith("http") else default_like_url

            status = await send_like(session, encrypted_like_hex, meta, like_url, acc['uid'])
            if status != 200 and like_url != default_like_url:
                status = await send_like(session, encrypted_like_hex, meta, default_like_url, acc['uid'])

            if status == 200:
                with TRACKER_LOCK:
                    liked_cache[target_uid].add(acc['uid'])
                successful += 1
            else:
                if status == 403:
                    mark_account_banned(acc['uid'], "LikeProfile returned HTTP 403 (Forbidden/Banned)", server=server, ban_code=403)
                elif status == 401:
                    with TOKEN_LOCK:
                        TOKEN_CACHE.pop(acc['uid'], None)
                failed += 1

        async def limited(acc, meta):
            async with semaphore:
                await send_one(acc, meta)

        tasks = [asyncio.create_task(limited(acc, meta)) for acc, meta in accounts_with_meta]
        for fut in asyncio.as_completed(tasks):
            try:
                await fut
            except Exception:
                pass
    return successful, failed

async def send_all_likes(target_uid, server_name, default_like_url, accounts, encrypted_like_hex):
    if not accounts:
        return {'success': 0, 'failed': 0, 'total': 0, 'already_liked': 0}

    with TRACKER_LOCK:
        already_liked = set(liked_cache.get(target_uid, set()))
        fresh = [acc for acc in accounts if acc['uid'] not in already_liked]

    print(f"[XENON] Total: {len(accounts)} | Fresh: {len(fresh)} | Already liked: {len(already_liked)}")
    if not fresh:
        return {
            'success': 0, 'failed': 0, 'total': len(accounts),
            'already_liked': len(already_liked), 'fresh_used': 0
        }

    random.shuffle(fresh)
    need_tokens = []
    have_tokens = []
    now_utc = datetime.now(timezone.utc)
    with TOKEN_LOCK:
        for acc in fresh:
            if acc['uid'] in BANNED_ACCOUNTS:
                continue
            if acc['uid'] in TOKEN_CACHE:
                cached = TOKEN_CACHE[acc['uid']]
                if (cached["expires_at"] - now_utc).total_seconds() > 60:
                    have_tokens.append((acc, dict(cached)))
                    continue
            need_tokens.append(acc)

    if need_tokens:
        await generate_tokens_batch(need_tokens, server=server_name)
        save_data()

    all_ready = []
    with TOKEN_LOCK:
        for acc in fresh:
            if acc['uid'] in TOKEN_CACHE:
                cached = TOKEN_CACHE[acc['uid']]
                if (cached["expires_at"] - now_utc).total_seconds() > 60:
                    all_ready.append((acc, dict(cached)))

    if not all_ready:
        return {'success': 0, 'failed': len(fresh), 'total': len(accounts)}

    start = time.time()
    successful, failed = await send_likes_batch(target_uid, encrypted_like_hex, all_ready, default_like_url, server=server_name)
    print(f"✅ [XENON] Likes sent: {successful} ok, {failed} failed in {round(time.time()-start, 2)}s")

    save_data()
    return {
        'success': successful, 'failed': failed, 'total': len(accounts),
        'already_liked': len(already_liked), 'fresh_used': len(all_ready)
    }

def get_valid_token_meta_sync(uid):
    with TOKEN_LOCK:
        if uid in BANNED_ACCOUNTS:
            return None
        if uid in TOKEN_CACHE:
            cached = TOKEN_CACHE[uid]
            if (cached["expires_at"] - datetime.now(timezone.utc)).total_seconds() > 60:
                return dict(cached)
    return None

# ============================================================
# HELPER: Find at least 1 valid check_token across ALL accounts
# ============================================================
async def acquire_any_valid_token_meta(accounts, server_name):
    connector = aiohttp.TCPConnector(limit=CHECK_BATCH_SIZE * 2, ttl_dns_cache=1800)
    async with aiohttp.ClientSession(connector=connector) as sess:
        for i in range(0, len(accounts), CHECK_BATCH_SIZE):
            batch = accounts[i:i + CHECK_BATCH_SIZE]
            tasks = [
                asyncio.create_task(generate_jwt_token(sess, a['uid'], a['password'], server=server_name))
                for a in batch
            ]
            try:
                for fut in asyncio.as_completed(tasks):
                    try:
                        tok, _ = await fut
                        if tok:
                            for t in tasks:
                                if not t.done():
                                    t.cancel()
                            for a in batch:
                                meta = get_valid_token_meta_sync(a['uid'])
                                if meta:
                                    return meta
                    except Exception:
                        pass
            finally:
                for t in tasks:
                    if not t.done():
                        t.cancel()
    return None

# ============================================================
# MAIN LIKE REQUEST HANDLER
# ============================================================
def process_like_request(uid, server_name, client_ip, api_key=None):
    if not KEY_LIKE1 or KEY_LIKE1 == "SET_YOUR_XENON_KEY":
        return jsonify({"error": "API Key is not configured on server. Set KEY_LIKE1 first.", "powered_by": "XENON"}), 503

    if api_key != KEY_LIKE1:
        return jsonify({"error": "Invalid API Key", "powered_by": "XENON"}), 403

    if not uid or not uid.isdigit() or not server_name:
        return jsonify({"error": "Valid numeric UID and server_name required", "powered_by": "XENON"}), 400

    valid_servers = ["IND", "BR", "US", "SAC", "NA", "BD", "RU", "ME", "ID", "SG", "PK", "VN", "TH", "TW", "EU"]
    if server_name not in valid_servers:
        return jsonify({"error": f"Invalid server. Use: {valid_servers}", "powered_by": "XENON"}), 400

    with ACTIVE_TARGET_LOCKS[uid]:
        accounts = load_accounts(server_name)
        if not accounts:
            return jsonify({
                "error": f"No active accounts available for {server_name}. Check /check-accounts or /banned-accounts.",
                "powered_by": "XENON"
            }), 500

        check_meta = None
        for account in accounts:
            meta = get_valid_token_meta_sync(account['uid'])
            if meta:
                check_meta = meta
                break

        if not check_meta:
            check_meta = asyncio.run(acquire_any_valid_token_meta(accounts, server_name))
            save_data()

        if not check_meta:
            with TOKEN_LOCK:
                sample_errors = dict(list(ACCOUNT_DIAGNOSTICS.items())[:5])
            return jsonify({
                "error": "Token generation failed across all accounts.",
                "diagnostics_sample": sample_errors,
                "tip": "Call /check-accounts?server_name=BD&key=YOUR_KEY for full account-by-account report.",
                "powered_by": "XENON"
            }), 500

        before, resolved_base_url, working_enc_uid = get_player_info(uid, server_name, check_meta)
        if before is None:
            return jsonify({
                "error": "Invalid UID or server (GetPlayerPersonalShow failed)",
                "checked_server": server_name,
                "token_version": check_meta.get("version"),
                "token_server_url": check_meta.get("server_url"),
                "powered_by": "XENON"
            }), 200

        try:
            before_data = _json_loads(MessageToJson(before))
            before_like = int(before_data['AccountInfo'].get('Likes', 0))
            player_region = str(before_data['AccountInfo'].get('Region') or server_name)
        except Exception:
            return jsonify({"error": "Data parsing failed", "powered_by": "XENON"}), 200

        default_like_url = f"{resolved_base_url}/LikeProfile"
        # Use standard enc_uid_payload (or like_pb2 if needed)
        like_payload_hex = enc_uid_payload(uid, 1)

        like_stats = asyncio.run(send_all_likes(uid, server_name, default_like_url, accounts, like_payload_hex))

        # If 0 likes succeeded with uid_generator payload, try like_pb2 payload automatically
        if like_stats.get("success", 0) == 0 and like_stats.get("fresh_used", 0) > 0:
            print("🔄 [XENON] Retrying LikeProfile with like_pb2 payload...")
            with TRACKER_LOCK:
                # Ensure none were falsely marked
                pass
            alt_like_hex = enc_like_proto_payload(uid, player_region)
            like_stats = asyncio.run(send_all_likes(uid, server_name, default_like_url, accounts, alt_like_hex))

        after, _, _ = get_player_info(uid, server_name, check_meta)
        if after is None:
            return jsonify({"error": "Could not verify likes.", "powered_by": "XENON"}), 200

        try:
            after_data = _json_loads(MessageToJson(after))
            after_like = int(after_data['AccountInfo']['Likes'])
            player_id = int(after_data['AccountInfo']['UID'])
            player_name = str(after_data['AccountInfo']['PlayerNickname'])
            like_given = max(0, after_like - before_like)

            if like_given > 0:
                with TRACKER_LOCK:
                    tracker[client_ip][0] += 1
            save_data()

            return jsonify({
                "success": True,
                "powered_by": "XENON",
                "version": check_meta.get("version", FreeFireVersion),
                "LikesGivenByAPI": like_given,
                "LikesafterCommand": after_like,
                "LikesbeforeCommand": before_like,
                "PlayerNickname": player_name,
                "UID": player_id,
                "accounts_used": like_stats.get("fresh_used", 0),
                "requests_ok": like_stats.get("success", 0),
                "status": 1 if like_given > 0 else 2
            })
        except Exception as e:
            return jsonify({"error": str(e), "status": 0, "powered_by": "XENON"}), 500

# ============================================================
# ENDPOINTS (Like + Banned Account Checker + Diagnostics)
# ============================================================
def _verify_key():
    if not KEY_LIKE1 or KEY_LIKE1 == "SET_YOUR_XENON_KEY":
        return jsonify({"error": "API Key is not configured on server. Set KEY_LIKE1 first.", "powered_by": "XENON"}), 503
    if request.args.get("key") != KEY_LIKE1:
        return jsonify({"error": "Invalid API Key", "powered_by": "XENON"}), 403
    return None

@app.route('/', methods=['GET'])
def index():
    return jsonify({
        "service": "XENON LIKE API",
        "version": FreeFireVersion,
        "status": "online",
        "endpoints": {
            "like": "/like?uid=<UID>&server_name=BD&key=<YOUR_KEY>",
            "check_accounts": "/check-accounts?server_name=BD&key=<YOUR_KEY>",
            "banned_accounts": "/banned-accounts?key=<YOUR_KEY>",
            "token_status": "/token-status?key=<YOUR_KEY>",
            "health": "/health"
        }
    })

@app.route('/health', methods=['GET'])
def health():
    with TOKEN_LOCK:
        active_tokens = len(TOKEN_CACHE)
        cooldown_accounts = len(FAILED_TOKENS)
        banned_count = len(BANNED_ACCOUNTS)
    return jsonify({
        "service": "XENON LIKE API",
        "version": FreeFireVersion,
        "active_cached_tokens": active_tokens,
        "cooldown_accounts": cooldown_accounts,
        "banned_accounts": banned_count,
        "key_configured": bool(KEY_LIKE1 and KEY_LIKE1 != "SET_YOUR_XENON_KEY")
    })

@app.route('/token-status', methods=['GET'])
def token_status():
    auth_err = _verify_key()
    if auth_err:
        return auth_err
    now_utc = datetime.now(timezone.utc)
    active_list = []
    with TOKEN_LOCK:
        for uid, data in TOKEN_CACHE.items():
            rem = int((data["expires_at"] - now_utc).total_seconds())
            if rem > 0:
                active_list.append({
                    "uid": uid,
                    "version": data.get("version"),
                    "region": data.get("lock_region"),
                    "server_url": data.get("server_url"),
                    "expires_in_seconds": rem
                })
        banned_count = len(BANNED_ACCOUNTS)
        failed_dict = dict(FAILED_TOKENS)
    return jsonify({
        "powered_by": "XENON",
        "active_tokens_count": len(active_list),
        "active_tokens": active_list,
        "banned_accounts_count": banned_count,
        "cooldown_accounts": failed_dict
    })

@app.route('/banned-accounts', methods=['GET'])
def banned_accounts():
    auth_err = _verify_key()
    if auth_err:
        return auth_err
    if request.args.get("clear") == "1":
        with TOKEN_LOCK:
            BANNED_ACCOUNTS.clear()
            FAILED_TOKENS.clear()
        save_data()
        return jsonify({"powered_by": "XENON", "message": "Banned and cooldown lists cleared."})
    with TOKEN_LOCK:
        banned_copy = dict(BANNED_ACCOUNTS)
    return jsonify({
        "powered_by": "XENON",
        "total_banned": len(banned_copy),
        "banned_accounts": banned_copy,
        "tip": "Add &clear=1 to reset banned/cooldown lists after updating account_bd.txt"
    })

@app.route('/check-accounts', methods=['GET'])
def check_accounts():
    auth_err = _verify_key()
    if auth_err:
        return auth_err

    server_name = request.args.get("server_name", "BD").strip().upper()
    accounts = load_accounts(server_name, include_banned=True)
    if not accounts:
        return jsonify({"error": f"No accounts found for {server_name}", "powered_by": "XENON"}), 404

    asyncio.run(generate_tokens_batch(accounts, server=server_name, ignore_cooldown=True))
    save_data()

    active_uids = []
    banned_list = []
    failed_list = []
    now_utc = datetime.now(timezone.utc)

    with TOKEN_LOCK:
        for acc in accounts:
            uid = acc['uid']
            if uid in BANNED_ACCOUNTS:
                banned_list.append(BANNED_ACCOUNTS[uid])
            elif uid in TOKEN_CACHE and (TOKEN_CACHE[uid]["expires_at"] - now_utc).total_seconds() > 0:
                active_uids.append({
                    "uid": uid,
                    "version": TOKEN_CACHE[uid].get("version"),
                    "region": TOKEN_CACHE[uid].get("lock_region")
                })
            else:
                diag = ACCOUNT_DIAGNOSTICS.get(uid, {"detail": "Unknown error"})
                failed_list.append({"uid": uid, "reason": diag.get("detail")})

    return jsonify({
        "powered_by": "XENON",
        "server": server_name,
        "total_checked": len(accounts),
        "summary": {
            "active_working": len(active_uids),
            "banned": len(banned_list),
            "failed_or_invalid": len(failed_list)
        },
        "active_accounts": active_uids,
        "banned_accounts": banned_list,
        "failed_accounts": failed_list
    })

@app.route('/like', methods=['GET'])
def handle_like1():
    return process_like_request(
        request.args.get("uid", "").strip(),
        request.args.get("server_name", "").strip().upper(),
        request.remote_addr,
        api_key=request.args.get("key")
    )

load_data()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5900))
    print(f"🔥 XENON LIKE API ({FreeFireVersion}) running on port {port}")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
