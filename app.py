
import os
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from threading import BoundedSemaphore
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation

import requests
import psycopg2
from psycopg2.pool import ThreadedConnectionPool
from requests.adapters import HTTPAdapter
from threading import Lock, local
from psycopg2.extras import RealDictCursor
from flask import Flask, request, jsonify

# =========================================================
# VIP BOT — Flask + Telegram Webhook + PostgreSQL
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

app = Flask(__name__)

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")

ROOT_ADMIN_IDS = {
    9135216798,
    8762684391,
    6939310373
}
ADMIN_IDS = set(ROOT_ADMIN_IDS)

ADMIN_ID = 9135216798
SUPPORT_ID = int(os.environ.get("SUPPORT_ID", "-1005696199804"))

BOT_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

PAYMENT_INSTRUCTIONS = os.environ.get(
    "PAYMENT_INSTRUCTIONS",
    "SmartCash: 9077729199\nAccount name: Kash Cash"
)

# All three channels are displayed on /start. Only Developer and Sponsor
# are required for access; Support is optional.
CHANNELS = [
    {
        "name": "Developer",
        "chat_id": "@vip_bot_officials",
        "url": "https://t.me/vip_bot_officials",
        "required": True
    },
    {
        "name": "Sponsor",
        "chat_id": "@Elior_updates",
        "url": "https://t.me/Elior_updates",
        "required": True
    },
    {
        "name": "Support",
        "chat_id": SUPPORT_ID,
        "url": "https://t.me/+LpkNFHo2DXxlMTY0",
        "required": False
    }
]
REQUIRED_CHANNELS = [channel for channel in CHANNELS if channel["required"]]

VIP_PLANS = {
    "free": {"name": "FREE", "price": 0, "days": 0, "perks": "1 task per day"},
    "vip1": {"name": "VIP 1", "price": 500, "days": 8, "perks": "3 tasks per day"},
    "vip2": {"name": "VIP 2", "price": 1000, "days": 8, "perks": "6 tasks per day"},
    "vip3": {"name": "VIP 3", "price": 1500, "days": 8, "perks": "9 tasks per day"},
    "vip4": {"name": "VIP 4", "price": 2000, "days": 8, "perks": "12 tasks per day"},
    "vip5": {"name": "VIP 5", "price": 5000, "days": 8, "perks": "14 tasks per day"},
    "vip6": {"name": "VIP 6", "price": 6000, "days": 8, "perks": "16 tasks per day"},
    "vip7": {"name": "VIP 7", "price": 10000, "days": 8, "perks": "20 tasks per day"},
}

DAILY_TASK_LIMITS = {
    "free": 1, "vip1": 3, "vip2": 6, "vip3": 9,
    "vip4": 12, "vip5": 14, "vip6": 16, "vip7": 20,
}

TASK_REWARD = 14
JOIN_REFERRAL_REWARD = 20
REFERRAL_REWARD = 200
MIN_WITHDRAWAL = 500
MAX_WITHDRAWAL = 15000
NIGERIA_TZ = ZoneInfo("Africa/Lagos")


def nigeria_day_bounds_utc():
    """Return today's Nigeria-midnight boundaries as naive UTC DB timestamps."""
    local_now = datetime.now(NIGERIA_TZ)
    start_local = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    end_local = start_local + timedelta(days=1)
    start_utc = start_local.astimezone(timezone.utc).replace(tzinfo=None)
    end_utc = end_local.astimezone(timezone.utc).replace(tzinfo=None)
    return start_utc, end_utc


def seconds_until_nigeria_midnight():
    now = datetime.now(NIGERIA_TZ)
    tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return max(0, int((tomorrow - now).total_seconds()))

NIGERIAN_BANKS = [
    "Access Bank", "Citibank Nigeria", "Ecobank Nigeria",
    "Fidelity Bank", "First Bank of Nigeria",
    "First City Monument Bank", "Globus Bank",
    "Guaranty Trust Bank", "Keystone Bank", "Lotus Bank",
    "Moniepoint Microfinance Bank", "Opay", "Palmpay",
    "Parallex Bank", "Polaris Bank", "PremiumTrust Bank",
    "Providus Bank", "Stanbic IBTC Bank",
    "Standard Chartered Bank", "Sterling Bank",
    "SunTrust Bank", "Union Bank", "United Bank for Africa",
    "Unity Bank", "Wema Bank", "Zenith Bank", "SmartCash"
]


# =========================================================
# PERFORMANCE: REUSE DATABASE AND HTTP CONNECTIONS
# =========================================================

_db_pool = None
_db_pool_lock = Lock()
_http_local = local()

# Telegram webhooks should be acknowledged quickly. Actual bot work runs in
# background workers so Telegram does not wait for database/API operations.
_update_executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="vip-update")
_update_slots = BoundedSemaphore(300)


def _get_db_pool():
    global _db_pool
    if _db_pool is None:
        with _db_pool_lock:
            if _db_pool is None:
                _db_pool = ThreadedConnectionPool(
                    1, 8,
                    DATABASE_URL,
                    cursor_factory=RealDictCursor,
                    connect_timeout=5,
                    keepalives=1,
                    keepalives_idle=30,
                    keepalives_interval=10,
                    keepalives_count=3
                )
    return _db_pool


def connect():
    return _get_db_pool().getconn()


@contextmanager
def db():
    pool = _get_db_pool()
    conn = pool.getconn()
    try:
        with conn:
            yield conn
    finally:
        pool.putconn(conn, close=bool(conn.closed))


def _http_session():
    session = getattr(_http_local, "session", None)
    if session is None:
        session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=10,
            pool_maxsize=20,
            max_retries=0
        )
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _http_local.session = session
    return session


def init_db():
    sql = """
    CREATE TABLE IF NOT EXISTS users (
        id BIGINT PRIMARY KEY,
        name TEXT NOT NULL DEFAULT '',
        username TEXT NOT NULL DEFAULT '',
        balance BIGINT NOT NULL DEFAULT 0,
        total_task_rewards BIGINT NOT NULL DEFAULT 0,
        joined TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        referrer BIGINT,
        membership_verified BOOLEAN NOT NULL DEFAULT FALSE,
        vip_plan TEXT NOT NULL DEFAULT 'free',
        vip_until TIMESTAMP,
        blocked BOOLEAN NOT NULL DEFAULT FALSE,
        payout_method TEXT NOT NULL DEFAULT '',
        account_name TEXT NOT NULL DEFAULT '',
        account_number TEXT NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS tasks (
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        description TEXT NOT NULL,
        link TEXT NOT NULL DEFAULT '',
        reward BIGINT NOT NULL DEFAULT 14,
        active BOOLEAN NOT NULL DEFAULT TRUE,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS daily_task_assignments (
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        task_date DATE NOT NULL,
        task_id INTEGER NOT NULL REFERENCES tasks(id),
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(user_id,task_date)
    );

    CREATE TABLE IF NOT EXISTS referral_join_rewards (
        referred_user_id BIGINT PRIMARY KEY REFERENCES users(id),
        referrer_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL DEFAULT 20,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS referral_rewards (
        referred_user_id BIGINT PRIMARY KEY REFERENCES users(id),
        referrer_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL DEFAULT 200,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS task_submissions (
        id SERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        task_id INTEGER NOT NULL REFERENCES tasks(id),
        photo_id TEXT,
        status TEXT NOT NULL DEFAULT 'awaiting_photo',
        reward BIGINT NOT NULL DEFAULT 14,
        reason TEXT,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS deposits (
        id SERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL,
        receipt_photo TEXT,
        status TEXT NOT NULL DEFAULT 'pending',
        reason TEXT,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS payouts (
        id SERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL,
        method TEXT NOT NULL,
        account_name TEXT NOT NULL,
        account_number TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        reason TEXT,
        reference TEXT,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS transactions (
        id SERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        kind TEXT NOT NULL,
        amount BIGINT NOT NULL,
        note TEXT NOT NULL DEFAULT '',
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS states (
        user_id BIGINT PRIMARY KEY REFERENCES users(id),
        state TEXT NOT NULL DEFAULT '',
        data TEXT NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS support_messages (
        id SERIAL PRIMARY KEY,
        admin_message_id BIGINT UNIQUE NOT NULL,
        user_id BIGINT NOT NULL,
        created TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS bot_admins (
        user_id BIGINT PRIMARY KEY,
        added_by BIGINT NOT NULL,
        added_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS payout_referrals (
        payout_id BIGINT NOT NULL REFERENCES payouts(id) ON DELETE CASCADE,
        referred_user_id BIGINT NOT NULL REFERENCES users(id),
        PRIMARY KEY (payout_id, referred_user_id),
        UNIQUE (referred_user_id)
    );

    ALTER TABLE users ADD COLUMN IF NOT EXISTS membership_verified BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS total_task_rewards BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS referrer BIGINT;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS vip_plan TEXT NOT NULL DEFAULT 'free';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS vip_until TIMESTAMP;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS blocked BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS payout_method TEXT NOT NULL DEFAULT '';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS account_name TEXT NOT NULL DEFAULT '';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS account_number TEXT NOT NULL DEFAULT '';

    ALTER TABLE tasks ADD COLUMN IF NOT EXISTS reward BIGINT NOT NULL DEFAULT 14;
    ALTER TABLE task_submissions ADD COLUMN IF NOT EXISTS reason TEXT;
    ALTER TABLE task_submissions ADD COLUMN IF NOT EXISTS processed TIMESTAMP;
    ALTER TABLE task_submissions ALTER COLUMN reward SET DEFAULT 14;
    UPDATE task_submissions SET reward=14
      WHERE status IN ('awaiting_photo','pending');

    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS method TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS account_name TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS account_number TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS reason TEXT;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS reference TEXT;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS processed TIMESTAMP;

    INSERT INTO settings(key,value)
    VALUES
        ('daily_bonus','0'),
        ('referral_bonus','200')
    ON CONFLICT(key) DO NOTHING;
    UPDATE settings SET value='200' WHERE key='referral_bonus';
    """

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)

            # Only remove the old user/task unique constraint.
            cur.execute("""
                SELECT c.conname
                FROM pg_constraint c
                JOIN pg_attribute a1
                  ON a1.attrelid=c.conrelid
                 AND a1.attnum=c.conkey[1]
                JOIN pg_attribute a2
                  ON a2.attrelid=c.conrelid
                 AND a2.attnum=c.conkey[2]
                WHERE c.conrelid='task_submissions'::regclass
                  AND c.contype='u'
                  AND array_length(c.conkey,1)=2
                  AND a1.attname='user_id'
                  AND a2.attname='task_id'
            """)

            for row in cur.fetchall():
                cur.execute(
                    f'ALTER TABLE task_submissions DROP CONSTRAINT "{row["conname"]}"'
                )

            cur.execute("""
                CREATE INDEX IF NOT EXISTS task_submissions_user_task_idx
                ON task_submissions(user_id,task_id)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS task_submissions_pending_idx
                ON task_submissions(status)
            """)


# =========================================================
# TELEGRAM API
# =========================================================

def format_content(value):
    if not isinstance(value, str) or "\n" not in value:
        return value
    lines = [line.strip() for line in value.splitlines() if line.strip()]
    return "\n\n".join(lines)


def api(method, payload=None):
    try:
        payload = dict(payload or {})

        if method in ("sendMessage", "sendPhoto"):
            for field in ("text", "caption"):
                if field in payload:
                    payload[field] = format_content(payload[field])

        response = _http_session().post(
            f"{BOT_API}/{method}",
            json=payload,
            timeout=(5, 12)
        )
        result = response.json()

        if not result.get("ok"):
            logging.warning("Telegram API %s failed: %s", method, result)

        return result

    except Exception:
        logging.exception("Telegram API request failed: %s", method)
        return {"ok": False}


def send(chat_id, text, keyboard=None):
    payload = {"chat_id": chat_id, "text": text}
    if keyboard:
        payload["reply_markup"] = keyboard
    return api("sendMessage", payload)


def send_photo(chat_id, photo, caption, keyboard=None):
    payload = {
        "chat_id": chat_id,
        "photo": photo,
        "caption": caption
    }
    if keyboard:
        payload["reply_markup"] = keyboard
    return api("sendPhoto", payload)


def answer_callback(query_id, text=""):
    api("answerCallbackQuery", {
        "callback_query_id": query_id,
        "text": text
    })


def inline(rows):
    return {"inline_keyboard": rows}


def is_admin(uid):
    if uid in ROOT_ADMIN_IDS:
        return True

    try:
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM bot_admins WHERE user_id=%s",
                    (uid,)
                )
                return bool(cur.fetchone())
    except Exception:
        logging.exception("Admin lookup failed")
        return uid in ROOT_ADMIN_IDS


def all_admin_ids():
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id FROM bot_admins")
            dynamic = {row["user_id"] for row in cur.fetchall()}
    return ROOT_ADMIN_IDS | dynamic


# =========================================================
# KEYBOARDS
# =========================================================

def home_keyboard():
    return {
        "keyboard": [
            [{"text": "👤 Profile"}, {"text": "💵 My Earnings"}],
            [{"text": "📋 Tasks"}, {"text": "💎 VIP Plans"}],
            [{"text": "➕ Add Funds"}, {"text": "💸 Fund Payout"}],
            [{"text": "📜 Transactions"}, {"text": "🎁 Claim Bonus"}],
            [{"text": "👥 Refer & Earn"}, {"text": "⚙️ Account Settings"}],
            [{"text": "🆘 Support"}]
        ],
        "resize_keyboard": True
    }


def admin_keyboard():
    return {
        "keyboard": [
            [{"text": "📊 Dashboard"}, {"text": "➕ Add Task"}],
            [{"text": "➖ Remove Task"}, {"text": "📥 Pending Proofs"}],
            [{"text": "💳 Pending Deposits"}, {"text": "💸 Pending Payouts"}],
            [{"text": "🔎 User Search"}, {"text": "🎁 Set Daily Bonus"}],
            [{"text": "👤 Add Admin"}, {"text": "➖ Remove Admin"}],
            [{"text": "🎁 Referral Bonus"}, {"text": "📣 Broadcast"}],
            [{"text": "🏠 Home"}]
        ],
        "resize_keyboard": True
    }


def main_keyboard(uid):
    return admin_keyboard() if is_admin(uid) else home_keyboard()


def menu_commands():
    return {
        "👤 Profile", "💵 My Earnings", "📋 Tasks", "📋 Task",
        "💎 VIP Plans", "➕ Add Funds", "💸 Fund Payout",
        "📜 Transactions", "🎁 Claim Bonus", "👥 Refer & Earn",
        "⚙️ Account Settings", "🆘 Support", "📊 Dashboard",
        "➕ Add Task", "➖ Remove Task", "📥 Pending Proofs",
        "💳 Pending Deposits", "💸 Pending Payouts", "🔎 User Search",
        "🎁 Set Daily Bonus", "👤 Add Admin", "➖ Remove Admin",
        "🎁 Referral Bonus", "📣 Broadcast", "🏠 Home"
    }


# =========================================================
# STATES
# =========================================================

def set_state(uid, state, data=""):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO states(user_id,state,data)
                VALUES(%s,%s,%s)
                ON CONFLICT(user_id)
                DO UPDATE SET state=EXCLUDED.state,data=EXCLUDED.data
            """, (uid, state, str(data)))


def get_state(uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT state,data FROM states WHERE user_id=%s",
                (uid,)
            )
            return cur.fetchone() or {"state": "", "data": ""}


def clear_state(uid):
    set_state(uid, "")


def add_transaction(cur, uid, kind, amount, note):
    cur.execute("""
        INSERT INTO transactions(user_id,kind,amount,note)
        VALUES(%s,%s,%s,%s)
    """, (uid, kind, amount, note))


# =========================================================
# REGISTRATION AND MEMBERSHIP
# =========================================================

def register(tg_user, start_arg=""):
    uid = tg_user["id"]
    referrer = None
    new_referrer = None

    if start_arg.startswith("ref_"):
        try:
            candidate = int(start_arg[4:])
            if candidate != uid:
                referrer = candidate
        except ValueError:
            pass

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM users WHERE id=%s", (uid,))
            existing = cur.fetchone()

            if not existing:
                valid_ref = False

                if referrer:
                    cur.execute("SELECT id FROM users WHERE id=%s", (referrer,))
                    valid_ref = bool(cur.fetchone())

                cur.execute("""
                    INSERT INTO users(id,name,username,referrer)
                    VALUES(%s,%s,%s,%s)
                """, (
                    uid,
                    tg_user.get("first_name", ""),
                    tg_user.get("username", ""),
                    referrer if valid_ref else None
                ))
                if valid_ref:
                    new_referrer = referrer
            else:
                cur.execute("""
                    UPDATE users
                    SET name=%s,username=%s
                    WHERE id=%s
                """, (
                    tg_user.get("first_name", ""),
                    tg_user.get("username", ""),
                    uid
                ))

    if new_referrer:
        join_reward_credited = False
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO referral_join_rewards(referred_user_id,referrer_id,amount)
                    VALUES(%s,%s,%s)
                    ON CONFLICT(referred_user_id) DO NOTHING
                    RETURNING referrer_id
                """, (uid, new_referrer, JOIN_REFERRAL_REWARD))
                join_reward_credited = bool(cur.fetchone())
                if join_reward_credited:
                    cur.execute(
                        "UPDATE users SET balance=balance+%s WHERE id=%s",
                        (JOIN_REFERRAL_REWARD, new_referrer)
                    )
                    add_transaction(
                        cur, new_referrer, "referral_bonus", JOIN_REFERRAL_REWARD,
                        f"Referral join reward: user {uid} joined"
                    )
        if join_reward_credited:
            send(
                new_referrer,
                "🎉 New referral joined!\n\n"
                f"A new user joined using your invite link (ID: {uid}).\n\n"
                "₦20 has been added to your balance.\n"
                "🎁 You will receive an additional ₦200 when this user "
                "purchases a VIP plan."
            )


def missing_channels(uid):
    missing = []

    for channel in REQUIRED_CHANNELS:
        result = api("getChatMember", {
            "chat_id": channel["chat_id"],
            "user_id": uid
        })

        status = (result.get("result") or {}).get("status")

        if not result.get("ok") or status not in (
            "member", "administrator", "creator"
        ):
            missing.append(channel)

    return missing


def member_check(uid):
    if is_admin(uid):
        return True
    return not missing_channels(uid)


def ask_to_join(chat, uid):
    rows = [
        [{
            "text": (
                "Support" if channel["name"] == "Support"
                else f"📢 Join {channel['name']}"
            ),
            "url": channel["url"]
        }]
        for channel in CHANNELS
    ]
    rows.append([{
        "text": "✅ I have joined — Check membership",
        "callback_data": "check_membership"
    }])

    send(
        chat,
        "🔒 𝗝𝗢𝗜𝗡 𝗖𝗛𝗔𝗡𝗡𝗘𝗟𝗦\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "Please join the Developer and Sponsor channels to access the bot.\n\n"
        "Support is optional — joining it is not required.\n\n"
        "After joining the required channels, tap the button below.",
        inline(rows)
    )


def get_user(uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
            return cur.fetchone()


def user_allowed(uid, chat):
    user = get_user(uid)

    if not user:
        send(chat, "Send /start first.")
        return False

    if user["blocked"] and not is_admin(uid):
        send(chat, "⛔ Your account is restricted. Contact support.")
        return False

    if not member_check(uid):
        ask_to_join(chat, uid)
        return False

    return True


# =========================================================
# USER PROFILE AND EARNINGS
# =========================================================

def show_profile(chat, uid):
    user = get_user(uid)

    if not user:
        send(chat, "Account not found. Send /start.")
        return

    expiry = (
        user["vip_until"].strftime("%d %b %Y %H:%M")
        if user["vip_until"] else "No expiry"
    )
    username = "@" + user["username"] if user["username"] else "Not set"

    send(
        chat,
        "👤 𝗠𝗬 𝗣𝗥𝗢𝗙𝗜𝗟𝗘\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 Full name: {user['name']}\n\n"
        f"🔹 Username: {username}\n\n"
        f"🆔 Telegram ID: {uid}\n\n"
        f"📅 Registered: {user['joined']:%d %b %Y}\n\n"
        f"💎 Membership: {user['vip_plan'].upper()}\n\n"
        f"⏳ VIP expiry: {expiry}"
    )


def show_earnings(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT balance,total_task_rewards
                FROM users WHERE id=%s
            """, (uid,))
            user = cur.fetchone()

            if not user:
                send(chat, "Account not found.")
                return

            cur.execute("""
                SELECT
                    COALESCE(SUM(CASE WHEN kind='task_reward'
                        THEN amount ELSE 0 END),0) AS tasks,
                    COALESCE(SUM(CASE WHEN kind='referral_bonus'
                        THEN amount ELSE 0 END),0) AS referrals,
                    COALESCE(SUM(CASE WHEN kind='daily_bonus'
                        THEN amount ELSE 0 END),0) AS bonuses
                FROM transactions WHERE user_id=%s
            """, (uid,))
            totals = cur.fetchone()

    task_total = max(
        int(user["total_task_rewards"] or 0),
        int(totals["tasks"] or 0)
    )
    referral_total = int(totals["referrals"] or 0)
    bonus_total = int(totals["bonuses"] or 0)
    total = task_total + referral_total + bonus_total

    send(
        chat,
        "💵 𝗠𝗬 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"💰 Available balance: ₦{int(user['balance']):,}\n\n"
        f"📝 Task earnings: ₦{task_total:,}\n\n"
        f"👥 Referral earnings: ₦{referral_total:,}\n\n"
        f"🎁 Bonus earnings: ₦{bonus_total:,}\n\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"🏆 Total earned: ₦{total:,}\n\n"
        "Rewards depend on valid completion and approval."
    )


def active_vip(user):
    return bool(
        user and user["vip_plan"] != "free"
        and user["vip_until"]
        and user["vip_until"] > datetime.utcnow()
    )


# =========================================================
# VIP PLANS
# =========================================================

def show_vips(chat):
    rows = []
    lines = [
        "💎 𝗩𝗜𝗣 𝗣𝗟𝗔𝗡𝗦",
        "━━━━━━━━━━━━━━━━━━",
        "Daily writing-task limits:"
    ]

    for key, plan in VIP_PLANS.items():
        if key == "free":
            continue

        limit = DAILY_TASK_LIMITS[key]
        lines.append(
            f"\n━━━━━━━━━━━━━━━━━━\n"
            f"💎 {plan['name']}\n\n"
            f"💳 Price: ₦{plan['price']:,}\n\n"
            f"⏳ Duration: {plan['days']} days\n\n"
            f"📝 Tasks per day: {limit}\n\n"
            "💰 Each task displays its own reward before you submit proof.\n\n"
            f"⭐ {plan['perks']}"
        )
        rows.append([{
            "text": f"💎 {plan['name']} — ₦{plan['price']:,}",
            "callback_data": f"vip_{key}"
        }])

    lines.append(
        "\nRewards depend on valid task completion and approval. "
        "They are not automatic or guaranteed."
    )
    rows.append([{"text": "⬅️ Back", "callback_data": "back_home"}])
    send(chat, "\n".join(lines), inline(rows))


def buy_plan(chat, uid, key):
    plan = VIP_PLANS.get(key)

    if not plan or key == "free":
        send(chat, "Please choose a valid VIP plan.")
        return

    referral_credit_to = None
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM users WHERE id=%s FOR UPDATE",
                (uid,)
            )
            user = cur.fetchone()

            if not user:
                send(chat, "Account not found. Send /start.")
                return

            if active_vip(user):
                send(
                    chat,
                    "⛔ Your current VIP plan is still active.\n\n"
                    f"Plan: {user['vip_plan'].upper()}\n\n"
                    f"Expiry: {user['vip_until']:%d %b %Y %H:%M} UTC"
                )
                return

            price = int(plan["price"])
            balance = int(user["balance"] or 0)

            if balance < price:
                send(
                    chat,
                    "❌ 𝗜𝗡𝗦𝗨𝗙𝗙𝗜𝗖𝗜𝗘𝗡𝗧 𝗙𝗨𝗡𝗗𝗦\n\n"
                    f"Plan: {plan['name']}\n\n"
                    f"Price: ₦{price:,}\n\n"
                    f"Balance: ₦{balance:,}\n\n"
                    f"Amount needed: ₦{price - balance:,}",
                    inline([
                        [{"text": "➕ Add Funds", "callback_data": "start_deposit"}],
                        [{"text": "⬅️ Back", "callback_data": "back_vips"}]
                    ])
                )
                return

            expiry = datetime.utcnow() + timedelta(days=plan["days"])

            cur.execute("""
                UPDATE users
                SET balance=balance-%s,vip_plan=%s,vip_until=%s
                WHERE id=%s
            """, (price, key, expiry, uid))

            add_transaction(
                cur, uid, "membership_purchase", price,
                f"{plan['name']} membership for {plan['days']} days"
            )

            if user.get("referrer"):
                cur.execute("""
                    INSERT INTO referral_rewards(referred_user_id,referrer_id,amount)
                    VALUES(%s,%s,%s)
                    ON CONFLICT(referred_user_id) DO NOTHING
                    RETURNING referrer_id
                """, (uid, user["referrer"], REFERRAL_REWARD))
                rewarded = cur.fetchone()
                if rewarded:
                    referral_credit_to = rewarded["referrer_id"]
                    cur.execute(
                        "UPDATE users SET balance=balance+%s WHERE id=%s",
                        (REFERRAL_REWARD, referral_credit_to)
                    )
                    add_transaction(
                        cur, referral_credit_to, "referral_bonus", REFERRAL_REWARD,
                        f"Referral reward: user {uid} purchased {plan['name']}"
                    )

    if referral_credit_to:
        send(
            referral_credit_to,
            "🎉 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗥𝗘𝗪𝗔𝗥𝗗 𝗖𝗥𝗘𝗗𝗜𝗧𝗘𝗗\n\n"
            f"Your referral (user ID: {uid}) purchased {plan['name']}.\n\n"
            "₦200 has been added to your balance. Your total reward for this referral is now ₦220."
        )

    send(
        chat,
        "🎉 𝗩𝗜𝗣 𝗔𝗖𝗧𝗜𝗩𝗔𝗧𝗘𝗗\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"💎 Plan: {plan['name']}\n\n"
        f"💳 Paid: ₦{price:,}\n\n"
        f"⏳ Expires: {expiry:%d %b %Y %H:%M} UTC\n\n"
        f"📝 Daily task limit: {DAILY_TASK_LIMITS[key]}\n\n"
        "Task rewards require valid completion and approval.",
        home_keyboard()
    )


# =========================================================
# TASKS
# =========================================================

def task_usage(cur, uid):
    day_start, next_day = nigeria_day_bounds_utc()
    cur.execute("""
        SELECT COUNT(*) AS n
        FROM task_submissions
        WHERE user_id=%s
          AND created >= %s AND created < %s
    """, (uid, day_start, next_day))
    return cur.fetchone()["n"]


def daily_limit_message():
    return ("✅ You have successfully completed all your tasks for today. "
            "Kindly wait until tomorrow. New tasks will be available after "
            "12:00 AM Nigeria time.")


def show_tasks(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
            user = cur.fetchone()
            if not user:
                send(chat, "Account not found.")
                return

            used = task_usage(cur, uid)
            plan = user["vip_plan"] if active_vip(user) else "free"
            limit = DAILY_TASK_LIMITS.get(plan, 1)
            if used >= limit:
                send(chat, daily_limit_message())
                return

            cur.execute("""
                SELECT t.id,t.title
                FROM tasks t
                WHERE t.active=TRUE
                  AND NOT EXISTS (
                    SELECT 1 FROM task_submissions s
                    WHERE s.task_id=t.id AND s.user_id=%s
                  )
                ORDER BY t.id
            """, (uid,))
            available = cur.fetchall()

            if plan == "free":
                today = datetime.now(NIGERIA_TZ).date()
                cur.execute("""
                    SELECT a.task_id AS id,t.title
                    FROM daily_task_assignments a
                    JOIN tasks t ON t.id=a.task_id AND t.active=TRUE
                    WHERE a.user_id=%s AND a.task_date=%s
                      AND NOT EXISTS (
                        SELECT 1 FROM task_submissions s
                        WHERE s.user_id=a.user_id AND s.task_id=a.task_id
                          )
                """, (uid, today))
                assigned = cur.fetchone()
                if not assigned and available:
                    import random
                    selected = random.choice(available)
                    cur.execute("""
                        INSERT INTO daily_task_assignments(user_id,task_date,task_id)
                        VALUES(%s,%s,%s)
                        ON CONFLICT(user_id,task_date)
                        DO UPDATE SET task_id=EXCLUDED.task_id
                    """, (uid, today, selected["id"]))
                    assigned = selected
                tasks = [assigned] if assigned else []
            else:
                tasks = available

    if not tasks:
        send(chat, "No task is available right now.")
        return

    rows = [[{
        "text": task["title"][:60],
        "callback_data": f"task_{task['id']}"
    }] for task in tasks]
    send(chat, "📋 𝗔𝗩𝗔𝗜𝗟𝗔𝗕𝗟𝗘 𝗧𝗔𝗦𝗞𝗦\n\nTap a task name to view its instructions:", inline(rows))


def choose_task(uid, chat, task_id):
    """Show a task's details; do not create a submission until proof is requested."""
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
            user = cur.fetchone()
            if not user:
                send(chat, "Account not found.")
                return

            used = task_usage(cur, uid)
            plan = user["vip_plan"] if active_vip(user) else "free"
            if used >= DAILY_TASK_LIMITS.get(plan, 1):
                send(chat, daily_limit_message())
                return
            if plan == "free":
                cur.execute("""
                    SELECT task_id FROM daily_task_assignments
                    WHERE user_id=%s AND task_date=%s AND task_id=%s
                """, (uid, datetime.now(NIGERIA_TZ).date(), task_id))
                if not cur.fetchone():
                    send(chat, "This is not your task selected for today. Please open Tasks again.")
                    return

            cur.execute("""
                SELECT t.id,t.title,t.description,t.link,t.reward
                FROM tasks t
                WHERE t.id=%s AND t.active=TRUE
                  AND NOT EXISTS (
                    SELECT 1 FROM task_submissions s
                    WHERE s.user_id=%s AND s.task_id=t.id
                  )
            """, (task_id, uid))
            task = cur.fetchone()

    if not task:
        send(chat, "This task is no longer available. Please open Tasks again.")
        return

    link_text = task["link"] or "No link provided"
    send(
        chat,
        "📝 𝗧𝗔𝗦𝗞 𝗗𝗘𝗧𝗔𝗜𝗟𝗦\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"📄 Description:\n{task['description']}\n\n"
        f"🔗 Task link: {link_text}\n\n"
        f"💰 Reward: ₦{int(task['reward'] or TASK_REWARD):,}",
        inline([[{"text": "📸 Submit Screenshot", "callback_data": f"submit_task_{task_id}"}]])
    )


def start_task_submission(uid, chat, task_id):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE id=%s FOR UPDATE", (uid,))
            user = cur.fetchone()
            if not user:
                send(chat, "Account not found.")
                return

            used = task_usage(cur, uid)
            plan = user["vip_plan"] if active_vip(user) else "free"
            if used >= DAILY_TASK_LIMITS.get(plan, 1):
                send(chat, daily_limit_message())
                return
            if plan == "free":
                cur.execute("""
                    SELECT task_id FROM daily_task_assignments
                    WHERE user_id=%s AND task_date=%s AND task_id=%s
                """, (uid, datetime.now(NIGERIA_TZ).date(), task_id))
                if not cur.fetchone():
                    send(chat, "This is not your task selected for today. Please open Tasks again.")
                    return

            cur.execute("""
                SELECT id,reward FROM tasks
                WHERE id=%s AND active=TRUE
                  AND NOT EXISTS (
                    SELECT 1 FROM task_submissions s
                    WHERE s.user_id=%s AND s.task_id=tasks.id
                  )
            """, (task_id, uid))
            task = cur.fetchone()
            if not task:
                send(chat, "This task is no longer available. Please choose another task.")
                return

            cur.execute("""
                SELECT id FROM task_submissions
                WHERE user_id=%s AND status='awaiting_photo' LIMIT 1
            """, (uid,))
            if cur.fetchone():
                send(chat, "⚠️ You already have a task waiting for a screenshot. Please finish it first or send /cancel.")
                return

            cur.execute("""
                INSERT INTO task_submissions(user_id,task_id,reward,status)
                VALUES(%s,%s,%s,'awaiting_photo') RETURNING id
            """, (uid, task_id, int(task["reward"] or TASK_REWARD)))
            submission_id = cur.fetchone()["id"]

    set_state(uid, "task_photo", submission_id)
    send(
        chat,
        "📸 Send your screenshot for this task now.\n\n"
        "Your reward is credited only after admin approval.\n\n"
        "Send /cancel to stop."
    )


def submit_task_photo(message, uid, chat):
    if not message.get("photo"):
        send(chat, "Please send a screenshot as a photo.")
        return

    state = get_state(uid)
    if state["state"] != "task_photo":
        send(chat, "Choose a task first, then send its screenshot.")
        return

    try:
        submission_id = int(state["data"])
    except (ValueError, TypeError):
        clear_state(uid)
        send(chat, "Your task session is invalid. Please choose the task again.")
        return

    photo_id = message["photo"][-1]["file_id"]

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE task_submissions
                SET photo_id=%s,status='pending'
                WHERE id=%s AND user_id=%s AND status='awaiting_photo'
                RETURNING id,task_id
            """, (photo_id, submission_id, uid))
            submission = cur.fetchone()

    if not submission:
        clear_state(uid)
        send(chat, "This task submission is no longer available.")
        return

    clear_state(uid)

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT u.id,u.name,u.username,u.joined,u.vip_plan,
                       COALESCE(SUM(d.amount),0) AS total_deposits
                FROM users u LEFT JOIN deposits d
                  ON d.user_id=u.id AND d.status IN ('approved','paid')
                WHERE u.id=%s
                GROUP BY u.id
            """, (uid,))
            proof_user = cur.fetchone()

    proof_details = (
        f"👤 User ID: {uid}\n"
        f"👤 Telegram name: {proof_user['name'] or 'Not set'}\n"
        f"🔹 Username: @{proof_user['username'] or 'not set'}\n"
        f"📅 Registered: {proof_user['joined']:%d %b %Y}\n"
        f"💳 Total deposits: ₦{int(proof_user['total_deposits'] or 0):,}\n"
        f"💎 VIP plan: {VIP_PLANS.get(proof_user['vip_plan'], {}).get('name', proof_user['vip_plan'])}\n"
        f"📋 Task ID: {submission['task_id']}"
    )
    for admin_id in all_admin_ids():
        send_photo(
            admin_id,
            photo_id,
            f"📥 TASK PROOF #{submission['id']}\n\n" + proof_details,
            inline([[
                {"text": "✅ Approve", "callback_data": f"approve_{submission['id']}"},
                {"text": "❌ Reject", "callback_data": f"reject_{submission['id']}"}
            ]])
        )

    send(
        chat,
        "✅ Proof submitted successfully.\n\n"
        "Your balance changes only after admin approval."
    )


# =========================================================
# DEPOSITS AND PAYOUTS
# =========================================================

def parse_amount(value):
    try:
        number = Decimal(value.replace(",", "").replace("₦", "").strip())
        if number != number.to_integral_value():
            return None
        return int(number)
    except (InvalidOperation, AttributeError):
        return None


def start_deposit(chat, uid):
    set_state(uid, "deposit_amount")
    send(
        chat,
        "➕ 𝗔𝗗𝗗 𝗙𝗨𝗡𝗗𝗦\n\n"
        "Enter the amount in naira.\n\n"
        "Numbers only. Minimum ₦100.\n\n"
        "Send /cancel to stop."
    )


def start_payout(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT balance FROM users WHERE id=%s", (uid,))
            user = cur.fetchone()

            if not user:
                send(chat, "Account not found.")
                return

            balance = int(user["balance"] or 0)

            if balance < MIN_WITHDRAWAL:
                send(
                    chat,
                    "💸 𝗙𝗨𝗡𝗗 𝗣𝗔𝗬𝗢𝗨𝗧\n"
                    "━━━━━━━━━━━━━━━━━━\n\n"
                    f"❌ Minimum payout: ₦{MIN_WITHDRAWAL:,}\n\n"
                    f"💰 Available balance: ₦{balance:,}\n\n"
                    f"You need ₦{MIN_WITHDRAWAL - balance:,} more."
                )
                return

            cur.execute("""
                SELECT COUNT(*) AS n FROM payouts
                WHERE user_id=%s AND status='pending'
            """, (uid,))
            if cur.fetchone()["n"]:
                send(chat, "⏳ You already have a pending payout request.")
                return

            cur.execute("""
                SELECT COUNT(*) AS n FROM payouts
                WHERE user_id=%s AND status='paid'
            """, (uid,))
            completed = cur.fetchone()["n"]

            cur.execute("""
                SELECT COUNT(*) AS n
                FROM users u
                WHERE u.referrer=%s
                  AND u.membership_verified=TRUE
                  AND NOT EXISTS (
                      SELECT 1 FROM payout_referrals pr
                      JOIN payouts p ON p.id=pr.payout_id
                      WHERE pr.referred_user_id=u.id
                        AND p.status IN ('pending','paid')
                  )
            """, (uid,))
            referrals = cur.fetchone()["n"]

    if completed > 0 and referrals < 3:
        send(
            chat,
            "👥 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗠𝗘𝗡𝗧\n\n"
            "For every withdrawal after your first paid withdrawal, "
            "you need 3 new verified referrals.\n\n"
            f"Available verified referrals: {referrals}/3"
        )
        return

    set_state(uid, "payout_amount")
    send(
        chat,
        "💸 𝗙𝗨𝗡𝗗 𝗣𝗔𝗬𝗢𝗨𝗧\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"💰 Available balance: ₦{balance:,}\n\n"
        f"📌 Minimum payout: ₦{MIN_WITHDRAWAL:,}\n\n"
        f"📌 Maximum payout per request: ₦{MAX_WITHDRAWAL:,}\n\n"
        "Enter the amount you want to withdraw.\n\n"
        "Send /cancel to stop."
    )


def show_transactions(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT * FROM transactions
                WHERE user_id=%s ORDER BY id DESC LIMIT 20
            """, (uid,))
            rows = cur.fetchall()

    if not rows:
        send(chat, "📜 No transactions yet.")
        return

    lines = ["📜 𝗧𝗥𝗔𝗡𝗦𝗔𝗖𝗧𝗜𝗢𝗡 𝗛𝗜𝗦𝗧𝗢𝗥𝗬"]
    for row in rows:
        lines.append(
            f"\n━━━━━━━━━━━━━━━━━━\n"
            f"📅 {row['created']:%d %b %Y %H:%M}\n\n"
            f"🔹 {row['kind']}\n\n"
            f"💰 ₦{row['amount']:,}\n\n"
            f"📝 {row['note']}"
        )
    send(chat, "\n".join(lines))


def payout_method_keyboard():
    rows = [
        [{
            "text": f"🏦 {bank}",
            "callback_data": "payoutbank_" + bank
        }]
        for bank in NIGERIAN_BANKS
    ]
    rows.append([{"text": "⬅️ Cancel", "callback_data": "back_home"}])
    return inline(rows)


def submit_payout(uid, chat, method):
    state = get_state(uid)
    if state["state"] != "payout_method":
        send(chat, "Start a payout request first.")
        return

    try:
        amount_text, name, number = state["data"].split("|", 2)
        amount = int(amount_text)

        if (
            amount < MIN_WITHDRAWAL
            or amount > MAX_WITHDRAWAL
            or len(name.strip()) < 2
            or not number.isdigit()
            or len(number) < 8
        ):
            raise ValueError
    except (ValueError, TypeError):
        clear_state(uid)
        send(chat, "Your payout details are invalid. Please start again.")
        return

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT balance FROM users WHERE id=%s FOR UPDATE",
                (uid,)
            )
            user = cur.fetchone()

            if not user or int(user["balance"]) < amount:
                clear_state(uid)
                send(chat, "❌ Your balance has changed. Please start again.")
                return

            cur.execute("""
                SELECT id FROM payouts
                WHERE user_id=%s AND status='pending'
                LIMIT 1
            """, (uid,))
            if cur.fetchone():
                clear_state(uid)
                send(chat, "You already have a pending payout request.")
                return

            cur.execute("SELECT COUNT(*) AS n FROM payouts WHERE user_id=%s AND status='paid'", (uid,))
            prior_paid = cur.fetchone()["n"]
            referral_ids = []
            if prior_paid > 0:
                cur.execute("""
                    SELECT u.id
                    FROM users u
                    WHERE u.referrer=%s AND u.membership_verified=TRUE
                      AND NOT EXISTS (
                          SELECT 1 FROM payout_referrals pr
                          JOIN payouts p ON p.id=pr.payout_id
                          WHERE pr.referred_user_id=u.id
                            AND p.status IN ('pending','paid')
                      )
                    ORDER BY u.joined,u.id
                    LIMIT 3 FOR UPDATE OF u
                """, (uid,))
                referral_ids = [r["id"] for r in cur.fetchall()]
                if len(referral_ids) < 3:
                    conn.rollback()
                    clear_state(uid)
                    send(chat, f"You need 3 new verified referrals for this withdrawal. Available: {len(referral_ids)}/3. Please start again after verifying more referrals.")
                    return

            cur.execute("""
                UPDATE users
                SET balance=balance-%s,payout_method=%s,
                    account_name=%s,account_number=%s
                WHERE id=%s
            """, (amount, method, name.strip(), number, uid))

            cur.execute("""
                INSERT INTO payouts(user_id,amount,method,account_name,account_number)
                VALUES(%s,%s,%s,%s,%s)
                RETURNING id
            """, (uid, amount, method, name.strip(), number))
            payout_id = cur.fetchone()["id"]

            for referral_id in referral_ids:
                cur.execute("""
                    INSERT INTO payout_referrals(payout_id,referred_user_id)
                    VALUES(%s,%s)
                """, (payout_id, referral_id))

            add_transaction(
                cur, uid, "payout_reserved", amount,
                f"Payout request #{payout_id}; reserved pending review"
            )

    clear_state(uid)

    delivered = False
    for admin_id in all_admin_ids():
        result = send(
            admin_id,
            "💸 𝗡𝗘𝗪 𝗣𝗔𝗬𝗢𝗨𝗧\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🧾 Request: #{payout_id}\n\n"
            f"🆔 User ID: {uid}\n\n"
            f"💰 Amount: ₦{amount:,}\n\n"
            f"🏦 Method: {method}\n\n"
            f"👤 Account name: {name.strip()}\n\n"
            f"🔢 Account number: {number}\n\n"
            "Verify the details and transfer before marking paid.",
            inline([[
                {"text": "✅ Mark paid", "callback_data": f"paydone_{payout_id}"},
                {"text": "❌ Decline & refund", "callback_data": f"payreject_{payout_id}"}
            ]])
        )
        if result.get("ok"):
            delivered = True

    if delivered:
        send(
            chat,
            "✅ 𝗣𝗔𝗬𝗢𝗨𝗧 𝗥𝗘𝗤𝗨𝗘𝗦𝗧 𝗦𝗨𝗕𝗠𝗜𝗧𝗧𝗘𝗗\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💰 Amount: ₦{amount:,}\n\n"
            f"👤 Account name: {name.strip()}\n\n"
            f"🔢 Account number: {number}\n\n"
            f"🏦 Method: {method}\n\n"
            "⏳ Status: Pending admin review.\n\n"
            "The amount is reserved and will be returned if declined."
        )
    else:
        send(
            chat,
            f"⚠️ Request #{payout_id} was saved, but admin notifications failed. "
            "Your balance remains reserved. Contact support with this request ID."
        )


# =========================================================
# BONUS AND REFERRALS
# =========================================================

def get_setting(key, default="0"):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT value FROM settings WHERE key=%s", (key,))
            row = cur.fetchone()
            return row["value"] if row else default


def bonus_status(uid):
    bonus = int(get_setting("daily_bonus", "0"))
    if bonus <= 0:
        return "🎁 Daily bonus: currently unavailable."

    day_start, next_day = nigeria_day_bounds_utc()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                  AND created >= %s AND created < %s
                ORDER BY created DESC LIMIT 1
            """, (uid, day_start, next_day))
            claimed = cur.fetchone()

    if claimed:
        remaining = seconds_until_nigeria_midnight()
        hours, remainder = divmod(remaining, 3600)
        minutes, seconds = divmod(remainder, 60)
        return ("🎁 You have already claimed today's bonus.\n\n"
                f"⏳ Next bonus in: {hours:02d}:{minutes:02d}:{seconds:02d} "
                "(HH:MM:SS).\n\nResets at 12:00 AM Nigeria time.")
    return "🎁 Your daily bonus is ready to claim!"


def send_bonus_status(chat, uid):
    """Send a status and refresh its visible countdown once per second for 60s."""
    status = bonus_status(uid)
    result = send(chat, status)
    if "Next bonus in:" not in status or not result.get("ok"):
        return
    message_id = result.get("result", {}).get("message_id")
    if not message_id:
        return

    def countdown():
        for _ in range(60):
            time.sleep(1)
            remaining = seconds_until_nigeria_midnight()
            hours, remainder = divmod(remaining, 3600)
            minutes, seconds = divmod(remainder, 60)
            text = ("🎁 You have already claimed today's bonus.\n\n"
                    f"⏳ Next bonus in: {hours:02d}:{minutes:02d}:{seconds:02d} "
                    "(HH:MM:SS).\n\nResets at 12:00 AM Nigeria time.")
            api("editMessageText", {"chat_id": chat, "message_id": message_id, "text": text})

    from threading import Thread
    Thread(target=countdown, daemon=True, name=f"bonus-clock-{uid}").start()


def claim_bonus(chat, uid):
    already_claimed = False
    bonus = 0
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM users WHERE id=%s FOR UPDATE", (uid,))
            if not cur.fetchone():
                send(chat, "Account not found.")
                return

            cur.execute("SELECT value FROM settings WHERE key='daily_bonus'")
            setting = cur.fetchone()
            bonus = int(setting["value"]) if setting else 0

            if bonus <= 0:
                send(chat, "🎁 No daily bonus is currently available.")
                return

            day_start, next_day = nigeria_day_bounds_utc()
            cur.execute("""
                SELECT id FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                  AND created >= %s AND created < %s
                ORDER BY created DESC LIMIT 1
            """, (uid, day_start, next_day))
            already_claimed = cur.fetchone() is not None

            if not already_claimed:
                cur.execute(
                    "UPDATE users SET balance=balance+%s WHERE id=%s",
                    (bonus, uid)
                )
                add_transaction(cur, uid, "daily_bonus", bonus, "Admin-funded daily bonus")

    if already_claimed:
        send_bonus_status(chat, uid)
    else:
        send(chat, f"🎁 Daily bonus claimed: ₦{bonus:,}")
        send_bonus_status(chat, uid)


# =========================================================
# SUPPORT
# =========================================================

def save_support_message(message_id, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO support_messages(admin_message_id,user_id)
                VALUES(%s,%s)
                ON CONFLICT(admin_message_id) DO NOTHING
            """, (message_id, uid))


def send_support_message(message, uid, chat):
    destinations = list(dict.fromkeys([SUPPORT_ID, *sorted(all_admin_ids())]))
    delivered = 0

    for destination in destinations:
        forwarded = api("forwardMessage", {
            "chat_id": destination,
            "from_chat_id": chat,
            "message_id": message["message_id"]
        })
        if not forwarded.get("ok"):
            logging.warning("Support forward failed for destination %s: %s", destination, forwarded)
            continue

        delivered += 1
        forwarded_id = forwarded["result"]["message_id"]
        save_support_message(forwarded_id, uid)

        header = send(
            destination,
            "🆘 𝗦𝗨𝗣𝗣𝗢𝗥𝗧 𝗠𝗘𝗦𝗦𝗔𝗚𝗘\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"👤 User ID: {uid}\n\n"
            "Reply directly to the forwarded message or use the button below.",
            inline([[
                {"text": "✉️ Reply to user", "callback_data": f"supportreply_{uid}"}
            ]])
        )
        if header.get("ok"):
            save_support_message(header["result"]["message_id"], uid)

    clear_state(uid)
    if delivered:
        send(chat, "✅ Your message has been sent to the support team and administrators. They can reply here.")
    else:
        send(chat, "⚠️ We couldn't deliver your message to support. Please try again later.")


# =========================================================
# ADMIN APPROVAL CALLBACKS
# =========================================================

def admin_callback(data, chat, uid):
    if not is_admin(uid):
        return

    try:
        if data.startswith("usersearch_"):
            if data == "usersearch_home":
                send(chat, "🛠 Admin panel", admin_keyboard())
                return
            page_text = data.split("_", 1)[1]
            if not page_text.isdigit():
                return
            show_user_search(chat, int(page_text))
            return

        if data.startswith("approve_"):
            sid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT * FROM task_submissions
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (sid,))
                    submission = cur.fetchone()

                    if not submission:
                        send(chat, "Already processed or not found.")
                        return

                    cur.execute("""
                        UPDATE users
                        SET balance=balance+%s,
                            total_task_rewards=total_task_rewards+%s
                        WHERE id=%s
                    """, (
                        submission["reward"],
                        submission["reward"],
                        submission["user_id"]
                    ))

                    add_transaction(
                        cur, submission["user_id"], "task_reward",
                        submission["reward"],
                        f"Approved task #{submission['task_id']}"
                    )

                    cur.execute("""
                        UPDATE task_submissions
                        SET status='approved',processed=NOW()
                        WHERE id=%s
                    """, (sid,))

            send(
                submission["user_id"],
                f"🎉 Task approved! ₦{submission['reward']:,} credited to your balance."
            )
            send(chat, "✅ Task approved and credited once.")
            return

        if data.startswith("reject_"):
            sid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT id FROM task_submissions
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (sid,))
                    if not cur.fetchone():
                        send(chat, "This proof has already been processed.")
                        return

            set_state(uid, "reject_task", sid)
            send(chat, f"❌ Enter the rejection reason for task proof #{sid}.\n\nSend /cancel to stop.")
            return

        if data.startswith("depapprove_"):
            did = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT * FROM deposits
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (did,))
                    deposit = cur.fetchone()

                    if not deposit:
                        send(chat, "Already processed or not found.")
                        return

                    cur.execute(
                        "UPDATE users SET balance=balance+%s WHERE id=%s",
                        (deposit["amount"], deposit["user_id"])
                    )
                    add_transaction(
                        cur, deposit["user_id"], "deposit",
                        deposit["amount"], f"Verified deposit #{did}"
                    )
                    cur.execute("""
                        UPDATE deposits SET status='approved',processed=NOW()
                        WHERE id=%s
                    """, (did,))

            send(
                deposit["user_id"],
                f"✅ Deposit verified. ₦{deposit['amount']:,} added to your balance."
            )
            send(chat, "✅ Deposit verified and credited once.")
            return

        if data.startswith("depreject_"):
            did = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT id FROM deposits
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (did,))
                    if not cur.fetchone():
                        send(chat, "This deposit has already been processed.")
                        return

            set_state(uid, "reject_deposit", did)
            send(chat, f"Enter the rejection reason for deposit #{did}.")
            return

        if data.startswith("paydone_"):
            pid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT id FROM payouts
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (pid,))
                    if not cur.fetchone():
                        send(chat, "This payout has already been processed.")
                        return

            set_state(uid, "confirm_payout", pid)
            send(
                chat,
                f"Enter the actual payment reference for payout #{pid}.\n\n"
                "Only mark paid after confirming the transfer."
            )
            return

        if data.startswith("payreject_"):
            pid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT id FROM payouts
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (pid,))
                    if not cur.fetchone():
                        send(chat, "This payout has already been processed.")
                        return

            set_state(uid, "reject_payout", pid)
            send(chat, f"Enter the reason for declining payout #{pid}.")
            return

    except Exception:
        logging.exception("Admin callback failed")
        send(chat, "⚠️ This admin action could not be completed.")


# =========================================================
# ADMIN TEXT STATES
# =========================================================

ADMIN_TEXT_STATES = {
    "support_reply",
    "reject_task",
    "reject_deposit",
    "confirm_payout",
    "reject_payout",
    "admin_add_task_name",
    "admin_add_task_description",
    "admin_add_task_link",
    "admin_add_task_reward",
    "admin_bonus",
    "admin_broadcast",
    "admin_add_admin",
    "admin_remove_admin",
    "admin_referral_bonus"
}


def handle_admin_state(message):
    uid = message["from"]["id"]

    if not is_admin(uid):
        return False

    state = get_state(uid)
    kind = state["state"]

    if not kind:
        return False

    # IMPORTANT:
    # An administrator can also be using normal user workflows.
    # Unknown admin states must be passed to handle_user_state().
    if kind not in ADMIN_TEXT_STATES:
        if kind == "admin_remove_confirm":
            send(message["chat"]["id"], "Use the confirmation buttons to complete this action.")
            return True
        return False

    text = message.get("text", "").strip()
    chat = message["chat"]["id"]

    try:
        record_id = int(state["data"])
    except (ValueError, TypeError):
        record_id = 0

    if kind == "support_reply":
        if not text:
            send(chat, "Type a reply message, or /cancel.")
            return True

        try:
            target_id = int(state["data"])
        except (ValueError, TypeError):
            clear_state(uid)
            send(chat, "This support reply is invalid. Start again.")
            return True

        result = send(target_id, f"🆘 SUPPORT REPLY\n\n{text}")
        send(chat, "✅ Reply delivered." if result.get("ok") else "❌ Could not deliver the reply.")

    elif kind == "reject_task":
        if not text:
            send(chat, "Please enter a rejection reason.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE task_submissions
                    SET status='rejected',reason=%s,processed=NOW()
                    WHERE id=%s AND status='pending'
                    RETURNING user_id
                """, (text, record_id))
                row = cur.fetchone()

        if row:
            send(row["user_id"], f"❌ Task proof rejected.\n\nReason: {text}")
            send(chat, "Rejection processed.")
        else:
            send(chat, "This proof was already processed or could not be found.")

    elif kind == "reject_deposit":
        if not text:
            send(chat, "Please enter a rejection reason.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE deposits
                    SET status='rejected',reason=%s,processed=NOW()
                    WHERE id=%s AND status='pending'
                    RETURNING user_id
                """, (text, record_id))
                row = cur.fetchone()

        if row:
            send(row["user_id"], f"❌ Deposit rejected.\n\nReason: {text}")
            send(chat, "Deposit rejection processed.")
        else:
            send(chat, "This deposit was already processed.")

    elif kind == "confirm_payout":
        if len(text) < 3:
            send(chat, "Enter a valid payment reference.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE payouts
                    SET status='paid',reference=%s,processed=NOW()
                    WHERE id=%s AND status='pending'
                    RETURNING user_id,amount
                """, (text, record_id))
                row = cur.fetchone()

                if row:
                    add_transaction(
                        cur, row["user_id"], "payout_paid",
                        row["amount"],
                        f"Payout #{record_id}; reference {text}"
                    )

        if row:
            send(
                row["user_id"],
                f"✅ Your payout of ₦{row['amount']:,} has been marked paid.\n\nReference: {text}"
            )
            send(chat, "Payout marked paid. Only do this after confirming the transfer.")
        else:
            send(chat, "This payout was already processed.")

    elif kind == "reject_payout":
        if not text:
            send(chat, "Please enter a reason for declining the payout.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE payouts
                    SET status='rejected',reason=%s,processed=NOW()
                    WHERE id=%s AND status='pending'
                    RETURNING user_id,amount
                """, (text, record_id))
                row = cur.fetchone()

                if row:
                    cur.execute("DELETE FROM payout_referrals WHERE payout_id=%s", (record_id,))
                    cur.execute("""
                        UPDATE users SET balance=balance+%s WHERE id=%s
                    """, (row["amount"], row["user_id"]))
                    add_transaction(
                        cur, row["user_id"], "payout_refund",
                        row["amount"],
                        f"Declined payout #{record_id}; funds returned"
                    )

        if row:
            send(
                row["user_id"],
                f"❌ Payout declined.\n\nReason: {text}\n\n"
                f"₦{row['amount']:,} returned to your balance."
            )
            send(chat, "Payout declined and reserved balance refunded.")
        else:
            send(chat, "This payout was already processed.")

    elif kind == "admin_add_task_name":
        if len(text) < 2:
            send(chat, "Enter a valid task name.")
            return True

        set_state(uid, "admin_add_task_description", text)
        send(chat, "📝 Step 2 of 4\n\nEnter the task description.")
        return True

    elif kind == "admin_add_task_description":
        if len(text) < 3:
            send(chat, "Enter a longer task description.")
            return True

        set_state(uid, "admin_add_task_link", json.dumps({
            "title": state["data"], "description": text
        }))
        send(
            chat,
            "🔗 Step 3 of 4\n\nEnter the task link.\n\n"
            "If there is no link, send a single dash: -"
        )
        return True

    elif kind == "admin_add_task_link":
        if not text:
            send(chat, "Enter a task link or send -.")
            return True

        try:
            draft = json.loads(state["data"])
            title = draft["title"]
            description = draft["description"]
        except (ValueError, TypeError, KeyError):
            clear_state(uid)
            send(chat, "Task details were incomplete. Start Add Task again.")
            return True

        link = "" if text == "-" else text
        set_state(uid, "admin_add_task_reward", json.dumps({
            "title": title, "description": description, "link": link
        }))
        send(chat, "💰 Step 4 of 4\n\nEnter the reward for this task in naira. Numbers only.")
        return True

    elif kind == "admin_add_task_reward":
        reward = parse_amount(text)
        if reward is None or reward <= 0:
            send(chat, "Enter a valid task reward greater than ₦0.")
            return True

        try:
            draft = json.loads(state["data"])
            title = draft["title"]
            description = draft["description"]
            link = draft["link"]
        except (ValueError, TypeError, KeyError):
            clear_state(uid)
            send(chat, "Task details were incomplete. Start Add Task again.")
            return True
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO tasks(title,description,link,reward)
                    VALUES(%s,%s,%s,%s) RETURNING id
                """, (title, description, link, reward))
                task_id = cur.fetchone()["id"]
        send(chat, f"✅ Task added successfully.\n\nTask ID: {task_id}\nName: {title}\nReward: ₦{reward:,}")

    elif kind == "admin_bonus":
        amount = parse_amount(text)
        if amount is None or amount < 0:
            send(chat, "Enter a valid bonus amount.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO settings(key,value)
                    VALUES('daily_bonus',%s)
                    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value
                """, (str(amount),))

        send(chat, f"✅ Daily bonus set to ₦{amount:,}.")

    elif kind == "admin_broadcast":
        if not text:
            send(chat, "Enter a broadcast message.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM users WHERE blocked=FALSE")
                ids = [row["id"] for row in cur.fetchall()]

        sent_count = 0
        for user_id in ids:
            if api("sendMessage", {"chat_id": user_id, "text": text}).get("ok"):
                sent_count += 1

        send(chat, f"📣 Broadcast finished.\n\nSent: {sent_count}/{len(ids)}")

    elif kind == "admin_add_admin":
        try:
            new_id = int(text)
            if new_id <= 0:
                raise ValueError
        except ValueError:
            send(chat, "Enter a valid numeric Telegram user ID.")
            return True

        if new_id in ROOT_ADMIN_IDS:
            send(chat, "This user is already a permanent administrator.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM users WHERE id=%s", (new_id,))
                if not cur.fetchone():
                    send(chat, "This user must start the bot before being added as an admin.")
                    return True

                cur.execute("""
                    INSERT INTO bot_admins(user_id,added_by)
                    VALUES(%s,%s)
                    ON CONFLICT(user_id) DO NOTHING
                """, (new_id, uid))

        send(chat, f"✅ Administrator added.\n\nTelegram ID: {new_id}")
        send(new_id, "🛠 You have been added as a VIP BOT administrator.")

    elif kind == "admin_remove_admin":
        try:
            remove_id = int(text)
        except ValueError:
            send(chat, "Enter the numeric Telegram ID of the admin to remove.")
            return True

        if remove_id in ROOT_ADMIN_IDS:
            send(chat, "⛔ Permanent administrators cannot be removed.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    DELETE FROM bot_admins
                    WHERE user_id=%s
                    RETURNING user_id
                """, (remove_id,))
                removed = cur.fetchone()

        if removed:
            send(chat, f"✅ Administrator removed.\n\nTelegram ID: {remove_id}")
            send(remove_id, "Your VIP BOT administrator access has been removed.")
        else:
            send(chat, "That user is not a removable administrator.")

    elif kind == "admin_referral_bonus":
        amount = parse_amount(text)
        if amount is None or amount < 0:
            send(chat, "Enter a valid referral bonus amount.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO settings(key,value)
                    VALUES('referral_bonus',%s)
                    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value
                """, (str(amount),))

        send(
            chat,
            f"✅ Referral bonus setting saved: ₦{amount:,}.\n\n"
            "This setting applies to future eligible referrals."
        )

    else:
        return False

    clear_state(uid)
    return True


def show_user_search(chat, page=0):
    page = max(0, int(page))
    per_page = 3
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS n FROM users")
            total = int(cur.fetchone()["n"])
            cur.execute("""
                SELECT id,name,username,balance,vip_plan,joined
                FROM users ORDER BY joined DESC,id DESC
                LIMIT %s OFFSET %s
            """, (per_page, page * per_page))
            users = cur.fetchall()

    if not users:
        send(chat, "🔎 No users found on this page.")
        return

    lines = ["🔎 𝗨𝗦𝗘𝗥 𝗦𝗘𝗔𝗥𝗖𝗛", "━━━━━━━━━━━━━━━━━━",
             f"Users: {total}  |  Page {page + 1}"]
    for user in users:
        plan_key = user["vip_plan"] or "free"
        plan_name = VIP_PLANS.get(plan_key, {}).get("name", plan_key.upper())
        lines.append(
            f"\n🆔 ID: {user['id']}\n"
            f"👤 Telegram name: {user['name'] or 'Not set'}\n"
            f"🔹 Username: @{user['username'] or 'not set'}\n"
            f"💎 Plan: {plan_name}\n"
            f"💰 Balance: ₦{int(user['balance'] or 0):,}\n"
            f"📅 Registered: {user['joined']:%d %b %Y}"
        )
    nav = []
    if page > 0:
        nav.append({"text": "⬅️ Previous", "callback_data": f"usersearch_{page-1}"})
    if (page + 1) * per_page < total:
        nav.append({"text": "Next ➡️", "callback_data": f"usersearch_{page+1}"})
    rows = [nav] if nav else []
    rows.append([{"text": "🏠 Admin panel", "callback_data": "usersearch_home"}])
    send(chat, "\n".join(lines), inline(rows))


# =========================================================
# ADMIN MENU
# =========================================================

def handle_admin_text(message):
    uid = message["from"]["id"]
    chat = message["chat"]["id"]
    text = message.get("text", "").strip()

    if not is_admin(uid):
        return

    if text == "➕ Add Task":
        set_state(uid, "admin_add_task_name")
        send(
            chat,
            "➕ 𝗔𝗗𝗗 𝗧𝗔𝗦𝗞\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            "Step 1 of 4\n\n"
            "Enter the task name.\n\n"
            "Send /cancel to stop."
        )

    elif text == "➖ Remove Task":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id,title FROM tasks
                    WHERE active=TRUE ORDER BY id
                """)
                tasks = cur.fetchall()

        if not tasks:
            send(chat, "There are no active tasks to remove.")
            return

        rows = [[{
            "text": f"🗑 {task['title']} (#{task['id']})",
            "callback_data": f"remove_task_{task['id']}"
        }] for task in tasks]
        rows.append([{"text": "⬅️ Cancel", "callback_data": "cancel_remove"}])
        send(chat, "➖ 𝗥𝗘𝗠𝗢𝗩𝗘 𝗧𝗔𝗦𝗞\n\nSelect the task you want to remove.", inline(rows))

    elif text == "📥 Pending Proofs":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.id,s.user_id,s.photo_id,t.title,
                           u.name,u.username,u.joined,u.vip_plan,
                           COALESCE((SELECT SUM(d.amount) FROM deposits d
                                     WHERE d.user_id=u.id AND d.status IN ('approved','paid')),0) AS total_deposits
                    FROM task_submissions s
                    JOIN tasks t ON t.id=s.task_id
                    JOIN users u ON u.id=s.user_id
                    WHERE s.status='pending' ORDER BY s.id
                """)
                rows = cur.fetchall()

        if not rows:
            send(chat, "📥 No pending task proofs.")
            return

        for row in rows:
            send_photo(
                chat, row["photo_id"],
                f"📥 Proof #{row['id']}\n\n👤 User ID: {row['user_id']}\n"
                f"👤 Telegram name: {row['name'] or 'Not set'}\n"
                f"🔹 Username: @{row['username'] or 'not set'}\n"
                f"📅 Registered: {row['joined']:%d %b %Y}\n"
                f"💳 Total deposits: ₦{int(row['total_deposits'] or 0):,}\n"
                f"💎 VIP plan: {VIP_PLANS.get(row['vip_plan'], {}).get('name', row['vip_plan'])}\n"
                f"📋 Task: {row['title']}",
                inline([[
                    {"text": "✅ Approve", "callback_data": f"approve_{row['id']}"},
                    {"text": "❌ Reject", "callback_data": f"reject_{row['id']}"}
                ]])
            )

    elif text == "💳 Pending Deposits":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM deposits WHERE status='pending' ORDER BY id")
                rows = cur.fetchall()

        if not rows:
            send(chat, "💳 No pending deposits.")
            return

        for row in rows:
            send_photo(
                chat, row["receipt_photo"],
                f"💳 Deposit #{row['id']}\n\n👤 User: {row['user_id']}\n\n"
                f"💰 Claimed amount: ₦{row['amount']:,}\n\n"
                "Verify the actual payment independently.",
                inline([[
                    {"text": "✅ Verify & Credit", "callback_data": f"depapprove_{row['id']}"},
                    {"text": "❌ Reject", "callback_data": f"depreject_{row['id']}"}
                ]])
            )

    elif text == "💸 Pending Payouts":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM payouts WHERE status='pending' ORDER BY id")
                rows = cur.fetchall()

        if not rows:
            send(chat, "💸 No pending payouts.")
            return

        for row in rows:
            send(
                chat,
                f"💸 𝗣𝗔𝗬𝗢𝗨𝗧 #{row['id']}\n"
                "━━━━━━━━━━━━━━━━━━\n\n"
                f"👤 User: {row['user_id']}\n\n"
                f"💰 Amount: ₦{row['amount']:,}\n\n"
                f"🏦 Method: {row['method']}\n\n"
                f"👤 Account name: {row['account_name']}\n\n"
                f"🔢 Account number: {row['account_number']}",
                inline([[
                    {"text": "✅ Mark paid", "callback_data": f"paydone_{row['id']}"},
                    {"text": "❌ Decline & refund", "callback_data": f"payreject_{row['id']}"}
                ]])
            )

    elif text == "📊 Dashboard":
        with db() as conn:
            with conn.cursor() as cur:
                counts = {}
                queries = {
                    "users": "SELECT COUNT(*) AS n FROM users",
                    "tasks": "SELECT COUNT(*) AS n FROM tasks WHERE active=TRUE",
                    "deposits": "SELECT COUNT(*) AS n FROM deposits WHERE status='pending'",
                    "payouts": "SELECT COUNT(*) AS n FROM payouts WHERE status='pending'",
                    "proofs": "SELECT COUNT(*) AS n FROM task_submissions WHERE status='pending'"
                }
                for key, query in queries.items():
                    cur.execute(query)
                    counts[key] = cur.fetchone()["n"]

        send(
            chat,
            "📊 𝗔𝗗𝗠𝗜𝗡 𝗗𝗔𝗦𝗛𝗕𝗢𝗔𝗥𝗗\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"👥 Registered users: {counts['users']}\n\n"
            f"📋 Active tasks: {counts['tasks']}\n\n"
            f"📥 Pending proofs: {counts['proofs']}\n\n"
            f"💳 Pending deposits: {counts['deposits']}\n\n"
            f"💸 Pending payouts: {counts['payouts']}",
            admin_keyboard()
        )

    elif text == "🔎 User Search":
        show_user_search(chat, 0)

    elif text == "🎁 Set Daily Bonus":
        set_state(uid, "admin_bonus")
        send(chat, "🎁 𝗦𝗘𝗧 𝗗𝗔𝗜𝗟𝗬 𝗕𝗢𝗡𝗨𝗦\n\nEnter the daily bonus amount in naira.\n\nSend 0 to disable.")

    elif text == "👤 Add Admin":
        set_state(uid, "admin_add_admin")
        send(chat, "👤 𝗔𝗗𝗗 𝗔𝗗𝗠𝗜𝗡\n\nEnter the user's numeric Telegram ID.\n\nThe user must have started the bot first.")

    elif text == "➖ Remove Admin":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT user_id FROM bot_admins
                    ORDER BY added_at
                """)
                admins = cur.fetchall()

        if not admins:
            send(chat, "There are no additional administrators to remove.")
            return

        set_state(uid, "admin_remove_admin")
        send(
            chat,
            "➖ 𝗥𝗘𝗠𝗢𝗩𝗘 𝗔𝗗𝗠𝗜𝗡\n\n"
            "Send the Telegram ID of the administrator to remove.\n\n"
            "Additional administrators:\n" +
            "\n".join(str(row["user_id"]) for row in admins)
        )

    elif text == "🎁 Referral Bonus":
        send(
            chat,
            "🎁 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗕𝗢𝗡𝗨𝗦\n\n"
            "Fixed referral reward: ₦200.\n\n"
            "It is credited to the referrer only after the invited user purchases a VIP plan."
        )

    elif text == "📣 Broadcast":
        set_state(uid, "admin_broadcast")
        send(chat, "📣 𝗕𝗥𝗢𝗔𝗗𝗖𝗔𝗦𝗧\n\nSend the message you want to broadcast to all users.")

    elif text == "🏠 Home":
        clear_state(uid)
        send(chat, "🏠 Main menu", home_keyboard())


# =========================================================
# USER STATES
# =========================================================

def handle_user_state(message, state):
    uid = message["from"]["id"]
    chat = message["chat"]["id"]
    text = message.get("text", "").strip()
    current = state["state"]

    if current == "task_photo":
        if message.get("photo"):
            submit_task_photo(message, uid, chat)
        else:
            send(chat, "Please send your task screenshot as a photo.")
        return

    if current == "settings_account_name":
        if len(text) < 2:
            send(chat, "Enter a valid account name.")
            return
        set_state(uid, "settings_account_number", text)
        send(chat, "🔢 Enter your account number:")
        return

    if current == "settings_account_number":
        if not text.isdigit() or len(text) < 8:
            send(chat, "Enter a valid account number.")
            return
        set_state(uid, "settings_account_method", state["data"] + "|" + text)
        send(chat, "🏦 Choose your payout method:", payout_method_keyboard())
        return

    if current == "settings_account_method":
        send(chat, "Please select a method using the buttons.")
        return

    if current == "deposit_amount":
        amount = parse_amount(text)
        if amount is None or amount < 100:
            send(chat, "Enter a valid amount of at least ₦100.")
            return

        set_state(uid, "deposit_receipt", amount)
        send(
            chat,
            "💳 𝗗𝗘𝗣𝗢𝗦𝗜𝗧 𝗜𝗡𝗦𝗧𝗥𝗨𝗖𝗧𝗜𝗢𝗡𝗦\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💰 Amount: ₦{amount:,}\n\n"
            f"🏦 Payment details:\n{PAYMENT_INSTRUCTIONS}\n\n"
            "📸 After payment, send your payment screenshot here.\n\n"
            "Your balance will only be credited after verification."
        )
        return

    if current == "deposit_receipt":
        if not message.get("photo"):
            send(chat, "Please send the receipt as a photo, or /cancel.")
            return

        try:
            amount = int(state["data"])
        except (ValueError, TypeError):
            clear_state(uid)
            send(chat, "Your deposit session is invalid. Please start again.")
            return

        photo = message["photo"][-1]["file_id"]

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO deposits(user_id,amount,receipt_photo)
                    VALUES(%s,%s,%s) RETURNING id
                """, (uid, amount, photo))
                deposit_id = cur.fetchone()["id"]

        clear_state(uid)

        for admin_id in all_admin_ids():
            send_photo(
                admin_id, photo,
                f"💳 DEPOSIT REQUEST #{deposit_id}\n\n"
                f"👤 User: {uid}\n\n💰 Claimed amount: ₦{amount:,}\n\n"
                "Verify payment independently.",
                inline([[
                    {"text": "✅ Verify & Credit", "callback_data": f"depapprove_{deposit_id}"},
                    {"text": "❌ Reject", "callback_data": f"depreject_{deposit_id}"}
                ]])
            )

        send(chat, "✅ Deposit request submitted for verification.\n\nYour balance has not been credited yet.")
        return

    if current == "payout_amount":
        amount = parse_amount(text)
        user = get_user(uid)

        if amount is None or amount < MIN_WITHDRAWAL or amount > MAX_WITHDRAWAL:
            send(chat, f"Enter an amount between ₦{MIN_WITHDRAWAL:,} and ₦{MAX_WITHDRAWAL:,} per withdrawal.")
            return

        if not user or amount > int(user["balance"]):
            balance = int(user["balance"]) if user else 0
            send(chat, f"❌ Insufficient funds. Available balance: ₦{balance:,}.")
            return

        set_state(uid, "payout_account_name", str(amount))
        send(chat, "👤 Enter your full account name:")
        return

    if current == "payout_account_name":
        if len(text) < 2:
            send(chat, "Please enter the full account name.")
            return

        set_state(uid, "payout_account_number", state["data"] + "|" + text)
        send(chat, "🔢 Enter your account number:")
        return

    if current == "payout_account_number":
        if not text.isdigit() or len(text) < 8:
            send(chat, "Enter a valid account number.")
            return

        amount, name = state["data"].split("|", 1)
        set_state(uid, "payout_method", f"{amount}|{name}|{text}")
        send(
            chat,
            "🏦 𝗦𝗘𝗟𝗘𝗖𝗧 𝗣𝗔𝗬𝗢𝗨𝗧 𝗠𝗘𝗧𝗛𝗢𝗗\n\n"
            "Choose your bank or wallet:",
            payout_method_keyboard()
        )
        return

    if current == "payout_method":
        send(chat, "Please select a payout method using the buttons.")
        return

    if current == "support":
        send_support_message(message, uid, chat)
        return


# =========================================================
# CALLBACKS
# =========================================================

def handle_callback(query):
    data = query.get("data", "")
    uid = query["from"]["id"]
    message = query.get("message") or {}
    chat_info = message.get("chat") or {}
    chat = chat_info.get("id")

    answer_callback(query["id"])

    # All bot controls are private-chat only.
    if not chat or chat_info.get("type") != "private":
        return

    if data == "check_membership":
        if member_check(uid):
            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("UPDATE users SET membership_verified=TRUE WHERE id=%s", (uid,))
            # Membership completion always opens the ordinary user menu.
            # Admins must explicitly send /admin to open the admin panel.
            send(chat, "✅ Membership verified. Welcome!", home_keyboard())
        else:
            ask_to_join(chat, uid)
        return

    if data == "back_home":
        clear_state(uid)
        send(chat, "🏠 Main menu", main_keyboard(uid))
        return

    if data == "start_deposit":
        if user_allowed(uid, chat):
            start_deposit(chat, uid)
        return

    if data == "edit_payout":
        if not user_allowed(uid, chat):
            return
        set_state(uid, "settings_account_name")
        send(chat, "👤 Enter the account holder's full name.\n\nSend /cancel to stop.")
        return

    if data.startswith("supportreply_"):
        if not is_admin(uid):
            answer_callback(query["id"], "Not authorized.")
            return

        target_id = data.split("_", 1)[1]
        if not target_id.isdigit():
            answer_callback(query["id"], "Invalid support request.")
            return

        set_state(uid, "support_reply", target_id)
        send(chat, f"✉️ Type your reply to user {target_id}.\n\nSend /cancel to stop.")
        return

    if data.startswith("vip_"):
        if not user_allowed(uid, chat):
            return

        key = data[4:]
        plan = VIP_PLANS.get(key)
        if not plan:
            return

        user = get_user(uid)
        if active_vip(user):
            send(
                chat,
                "⛔ 𝗔𝗖𝗧𝗜𝗩𝗘 𝗩𝗜𝗣 𝗠𝗘𝗠𝗕𝗘𝗥𝗦𝗛𝗜𝗣\n\n"
                f"Your {user['vip_plan'].upper()} plan is still active.\n\n"
                f"Expiry: {user['vip_until']:%d %b %Y %H:%M} UTC"
            )
            return

        limit = DAILY_TASK_LIMITS.get(key, 1)
        send(
            chat,
            f"💎 𝗣𝗟𝗔𝗡: {plan['name']}\n\n"
            f"💳 Price: ₦{plan['price']:,}\n\n"
            f"⏳ Duration: {plan['days']} days\n\n"
            f"📝 Writing tasks per day: {limit}\n\n"
            "💰 Each task has its own reward, shown before screenshot submission.\n\n"
            f"⭐ Benefits: {plan['perks']}\n\n"
            "Task rewards require valid completion and approval.",
            inline([
                [{"text": f"💎 Activate for ₦{plan['price']:,}", "callback_data": f"buy_{key}"}],
                [{"text": "⬅️ Back", "callback_data": "back_vips"}]
            ])
        )
        return

    if data == "back_vips":
        show_vips(chat)
        return

    if data.startswith("buy_"):
        if user_allowed(uid, chat):
            buy_plan(chat, uid, data[4:])
        return

    if data.startswith("submit_task_"):
        if not user_allowed(uid, chat):
            return
        try:
            task_id = int(data.rsplit("_", 1)[1])
        except ValueError:
            return
        start_task_submission(uid, chat, task_id)
        return

    if data.startswith("task_"):
        if not user_allowed(uid, chat):
            return
        try:
            task_id = int(data.split("_", 1)[1])
        except ValueError:
            return
        choose_task(uid, chat, task_id)
        return

    if data.startswith("payoutbank_"):
        if not user_allowed(uid, chat):
            return

        method = data[len("payoutbank_"):]
        if method not in NIGERIAN_BANKS:
            answer_callback(query["id"], "Invalid payout method.")
            return

        state = get_state(uid)

        if state["state"] == "settings_account_method":
            try:
                name, number = state["data"].split("|", 1)
            except ValueError:
                clear_state(uid)
                send(chat, "Your account details are invalid. Please start again.")
                return

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE users
                        SET payout_method=%s,account_name=%s,account_number=%s
                        WHERE id=%s
                    """, (method, name, number, uid))

            clear_state(uid)
            send(chat, "✅ Payout account details saved.")
            return

        if state["state"] == "payout_method":
            submit_payout(uid, chat, method)
            return

        answer_callback(query["id"], "Start a payout request first.")
        return

    if data.startswith("remove_task_"):
        if not is_admin(uid):
            answer_callback(query["id"], "Not authorized.")
            return

        try:
            task_id = int(data.split("_", 2)[2])
        except ValueError:
            return

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id,title FROM tasks WHERE id=%s AND active=TRUE",
                    (task_id,)
                )
                task = cur.fetchone()

        if not task:
            send(chat, "This task is no longer active.")
            return

        set_state(uid, "admin_remove_confirm", task_id)
        send(
            chat,
            f"⚠️ 𝗥𝗘𝗠𝗢𝗩𝗘 𝗧𝗔𝗦𝗞\n\nTask: {task['title']}\n\n"
            "Are you sure you want to remove it?",
            inline([
                [{"text": "✅ Yes, remove task", "callback_data": f"confirm_remove_{task_id}"}],
                [{"text": "❌ Cancel", "callback_data": "cancel_remove"}]
            ])
        )
        return

    if data.startswith("confirm_remove_"):
        if not is_admin(uid):
            return

        try:
            task_id = int(data.split("_", 2)[2])
        except ValueError:
            return

        state = get_state(uid)
        if state["state"] != "admin_remove_confirm" or state["data"] != str(task_id):
            send(chat, "This removal request is no longer active.")
            return

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE tasks SET active=FALSE
                    WHERE id=%s AND active=TRUE
                    RETURNING title
                """, (task_id,))
                task = cur.fetchone()

        clear_state(uid)
        send(chat, f"✅ Task removed: {task['title']}" if task else "Task was already removed or could not be found.")
        return

    if data == "cancel_remove":
        if is_admin(uid):
            clear_state(uid)
            send(chat, "Task removal cancelled.", admin_keyboard())
        return

    admin_callback(data, chat, uid)


# =========================================================
# MESSAGE HANDLING
# =========================================================

def handle_text(message):
    tg_user = message.get("from", {})

    if not tg_user or tg_user.get("is_bot"):
        return

    uid = tg_user["id"]
    chat_info = message.get("chat") or {}
    chat = chat_info.get("id")

    # Allow administrators to reply to support tickets directly in the
    # configured support group. Other group messages remain ignored.
    if chat_info.get("type") != "private":
        if is_admin(uid) and message.get("reply_to_message"):
            replied_id = message["reply_to_message"].get("message_id")
            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT user_id FROM support_messages WHERE admin_message_id=%s",
                        (replied_id,)
                    )
                    ticket = cur.fetchone()
            if ticket:
                copied = api("copyMessage", {
                    "chat_id": ticket["user_id"],
                    "from_chat_id": chat,
                    "message_id": message["message_id"]
                })
                send(chat, "✅ Support reply delivered." if copied.get("ok") else "❌ Could not deliver the reply.")
        return

    text = message.get("text", "").strip()

    if text.startswith("/start"):
        parts = text.split(maxsplit=1)
        start_arg = parts[1] if len(parts) > 1 else ""

        register(tg_user, start_arg)
        clear_state(uid)
        # Every /start shows all three channels. The check button opens
        # the main menu once the two required channels are joined.
        ask_to_join(chat, uid)
        return

    if text == "/admin":
        if not is_admin(uid):
            send(chat, "⛔ Unauthorized. This command is for administrators.")
            return

        register(tg_user)
        clear_state(uid)
        send(
            chat,
            "🛠 𝗔𝗗𝗠𝗜𝗡 𝗣𝗔𝗡𝗘𝗟\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"Administrator ID: {uid}",
            admin_keyboard()
        )
        return

    if text == "/cancel":
        clear_state(uid)
        send(chat, "❌ Current action cancelled.", main_keyboard(uid))
        return

    register(tg_user)

    # Replying directly to a forwarded support message works for every admin.
    if is_admin(uid) and message.get("reply_to_message"):
        replied_id = message["reply_to_message"].get("message_id")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT user_id FROM support_messages WHERE admin_message_id=%s",
                    (replied_id,)
                )
                ticket = cur.fetchone()

        if ticket:
            copied = api("copyMessage", {
                "chat_id": ticket["user_id"],
                "from_chat_id": chat,
                "message_id": message["message_id"]
            })
            send(chat, "✅ Reply delivered." if copied.get("ok") else "❌ Could not deliver the reply.")
            return

    commands = menu_commands()
    state = get_state(uid)

    # Admin menu actions are explicit navigation. They can replace an
    # unfinished admin action, but normal user states must reach user handler.
    admin_menu_items = {
        "➕ Add Task", "➖ Remove Task", "📥 Pending Proofs",
        "💳 Pending Deposits", "💸 Pending Payouts", "📊 Dashboard",
        "🔎 User Search", "🎁 Set Daily Bonus", "👤 Add Admin",
        "➖ Remove Admin", "🎁 Referral Bonus", "📣 Broadcast",
        "🏠 Home"
    }

    if is_admin(uid) and text in admin_menu_items:
        clear_state(uid)
        handle_admin_text(message)
        return

    # FIX: Route only recognized admin states to the admin handler.
    # If the admin is in deposit_amount, payout_amount, support, etc.,
    # handle_admin_state returns False and the user handler receives it.
    if is_admin(uid) and handle_admin_state(message):
        return

    if not user_allowed(uid, chat):
        return

    state = get_state(uid)

    # Do not silently cancel an active workflow when a menu label is typed.
    # Only /cancel explicitly cancels an active workflow.
    if state["state"] and text in commands:
        send(
            chat,
            "⚠️ You have an unfinished action.\n\n"
            "Please complete the current step or send /cancel."
        )
        return

    if state["state"]:
        handle_user_state(message, state)
        return

    if text == "👤 Profile":
        show_profile(chat, uid)

    elif text == "💵 My Earnings":
        show_earnings(chat, uid)

    elif text in ("📋 Tasks", "📋 Task"):
        show_tasks(chat, uid)

    elif text == "💎 VIP Plans":
        show_vips(chat)

    elif text == "➕ Add Funds":
        start_deposit(chat, uid)

    elif text == "💸 Fund Payout":
        start_payout(chat, uid)

    elif text == "📜 Transactions":
        show_transactions(chat, uid)

    elif text == "🎁 Claim Bonus":
        claim_bonus(chat, uid)

    elif text == "👥 Refer & Earn":
        bot_username = api("getMe").get("result", {}).get("username", "")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS n FROM users WHERE referrer=%s AND membership_verified=TRUE",
                    (uid,)
                )
                count = cur.fetchone()["n"]

        referral_bonus = REFERRAL_REWARD

        send(
            chat,
            "👥 𝗥𝗘𝗙𝗘𝗥 & 𝗘𝗔𝗥𝗡\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🔗 Your invite link:\nhttps://t.me/{bot_username}?start=ref_{uid}\n\n"
            f"🎉 Invited users: {count}\n\n"
            f"🎁 Referral reward: ₦{referral_bonus:,}\n\n"
            "The reward is credited only after your invited user purchases a VIP plan.\n\n"
            "Share your link with new users."
        )

    elif text == "⚙️ Account Settings":
        user = get_user(uid)
        send(
            chat,
            "⚙️ 𝗔𝗖𝗖𝗢𝗨𝗡𝗧 𝗦𝗘𝗧𝗧𝗜𝗡𝗚𝗦\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🏦 Saved method: {user['payout_method'] or 'Not set'}\n\n"
            f"👤 Account name: {user['account_name'] or 'Not set'}\n\n"
            f"🔢 Account number: {user['account_number'] or 'Not set'}",
            inline([
                [{"text": "✏️ Edit payout details", "callback_data": "edit_payout"}],
                [{"text": "⬅️ Back", "callback_data": "back_home"}]
            ])
        )
        send_bonus_status(chat, uid)

    elif text == "🆘 Support":
        set_state(uid, "support")
        send(
            chat,
            "🆘 𝗦𝗨𝗣𝗣𝗢𝗥𝗧\n\n"
            "Send your message to support.\n\n"
            "Type /cancel to stop."
        )

    elif message.get("photo"):
        submit_task_photo(message, uid, chat)

    else:
        send(chat, "Choose an option from the menu.", main_keyboard(uid))


# =========================================================
# WEBHOOK
# =========================================================

@app.get("/")
def health():
    return "VIP BOT is running.", 200


def _process_update(update):
    started = time.monotonic()
    try:
        if "message" in update:
            message = update["message"]
            if not message.get("from", {}).get("is_bot"):
                handle_text(message)

        elif "callback_query" in update:
            handle_callback(update["callback_query"])

    except Exception:
        logging.exception("Background webhook update failed")
        message = update.get("message") or {}
        chat = (message.get("chat") or {}).get("id")
        callback = update.get("callback_query") or {}
        callback_chat = (
            (callback.get("message") or {}).get("chat") or {}
        ).get("id")
        target_chat = chat or callback_chat
        if target_chat:
            send(
                target_chat,
                "⚠️ Something went wrong while processing that request. "
                "Please try again. If the problem continues, contact support."
            )
    finally:
        elapsed = time.monotonic() - started
        logging.info("Update processed in %.3fs", elapsed)
        _update_slots.release()


@app.post("/webhook/" + WEBHOOK_SECRET)
def webhook():
    update = request.get_json(silent=True) or {}

    # If the local queue is full, return 503 so Telegram can retry instead of
    # silently dropping the update. Otherwise acknowledge immediately.
    if not _update_slots.acquire(blocking=False):
        logging.warning("Webhook queue full; asking Telegram to retry")
        return jsonify(ok=False, retry=True), 503

    try:
        _update_executor.submit(_process_update, update)
    except Exception:
        _update_slots.release()
        logging.exception("Could not queue Telegram update")
        return jsonify(ok=False), 503

    return jsonify(ok=True, queued=True), 200


# =========================================================
# STARTUP
# =========================================================

init_db()

if BASE_URL:
    webhook_result = api("setWebhook", {
        "url": f"{BASE_URL}/webhook/{WEBHOOK_SECRET}",
        "allowed_updates": ["message", "callback_query"],
        "drop_pending_updates": False
    })
    logging.info("Webhook registration result: %s", webhook_result)
else:
    logging.warning(
        "RENDER_EXTERNAL_URL is not set. Webhook registration skipped."
    )
