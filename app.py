import os
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation

import requests
import psycopg2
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

ADMIN_IDS = {
    9135216798,
    8762684391,
    6939310373
}

ADMIN_ID = 9135216798
SUPPORT_ID = int(os.environ.get("SUPPORT_ID", "-1005696199804"))

BOT_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

PAYMENT_INSTRUCTIONS = os.environ.get(
    "PAYMENT_INSTRUCTIONS",
    "SmartCash: 9077729199\nAccount name: Kash Cash"
)

CHANNELS = [
    {
        "name": "Developer",
        "chat_id": "@vip_bot_officials",
        "url": "https://t.me/vip_bot_officials"
    },
    {
        "name": "Sponsor",
        "chat_id": "@Elior_updates",
        "url": "https://t.me/Elior_updates"
    },
    {
        "name": "Support",
        "chat_id": SUPPORT_ID,
        "url": "https://t.me/+LpkNFHo2DXxlMTY0"
    }
]

VIP_PLANS = {
    "free": {
        "name": "FREE",
        "price": 0,
        "days": 0,
        "perks": "Standard access"
    },
    "vip1": {
        "name": "VIP 1",
        "price": 500,
        "days": 8,
        "perks": "Up to 3 writing tasks per day"
    },
    "vip2": {
        "name": "VIP 2",
        "price": 1000,
        "days": 8,
        "perks": "Up to 6 writing tasks per day"
    },
    "vip3": {
        "name": "VIP 3",
        "price": 1500,
        "days": 8,
        "perks": "Up to 9 writing tasks per day"
    },
    "vip4": {
        "name": "VIP 4",
        "price": 2000,
        "days": 8,
        "perks": "Up to 12 writing tasks per day"
    }
}

DAILY_TASK_LIMITS = {
    "free": 1,
    "vip1": 3,
    "vip2": 6,
    "vip3": 9,
    "vip4": 12
}

TASK_REWARD = 40
MIN_WITHDRAWAL = 500

NIGERIAN_BANKS = [
    "Access Bank",
    "Citibank Nigeria",
    "Ecobank Nigeria",
    "Fidelity Bank",
    "First Bank of Nigeria",
    "First City Monument Bank",
    "Globus Bank",
    "Guaranty Trust Bank",
    "Keystone Bank",
    "Lotus Bank",
    "Moniepoint Microfinance Bank",
    "Opay",
    "Palmpay",
    "Parallex Bank",
    "Polaris Bank",
    "PremiumTrust Bank",
    "Providus Bank",
    "Stanbic IBTC Bank",
    "Standard Chartered Bank",
    "Sterling Bank",
    "SunTrust Bank",
    "Union Bank",
    "United Bank for Africa",
    "Unity Bank",
    "Wema Bank",
    "Zenith Bank",
    "SmartCash"
]


# =========================================================
# DATABASE
# =========================================================

def connect():
    return psycopg2.connect(
        DATABASE_URL,
        cursor_factory=RealDictCursor,
        connect_timeout=10
    )


@contextmanager
def db():
    conn = connect()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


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
        active BOOLEAN NOT NULL DEFAULT TRUE,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS task_submissions (
        id SERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        task_id INTEGER NOT NULL REFERENCES tasks(id),
        photo_id TEXT,
        status TEXT NOT NULL DEFAULT 'awaiting_photo',
        reward BIGINT NOT NULL DEFAULT 40,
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

    ALTER TABLE users ADD COLUMN IF NOT EXISTS total_task_rewards BIGINT NOT NULL DEFAULT 0;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS referrer BIGINT;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS vip_plan TEXT NOT NULL DEFAULT 'free';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS vip_until TIMESTAMP;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS blocked BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE users ADD COLUMN IF NOT EXISTS payout_method TEXT NOT NULL DEFAULT '';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS account_name TEXT NOT NULL DEFAULT '';
    ALTER TABLE users ADD COLUMN IF NOT EXISTS account_number TEXT NOT NULL DEFAULT '';

    ALTER TABLE task_submissions ADD COLUMN IF NOT EXISTS reason TEXT;
    ALTER TABLE task_submissions ADD COLUMN IF NOT EXISTS processed TIMESTAMP;

    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS method TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS account_name TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS account_number TEXT NOT NULL DEFAULT '';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending';
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS reason TEXT;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS reference TEXT;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP;
    ALTER TABLE payouts ADD COLUMN IF NOT EXISTS processed TIMESTAMP;

    INSERT INTO settings(key,value)
    VALUES('daily_bonus','0')
    ON CONFLICT(key) DO NOTHING;
    """

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)

            # Remove the old permanent user/task uniqueness constraint.
            cur.execute("""
                SELECT conname
                FROM pg_constraint
                WHERE conrelid='task_submissions'::regclass
                  AND contype='u'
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

        response = requests.post(
            f"{BOT_API}/{method}",
            json=payload,
            timeout=(5, 12)
        )

        result = response.json()

        if not result.get("ok"):
            logging.warning(
                "Telegram API %s failed: %s",
                method,
                result
            )

        return result

    except Exception:
        logging.exception("Telegram API request failed: %s", method)
        return {"ok": False}


def send(chat_id, text, keyboard=None):
    payload = {
        "chat_id": chat_id,
        "text": text
    }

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
    return uid in ADMIN_IDS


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
            [{"text": "👥 Users"}, {"text": "🎁 Set Daily Bonus"}],
            [{"text": "📣 Broadcast"}],
            [{"text": "🏠 Home"}]
        ],
        "resize_keyboard": True
    }


def main_keyboard(uid):
    return admin_keyboard() if is_admin(uid) else home_keyboard()


def menu_commands():
    return {
        "👤 Profile",
        "💵 My Earnings",
        "📋 Tasks",
        "📋 Task",
        "💎 VIP Plans",
        "➕ Add Funds",
        "💸 Fund Payout",
        "📜 Transactions",
        "🎁 Claim Bonus",
        "👥 Refer & Earn",
        "⚙️ Account Settings",
        "🆘 Support",
        "📊 Dashboard",
        "➕ Add Task",
        "➖ Remove Task",
        "📥 Pending Proofs",
        "💳 Pending Deposits",
        "💸 Pending Payouts",
        "👥 Users",
        "🎁 Set Daily Bonus",
        "📣 Broadcast",
        "🏠 Home"
    }


# =========================================================
# USER STATE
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
            cur.execute("""
                SELECT state,data
                FROM states
                WHERE user_id=%s
            """, (uid,))

            return cur.fetchone() or {
                "state": "",
                "data": ""
            }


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

    if start_arg.startswith("ref_"):
        try:
            candidate = int(start_arg[4:])
            if candidate != uid:
                referrer = candidate
        except ValueError:
            pass

    notify_ref = None
    referral_count = 0

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM users WHERE id=%s",
                (uid,)
            )

            existing = cur.fetchone()

            if not existing:
                valid_ref = False

                if referrer:
                    cur.execute(
                        "SELECT id FROM users WHERE id=%s",
                        (referrer,)
                    )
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
                    notify_ref = referrer

                    cur.execute("""
                        SELECT COUNT(*) AS n
                        FROM users
                        WHERE referrer=%s
                    """, (referrer,))

                    referral_count = cur.fetchone()["n"]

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

    if notify_ref:
        send(
            notify_ref,
            "🎉 New referral joined successfully!\n\n"
            f"👥 Your invited users: {referral_count}"
        )


def member_check(uid):
    if is_admin(uid):
        return True

    for channel in CHANNELS:
        result = api("getChatMember", {
            "chat_id": channel["chat_id"],
            "user_id": uid
        })

        status = (result.get("result") or {}).get("status")

        if not result.get("ok") or status not in (
            "member",
            "administrator",
            "creator"
        ):
            return False

    return True


def ask_to_join(chat):
    rows = []

    for channel in CHANNELS:
        rows.append([{
            "text": f"📢 Join {channel['name']}",
            "url": channel["url"]
        }])

    rows.append([{
        "text": "✅ Check membership",
        "callback_data": "check_membership"
    }])

    send(
        chat,
        "🔒 𝗝𝗢𝗜𝗡 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗠𝗘𝗡𝗧\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "Please join all three required channels:\n\n"
        "1. Developer\n"
        "2. Sponsor\n"
        "3. Support\n\n"
        "After joining, tap Check membership.",
        inline(rows)
    )


def get_user(uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM users WHERE id=%s",
                (uid,)
            )
            return cur.fetchone()


def user_allowed(uid, chat):
    user = get_user(uid)

    if not user:
        send(chat, "Send /start first.")
        return False

    if user["blocked"] and not is_admin(uid):
        send(
            chat,
            "⛔ Your account is currently restricted. Contact support."
        )
        return False

    if not member_check(uid):
        ask_to_join(chat)
        return False

    return True


# =========================================================
# USER INFORMATION
# =========================================================

def show_profile(chat, uid):
    user = get_user(uid)

    if not user:
        send(chat, "Account not found. Send /start.")
        return

    plan = user["vip_plan"].upper()

    expiry = (
        user["vip_until"].strftime("%d %b %Y %H:%M")
        if user["vip_until"]
        else "No expiry"
    )

    username = (
        "@" + user["username"]
        if user["username"]
        else "Not set"
    )

    send(
        chat,
        "👤 𝗠𝗬 𝗣𝗥𝗢𝗙𝗜𝗟𝗘\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 Full name: {user['name']}\n\n"
        f"🔹 Username: {username}\n\n"
        f"🆔 Telegram ID: {uid}\n\n"
        f"📅 Registered: {user['joined']:%d %b %Y}\n\n"
        f"💎 Membership: {plan}\n\n"
        f"⏳ VIP expiry: {expiry}"
    )


def show_earnings(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT balance,total_task_rewards
                FROM users
                WHERE id=%s
            """, (uid,))

            user = cur.fetchone()

            if not user:
                send(chat, "Account not found.")
                return

            cur.execute("""
                SELECT
                    COALESCE(SUM(CASE
                        WHEN kind='task_reward'
                        THEN amount ELSE 0 END),0) AS tasks,

                    COALESCE(SUM(CASE
                        WHEN kind='referral_bonus'
                        THEN amount ELSE 0 END),0) AS referrals,

                    COALESCE(SUM(CASE
                        WHEN kind='daily_bonus'
                        THEN amount ELSE 0 END),0) AS bonuses

                FROM transactions
                WHERE user_id=%s
            """, (uid,))

            totals = cur.fetchone()

    task_total = max(
        int(user["total_task_rewards"] or 0),
        int(totals["tasks"] or 0)
    )

    referral_total = int(totals["referrals"] or 0)
    bonus_total = int(totals["bonuses"] or 0)

    total_earned = (
        task_total +
        referral_total +
        bonus_total
    )

    send(
        chat,
        "💵 𝗠𝗬 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"💰 Available balance: ₦{int(user['balance']):,}\n\n"
        "📊 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦 𝗕𝗥𝗘𝗔𝗞𝗗𝗢𝗪𝗡\n\n"
        f"📝 Task earnings: ₦{task_total:,}\n\n"
        f"👥 Referral earnings: ₦{referral_total:,}\n\n"
        f"🎁 Bonus earnings: ₦{bonus_total:,}\n\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"🏆 Total earned: ₦{total_earned:,}\n\n"
        "Rewards are credited after the applicable approval."
    )


def active_vip(user):
    return bool(
        user
        and user["vip_plan"] != "free"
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
            f"💵 Possible approved-task rewards: "
            f"up to ₦{limit * TASK_REWARD:,}/day\n\n"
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

    rows.append([{
        "text": "⬅️ Back",
        "callback_data": "back_home"
    }])

    send(chat, "\n".join(lines), inline(rows))


def buy_plan(chat, uid, key):
    plan = VIP_PLANS.get(key)

    if not plan or key == "free":
        send(chat, "Please choose a valid VIP plan.")
        return

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT *
                FROM users
                WHERE id=%s
                FOR UPDATE
            """, (uid,))

            user = cur.fetchone()

            if not user:
                send(chat, "Account not found. Send /start.")
                return

            now = datetime.utcnow()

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
                        [{
                            "text": "➕ Add Funds",
                            "callback_data": "start_deposit"
                        }],
                        [{
                            "text": "⬅️ Back",
                            "callback_data": "back_vips"
                        }]
                    ])
                )
                return

            expiry = now + timedelta(days=plan["days"])

            cur.execute("""
                UPDATE users
                SET balance=balance-%s,
                    vip_plan=%s,
                    vip_until=%s
                WHERE id=%s
            """, (price, key, expiry, uid))

            add_transaction(
                cur,
                uid,
                "membership_purchase",
                price,
                f"{plan['name']} membership for {plan['days']} days"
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

def show_tasks(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) AS n
                FROM task_submissions
                WHERE user_id=%s
                  AND created::date=CURRENT_DATE
            """, (uid,))

            used = cur.fetchone()["n"]

            cur.execute(
                "SELECT * FROM users WHERE id=%s",
                (uid,)
            )

            user = cur.fetchone()

            if not user:
                send(chat, "Account not found.")
                return

            plan_key = (
                user["vip_plan"]
                if active_vip(user)
                else "free"
            )

            limit = DAILY_TASK_LIMITS.get(plan_key, 1)

            if used >= limit:
                send(
                    chat,
                    "📋 You've reached today's task limit. "
                    "Please check again tomorrow."
                )
                return

            cur.execute("""
                SELECT t.*
                FROM tasks t
                WHERE t.active=TRUE
                AND NOT EXISTS (
                    SELECT 1
                    FROM task_submissions s
                    WHERE s.task_id=t.id
                      AND s.user_id=%s
                      AND s.status IN (
                          'awaiting_photo',
                          'pending',
                          'approved'
                      )
                )
                ORDER BY t.id
            """, (uid,))

            tasks = cur.fetchall()

    if not tasks:
        send(chat, "📋 No new tasks are available right now.")
        return

    send(chat, "📋 𝗔𝗩𝗔𝗜𝗟𝗔𝗕𝗟𝗘 𝗧𝗔𝗦𝗞𝗦\n\nSelect a task:")

    for task in tasks:
        send(
            chat,
            f"📌 {task['title']}\n\n"
            f"{task['description']}\n\n"
            f"🔗 {task['link'] or 'No link'}",
            inline([[
                {
                    "text": "📸 Submit proof",
                    "callback_data": f"task_{task['id']}"
                }
            ]])
        )


def choose_task(uid, chat, task_id):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT *
                FROM users
                WHERE id=%s
                FOR UPDATE
            """, (uid,))

            user = cur.fetchone()

            if not user:
                send(chat, "Account not found.")
                return

            cur.execute("""
                SELECT COUNT(*) AS n
                FROM task_submissions
                WHERE user_id=%s
                  AND created::date=CURRENT_DATE
            """, (uid,))

            used = cur.fetchone()["n"]

            plan_key = (
                user["vip_plan"]
                if active_vip(user)
                else "free"
            )

            limit = DAILY_TASK_LIMITS.get(plan_key, 1)

            if used >= limit:
                send(chat, "Today's task limit has been reached.")
                return

            cur.execute("""
                SELECT id
                FROM tasks
                WHERE id=%s AND active=TRUE
            """, (task_id,))

            if not cur.fetchone():
                send(chat, "This task is unavailable.")
                return

            cur.execute("""
                SELECT id,status
                FROM task_submissions
                WHERE user_id=%s AND task_id=%s
                ORDER BY id DESC
                LIMIT 1
            """, (uid, task_id))

            previous = cur.fetchone()

            if previous and previous["status"] in (
                "awaiting_photo",
                "pending",
                "approved"
            ):
                send(chat, "You already have a submission for this task.")
                return

            cur.execute("""
                INSERT INTO task_submissions(
                    user_id,task_id,reward,status
                )
                VALUES(%s,%s,%s,'awaiting_photo')
                RETURNING id
            """, (uid, task_id, TASK_REWARD))

            submission_id = cur.fetchone()["id"]

    set_state(uid, "task_photo", submission_id)

    send(
        chat,
        "📝 Complete the task by following its instructions.\n\n"
        "📸 Send your screenshot here when finished.\n\n"
        "Your reward is credited only after proof approval.\n\n"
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
        send(chat, "Your task session expired. Please choose the task again.")
        return

    photo_id = message["photo"][-1]["file_id"]

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE task_submissions
                SET photo_id=%s,status='pending'
                WHERE id=%s
                  AND user_id=%s
                  AND status='awaiting_photo'
                RETURNING id,task_id
            """, (photo_id, submission_id, uid))

            submission = cur.fetchone()

    if not submission:
        clear_state(uid)
        send(chat, "This task submission is no longer available.")
        return

    clear_state(uid)

    for admin_id in ADMIN_IDS:
        send_photo(
            admin_id,
            photo_id,
            f"📥 TASK PROOF #{submission['id']}\n\n"
            f"👤 User ID: {uid}\n\n"
            f"📋 Task ID: {submission['task_id']}",
            inline([[
                {
                    "text": "✅ Approve",
                    "callback_data": f"approve_{submission['id']}"
                },
                {
                    "text": "❌ Reject",
                    "callback_data": f"reject_{submission['id']}"
                }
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
        number = Decimal(
            value.replace(",", "").replace("₦", "").strip()
        )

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
            cur.execute("""
                SELECT balance
                FROM users
                WHERE id=%s
            """, (uid,))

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
                SELECT COUNT(*) AS n
                FROM payouts
                WHERE user_id=%s AND status='pending'
            """, (uid,))

            if cur.fetchone()["n"]:
                send(chat, "⏳ You already have a pending payout request.")
                return

            cur.execute("""
                SELECT COUNT(*) AS n
                FROM payouts
                WHERE user_id=%s AND status='paid'
            """, (uid,))

            completed = cur.fetchone()["n"]

            cur.execute("""
                SELECT COUNT(*) AS n
                FROM users
                WHERE referrer=%s
            """, (uid,))

            referrals = cur.fetchone()["n"]

    if completed > 0 and referrals < 3:
        send(
            chat,
            "👥 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗠𝗘𝗡𝗧\n\n"
            "You need 3 successful referrals before requesting another payout.\n\n"
            f"Successful referrals: {referrals}/3"
        )
        return

    set_state(uid, "payout_amount")

    send(
        chat,
        "💸 𝗙𝗨𝗡𝗗 𝗣𝗔𝗬𝗢𝗨𝗧\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"💰 Available balance: ₦{balance:,}\n\n"
        f"📌 Minimum payout: ₦{MIN_WITHDRAWAL:,}\n\n"
        "Enter the amount you want to withdraw.\n\n"
        "Send /cancel to stop."
    )


def show_transactions(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT *
                FROM transactions
                WHERE user_id=%s
                ORDER BY id DESC
                LIMIT 20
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
    rows = []

    for bank in NIGERIAN_BANKS:
        rows.append([{
            "text": f"🏦 {bank}",
            "callback_data": "payoutbank_" + bank
        }])

    rows.append([{
        "text": "⬅️ Cancel",
        "callback_data": "back_home"
    }])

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
            or len(name.strip()) < 2
            or not number.isdigit()
            or len(number) < 8
        ):
            raise ValueError("Invalid payout details")

    except (ValueError, TypeError):
        clear_state(uid)
        send(chat, "Your payout details are invalid. Please start again.")
        return

    payout_id = None

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT balance
                FROM users
                WHERE id=%s
                FOR UPDATE
            """, (uid,))

            user = cur.fetchone()

            if not user or int(user["balance"]) < amount:
                clear_state(uid)
                send(
                    chat,
                    "❌ Your available balance has changed. "
                    "Please start the payout request again."
                )
                return

            cur.execute("""
                SELECT id
                FROM payouts
                WHERE user_id=%s AND status='pending'
                LIMIT 1
            """, (uid,))

            if cur.fetchone():
                clear_state(uid)
                send(chat, "You already have a pending payout request.")
                return

            cur.execute("""
                UPDATE users
                SET balance=balance-%s,
                    payout_method=%s,
                    account_name=%s,
                    account_number=%s
                WHERE id=%s
            """, (
                amount,
                method,
                name.strip(),
                number,
                uid
            ))

            cur.execute("""
                INSERT INTO payouts(
                    user_id,amount,method,account_name,account_number
                )
                VALUES(%s,%s,%s,%s,%s)
                RETURNING id
            """, (
                uid,
                amount,
                method,
                name.strip(),
                number
            ))

            payout_id = cur.fetchone()["id"]

            add_transaction(
                cur,
                uid,
                "payout_reserved",
                amount,
                f"Payout request #{payout_id}; reserved pending review"
            )

    clear_state(uid)

    delivered = False

    for admin_id in ADMIN_IDS:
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
                {
                    "text": "✅ Mark paid",
                    "callback_data": f"paydone_{payout_id}"
                },
                {
                    "text": "❌ Decline & refund",
                    "callback_data": f"payreject_{payout_id}"
                }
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
            "The amount has been reserved. It will be returned if the request is declined."
        )
    else:
        send(
            chat,
            f"⚠️ Request #{payout_id} was saved, but admin notifications failed. "
            "Your balance remains reserved. Contact support with this request ID."
        )


# =========================================================
# DAILY BONUS
# =========================================================

def bonus_status(uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT created
                FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                ORDER BY created DESC
                LIMIT 1
            """, (uid,))

            last = cur.fetchone()

            cur.execute("""
                SELECT value
                FROM settings
                WHERE key='daily_bonus'
            """)

            setting = cur.fetchone()

    if not setting or int(setting["value"]) <= 0:
        return "🎁 Daily bonus: currently unavailable."

    if last:
        next_time = last["created"] + timedelta(hours=24)

        if datetime.now() < next_time:
            return (
                "🎁 Next bonus available: "
                f"{next_time:%d %b %Y, %H:%M}."
            )

    return "🎁 Your daily bonus is ready to claim!"


def claim_bonus(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT value
                FROM settings
                WHERE key='daily_bonus'
            """)

            setting = cur.fetchone()
            bonus = int(setting["value"]) if setting else 0

            if bonus <= 0:
                send(chat, "🎁 No daily bonus is currently available.")
                return

            cur.execute("""
                SELECT created
                FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                ORDER BY created DESC
                LIMIT 1
            """, (uid,))

            last = cur.fetchone()

            if last and last["created"] + timedelta(hours=24) > datetime.now():
                send(chat, bonus_status(uid))
                return

            cur.execute("""
                UPDATE users
                SET balance=balance+%s
                WHERE id=%s
            """, (bonus, uid))

            add_transaction(
                cur,
                uid,
                "daily_bonus",
                bonus,
                "Admin-funded daily bonus"
            )

    send(chat, f"🎁 Daily bonus claimed: ₦{bonus:,}")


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
    destinations = []

    if SUPPORT_ID:
        destinations.append(SUPPORT_ID)

    destinations.extend(
        admin_id for admin_id in ADMIN_IDS
        if admin_id not in destinations
    )

    delivered_to = None
    forwarded_id = None

    for destination in destinations:
        result = api("forwardMessage", {
            "chat_id": destination,
            "from_chat_id": chat,
            "message_id": message["message_id"]
        })

        if result.get("ok"):
            delivered_to = destination
            forwarded_id = result["result"]["message_id"]
            break

    clear_state(uid)

    if not delivered_to:
        send(
            chat,
            "⚠️ We couldn't deliver your message. Please try again later."
        )
        return

    header = send(
        delivered_to,
        "🆘 𝗦𝗨𝗣𝗣𝗢𝗥𝗧 𝗠𝗘𝗦𝗦𝗔𝗚𝗘\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 User ID: {uid}\n\n"
        "Use the button below to reply directly.",
        inline([[
            {
                "text": "✉️ Reply to user",
                "callback_data": f"supportreply_{uid}"
            }
        ]])
    )

    if header.get("ok"):
        save_support_message(
            header["result"]["message_id"],
            uid
        )

    if forwarded_id:
        save_support_message(forwarded_id, uid)

    send(
        chat,
        "✅ Your message has been sent to support. "
        "The team will reply here."
    )


# =========================================================
# ADMIN PROOF / DEPOSIT / PAYOUT ACTIONS
# =========================================================

def admin_callback(data, chat, uid):
    if not is_admin(uid):
        return

    try:
        if data.startswith("approve_"):
            sid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT *
                        FROM task_submissions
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
                        cur,
                        submission["user_id"],
                        "task_reward",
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
                        SELECT id
                        FROM task_submissions
                        WHERE id=%s AND status='pending'
                    """, (sid,))

                    if not cur.fetchone():
                        send(chat, "This proof has already been processed.")
                        return

            set_state(uid, "reject_task", sid)
            send(
                chat,
                f"❌ Enter the rejection reason for task proof #{sid}.\n\n"
                "Send /cancel to stop."
            )
            return

        if data.startswith("depapprove_"):
            did = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT *
                        FROM deposits
                        WHERE id=%s AND status='pending'
                        FOR UPDATE
                    """, (did,))

                    deposit = cur.fetchone()

                    if not deposit:
                        send(chat, "Already processed or not found.")
                        return

                    cur.execute("""
                        UPDATE users
                        SET balance=balance+%s
                        WHERE id=%s
                    """, (
                        deposit["amount"],
                        deposit["user_id"]
                    ))

                    add_transaction(
                        cur,
                        deposit["user_id"],
                        "deposit",
                        deposit["amount"],
                        f"Verified deposit #{did}"
                    )

                    cur.execute("""
                        UPDATE deposits
                        SET status='approved',processed=NOW()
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
                        SELECT id
                        FROM deposits
                        WHERE id=%s AND status='pending'
                    """, (did,))

                    if not cur.fetchone():
                        send(chat, "This deposit has already been processed.")
                        return

            set_state(uid, "reject_deposit", did)
            send(
                chat,
                f"Enter the rejection reason for deposit #{did}."
            )
            return

        if data.startswith("paydone_"):
            pid = int(data.split("_", 1)[1])

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT id
                        FROM payouts
                        WHERE id=%s AND status='pending'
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
                        SELECT id
                        FROM payouts
                        WHERE id=%s AND status='pending'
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

def handle_admin_state(message):
    uid = message["from"]["id"]

    if not is_admin(uid):
        return False

    state = get_state(uid)

    if not state["state"]:
        return False

    text = message.get("text", "").strip()
    chat = message["chat"]["id"]
    kind = state["state"]

    try:
        record_id = int(state["data"]) if state["data"].isdigit() else 0
    except (ValueError, TypeError):
        record_id = 0

    if kind == "support_reply":
        target_id = int(state["data"])

        if not text:
            send(chat, "Type a reply message, or /cancel.")
            return True

        result = send(target_id, f"🆘 SUPPORT REPLY\n\n{text}")

        send(
            chat,
            "✅ Reply delivered." if result.get("ok")
            else "❌ Could not deliver the reply."
        )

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
            send(
                row["user_id"],
                f"❌ Task proof rejected.\n\nReason: {text}"
            )

        send(chat, "Rejection processed.")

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
            send(
                row["user_id"],
                f"❌ Deposit rejected.\n\nReason: {text}"
            )

        send(chat, "Deposit rejection processed.")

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
                        cur,
                        row["user_id"],
                        "payout_paid",
                        row["amount"],
                        f"Payout #{record_id}; reference {text}"
                    )

        if row:
            send(
                row["user_id"],
                f"✅ Your payout of ₦{row['amount']:,} has been marked paid.\n\n"
                f"Reference: {text}"
            )

        send(
            chat,
            "Payout marked paid. Only do this after confirming the transfer."
        )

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
                    cur.execute("""
                        UPDATE users
                        SET balance=balance+%s
                        WHERE id=%s
                    """, (row["amount"], row["user_id"]))

                    add_transaction(
                        cur,
                        row["user_id"],
                        "payout_refund",
                        row["amount"],
                        f"Declined payout #{record_id}; funds returned"
                    )

        if row:
            send(
                row["user_id"],
                f"❌ Payout declined.\n\n"
                f"Reason: {text}\n\n"
                f"₦{row['amount']:,} returned to your balance."
            )

        send(chat, "Payout declined and reserved balance refunded.")

    elif kind == "admin_add_task_name":
        if len(text) < 2:
            send(chat, "Enter a valid task name.")
            return True

        set_state(uid, "admin_add_task_description", text)
        send(chat, "📝 Step 2 of 3\n\nEnter the task description.")

    elif kind == "admin_add_task_description":
        if len(text) < 3:
            send(chat, "Enter a longer task description.")
            return True

        set_state(
            uid,
            "admin_add_task_link",
            state["data"] + "\n" + text
        )

        send(
            chat,
            "🔗 Step 3 of 3\n\n"
            "Enter the task link.\n\n"
            "If there is no link, send a single dash: -"
        )

    elif kind == "admin_add_task_link":
        if not text:
            send(chat, "Enter a task link or send -.")
            return True

        parts = state["data"].split("\n", 1)

        if len(parts) != 2:
            clear_state(uid)
            send(chat, "Task details were incomplete. Start Add Task again.")
            return True

        title, description = parts
        link = "" if text == "-" else text

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO tasks(title,description,link)
                    VALUES(%s,%s,%s)
                    RETURNING id
                """, (title, description, link))

                task_id = cur.fetchone()["id"]

        send(
            chat,
            f"✅ Task added successfully.\n\n"
            f"Task ID: {task_id}\n\n"
            f"Name: {title}"
        )

    elif kind == "admin_bonus":
        amount = parse_amount(text)

        if amount is None or amount < 0:
            send(chat, "Enter a valid bonus amount.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE settings
                    SET value=%s
                    WHERE key='daily_bonus'
                """, (str(amount),))

        send(
            chat,
            f"✅ Daily bonus set to ₦{amount:,}.\n\n"
            "Ensure the bonus is funded before enabling claims."
        )

    elif kind == "admin_broadcast":
        if not text:
            send(chat, "Enter a broadcast message.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id
                    FROM users
                    WHERE blocked=FALSE
                """)

                ids = [row["id"] for row in cur.fetchall()]

        sent_count = 0

        for user_id in ids:
            if api("sendMessage", {
                "chat_id": user_id,
                "text": text
            }).get("ok"):
                sent_count += 1

        send(
            chat,
            f"📣 Broadcast finished.\n\n"
            f"Sent: {sent_count}/{len(ids)}"
        )

    else:
        clear_state(uid)
        send(chat, "That action has expired. Please start again.")

    clear_state(uid)
    return True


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
            "Step 1 of 3\n\n"
            "Enter the task name.\n\n"
            "Send /cancel to stop."
        )

    elif text == "➖ Remove Task":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id,title
                    FROM tasks
                    WHERE active=TRUE
                    ORDER BY id
                """)

                tasks = cur.fetchall()

        if not tasks:
            send(chat, "There are no active tasks to remove.")
            return

        rows = []

        for task in tasks:
            rows.append([{
                "text": f"🗑 {task['title']} (#{task['id']})",
                "callback_data": f"remove_task_{task['id']}"
            }])

        rows.append([{
            "text": "⬅️ Cancel",
            "callback_data": "cancel_remove"
        }])

        send(
            chat,
            "➖ 𝗥𝗘𝗠𝗢𝗩𝗘 𝗧𝗔𝗦𝗞\n\n"
            "Select the task you want to remove.",
            inline(rows)
        )

    elif text == "📥 Pending Proofs":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.id,s.user_id,s.photo_id,t.title
                    FROM task_submissions s
                    JOIN tasks t ON t.id=s.task_id
                    WHERE s.status='pending'
                    ORDER BY s.id
                """)

                rows = cur.fetchall()

        if not rows:
            send(chat, "📥 No pending task proofs.")
            return

        for row in rows:
            send_photo(
                chat,
                row["photo_id"],
                f"📥 Proof #{row['id']}\n\n"
                f"👤 User: {row['user_id']}\n\n"
                f"📋 Task: {row['title']}",
                inline([[
                    {
                        "text": "✅ Approve",
                        "callback_data": f"approve_{row['id']}"
                    },
                    {
                        "text": "❌ Reject",
                        "callback_data": f"reject_{row['id']}"
                    }
                ]])
            )

    elif text == "💳 Pending Deposits":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT *
                    FROM deposits
                    WHERE status='pending'
                    ORDER BY id
                """)

                rows = cur.fetchall()

        if not rows:
            send(chat, "💳 No pending deposits.")
            return

        for row in rows:
            send_photo(
                chat,
                row["receipt_photo"],
                f"💳 Deposit #{row['id']}\n\n"
                f"👤 User: {row['user_id']}\n\n"
                f"💰 Claimed amount: ₦{row['amount']:,}\n\n"
                "Verify the actual payment independently.",
                inline([[
                    {
                        "text": "✅ Verify & Credit",
                        "callback_data": f"depapprove_{row['id']}"
                    },
                    {
                        "text": "❌ Reject",
                        "callback_data": f"depreject_{row['id']}"
                    }
                ]])
            )

    elif text == "💸 Pending Payouts":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT *
                    FROM payouts
                    WHERE status='pending'
                    ORDER BY id
                """)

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
                    {
                        "text": "✅ Mark paid",
                        "callback_data": f"paydone_{row['id']}"
                    },
                    {
                        "text": "❌ Decline & refund",
                        "callback_data": f"payreject_{row['id']}"
                    }
                ]])
            )

    elif text == "📊 Dashboard":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM users")
                users = cur.fetchone()["n"]

                cur.execute("""
                    SELECT COUNT(*) AS n
                    FROM tasks
                    WHERE active=TRUE
                """)
                tasks = cur.fetchone()["n"]

                cur.execute("""
                    SELECT COUNT(*) AS n
                    FROM deposits
                    WHERE status='pending'
                """)
                deposits = cur.fetchone()["n"]

                cur.execute("""
                    SELECT COUNT(*) AS n
                    FROM payouts
                    WHERE status='pending'
                """)
                payouts = cur.fetchone()["n"]

                cur.execute("""
                    SELECT COUNT(*) AS n
                    FROM task_submissions
                    WHERE status='pending'
                """)
                proofs = cur.fetchone()["n"]

        send(
            chat,
            "📊 𝗔𝗗𝗠𝗜𝗡 𝗗𝗔𝗦𝗛𝗕𝗢𝗔𝗥𝗗\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"👥 Registered users: {users}\n\n"
            f"📋 Active tasks: {tasks}\n\n"
            f"📥 Pending proofs: {proofs}\n\n"
            f"💳 Pending deposits: {deposits}\n\n"
            f"💸 Pending payouts: {payouts}",
            admin_keyboard()
        )

    elif text == "👥 Users":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM users")
                count = cur.fetchone()["n"]

                cur.execute("""
                    SELECT id,name,username,balance
                    FROM users
                    ORDER BY joined DESC
                    LIMIT 10
                """)

                recent = cur.fetchall()

        lines = [
            "👥 𝗨𝗦𝗘𝗥𝗦",
            "━━━━━━━━━━━━━━━━━━",
            f"Total registered users: {count}",
            "",
            "Recent users:"
        ]

        for user in recent:
            lines.append(
                f"\n🆔 {user['id']}\n"
                f"👤 {user['name']}\n"
                f"🔹 @{user['username'] or 'not set'}\n"
                f"💰 Balance: ₦{user['balance']:,}"
            )

        send(chat, "\n".join(lines))

    elif text == "🎁 Set Daily Bonus":
        set_state(uid, "admin_bonus")

        send(
            chat,
            "🎁 𝗦𝗘𝗧 𝗗𝗔𝗜𝗟𝗬 𝗕𝗢𝗡𝗨𝗦\n\n"
            "Enter the daily bonus amount in naira.\n\n"
            "Send 0 to disable the bonus."
        )

    elif text == "📣 Broadcast":
        set_state(uid, "admin_broadcast")

        send(
            chat,
            "📣 𝗕𝗥𝗢𝗔𝗗𝗖𝗔𝗦𝗧\n\n"
            "Send the message you want to broadcast to all users."
        )

    elif text == "🏠 Home":
        clear_state(uid)

        send(
            chat,
            "🏠 Main menu",
            home_keyboard()
        )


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

        set_state(
            uid,
            "settings_account_method",
            state["data"] + "|" + text
        )

        send(
            chat,
            "🏦 Choose your payout method:",
            payout_method_keyboard()
        )
        return

    if current == "settings_account_method":
        send(chat, "Please select a method using the buttons.")
        return

    if current == "deposit_amount":
        amount = parse_amount(text)

        if not amount or amount < 100:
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

        amount = int(state["data"])
        photo = message["photo"][-1]["file_id"]

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO deposits(user_id,amount,receipt_photo)
                    VALUES(%s,%s,%s)
                    RETURNING id
                """, (uid, amount, photo))

                deposit_id = cur.fetchone()["id"]

        clear_state(uid)

        for admin_id in ADMIN_IDS:
            send_photo(
                admin_id,
                photo,
                f"💳 DEPOSIT REQUEST #{deposit_id}\n\n"
                f"👤 User: {uid}\n\n"
                f"💰 Claimed amount: ₦{amount:,}\n\n"
                "Verify payment independently.",
                inline([[
                    {
                        "text": "✅ Verify & Credit",
                        "callback_data": f"depapprove_{deposit_id}"
                    },
                    {
                        "text": "❌ Reject",
                        "callback_data": f"depreject_{deposit_id}"
                    }
                ]])
            )

        send(
            chat,
            "✅ Deposit request submitted for verification.\n\n"
            "Your balance has not been credited yet."
        )
        return

    if current == "payout_amount":
        amount = parse_amount(text)
        user = get_user(uid)

        if not amount or amount < MIN_WITHDRAWAL:
            send(
                chat,
                f"Minimum payout is ₦{MIN_WITHDRAWAL:,}. Enter a valid amount."
            )
            return

        if not user or amount > int(user["balance"]):
            balance = int(user["balance"]) if user else 0
            send(
                chat,
                f"❌ Insufficient funds. Available balance: ₦{balance:,}."
            )
            return

        set_state(uid, "payout_account_name", str(amount))
        send(chat, "👤 Enter your full account name:")
        return

    if current == "payout_account_name":
        if len(text) < 2:
            send(chat, "Please enter the full account name.")
            return

        set_state(
            uid,
            "payout_account_number",
            state["data"] + "|" + text
        )

        send(chat, "🔢 Enter your account number:")
        return

    if current == "payout_account_number":
        if not text.isdigit() or len(text) < 8:
            send(chat, "Enter a valid account number.")
            return

        amount, name = state["data"].split("|", 1)

        set_state(
            uid,
            "payout_method",
            f"{amount}|{name}|{text}"
        )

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
    chat = (message.get("chat") or {}).get("id")

    answer_callback(query["id"])

    if not chat:
        return

    if data == "check_membership":
        if member_check(uid):
            send(
                chat,
                "✅ Membership verified. Welcome!",
                main_keyboard(uid)
            )
        else:
            ask_to_join(chat)
        return

    if data == "back_home":
        clear_state(uid)

        send(
            chat,
            "🏠 Main menu",
            main_keyboard(uid)
        )
        return

    if data == "start_deposit":
        if user_allowed(uid, chat):
            start_deposit(chat, uid)
        return

    if data == "edit_payout":
        if not user_allowed(uid, chat):
            return

        set_state(uid, "settings_account_name")

        send(
            chat,
            "👤 Enter the account holder's full name.\n\n"
            "Send /cancel to stop."
        )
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

        send(
            chat,
            f"✉️ Type your reply to user {target_id}.\n\n"
            "Send /cancel to stop."
        )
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
            f"💵 Possible daily task rewards: up to ₦{limit * TASK_REWARD:,} "
            "if all tasks are completed and approved.\n\n"
            f"⭐ Benefits: {plan['perks']}\n\n"
            "Task rewards require valid completion and approval.",
            inline([
                [{
                    "text": f"💎 Activate for ₦{plan['price']:,}",
                    "callback_data": f"buy_{key}"
                }],
                [{
                    "text": "⬅️ Back",
                    "callback_data": "back_vips"
                }]
            ])
        )
        return

    if data == "back_vips":
        show_vips(chat)
        return

    if data.startswith("buy_"):
        if not user_allowed(uid, chat):
            return

        buy_plan(chat, uid, data[4:])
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
                send(chat, "Your account details expired. Please start again.")
                return

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE users
                        SET payout_method=%s,
                            account_name=%s,
                            account_number=%s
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
                cur.execute("""
                    SELECT id,title
                    FROM tasks
                    WHERE id=%s AND active=TRUE
                """, (task_id,))

                task = cur.fetchone()

        if not task:
            send(chat, "This task is no longer active.")
            return

        set_state(uid, "admin_remove_confirm", task_id)

        send(
            chat,
            f"⚠️ 𝗥𝗘𝗠𝗢𝗩𝗘 𝗧𝗔𝗦𝗞\n\n"
            f"Task: {task['title']}\n\n"
            "Are you sure you want to remove it?",
            inline([
                [{
                    "text": "✅ Yes, remove task",
                    "callback_data": f"confirm_remove_{task_id}"
                }],
                [{
                    "text": "❌ Cancel",
                    "callback_data": "cancel_remove"
                }]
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

        if (
            state["state"] != "admin_remove_confirm"
            or state["data"] != str(task_id)
        ):
            send(chat, "This removal request has expired.")
            return

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE tasks
                    SET active=FALSE
                    WHERE id=%s AND active=TRUE
                    RETURNING title
                """, (task_id,))

                task = cur.fetchone()

        clear_state(uid)

        send(
            chat,
            f"✅ Task removed: {task['title']}"
            if task else
            "Task was already removed or could not be found."
        )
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

    # The bot's menus and workflows are private-chat only.
    if chat_info.get("type") != "private":
        return

    text = message.get("text", "").strip()

    if text.startswith("/start"):
        start_arg = (
            text.split(maxsplit=1)[1]
            if len(text.split(maxsplit=1)) > 1
            else ""
        )

        register(tg_user, start_arg)

        if not member_check(uid):
            ask_to_join(chat)
            return

        clear_state(uid)

        send(
            chat,
            "🌟 𝗪𝗘𝗟𝗖𝗢𝗠𝗘 𝗧𝗢 𝗩𝗜𝗣 𝗕𝗢𝗧!\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            "Choose an option below:",
            main_keyboard(uid)
        )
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

        send(
            chat,
            "❌ Current action cancelled.",
            main_keyboard(uid)
        )
        return

    register(tg_user)

    # Admin support replies using Telegram's reply feature.
    if is_admin(uid) and message.get("reply_to_message"):
        replied_id = message["reply_to_message"].get("message_id")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT user_id
                    FROM support_messages
                    WHERE admin_message_id=%s
                """, (replied_id,))

                ticket = cur.fetchone()

        if ticket:
            copied = api("copyMessage", {
                "chat_id": ticket["user_id"],
                "from_chat_id": chat,
                "message_id": message["message_id"]
            })

            send(
                chat,
                "✅ Reply delivered."
                if copied.get("ok")
                else "❌ Could not deliver the reply."
            )
            return

    commands = menu_commands()

    # Admin menu selections intentionally override their current workflow.
    # Other messages continue the active step.
    if is_admin(uid):
        if text in commands:
            if text in {
                "➕ Add Task",
                "➖ Remove Task",
                "📥 Pending Proofs",
                "💳 Pending Deposits",
                "💸 Pending Payouts",
                "📊 Dashboard",
                "👥 Users",
                "🎁 Set Daily Bonus",
                "📣 Broadcast",
                "🏠 Home"
            }:
                clear_state(uid)
                handle_admin_text(message)
                return

        if handle_admin_state(message):
            return

    if not user_allowed(uid, chat):
        return

    state = get_state(uid)

    # User menu selections also override their active workflow.
    if text in commands:
        if state["state"]:
            clear_state(uid)
            state = {"state": "", "data": ""}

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
        bot_username = (
            api("getMe").get("result", {}).get("username", "")
        )

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT COUNT(*) AS n
                    FROM users
                    WHERE referrer=%s
                """, (uid,))

                count = cur.fetchone()["n"]

        send(
            chat,
            "👥 𝗥𝗘𝗙𝗘𝗥 & 𝗘𝗔𝗥𝗡\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🔗 Your invite link:\n"
            f"https://t.me/{bot_username}?start=ref_{uid}\n\n"
            f"🎉 Successful referrals: {count}\n\n"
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
            f"🔢 Account number: {user['account_number'] or 'Not set'}\n\n"
            f"{bonus_status(uid)}",
            inline([
                [{
                    "text": "✏️ Edit payout details",
                    "callback_data": "edit_payout"
                }],
                [{
                    "text": "⬅️ Back",
                    "callback_data": "back_home"
                }]
            ])
        )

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
        send(
            chat,
            "Choose an option from the menu.",
            main_keyboard(uid)
        )


# =========================================================
# WEBHOOK
# =========================================================

@app.get("/")
def health():
    return "VIP BOT is running.", 200


@app.post("/webhook/" + WEBHOOK_SECRET)
def webhook():
    update = request.get_json(silent=True) or {}

    try:
        if "message" in update:
            message = update["message"]

            if message.get("from", {}).get("is_bot"):
                return jsonify(ok=True)

            handle_text(message)

        elif "callback_query" in update:
            handle_callback(update["callback_query"])

    except Exception:
        logging.exception("Webhook update failed")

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

    return jsonify(ok=True)


# =========================================================
# STARTUP
# =========================================================

init_db()

if BASE_URL:
    webhook_result = api("setWebhook", {
        "url": f"{BASE_URL}/webhook/{WEBHOOK_SECRET}",
        "allowed_updates": [
            "message",
            "callback_query"
        ],
        "drop_pending_updates": False
    })

    logging.info(
        "Webhook registration result: %s",
        webhook_result
    )

else:
    logging.warning(
        "RENDER_EXTERNAL_URL is not set. Webhook registration skipped."
    )
