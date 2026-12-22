import os
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation

import requests
import psycopg2
from psycopg2.extras import RealDictCursor
from flask import Flask, request, jsonify

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)

BOT_TOKEN = os.environ["BOT_TOKEN"]
ADMIN_ID = int(os.environ["ADMIN_ID"])
SUPPORT_ID = int(os.environ.get("SUPPORT_ID", "0"))
DATABASE_URL = os.environ["DATABASE_URL"]
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
PAYMENT_INSTRUCTIONS = os.environ.get(
    "PAYMENT_INSTRUCTIONS",
    "SmartCash: 9077729199\nAccount name: Kash Cash"
)
BOT_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

VIP_PLANS = {
    "free": {"name": "FREE", "price": 0, "days": 0, "perks": "Standard access"},
    "vip1": {"name": "VIP 1", "price": 500, "days": 8, "perks": "Up to 3 writing tasks per day"},
    "vip2": {"name": "VIP 2", "price": 1000, "days": 8, "perks": "Up to 6 writing tasks per day"},
    "vip3": {"name": "VIP 3", "price": 1500, "days": 8, "perks": "Up to 9 writing tasks per day"},
    "vip4": {"name": "VIP 4", "price": 2000, "days": 8, "perks": "Up to 12 writing tasks per day"},
}

TASK_REWARD = 40
DAILY_TASK_LIMITS = {"free": 1, "vip1": 3, "vip2": 6, "vip3": 9, "vip4": 12}
MIN_WITHDRAWAL = 500
CHANNELS = ["@Elior_updates"]


def connect():
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)


@contextmanager
def db():
    conn = connect()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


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
            timeout=20
        )
        data = response.json()
        if not data.get("ok"):
            logging.warning("Telegram API %s: %s", method, data)
        return data
    except Exception:
        logging.exception("Telegram request failed")
        return {"ok": False}


def send(chat_id, text, keyboard=None):
    payload = {"chat_id": chat_id, "text": text}
    if keyboard:
        payload["reply_markup"] = keyboard
    return api("sendMessage", payload)


def answer_callback(query_id, text=""):
    api("answerCallbackQuery", {
        "callback_query_id": query_id,
        "text": text
    })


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


def inline(rows):
    return {"inline_keyboard": rows}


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
        processed TIMESTAMP,
        UNIQUE(user_id, task_id)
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
    """

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cur.execute("""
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
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'adjustment';
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS amount BIGINT NOT NULL DEFAULT 0;
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS note TEXT NOT NULL DEFAULT '';
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP;
            """)
            cur.execute("""
                INSERT INTO settings(key,value)
                VALUES('daily_bonus','0')
                ON CONFLICT(key) DO NOTHING
            """)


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
    count = 0

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM users WHERE id=%s", (uid,))
            exists = cur.fetchone()

            if not exists:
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
                    cur.execute(
                        "SELECT COUNT(*) AS n FROM users WHERE referrer=%s",
                        (referrer,)
                    )
                    count = cur.fetchone()["n"]
                    notify_ref = referrer
            else:
                cur.execute("""
                    UPDATE users SET name=%s,username=%s
                    WHERE id=%s
                """, (
                    tg_user.get("first_name", ""),
                    tg_user.get("username", ""),
                    uid
                ))

    if notify_ref:
        send(
            notify_ref,
            f"🎉 New referral joined successfully!\n\nYour invited users: {count}"
        )


def member_check(uid):
    for channel in CHANNELS:
        result = api("getChatMember", {
            "chat_id": channel,
            "user_id": uid
        })
        status = (result.get("result") or {}).get("status")
        if not result.get("ok") or status not in (
            "member", "administrator", "creator"
        ):
            return False
    return True


def ask_to_join(chat):
    rows = [
        [{
            "text": f"Join {channel}",
            "url": "https://t.me/" + channel.lstrip("@")
        }]
        for channel in CHANNELS
    ]
    rows.append([{
        "text": "✅ Check membership",
        "callback_data": "check_membership"
    }])
    send(
        chat,
        "🔒 Join the required channel, then tap Check membership.",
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
    if user["blocked"]:
        send(chat, "⛔ Your account is currently restricted. Contact support.")
        return False
    if not member_check(uid):
        ask_to_join(chat)
        return False
    return True


def show_profile(chat, uid):
    user = get_user(uid)
    plan = user["vip_plan"].upper()
    expiry = (
        user["vip_until"].strftime("%d %b %Y %H:%M")
        if user["vip_until"] else "No expiry"
    )
    username = "@" + user["username"] if user["username"] else "Not set"

    send(
        chat,
        f"👤 PROFILE\n\n"
        f"━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 Full Name: {user['name']}\n\n"
        f"🔹 Username: {username}\n\n"
        f"🆔 Telegram ID: {uid}\n\n"
        f"📅 Registration Date: {user['joined']:%d %b %Y}\n\n"
        f"💎 Membership: {plan}\n\n"
        f"⏳ VIP Expiry: {expiry}"
    )


def show_earnings(chat, uid):
    try:
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT balance,total_task_rewards
                    FROM users WHERE id=%s
                """, (uid,))
                user = cur.fetchone()

                if not user:
                    send(chat, "⚠️ Account not found. Send /start first.")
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
        total_earned = task_total + referral_total + bonus_total

        send(
            chat,
            "💵 𝗠𝗬 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💰 Available balance: ₦{int(user['balance'] or 0):,}\n\n"
            "📊 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦 𝗕𝗥𝗘𝗔𝗞𝗗𝗢𝗪𝗡\n\n"
            f"📝 Task earnings: ₦{task_total:,}\n\n"
            f"👥 Referral earnings: ₦{referral_total:,}\n\n"
            f"🎁 Bonus earnings: ₦{bonus_total:,}\n\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🏆 Total earned: ₦{total_earned:,}\n\n"
            "Total earned counts credited rewards. Available balance may be lower after purchases or payout requests."
        )
    except Exception:
        logging.exception("Could not load earnings for user %s", uid)
        send(chat, "⚠️ Your earnings could not be read right now. Please try again.")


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
            f"💵 Possible approved-task rewards: up to ₦{limit * TASK_REWARD:,}/day\n\n"
            f"⭐ {plan['perks']}"
        )
        rows.append([{
            "text": f"💎 {plan['name']} — ₦{plan['price']:,}",
            "callback_data": f"vip_{key}"
        }])

    lines.append(
        "\nRewards depend on completing valid tasks and admin approval; they are not automatic or guaranteed."
    )
    rows.append([{"text": "⬅️ Back", "callback_data": "back_home"}])
    send(chat, "\n".join(lines), inline(rows))


def active_vip(user):
    return bool(
        user
        and user["vip_plan"] != "free"
        and user["vip_until"]
        and user["vip_until"] > datetime.utcnow()
    )


def show_tasks(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) AS n FROM task_submissions
                WHERE user_id=%s AND created::date=CURRENT_DATE
            """, (uid,))
            used = cur.fetchone()["n"]

            cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
            user = cur.fetchone()

            plan_key = (
                user["vip_plan"]
                if active_vip(user)
                else "free"
            )
            limit = DAILY_TASK_LIMITS.get(plan_key, 1)

            if used >= limit:
                send(
                    chat,
                    "📋 You've reached today's task limit. Please check again tomorrow."
                )
                return

            cur.execute("""
                SELECT t.* FROM tasks t
                WHERE t.active=TRUE
                AND NOT EXISTS (
                    SELECT 1 FROM task_submissions s
                    WHERE s.task_id=t.id AND s.user_id=%s
                )
                ORDER BY t.id
            """, (uid,))
            tasks = cur.fetchall()

    if not tasks:
        send(chat, "📋 No new tasks are available right now.")
        return

    send(chat, "📋 AVAILABLE TASKS\n\nSelect a task:")
    for task in tasks:
        send(
            chat,
            f"📌 {task['title']}\n\n"
            f"{task['description']}\n\n"
            f"🔗 {task['link'] or 'No link'}",
            inline([[
                {
                    "text": "Submit proof",
                    "callback_data": f"task_{task['id']}"
                }
            ]])
        )


def start_deposit(chat, uid):
    set_state(uid, "deposit_amount")
    send(chat, "➕ ADD FUNDS\n\nEnter the amount in naira (numbers only).")


def start_payout(chat, uid):
    try:
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT balance FROM users WHERE id=%s",
                    (uid,)
                )
                user = cur.fetchone()

                if not user:
                    send(chat, "⚠️ Account not found. Send /start first.")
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
                    send(
                        chat,
                        "⏳ You already have a payout request awaiting admin review."
                    )
                    return

                cur.execute("""
                    SELECT COUNT(*) AS n FROM payouts
                    WHERE user_id=%s AND status='paid'
                """, (uid,))
                completed_payouts = cur.fetchone()["n"]

                cur.execute(
                    "SELECT COUNT(*) AS n FROM users WHERE referrer=%s",
                    (uid,)
                )
                invite_count = cur.fetchone()["n"]

        if completed_payouts > 0 and invite_count < 3:
            send(
                chat,
                "👥 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗠𝗘𝗡𝗧\n"
                "━━━━━━━━━━━━━━━━━━\n\n"
                "You need 3 invited members before requesting another payout.\n\n"
                f"👥 Successful invites: {invite_count}/3"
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
            "Next, enter your account name and account number, then choose your payout method.\n\n"
            "Type /cancel to stop."
        )
    except Exception:
        logging.exception("Payout eligibility check failed")
        send(chat, "⚠️ We couldn't check payout eligibility. Please try again.")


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

    lines = ["📜 TRANSACTION HISTORY"]
    for row in rows:
        lines.append(
            f"\n{row['created']:%d %b %Y %H:%M}\n\n"
            f"{row['kind']} — ₦{row['amount']:,}\n\n"
            f"{row['note']}"
        )
    send(chat, "\n".join(lines))


def submit_task_photo(message, uid, chat):
    photo_id = message["photo"][-1]["file_id"]

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id,task_id FROM task_submissions
                WHERE user_id=%s AND status='awaiting_photo'
                ORDER BY id DESC LIMIT 1
            """, (uid,))
            submission = cur.fetchone()

            if not submission:
                send(chat, "Choose a task first, then send its screenshot.")
                return

            cur.execute("""
                UPDATE task_submissions
                SET photo_id=%s,status='pending'
                WHERE id=%s
            """, (photo_id, submission["id"]))

    api("sendPhoto", {
        "chat_id": ADMIN_ID,
        "photo": photo_id,
        "caption": (
            f"📥 TASK PROOF #{submission['id']}\n"
            f"User: {uid}\n"
            f"Task ID: {submission['task_id']}"
        ),
        "reply_markup": inline([[
            {
                "text": "✅ Approve",
                "callback_data": f"approve_{submission['id']}"
            },
            {
                "text": "❌ Reject",
                "callback_data": f"reject_{submission['id']}"
            }
        ]])
    })

    send(
        chat,
        "✅ Proof submitted. Your balance changes only after admin approval."
    )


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


def bonus_status(uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT created FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                ORDER BY created DESC LIMIT 1
            """, (uid,))
            last = cur.fetchone()

            cur.execute(
                "SELECT value FROM settings WHERE key='daily_bonus'"
            )
            setting = cur.fetchone()

    if not setting or int(setting["value"]) <= 0:
        return "🎁 Daily bonus: currently unavailable."

    if last:
        next_time = last["created"] + timedelta(hours=24)
        if datetime.now() < next_time:
            return f"🎁 Next bonus available: {next_time:%d %b %Y, %H:%M}."

    return "🎁 Your daily bonus is ready to claim!"


def claim_bonus(chat, uid):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT value FROM settings WHERE key='daily_bonus'"
            )
            setting = cur.fetchone()
            bonus = int(setting["value"]) if setting else 0

            if bonus <= 0:
                send(chat, "🎁 No daily bonus is currently available.")
                return

            cur.execute("""
                SELECT created FROM transactions
                WHERE user_id=%s AND kind='daily_bonus'
                ORDER BY created DESC LIMIT 1
            """, (uid,))
            last = cur.fetchone()

            if last and last["created"] + timedelta(hours=24) > datetime.now():
                send(chat, bonus_status(uid))
                return

            cur.execute("""
                UPDATE users SET balance=balance+%s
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


def send_support_header(chat, uid, forwarded_message_id):
    result = send(
        ADMIN_ID,
        f"🆘 SUPPORT MESSAGE\n\n"
        f"👤 User ID: {uid}\n\n"
        "Use the button below to reply directly to this user.",
        inline([[
            {
                "text": "✉️ Reply to user",
                "callback_data": f"supportreply_{uid}"
            }
        ]])
    )

    if result.get("ok"):
        header_id = result["result"]["message_id"]
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO support_messages(admin_message_id,user_id)
                    VALUES(%s,%s)
                    ON CONFLICT(admin_message_id) DO NOTHING
                """, (header_id, uid))

    if forwarded_message_id:
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO support_messages(admin_message_id,user_id)
                    VALUES(%s,%s)
                    ON CONFLICT(admin_message_id) DO NOTHING
                """, (forwarded_message_id, uid))


def handle_user_state(message, state):
    uid = message["from"]["id"]
    chat = message["chat"]["id"]
    text = message.get("text", "").strip()
    current = state["state"]

    if current == "settings_account_name":
        if len(text) < 2:
            send(chat, "Enter a valid account name.")
            return
        set_state(uid, "settings_account_number", text)
        send(chat, "🔢 Enter your account number:")

    elif current == "settings_account_number":
        if not text.isdigit() or len(text) < 8:
            send(chat, "Enter a valid account number.")
            return
        set_state(uid, "settings_account_method", state["data"] + "|" + text)
        send(
            chat,
            "🏦 Choose your payout method:",
            inline([
                [{"text": "Bank transfer", "callback_data": "settingsmethod_Bank"}],
                [{"text": "OPay", "callback_data": "settingsmethod_OPay"}],
                [{"text": "SmartCash", "callback_data": "settingsmethod_SmartCash"}]
            ])
        )

    elif current == "settings_account_method":
        send(chat, "Please select a method using the buttons.")

    elif current == "deposit_amount":
        amount = parse_amount(text)
        if not amount or amount < 100:
            send(chat, "Enter a valid amount of at least ₦100.")
            return

        set_state(uid, "deposit_receipt", amount)
        send(
            chat,
            f"💳 𝗗𝗘𝗣𝗢𝗦𝗜𝗧 𝗜𝗡𝗦𝗧𝗥𝗨𝗖𝗧𝗜𝗢𝗡𝗦\n\n"
            f"💰 Amount: ₦{amount:,}\n\n"
            f"🏦 Kindly send your deposit to:\n{PAYMENT_INSTRUCTIONS}\n\n"
            "📸 When done, send your payment screenshot here.\n\n"
            "Your balance will be credited after the admin verifies the payment."
        )

    elif current == "deposit_receipt":
        if not message.get("photo"):
            send(chat, "Please send the receipt as a photo, or /cancel.")
            return

        amount = int(state["data"])
        photo = message["photo"][-1]["file_id"]

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO deposits(user_id,amount,receipt_photo)
                    VALUES(%s,%s,%s) RETURNING id
                """, (uid, amount, photo))
                deposit_id = cur.fetchone()["id"]

        clear_state(uid)

        api("sendPhoto", {
            "chat_id": ADMIN_ID,
            "photo": photo,
            "caption": (
                f"💳 DEPOSIT REQUEST #{deposit_id}\n"
                f"User: {uid}\n"
                f"Claimed amount: ₦{amount:,}\n"
                "Verify payment independently."
            ),
            "reply_markup": inline([[
                {
                    "text": "✅ Verify & Credit",
                    "callback_data": f"depapprove_{deposit_id}"
                },
                {
                    "text": "❌ Reject",
                    "callback_data": f"depreject_{deposit_id}"
                }
            ]])
        })

        send(
            chat,
            "✅ Deposit request submitted for verification. It is not credited yet."
        )

    elif current == "payout_amount":
        amount = parse_amount(text)
        user = get_user(uid)

        if not amount or amount < MIN_WITHDRAWAL:
            send(
                chat,
                f"❌ Minimum withdrawal is ₦{MIN_WITHDRAWAL:,}. Enter a valid amount."
            )
            return

        if not user or amount > user["balance"]:
            balance = int(user["balance"]) if user else 0
            send(chat, f"❌ Insufficient funds. Available balance: ₦{balance:,}.")
            return

        set_state(uid, "payout_account_name", str(amount))
        send(chat, "👤 Kindly enter your account name:")

    elif current == "payout_account_name":
        if len(text) < 2:
            send(chat, "Please enter the full account name.")
            return

        set_state(
            uid,
            "payout_account_number",
            state["data"] + "|" + text
        )
        send(chat, "🔢 Kindly enter your account number:")

    elif current == "payout_account_number":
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
            "🏦 Kindly select your payout method:",
            inline([
                [{"text": "Bank transfer", "callback_data": "payoutmethod_Bank"}],
                [{"text": "OPay", "callback_data": "payoutmethod_OPay"}],
                [{"text": "SmartCash", "callback_data": "payoutmethod_SmartCash"}],
                [{"text": "⬅️ Cancel", "callback_data": "back_home"}]
            ])
        )

    elif current == "payout_method":
        send(chat, "Please select a payout method using the buttons above.")

    elif current == "support":
        destinations = []
        if SUPPORT_ID:
            destinations.append(SUPPORT_ID)
        if ADMIN_ID not in destinations:
            destinations.append(ADMIN_ID)

        forwarded = {"ok": False}
        destination_used = None

        for destination in destinations:
            forwarded = api("forwardMessage", {
                "chat_id": destination,
                "from_chat_id": chat,
                "message_id": message["message_id"]
            })
            if forwarded.get("ok"):
                destination_used = destination
                break

        clear_state(uid)

        if forwarded.get("ok"):
            forwarded_id = forwarded.get("result", {}).get("message_id")

            if destination_used == ADMIN_ID:
                send_support_header(chat, uid, forwarded_id)
            else:
                header = send(
                    SUPPORT_ID,
                    f"🆘 SUPPORT MESSAGE\n\n"
                    f"👤 User ID: {uid}\n\n"
                    "Reply to this forwarded message to respond.",
                    inline([[
                        {
                            "text": "✉️ Reply to user",
                            "callback_data": f"supportreply_{uid}"
                        }
                    ]])
                )

                if header.get("ok"):
                    with db() as conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                INSERT INTO support_messages(admin_message_id,user_id)
                                VALUES(%s,%s)
                                ON CONFLICT(admin_message_id) DO NOTHING
                            """, (
                                header["result"]["message_id"],
                                uid
                            ))

                if forwarded_id:
                    with db() as conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                INSERT INTO support_messages(admin_message_id,user_id)
                                VALUES(%s,%s)
                                ON CONFLICT(admin_message_id) DO NOTHING
                            """, (forwarded_id, uid))

            send(
                chat,
                "✅ Your message has been sent to support. The team will reply here."
            )
        else:
            logging.error(
                "Support delivery failed for user %s: %s",
                uid,
                forwarded
            )
            send(
                chat,
                "⚠️ We couldn't deliver your message. Please try again later."
            )


def handle_callback(q):
    data = q.get("data", "")
    uid = q["from"]["id"]
    chat = q["message"]["chat"]["id"]

    answer_callback(q["id"], "Opening…")

    if data == "check_membership":
        if member_check(uid):
            send(chat, "✅ Membership verified. Welcome!", home_keyboard())
        else:
            ask_to_join(chat)
        return

    if data == "back_home":
        clear_state(uid)
        send(
            chat,
            "🏠 Main menu",
            admin_keyboard() if uid == ADMIN_ID else home_keyboard()
        )
        return

    if data == "start_deposit":
        if uid == ADMIN_ID or user_allowed(uid, chat):
            start_deposit(chat, uid)
        return

    if data == "edit_payout":
        set_state(uid, "settings_account_name")
        send(chat, "👤 Enter the account holder's full name:")
        return

    if data.startswith("supportreply_"):
        if uid != ADMIN_ID:
            answer_callback(q["id"], "Not authorized.")
            return

        target_id = data.split("_", 1)[1]
        if not target_id.isdigit():
            answer_callback(q["id"], "Invalid support request.")
            return

        set_state(ADMIN_ID, "support_reply", target_id)
        send(
            chat,
            f"✉️ Type your reply to user {target_id}.\n\n"
            "Send /cancel to stop."
        )
        return

    if data.startswith("vip_"):
        key = data[4:]
        plan = VIP_PLANS.get(key)

        if not plan:
            return

        user = get_user(uid)
        if active_vip(user):
            expiry = user["vip_until"].strftime("%d %b %Y %H:%M UTC")
            send(
                chat,
                "⛔ 𝗔𝗖𝗧𝗜𝗩𝗘 𝗩𝗜𝗣 𝗠𝗘𝗠𝗕𝗘𝗥𝗦𝗛𝗜𝗣\n\n"
                f"Your {user['vip_plan'].upper()} plan is still active.\n\n"
                f"⏳ Expiry: {expiry}\n\n"
                "You can activate another plan after this membership expires."
            )
            return

        limit = DAILY_TASK_LIMITS.get(key, 1)
        send(
            chat,
            f"💎 𝗣𝗟𝗔𝗡: {plan['name']}\n\n"
            f"💳 Price: ₦{plan['price']:,}\n\n"
            f"⏳ Duration: {plan['days']} days\n\n"
            f"📝 Writing tasks per day: {limit}\n\n"
            f"💵 Possible daily task reward: up to ₦{limit * TASK_REWARD:,} if all tasks are completed and approved.\n\n"
            f"⭐ Benefits: {plan['perks']}\n\n"
            "Task rewards require valid completion and approval; they are not guaranteed.",
            inline([
                [{
                    "text": f"Activate for ₦{plan['price']:,}",
                    "callback_data": f"buy_{key}"
                }],
                [{"text": "⬅️ Back", "callback_data": "back_vips"}]
            ])
        )
        return

    if data == "back_vips":
        show_vips(chat)
        return

    if data.startswith("task_"):
        try:
            task_id = int(data.split("_", 1)[1])
        except ValueError:
            return

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS n FROM task_submissions WHERE user_id=%s AND created::date=CURRENT_DATE",
                    (uid,)
                )
                used = cur.fetchone()["n"]

                cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
                user = cur.fetchone()

                plan_key = (
                    user["vip_plan"]
                    if active_vip(user)
                    else "free"
                )
                limit = DAILY_TASK_LIMITS.get(plan_key, 1)

                if used >= limit:
                    send(chat, "Today's task limit reached.")
                    return

                cur.execute(
                    "SELECT id FROM tasks WHERE id=%s AND active=TRUE",
                    (task_id,)
                )
                if not cur.fetchone():
                    send(chat, "Task unavailable.")
                    return

                cur.execute("""
                    INSERT INTO task_submissions(user_id,task_id,reward)
                    VALUES(%s,%s,%s)
                    ON CONFLICT(user_id,task_id) DO NOTHING
                    RETURNING id
                """, (uid, task_id, TASK_REWARD))
                submission = cur.fetchone()

        send(
            chat,
            "📝 Complete the writing-notes task by following its instructions.\n\n"
            "📸 When finished, send a clear screenshot of your written notes as proof."
            if submission else
            "You already submitted this task."
        )
        return

    if data.startswith("remove_task_"):
        if uid != ADMIN_ID:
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

        set_state(ADMIN_ID, "admin_remove_confirm", task_id)
        send(
            chat,
            f"⚠️ REMOVE TASK\n\n"
            f"Task: {task['title']}\n\n"
            "Are you sure you want to remove this task?",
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
        if uid != ADMIN_ID:
            return

        try:
            task_id = int(data.split("_", 2)[2])
        except ValueError:
            return

        state = get_state(ADMIN_ID)
        if state["state"] != "admin_remove_confirm":
            send(chat, "This removal request has expired. Open Remove Task again.")
            return

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE tasks SET active=FALSE
                    WHERE id=%s AND active=TRUE
                    RETURNING title
                """, (task_id,))
                task = cur.fetchone()

        clear_state(ADMIN_ID)

        if task:
            send(chat, f"✅ Task removed: {task['title']}")
        else:
            send(chat, "Task was already removed or could not be found.")
        return

    if data == "cancel_remove":
        if uid == ADMIN_ID:
            clear_state(ADMIN_ID)
            send(chat, "Task removal cancelled.", admin_keyboard())
        return

    if data.startswith("settingsmethod_"):
        method = data.split("_", 1)[1]
        state = get_state(uid)

        if state["state"] != "settings_account_method":
            return

        name, number = state["data"].split("|", 1)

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

    if data.startswith("payoutmethod_"):
        method = data.split("_", 1)[1]

        if method not in ("Bank", "OPay", "SmartCash"):
            answer_callback(q["id"], "Choose a valid payout method.")
            return

        if uid != ADMIN_ID and not user_allowed(uid, chat):
            return

        state = get_state(uid)
        if state["state"] != "payout_method":
            answer_callback(q["id"], "Start a payout request first.")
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

            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT balance FROM users WHERE id=%s FOR UPDATE",
                        (uid,)
                    )
                    user = cur.fetchone()

                    if not user or int(user["balance"]) < amount:
                        send(
                            chat,
                            "❌ Insufficient funds. Your available balance has changed. Please start Fund Payout again."
                        )
                        clear_state(uid)
                        return

                    cur.execute("""
                        SELECT id FROM payouts
                        WHERE user_id=%s AND status='pending'
                        LIMIT 1
                    """, (uid,))

                    if cur.fetchone():
                        send(
                            chat,
                            "⏳ You already have a payout request awaiting admin review."
                        )
                        clear_state(uid)
                        return

                    cur.execute("""
                        UPDATE users
                        SET balance=balance-%s,
                            payout_method=%s,
                            account_name=%s,
                            account_number=%s
                        WHERE id=%s
                        RETURNING balance
                    """, (
                        amount,
                        method,
                        name.strip(),
                        number,
                        uid
                    ))

                    if not cur.fetchone():
                        raise RuntimeError("Could not reserve payout balance")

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
                        f"Payout request #{payout_id}; reserved pending processing"
                    )

            clear_state(uid)

            admin_notice = send(
                ADMIN_ID,
                f"💸 𝗣𝗔𝗬𝗢𝗨𝗧 𝗥𝗘𝗤𝗨𝗘𝗦𝗧 #{payout_id}\n\n"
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

            if admin_notice.get("ok"):
                send(
                    chat,
                    "✅ 𝗣𝗔𝗬𝗢𝗨𝗧 𝗥𝗘𝗤𝗨𝗘𝗦𝗧 𝗦𝗨𝗕𝗠𝗜𝗧𝗧𝗘𝗗\n"
                    "━━━━━━━━━━━━━━━━━━\n\n"
                    f"💰 Amount: ₦{amount:,}\n\n"
                    f"👤 Account name: {name.strip()}\n\n"
                    f"🔢 Account number: {number}\n\n"
                    f"🏦 Method: {method}\n\n"
                    "⏳ Status: Pending admin review.\n\n"
                    "The amount has been reserved and will be returned if the request is declined."
                )
            else:
                logging.error(
                    "Payout #%s saved but admin notification failed: %s",
                    payout_id,
                    admin_notice
                )
                send(
                    chat,
                    f"⚠️ Payout request #{payout_id} was saved, but admin notification failed. Your ₦{amount:,} remains reserved. Contact support and quote this request ID."
                )

        except Exception:
            logging.exception("Payout submission failed for user %s", uid)
            send(
                chat,
                "⚠️ We couldn't submit this payout request. Please try again or contact support."
            )
        return

    if data.startswith("buy_"):
        if uid == ADMIN_ID or user_allowed(uid, chat):
            buy_plan(chat, uid, data[4:])
        return

    if uid != ADMIN_ID:
        return

    admin_callback(data, chat)


def buy_plan(chat, uid, key):
    plan = VIP_PLANS.get(key)

    if not plan or key == "free":
        send(chat, "⚠️ Please choose a valid VIP plan.")
        return

    try:
        with db() as conn:
            with conn.cursor() as cur:
                # Lock the user's account so two simultaneous purchases
                # cannot activate two memberships.
                cur.execute(
                    "SELECT * FROM users WHERE id=%s FOR UPDATE",
                    (uid,)
                )
                user = cur.fetchone()

                if not user:
                    send(chat, "⚠️ Account not found. Send /start first.")
                    return

                now = datetime.utcnow()

                if (
                    user["vip_plan"] != "free"
                    and user["vip_until"]
                    and user["vip_until"] > now
                ):
                    expiry = user["vip_until"]
                    send(
                        chat,
                        "⛔ 𝗔𝗖𝗧𝗜𝗩𝗘 𝗩𝗜𝗣 𝗠𝗘𝗠𝗕𝗘𝗥𝗦𝗛𝗜𝗣\n\n"
                        f"Your {user['vip_plan'].upper()} plan is still active.\n\n"
                        f"⏳ Expires: {expiry:%d %b %Y %H:%M} UTC\n\n"
                        "You can activate another plan after this membership expires."
                    )
                    return

                # Expired memberships are reset before allowing a new purchase.
                if user["vip_plan"] != "free":
                    cur.execute("""
                        UPDATE users
                        SET vip_plan='free',vip_until=NULL
                        WHERE id=%s
                    """, (uid,))

                available = int(user["balance"] or 0)
                price = int(plan["price"])

                if available < price:
                    send(
                        chat,
                        "❌ 𝗜𝗡𝗦𝗨𝗙𝗙𝗜𝗖𝗜𝗘𝗡𝗧 𝗙𝗨𝗡𝗗𝗦\n"
                        "━━━━━━━━━━━━━━━━━━\n\n"
                        f"💎 Selected plan: {plan['name']}\n\n"
                        f"💳 Plan price: ₦{price:,}\n\n"
                        f"💰 Available balance: ₦{available:,}\n\n"
                        f"📉 Amount needed: ₦{price - available:,}\n\n"
                        "Please add funds before activating this plan.",
                        inline([
                            [{
                                "text": "➕ Add Funds",
                                "callback_data": "start_deposit"
                            }],
                            [{
                                "text": "⬅️ Back to VIP Plans",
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
                    RETURNING balance
                """, (price, key, expiry, uid))

                if not cur.fetchone():
                    raise RuntimeError("VIP activation failed")

                add_transaction(
                    cur,
                    uid,
                    "membership_purchase",
                    price,
                    f"{plan['name']} membership for {plan['days']} days"
                )

        limit = DAILY_TASK_LIMITS.get(key, 1)

        send(
            chat,
            f"🎉 𝗩𝗜𝗣 𝗔𝗖𝗧𝗜𝗩𝗔𝗧𝗘𝗗\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💎 Plan: {plan['name']}\n\n"
            f"💳 Paid: ₦{price:,}\n\n"
            f"⏳ Expires: {expiry:%d %b %Y %H:%M} UTC\n\n"
            f"📝 Daily writing-task limit: {limit}\n\n"
            f"💰 Possible task rewards: up to ₦{limit * TASK_REWARD:,}/day, only for completed and approved tasks.",
            home_keyboard()
        )

    except Exception:
        logging.exception(
            "VIP purchase failed for user %s, plan %s",
            uid,
            key
        )
        send(
            chat,
            "⚠️ We couldn't complete the VIP purchase. Please try again or contact support."
        )


def admin_callback(data, chat):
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
        send(chat, "✅ Approved and credited once.")

    elif data.startswith("reject_"):
        sid = int(data.split("_", 1)[1])
        set_state(ADMIN_ID, "reject_task", sid)
        send(chat, f"Send the rejection reason for task proof #{sid}.")

    elif data.startswith("depapprove_"):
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

                cur.execute("""
                    UPDATE users SET balance=balance+%s
                    WHERE id=%s
                """, (deposit["amount"], deposit["user_id"]))

                add_transaction(
                    cur,
                    deposit["user_id"],
                    "deposit",
                    deposit["amount"],
                    f"Verified deposit #{did}"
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

    elif data.startswith("depreject_"):
        did = int(data.split("_", 1)[1])
        set_state(ADMIN_ID, "reject_deposit", did)
        send(chat, f"Send the rejection reason for deposit #{did}.")

    elif data.startswith("paydone_"):
        pid = int(data.split("_", 1)[1])
        set_state(ADMIN_ID, "confirm_payout", pid)
        send(chat, f"Enter the actual payment reference for payout #{pid}.")

    elif data.startswith("payreject_"):
        pid = int(data.split("_", 1)[1])
        set_state(ADMIN_ID, "reject_payout", pid)
        send(chat, f"Send the reason for declining payout #{pid}.")


def handle_admin_state(message):
    if message.get("from", {}).get("id") != ADMIN_ID:
        return False

    state = get_state(ADMIN_ID)
    if not state["state"]:
        return False

    text = message.get("text", "").strip()
    chat = message["chat"]["id"]
    kind = state["state"]
    sid = int(state["data"]) if state["data"].isdigit() else 0

    if kind == "support_reply":
        target_id = int(state["data"])
        if not text:
            send(chat, "Type a reply message, or /cancel.")
            return True

        result = send(target_id, f"🆘 SUPPORT REPLY\n\n{text}")
        if result.get("ok"):
            send(chat, "✅ Reply delivered to the user.")
        else:
            send(chat, "❌ Could not deliver the reply. The user may have blocked the bot.")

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
                """, (text, sid))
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
                """, (text, sid))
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
                """, (text, sid))
                row = cur.fetchone()

                if row:
                    add_transaction(
                        cur,
                        row["user_id"],
                        "payout_paid",
                        row["amount"],
                        f"Payout #{sid}; reference {text}"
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
                """, (text, sid))
                row = cur.fetchone()

                if row:
                    cur.execute("""
                        UPDATE users SET balance=balance+%s
                        WHERE id=%s
                    """, (row["amount"], row["user_id"]))

                    add_transaction(
                        cur,
                        row["user_id"],
                        "payout_refund",
                        row["amount"],
                        f"Declined payout #{sid}; funds returned"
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

        set_state(ADMIN_ID, "admin_add_task_description", text)
        send(chat, "📝 Enter the task description:")

    elif kind == "admin_add_task_description":
        if len(text) < 3:
            send(chat, "Enter a longer task description.")
            return True

        set_state(
            ADMIN_ID,
            "admin_add_task_link",
            state["data"] + "\n" + text
        )
        send(
            chat,
            "🔗 Enter the task link.\n\n"
            "If the task has no link, send a single dash: -"
        )

    elif kind == "admin_add_task_link":
        if not text:
            send(chat, "Enter a task link or send - if there is no link.")
            return True

        parts = state["data"].split("\n", 1)
        if len(parts) != 2:
            clear_state(ADMIN_ID)
            send(chat, "The task details were incomplete. Start Add Task again.")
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

        send(chat, f"✅ Task added successfully.\n\nTask ID: {task_id}\n\nName: {title}")

    elif kind == "admin_bonus":
        amount = parse_amount(text)
        if amount is None or amount < 0:
            send(chat, "Enter a valid bonus amount.")
            return True

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE settings SET value=%s
                    WHERE key='daily_bonus'
                """, (str(amount),))

        send(chat, f"✅ Daily bonus set to ₦{amount:,}. Ensure it is funded.")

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
            if api("sendMessage", {
                "chat_id": user_id,
                "text": text
            }).get("ok"):
                sent_count += 1

        send(
            chat,
            f"📣 Broadcast finished.\n\nSent: {sent_count}/{len(ids)}"
        )

    clear_state(ADMIN_ID)
    return True


def handle_admin_text(message):
    text = message.get("text", "").strip()
    chat = message["chat"]["id"]

    if text == "➕ Add Task":
        set_state(ADMIN_ID, "admin_add_task_name")
        send(chat, "➕ ADD TASK\n\nStep 1 of 3\n\nEnter the task name.")

    elif text == "➖ Remove Task":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id,title FROM tasks
                    WHERE active=TRUE ORDER BY id
                """)
                tasks = cur.fetchall()

        if not tasks:
            send(chat, "➖ There are no active tasks to remove.")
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
            "➖ REMOVE TASK\n\n"
            "Select the task you want to remove.\n\n"
            "Removing a task hides it from users but preserves its submission history.",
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
            api("sendPhoto", {
                "chat_id": chat,
                "photo": row["photo_id"],
                "caption": (
                    f"📥 Proof #{row['id']}\n\n"
                    f"User: {row['user_id']}\n\n"
                    f"Task: {row['title']}"
                ),
                "reply_markup": inline([[
                    {
                        "text": "✅ Approve",
                        "callback_data": f"approve_{row['id']}"
                    },
                    {
                        "text": "❌ Reject",
                        "callback_data": f"reject_{row['id']}"
                    }
                ]])
            })

    elif text == "💳 Pending Deposits":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT * FROM deposits
                    WHERE status='pending'
                    ORDER BY id
                """)
                rows = cur.fetchall()

        if not rows:
            send(chat, "💳 No pending deposits.")
            return

        for row in rows:
            api("sendPhoto", {
                "chat_id": chat,
                "photo": row["receipt_photo"],
                "caption": (
                    f"💳 Deposit #{row['id']}\n\n"
                    f"User: {row['user_id']}\n\n"
                    f"Claimed amount: ₦{row['amount']:,}\n\n"
                    "Verify the actual payment."
                ),
                "reply_markup": inline([[
                    {
                        "text": "✅ Verify & Credit",
                        "callback_data": f"depapprove_{row['id']}"
                    },
                    {
                        "text": "❌ Reject",
                        "callback_data": f"depreject_{row['id']}"
                    }
                ]])
            })

    elif text == "💸 Pending Payouts":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT * FROM payouts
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
                f"💸 PAYOUT #{row['id']}\n\n"
                f"User: {row['user_id']}\n\n"
                f"Amount: ₦{row['amount']:,}\n\n"
                f"Method: {row['method']}\n\n"
                f"Account name: {row['account_name']}\n\n"
                f"Account number: {row['account_number']}",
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

                cur.execute("SELECT COUNT(*) AS n FROM tasks WHERE active=TRUE")
                tasks = cur.fetchone()["n"]

                cur.execute("SELECT COUNT(*) AS n FROM deposits WHERE status='pending'")
                deposits = cur.fetchone()["n"]

                cur.execute("SELECT COUNT(*) AS n FROM payouts WHERE status='pending'")
                payouts = cur.fetchone()["n"]

                cur.execute("SELECT COUNT(*) AS n FROM task_submissions WHERE status='pending'")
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

        send(chat, f"👥 REGISTERED USERS\n\nTotal users: {count}")

    elif text == "🎁 Set Daily Bonus":
        set_state(ADMIN_ID, "admin_bonus")
        send(
            chat,
            "🎁 SET DAILY BONUS\n\n"
            "Enter the daily bonus amount in naira.\n\n"
            "Send 0 to disable the bonus."
        )

    elif text == "📣 Broadcast":
        set_state(ADMIN_ID, "admin_broadcast")
        send(
            chat,
            "📣 BROADCAST\n\n"
            "Send the message you want to broadcast to all users."
        )

    elif text == "🏠 Home":
        clear_state(ADMIN_ID)
        send(chat, "🏠 Main menu", home_keyboard())


@app.get("/")
def health():
    return "VIP BOT is running.", 200


@app.post("/webhook/" + WEBHOOK_SECRET)
def webhook():
    update = request.get_json(silent=True) or {}

    try:
        if "message" in update:
            message = update["message"]
            tg_user = message.get("from", {})

            if tg_user and not tg_user.get("is_bot"):
                uid = tg_user["id"]
                text = message.get("text", "").strip()

                start_arg = (
                    text.split(maxsplit=1)[1]
                    if text.startswith("/start ")
                    else ""
                )

                register(tg_user, start_arg)

                if text == "/admin" and uid != ADMIN_ID:
                    send(
                        message["chat"]["id"],
                        "⛔ Unauthorized user. This command is for the administrator only."
                    )
                elif text.startswith("/start"):
                    if not member_check(uid):
                        ask_to_join(message["chat"]["id"])
                    else:
                        send(
                            message["chat"]["id"],
                            "🌟 𝗪𝗘𝗟𝗖𝗢𝗠𝗘 𝗧𝗢 𝗩𝗜𝗣 𝗕𝗢𝗧!\n\n"
                            "━━━━━━━━━━━━━━━━━━\n\n"
                            "Choose an option below:",
                            home_keyboard()
                        )
                elif uid == ADMIN_ID and text == "/admin":
                    clear_state(uid)
                    send(message["chat"]["id"], "🛠 ADMIN PANEL", admin_keyboard())

                elif text == "/cancel":
                    clear_state(uid)
                    send(
                        message["chat"]["id"],
                        "❌ Current action cancelled.",
                        admin_keyboard() if uid == ADMIN_ID else home_keyboard()
                    )

                elif uid == ADMIN_ID and message.get("reply_to_message"):
                    replied_id = message["reply_to_message"].get("message_id")

                    with db() as conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                SELECT user_id FROM support_messages
                                WHERE admin_message_id=%s
                            """, (replied_id,))
                            ticket = cur.fetchone()

                    if ticket:
                        copied = api("copyMessage", {
                            "chat_id": ticket["user_id"],
                            "from_chat_id": message["chat"]["id"],
                            "message_id": message["message_id"]
                        })
                        send(
                            message["chat"]["id"],
                            "✅ Reply delivered." if copied.get("ok")
                            else "❌ Could not deliver reply."
                        )
                    else:
                        handle_text(message)

                else:
                    handle_text(message)

        elif "callback_query" in update:
            handle_callback(update["callback_query"])

    except Exception:
        logging.exception("Webhook update failed")

        try:
            message = update.get("message") or {}
            chat = (message.get("chat") or {}).get("id")

            if chat:
                send(
                    chat,
                    "⚠️ Something went wrong while processing that request. Please try again. If it keeps happening, contact support."
                )

            callback = update.get("callback_query") or {}
            callback_chat = (
                (callback.get("message") or {}).get("chat") or {}
            ).get("id")

            if callback_chat:
                send(
                    callback_chat,
                    "⚠️ That action couldn't be completed. Please try again or contact support."
                )

        except Exception:
            logging.exception("Could not send webhook error notice")

    return jsonify(ok=True)


def handle_text(message):
    tg_user = message.get("from", {})
    if not tg_user or tg_user.get("is_bot"):
        return

    uid = tg_user["id"]
    chat = message["chat"]["id"]
    text = message.get("text", "").strip()

    menu_commands = {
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

    # Admin input states are handled before normal menu navigation.
    # Menu taps cancel the previous step and open the selected section.
    if uid == ADMIN_ID:
        if text not in menu_commands and handle_admin_state(message):
            return

        if text in menu_commands:
            clear_state(uid)
            handle_admin_text(message)
            return

    if not user_allowed(uid, chat):
        return

    state = get_state(uid)

    if state["state"] and text in menu_commands:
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
        bot_username = api("getMe").get("result", {}).get("username", "")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS n FROM users WHERE referrer=%s",
                    (uid,)
                )
                count = cur.fetchone()["n"]

        send(
            chat,
            "👥 𝗥𝗘𝗙𝗘𝗥 & 𝗘𝗔𝗥𝗡\n\n"
            f"🔗 Your invite link:\nhttps://t.me/{bot_username}?start=ref_{uid}\n\n"
            f"🎉 Successful referrals: {count}\n\n"
            "Share your link with new users."
        )

    elif text == "⚙️ Account Settings":
        user = get_user(uid)

        send(
            chat,
            "⚙️ 𝗔𝗖𝗖𝗢𝗨𝗡𝗧 𝗦𝗘𝗧𝗧𝗜𝗡𝗚𝗦\n\n"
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
            "🆘 SUPPORT\n\n"
            "Send your message to support.\n\n"
            "Type /cancel to stop."
        )

    elif message.get("photo"):
        submit_task_photo(message, uid, chat)

    else:
        send(chat, "Choose an option from the menu.", home_keyboard())


# Initialize database and register the Telegram webhook.
init_db()

if BASE_URL:
    result = api("setWebhook", {
        "url": f"{BASE_URL}/webhook/{WEBHOOK_SECRET}",
        "allowed_updates": ["message", "callback_query"],
        "drop_pending_updates": False
    })
    logging.info("Webhook registration: %s", result)
else:
    logging.warning(
        "RENDER_EXTERNAL_URL is not set; webhook registration skipped."
    )
