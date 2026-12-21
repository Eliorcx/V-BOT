import os
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta, date
from decimal import Decimal, InvalidOperation

import requests
import psycopg2
from psycopg2.extras import RealDictCursor
from flask import Flask, request, jsonify

# VIP BOT - Flask + Telegram webhook + PostgreSQL
# Configure BOT_TOKEN, ADMIN_ID, SUPPORT_ID, DATABASE_URL,
# WEBHOOK_SECRET, RENDER_EXTERNAL_URL and PAYMENT_INSTRUCTIONS in Render.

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

# Task rewards are credited only after valid completion and admin approval.
# Displayed daily amounts are maximum possible estimates, not guaranteed income.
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
    """Commit/rollback and always close PostgreSQL connections."""
    conn = connect()
    try:
        with conn:
            yield conn
    finally:
        conn.close()

def format_content(value):
    """Give every non-empty content line its own visibly separated paragraph.

    This affects message content inside menus only; it does not alter the main
    reply-keyboard layout or inline button arrangement.
    """
    if not isinstance(value, str) or "\n" not in value:
        return value
    lines = [line.strip() for line in value.splitlines() if line.strip()]
    return "\n\n".join(lines)

def api(method, payload=None):
    try:
        payload = dict(payload or {})
        # Telegram messages and photo captions use the same readable spacing.
        if method in ("sendMessage", "sendPhoto"):
            for field in ("text", "caption"):
                if field in payload:
                    payload[field] = format_content(payload[field])
        r = requests.post(f"{BOT_API}/{method}", json=payload or {}, timeout=12)
        data = r.json()
        if not data.get("ok"):
            logging.warning("Telegram API %s: %s", method, data)
        return data
    except Exception:
        logging.exception("Telegram request failed")
        return {"ok": False}

def send(chat_id, text, keyboard=None):
    p = {"chat_id": chat_id, "text": text}
    if keyboard:
        p["reply_markup"] = keyboard
    return api("sendMessage", p)

def answer_callback(query_id, text=""):
    api("answerCallbackQuery", {"callback_query_id": query_id, "text": text})

def home_keyboard():
    # Keep the original two-column Telegram main-menu layout.
    return {"keyboard": [
        [{"text": "👤 Profile"}, {"text": "💵 My Earnings"}],
        [{"text": "📋 Tasks"}, {"text": "💎 VIP Plans"}],
        [{"text": "➕ Add Funds"}, {"text": "💸 Fund Payout"}],
        [{"text": "📜 Transactions"}, {"text": "🎁 Claim Bonus"}],
        [{"text": "👥 Refer & Earn"}, {"text": "⚙️ Account Settings"}],
        [{"text": "🆘 Support"}]
    ], "resize_keyboard": True}

def admin_keyboard():
    return {"keyboard": [
        [{"text": "📊 Dashboard"}, {"text": "➕ Add Task"}],
        [{"text": "📥 Pending Proofs"}, {"text": "💳 Pending Deposits"}],
        [{"text": "💸 Pending Payouts"}, {"text": "👥 Users"}],
        [{"text": "🎁 Set Daily Bonus"}, {"text": "📣 Broadcast"}],
        [{"text": "🏠 Home"}]
    ], "resize_keyboard": True}

def inline(rows):
    return {"inline_keyboard": rows}

def init_db():
    sql = """
    CREATE TABLE IF NOT EXISTS users (
        id BIGINT PRIMARY KEY, name TEXT NOT NULL DEFAULT '',
        username TEXT NOT NULL DEFAULT '', balance BIGINT NOT NULL DEFAULT 0,
        total_task_rewards BIGINT NOT NULL DEFAULT 0,
        joined TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        referrer BIGINT, vip_plan TEXT NOT NULL DEFAULT 'free',
        vip_until TIMESTAMP, blocked BOOLEAN NOT NULL DEFAULT FALSE,
        payout_method TEXT NOT NULL DEFAULT '', account_name TEXT NOT NULL DEFAULT '',
        account_number TEXT NOT NULL DEFAULT ''
    );
    CREATE TABLE IF NOT EXISTS tasks (
        id SERIAL PRIMARY KEY, title TEXT NOT NULL, description TEXT NOT NULL,
        link TEXT NOT NULL DEFAULT '', active BOOLEAN NOT NULL DEFAULT TRUE,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS task_submissions (
        id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES users(id),
        task_id INTEGER NOT NULL REFERENCES tasks(id), photo_id TEXT,
        status TEXT NOT NULL DEFAULT 'awaiting_photo', reward BIGINT NOT NULL DEFAULT 40,
        reason TEXT, created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP, UNIQUE(user_id, task_id)
    );
    CREATE TABLE IF NOT EXISTS deposits (
        id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL, receipt_photo TEXT,
        status TEXT NOT NULL DEFAULT 'pending', reason TEXT,
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS payouts (
        id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES users(id),
        amount BIGINT NOT NULL, method TEXT NOT NULL, account_name TEXT NOT NULL,
        account_number TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
        reason TEXT, reference TEXT, created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        processed TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS transactions (
        id SERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES users(id),
        kind TEXT NOT NULL, amount BIGINT NOT NULL, note TEXT NOT NULL DEFAULT '',
        created TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS states (
        user_id BIGINT PRIMARY KEY REFERENCES users(id),
        state TEXT NOT NULL DEFAULT '', data TEXT NOT NULL DEFAULT ''
    );
    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY, value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS support_messages (
        id SERIAL PRIMARY KEY, admin_message_id BIGINT UNIQUE NOT NULL,
        user_id BIGINT NOT NULL, created TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    with db() as c:
        with c.cursor() as cur:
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
                ALTER TABLE users ADD COLUMN IF NOT EXISTS balance BIGINT NOT NULL DEFAULT 0;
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
            cur.execute("INSERT INTO settings(key,value) VALUES('daily_bonus','0') ON CONFLICT(key) DO NOTHING")

def set_state(uid, state, data=""):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("""
                INSERT INTO states(user_id,state,data) VALUES(%s,%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET state=EXCLUDED.state,data=EXCLUDED.data
            """, (uid, state, str(data)))

def get_state(uid):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("SELECT state,data FROM states WHERE user_id=%s", (uid,))
            return cur.fetchone() or {"state": "", "data": ""}

def clear_state(uid):
    set_state(uid, "")

def add_transaction(cur, uid, kind, amount, note):
    cur.execute("INSERT INTO transactions(user_id,kind,amount,note) VALUES(%s,%s,%s,%s)",
                (uid, kind, amount, note))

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
    created = False
    with db() as c:
        with c.cursor() as cur:
            cur.execute("SELECT id FROM users WHERE id=%s", (uid,))
            exists = cur.fetchone()
            if not exists:
                cur.execute("SELECT id FROM users WHERE id=%s", (referrer,)) if referrer else None
                valid_ref = bool(referrer and cur.fetchone()) if referrer else False
                cur.execute("""INSERT INTO users(id,name,username,referrer)
                    VALUES(%s,%s,%s,%s)""", (uid, tg_user.get("first_name", ""),
                    tg_user.get("username", ""), referrer if valid_ref else None))
                created = True
            else:
                cur.execute("UPDATE users SET name=%s,username=%s WHERE id=%s",
                    (tg_user.get("first_name", ""), tg_user.get("username", ""), uid))
            if created and referrer:
                cur.execute("SELECT referrer FROM users WHERE id=%s", (uid,))
                row = cur.fetchone()
                if row and row["referrer"]:
                    cur.execute("SELECT COUNT(*) AS n FROM users WHERE referrer=%s", (row["referrer"],))
                    count = cur.fetchone()["n"]
                    notify_ref = row["referrer"]
                else:
                    notify_ref = None
            else:
                notify_ref = None
    if notify_ref:
        send(notify_ref, f"🎉 New referral joined successfully!\nYour invited users: {count}")

def member_check(uid):
    for channel in CHANNELS:
        result = api("getChatMember", {"chat_id": channel, "user_id": uid})
        status = (result.get("result") or {}).get("status")
        if not result.get("ok") or status not in ("member", "administrator", "creator"):
            return False
    return True

def ask_to_join(chat):
    rows = [[{"text": f"Join {ch}", "url": "https://t.me/" + ch.lstrip("@")}]
            for ch in CHANNELS]
    rows.append([{"text": "✅ Check membership", "callback_data": "check_membership"}])
    send(chat, "🔒 Join the required channel, then tap Check membership.", inline(rows))

def get_user(uid):
    with db() as c:
        with c.cursor() as cur:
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
    u = get_user(uid)
    plan = u["vip_plan"].upper()
    expiry = u["vip_until"].strftime("%d %b %Y %H:%M") if u["vip_until"] else "No expiry"
    username = "@" + u["username"] if u["username"] else "Not set"
    send(chat, f"👤 PROFILE\n\nName: {u['name']}\nUsername: {username}\nTelegram ID: {uid}\n"
               f"Registered: {u['joined']:%d %b %Y}\nMembership: {plan}\nExpires: {expiry}")

def show_earnings(chat, uid):
    """Show spendable balance and credited earnings without hiding a valid balance."""
    try:
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT balance, total_task_rewards FROM users WHERE id=%s", (uid,))
                user = cur.fetchone()
        if not user:
            send(chat, "⚠️ Your account was not found. Please send /start first.")
            return

        task_total = int(user.get("total_task_rewards") or 0)
        referral_total = 0
        bonus_total = 0
        # The account balance remains available even if an older ledger needs migration.
        try:
            with db() as c:
                with c.cursor() as cur:
                    cur.execute("""
                        SELECT
                            COALESCE(SUM(CASE WHEN kind='task_reward' THEN amount ELSE 0 END),0) AS tasks,
                            COALESCE(SUM(CASE WHEN kind='referral_bonus' THEN amount ELSE 0 END),0) AS referrals,
                            COALESCE(SUM(CASE WHEN kind='daily_bonus' THEN amount ELSE 0 END),0) AS bonuses
                        FROM transactions WHERE user_id=%s
                    """, (uid,))
                    totals = cur.fetchone() or {}
            task_total = max(task_total, int(totals.get('tasks') or 0))
            referral_total = int(totals.get('referrals') or 0)
            bonus_total = int(totals.get('bonuses') or 0)
        except Exception:
            logging.exception("Earnings ledger unavailable for user %s; showing account counters", uid)

        total_earned = task_total + referral_total + bonus_total
        send(chat,
            "💵 𝗠𝗬 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💰 Available balance: ₦{int(user['balance'] or 0):,}\n\n"
            "📊 𝗘𝗔𝗥𝗡𝗜𝗡𝗚𝗦 𝗕𝗥𝗘𝗔𝗞𝗗𝗢𝗪𝗡\n\n"
            f"📝 Task earnings: ₦{task_total:,}\n\n"
            f"👥 Referral earnings: ₦{referral_total:,}\n\n"
            f"🎁 Bonus earnings: ₦{bonus_total:,}\n\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"🏆 Total earned: ₦{total_earned:,}\n\n"
            "Total earned counts credited rewards. Available balance may be lower after purchases or payout requests.")
    except Exception:
        logging.exception("Could not load account earnings for user %s", uid)
        send(chat, "⚠️ Your account balance could not be read right now. Please try again shortly or contact support.")

def show_vips(chat):
    rows = []
    for key, p in VIP_PLANS.items():
        if key == "free":
            continue
        rows.append([{"text": f"💎 {p['name']} — ₦{p['price']:,}", "callback_data": f"vip_{key}"}])
    rows.append([{"text": "⬅️ Back", "callback_data": "back_home"}])
    lines = ["💎 𝗩𝗜𝗣 𝗣𝗟𝗔𝗡𝗦", "━━━━━━━━━━━━━━━━━━", "Daily writing-task limits:"]
    for k, p in VIP_PLANS.items():
        if k == "free": continue
        limit = DAILY_TASK_LIMITS[k]
        lines.append(f"\n━━━━━━━━━━━━━━━━━━\n💎 {p['name']}\n"
                     f"💳 Price: ₦{p['price']:,}\n⏳ Duration: {p['days']} days\n"
                     f"📝 Tasks per day: {limit}\n"
                     f"💵 Possible approved-task rewards: up to ₦{limit*TASK_REWARD:,}/day\n"
                     f"⭐ {p['perks']}")
    lines.append("\nRewards depend on completing valid tasks and admin approval; they are not automatic or guaranteed.")
    send(chat, "\n".join(lines), inline(rows))

def show_tasks(chat, uid):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) AS n FROM task_submissions
                WHERE user_id=%s AND created::date=CURRENT_DATE
            """, (uid,))
            used = cur.fetchone()["n"]
            user = get_user(uid)
            plan_key = user["vip_plan"] if user and user["vip_until"] and user["vip_until"] > datetime.utcnow() else "free"
            limit = DAILY_TASK_LIMITS.get(plan_key, 1)
            if used >= limit:
                send(chat, "📋 You've reached today's task limit. Please check again tomorrow.")
                return
            cur.execute("""
                SELECT t.* FROM tasks t WHERE t.active=TRUE
                AND NOT EXISTS (SELECT 1 FROM task_submissions s
                                WHERE s.task_id=t.id AND s.user_id=%s)
                ORDER BY t.id
            """, (uid,))
            tasks = cur.fetchall()
    if not tasks:
        send(chat, "📋 No new tasks are available right now.")
        return
    send(chat, "📋 AVAILABLE TASKS\nSelect a task:")
    for t in tasks:
        send(chat, f"📌 {t['title']}\n\n{t['description']}\n\n🔗 {t['link'] or 'No link'}",
             inline([[{"text": "Submit proof", "callback_data": f"task_{t['id']}"}]]))

def start_deposit(chat, uid):
    set_state(uid, "deposit_amount")
    send(chat, "➕ ADD FUNDS\nEnter the amount in naira (numbers only).")

def start_payout(chat, uid):
    try:
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT balance FROM users WHERE id=%s", (uid,))
                user = cur.fetchone()
                if not user:
                    send(chat, "⚠️ Your account was not found. Please send /start first.")
                    return
                balance = int(user.get('balance') or 0)
                if balance < MIN_WITHDRAWAL:
                    send(chat,
                        "💸 𝗙𝗨𝗡𝗗 𝗣𝗔𝗬𝗢𝗨𝗧\n"
                        "━━━━━━━━━━━━━━━━━━\n\n"
                        f"❌ Insufficient funds. Minimum payout: ₦{MIN_WITHDRAWAL:,}.\n\n"
                        f"💰 Available balance: ₦{balance:,}.\n\n"
                        f"You need ₦{MIN_WITHDRAWAL - balance:,} more to request a payout.")
                    return
                cur.execute("SELECT COUNT(*) AS n FROM payouts WHERE user_id=%s AND status='pending'", (uid,))
                if int(cur.fetchone()['n'] or 0):
                    send(chat, "⏳ You already have a payout request awaiting admin review. Please wait until it is processed.")
                    return
                cur.execute("SELECT COUNT(*) AS n FROM payouts WHERE user_id=%s AND status='paid'", (uid,))
                completed_payouts = int(cur.fetchone()['n'] or 0)
                cur.execute("SELECT COUNT(*) AS n FROM users WHERE referrer=%s", (uid,))
                invite_count = int(cur.fetchone()['n'] or 0)
        if completed_payouts > 0 and invite_count < 3:
            send(chat,
                "👥 𝗥𝗘𝗙𝗘𝗥𝗥𝗔𝗟 𝗥𝗘𝗤𝗨𝗜𝗥𝗘𝗠𝗘𝗡𝗧\n"
                "━━━━━━━━━━━━━━━━━━\n\n"
                "You need 3 invited members before requesting another payout.\n\n"
                f"👥 Successful invites: {invite_count}/3")
            return
        set_state(uid, "payout_amount")
        send(chat,
            "💸 𝗙𝗨𝗡𝗗 𝗣𝗔𝗬𝗢𝗨𝗧\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            f"💰 Available balance: ₦{balance:,}\n\n"
            f"📌 Minimum payout: ₦{MIN_WITHDRAWAL:,}\n\n"
            "Enter the amount you want to withdraw.\n\n"
            "Next, enter your account name and account number, then choose your payout method.\n\n"
            "Your request will be sent to the admin for review. Type /cancel to stop.")
    except Exception:
        logging.exception("Fund payout pre-check failed for user %s", uid)
        send(chat, "⚠️ We couldn't check your payout eligibility just now. No payout was created and no balance was deducted. Please try again shortly.")

def show_transactions(chat, uid):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("SELECT * FROM transactions WHERE user_id=%s ORDER BY id DESC LIMIT 20", (uid,))
            rows = cur.fetchall()
    if not rows:
        send(chat, "📜 No transactions yet.")
        return
    lines = ["📜 TRANSACTION HISTORY"]
    for x in rows:
        lines.append(f"\n{x['created']:%d %b %Y %H:%M}\n{x['kind']} — ₦{x['amount']:,}\n{x['note']}")
    send(chat, "\n".join(lines))

def submit_task_photo(message, uid, chat):
    photo_id = message["photo"][-1]["file_id"]
    with db() as c:
        with c.cursor() as cur:
            cur.execute("""
                SELECT id,task_id FROM task_submissions
                WHERE user_id=%s AND status='awaiting_photo'
                ORDER BY id DESC LIMIT 1
            """, (uid,))
            sub = cur.fetchone()
            if not sub:
                send(chat, "Choose a task first, then send its screenshot.")
                return
            cur.execute("UPDATE task_submissions SET photo_id=%s,status='pending' WHERE id=%s",
                        (photo_id, sub["id"]))
    api("sendPhoto", {"chat_id": ADMIN_ID, "photo": photo_id,
        "caption": f"📥 TASK PROOF #{sub['id']}\nUser: {uid}\nTask ID: {sub['task_id']}",
        "reply_markup": inline([[{"text": "✅ Approve", "callback_data": f"approve_{sub['id']}"},
                                  {"text": "❌ Reject", "callback_data": f"reject_{sub['id']}"}]])})
    send(chat, "✅ Proof submitted. Your balance changes only after admin approval.")

def handle_text(message):
    tg_user = message.get("from", {})
    if not tg_user or tg_user.get("is_bot"):
        return
    uid, chat = tg_user["id"], message["chat"]["id"]
    text = message.get("text", "")
    start_arg = text.split(maxsplit=1)[1] if text.startswith("/start ") else ""
    register(tg_user, start_arg)

    if text == "/admin" and uid != ADMIN_ID:
        send(chat, "⛔ Unauthorized user. This command is for the administrator only.")
        return

    if text.startswith("/start"):
        if not member_check(uid):
            ask_to_join(chat)
        else:
            send(chat, "🌟 𝗪𝗘𝗟𝗖𝗢𝗠𝗘 𝗧𝗢 𝗩𝗜𝗣 𝗕𝗢𝗧!\n━━━━━━━━━━━━━━━━━━\nChoose an option below:", home_keyboard())
        return

    if uid == ADMIN_ID and text == "/admin":
        send(chat, "🛠 ADMIN PANEL", admin_keyboard())
        return

    if text == "/cancel":
        clear_state(uid)
        send(chat, "Cancelled.", home_keyboard())
        return

    if uid == ADMIN_ID and message.get("reply_to_message"):
        replied_id = message["reply_to_message"].get("message_id")
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT user_id FROM support_messages WHERE admin_message_id=%s", (replied_id,))
                ticket = cur.fetchone()
        if ticket:
            copied = api("copyMessage", {"chat_id": ticket["user_id"], "from_chat_id": chat, "message_id": message["message_id"]})
            send(chat, "✅ Reply delivered." if copied.get("ok") else "❌ Could not deliver reply.")
            return

    menu_commands = {
        "👤 Profile", "💵 My Earnings", "📋 Tasks", "📋 Task", "💎 VIP Plans",
        "➕ Add Funds", "💸 Fund Payout", "📜 Transactions", "🎁 Claim Bonus",
        "👥 Refer & Earn", "⚙️ Account Settings", "🆘 Support",
        "📊 Dashboard", "➕ Add Task", "📥 Pending Proofs", "💳 Pending Deposits",
        "💸 Pending Payouts", "👥 Users", "🎁 Set Daily Bonus", "📣 Broadcast", "🏠 Home"
    }
    # A menu tap must always navigate, even if a previous input flow was left open.
    if uid == ADMIN_ID and text not in menu_commands and handle_admin_state(message):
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
        me = api("getMe").get("result", {}).get("username", "")
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM users WHERE referrer=%s", (uid,))
                count = cur.fetchone()["n"]
        send(chat, f"👥 𝗥𝗘𝗙𝗘𝗥 & 𝗘𝗔𝗥𝗡\n\n🔗 Your invite link:\nhttps://t.me/{me}?start=ref_{uid}\n\n"
                   f"🎉 Successful referrals: {count}\nShare your link with new users.")
    elif text == "⚙️ Account Settings":
        u = get_user(uid)
        send(chat, f"⚙️ 𝗔𝗖𝗖𝗢𝗨𝗡𝗧 𝗦𝗘𝗧𝗧𝗜𝗡𝗚𝗦\n\n"
            f"🏦 Saved method: {u['payout_method'] or 'Not set'}\n👤 Account name: {u['account_name'] or 'Not set'}\n"
            f"🔢 Account number: {u['account_number'] or 'Not set'}\n\n{bonus_status(uid)}",
            inline([[{"text":"✏️ Edit payout details","callback_data":"edit_payout"}],
                    [{"text":"⬅️ Back","callback_data":"back_home"}]]))
    elif text == "🆘 Support":
        set_state(uid, "support")
        send(chat, "🆘 Send your message to support. Type /cancel to stop.")
    elif uid == ADMIN_ID:
        handle_admin_text(message)
    elif message.get("photo"):
        submit_task_photo(message, uid, chat)
    else:
        send(chat, "Choose an option from the menu.", home_keyboard())

def handle_user_state(message, state):
    uid, chat = message["from"]["id"], message["chat"]["id"]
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
        send(chat, "🏦 Choose your payout method:", inline([
            [{"text":"Bank transfer","callback_data":"settingsmethod_Bank"}],
            [{"text":"OPay","callback_data":"settingsmethod_OPay"}],
            [{"text":"SmartCash","callback_data":"settingsmethod_SmartCash"}]]))
    elif current == "settings_account_method":
        send(chat, "Please select a method using the buttons.")
    elif current == "deposit_amount":
        amount = parse_amount(text)
        if not amount or amount < 100:
            send(chat, "Enter a valid amount of at least ₦100.")
            return
        set_state(uid, "deposit_receipt", amount)
        send(chat, f"💳 𝗗𝗘𝗣𝗢𝗦𝗜𝗧 𝗜𝗡𝗦𝗧𝗥𝗨𝗖𝗧𝗜𝗢𝗡𝗦\n\n💰 Amount: ₦{amount:,}\n\n"
                   f"🏦 Kindly send your deposit to:\n{PAYMENT_INSTRUCTIONS}\n\n"
                   "📸 When done, send your payment screenshot here.\n"
                   "Your balance will be credited after the admin verifies the payment.")
    elif current == "deposit_receipt":
        if not message.get("photo"):
            send(chat, "Please send the receipt as a photo, or /cancel.")
            return
        amount = int(state["data"])
        photo = message["photo"][-1]["file_id"]
        with db() as c:
            with c.cursor() as cur:
                cur.execute("INSERT INTO deposits(user_id,amount,receipt_photo) VALUES(%s,%s,%s) RETURNING id",
                            (uid, amount, photo))
                dep_id = cur.fetchone()["id"]
        clear_state(uid)
        api("sendPhoto", {"chat_id": ADMIN_ID, "photo": photo,
            "caption": f"💳 DEPOSIT REQUEST #{dep_id}\nUser: {uid}\nClaimed amount: ₦{amount:,}\nVerify payment independently.",
            "reply_markup": inline([[{"text": "✅ Verify & Credit", "callback_data": f"depapprove_{dep_id}"},
                                      {"text": "❌ Reject", "callback_data": f"depreject_{dep_id}"}]])})
        send(chat, "✅ Deposit request submitted for verification. It is not credited yet.")
    elif current == "payout_amount":
        amount = parse_amount(text)
        u = get_user(uid)
        if not amount or amount < MIN_WITHDRAWAL:
            send(chat, f"❌ Minimum withdrawal is ₦{MIN_WITHDRAWAL:,}. Enter a valid amount.")
            return
        if not u or amount > u["balance"]:
            send(chat, f"❌ Insufficient funds. Available balance: ₦{u['balance'] if u else 0:,}.")
            return
        set_state(uid, "payout_account_name", str(amount))
        send(chat, "👤 Kindly enter your account name:")
    elif current == "payout_account_name":
        if len(text) < 2:
            send(chat, "Please enter the full account name.")
            return
        set_state(uid, "payout_account_number", state["data"] + "|" + text)
        send(chat, "🔢 Kindly enter your account number:")
    elif current == "payout_account_number":
        if not text.isdigit() or len(text) < 8:
            send(chat, "Enter a valid account number.")
            return
        amount, name = state["data"].split("|", 1)
        set_state(uid, "payout_method", f"{amount}|{name}|{text}")
        send(chat, "🏦 Kindly select your payout method:", inline([
            [{"text": "Bank transfer", "callback_data": "payoutmethod_Bank"}],
            [{"text": "OPay", "callback_data": "payoutmethod_OPay"}],
            [{"text": "SmartCash", "callback_data": "payoutmethod_SmartCash"}],
            [{"text": "⬅️ Cancel", "callback_data": "back_home"}]]))
    elif current == "payout_method":
        send(chat, "Please select a payout method using the buttons above.")
    elif current == "support":
        # Try the configured support account, then fall back to the bot admin.
        destinations = []
        if SUPPORT_ID:
            destinations.append(SUPPORT_ID)
        if ADMIN_ID not in destinations:
            destinations.append(ADMIN_ID)
        forwarded = {"ok": False}
        for destination in destinations:
            forwarded = api("forwardMessage", {
                "chat_id": destination,
                "from_chat_id": chat,
                "message_id": message["message_id"]
            })
            if forwarded.get("ok"):
                break
        clear_state(uid)
        if forwarded.get("ok"):
            admin_mid = forwarded.get("result", {}).get("message_id")
            if admin_mid:
                with db() as c:
                    with c.cursor() as cur:
                        cur.execute(
                            "INSERT INTO support_messages(admin_message_id,user_id) VALUES(%s,%s) ON CONFLICT(admin_message_id) DO NOTHING",
                            (admin_mid, uid)
                        )
            send(chat, "✅ Your message has been sent to support. The team will reply here.")
        else:
            logging.error("Support delivery failed for user %s; SUPPORT_ID=%s; Telegram response=%s", uid, SUPPORT_ID, forwarded)
            send(chat, "⚠️ We couldn't deliver your message. Please contact the support account directly or try again later.")
    else:
        clear_state(uid)

def parse_amount(value):
    try:
        n = Decimal(value.replace(",", "").replace("₦", "").strip())
        if n != n.to_integral_value():
            return None
        return int(n)
    except (InvalidOperation, AttributeError):
        return None

def bonus_status(uid):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("SELECT created FROM transactions WHERE user_id=%s AND kind='daily_bonus' ORDER BY created DESC LIMIT 1", (uid,))
            row = cur.fetchone()
            cur.execute("SELECT value FROM settings WHERE key='daily_bonus'")
            setting = cur.fetchone()
    if not setting or int(setting["value"]) <= 0:
        return "🎁 Daily bonus: currently unavailable."
    if row:
        next_time = row["created"] + timedelta(hours=24)
        if datetime.now() < next_time:
            return f"🎁 Next bonus available: {next_time:%d %b %Y, %H:%M}."
    return "🎁 Your daily bonus is ready to claim!"

def claim_bonus(chat, uid):
    with db() as c:
        with c.cursor() as cur:
            cur.execute("SELECT value FROM settings WHERE key='daily_bonus'")
            bonus = int(cur.fetchone()["value"])
            if bonus <= 0:
                send(chat, "🎁 No daily bonus is currently available.")
                return
            cur.execute("SELECT created FROM transactions WHERE user_id=%s AND kind='daily_bonus' ORDER BY created DESC LIMIT 1", (uid,))
            last = cur.fetchone()
            if last and last["created"] + timedelta(hours=24) > datetime.now():
                send(chat, bonus_status(uid))
                return
            cur.execute("UPDATE users SET balance=balance+%s WHERE id=%s", (bonus, uid))
            add_transaction(cur, uid, "daily_bonus", bonus, "Admin-funded daily bonus")
    send(chat, f"🎁 Daily bonus claimed: ₦{bonus:,}")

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
        send(chat, "🏠 Main menu", home_keyboard())
        return
    if data == "start_deposit":
        if uid == ADMIN_ID or user_allowed(uid, chat):
            start_deposit(chat, uid)
        return
    if data == "edit_payout":
        set_state(uid, "settings_account_name")
        send(chat, "👤 Enter the account holder's full name:")
        return
    if data.startswith("vip_"):
        key = data[4:]
        p = VIP_PLANS.get(key)
        if not p:
            return
        limit = DAILY_TASK_LIMITS.get(key, 1)
        send(chat, f"💎 𝗣𝗟𝗔𝗡: {p['name']}\n\n💳 Price: ₦{p['price']:,}\n⏳ Duration: {p['days']} days\n"
                   f"📝 Writing tasks per day: {limit}\n💵 Possible daily task reward: up to ₦{limit*TASK_REWARD:,} if all tasks are completed and approved.\n"
                   f"⭐ Benefits: {p['perks']}\n\nTask rewards require valid completion and approval; they are not guaranteed.",
             inline([[{"text": f"Activate for ₦{p['price']:,}", "callback_data": f"buy_{key}"}],
                     [{"text": "⬅️ Back", "callback_data": "back_vips"}]]))
        return
    if data == "back_vips":
        show_vips(chat)
        return
    if data.startswith("task_"):
        task_id = int(data.split("_", 1)[1])
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM task_submissions WHERE user_id=%s AND created::date=CURRENT_DATE",
                            (uid,))
                user = get_user(uid)
                plan_key = user["vip_plan"] if user and user["vip_until"] and user["vip_until"] > datetime.utcnow() else "free"
                limit = DAILY_TASK_LIMITS.get(plan_key, 1)
                if cur.fetchone()["n"] >= limit:
                    send(chat, "Today's task limit reached.")
                    return
                cur.execute("SELECT id FROM tasks WHERE id=%s AND active=TRUE", (task_id,))
                if not cur.fetchone():
                    send(chat, "Task unavailable.")
                    return
                cur.execute("""
                    INSERT INTO task_submissions(user_id,task_id,reward) VALUES(%s,%s,%s)
                    ON CONFLICT(user_id,task_id) DO NOTHING RETURNING id
                """, (uid, task_id, TASK_REWARD))
                sub = cur.fetchone()
        send(chat, "📝 Complete the writing-notes task by following its instructions.\n\n📸 When finished, send a clear screenshot of your written notes as proof." if sub
             else "You already submitted this task.")
        return
    if data.startswith("settingsmethod_"):
        method = data.split("_", 1)[1]
        state = get_state(uid)
        if state["state"] != "settings_account_method": return
        name, number = state["data"].split("|", 1)
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE users SET payout_method=%s,account_name=%s,account_number=%s WHERE id=%s", (method,name,number,uid))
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
            if amount < MIN_WITHDRAWAL or len(name.strip()) < 2 or not number.isdigit() or len(number) < 8:
                raise ValueError("Invalid payout details")
            with db() as c:
                with c.cursor() as cur:
                    cur.execute("SELECT balance FROM users WHERE id=%s FOR UPDATE", (uid,))
                    user = cur.fetchone()
                    if not user or int(user["balance"]) < amount:
                        send(chat, "❌ Insufficient funds. Your available balance has changed. Please start Fund Payout again.")
                        clear_state(uid)
                        return
                    cur.execute("SELECT id FROM payouts WHERE user_id=%s AND status='pending' LIMIT 1", (uid,))
                    if cur.fetchone():
                        send(chat, "⏳ You already have a payout request awaiting admin review.")
                        clear_state(uid)
                        return
                    cur.execute("UPDATE users SET balance=balance-%s,payout_method=%s,account_name=%s,account_number=%s WHERE id=%s RETURNING balance",
                        (amount, method, name.strip(), number, uid))
                    if not cur.fetchone():
                        raise RuntimeError("Could not reserve payout balance")
                    cur.execute("INSERT INTO payouts(user_id,amount,method,account_name,account_number) VALUES(%s,%s,%s,%s,%s) RETURNING id",
                        (uid, amount, method, name.strip(), number))
                    payout_id = cur.fetchone()["id"]
                    add_transaction(cur, uid, "payout_reserved", amount, f"Payout request #{payout_id}; reserved pending processing")
            clear_state(uid)
            admin_notice = send(ADMIN_ID,
                f"💸 𝗣𝗔𝗬𝗢𝗨𝗧 𝗥𝗘𝗤𝗨𝗘𝗦𝗧 #{payout_id}\n\n"
                f"🆔 User ID: {uid}\n\n💰 Amount: ₦{amount:,}\n\n"
                f"🏦 Method: {method}\n\n👤 Account name: {name.strip()}\n\n"
                f"🔢 Account number: {number}\n\n"
                "Verify the details and transfer before marking paid.",
                inline([[{"text":"✅ Mark paid","callback_data":f"paydone_{payout_id}"},
                         {"text":"❌ Decline & refund","callback_data":f"payreject_{payout_id}"}]]))
            if admin_notice.get("ok"):
                send(chat,
                    "✅ 𝗣𝗔𝗬𝗢𝗨𝗧 𝗥𝗘𝗤𝗨𝗘𝗦𝗧 𝗦𝗨𝗕𝗠𝗜𝗧𝗧𝗘𝗗\n"
                    "━━━━━━━━━━━━━━━━━━\n\n"
                    f"💰 Amount: ₦{amount:,}\n\n👤 Account name: {name.strip()}\n\n"
                    f"🔢 Account number: {number}\n\n🏦 Method: {method}\n\n"
                    "⏳ Status: Pending admin review.\n\n"
                    "The amount has been reserved and will be returned if the request is declined.")
            else:
                logging.error("Payout #%s saved but admin notification failed: %s", payout_id, admin_notice)
                send(chat,
                    f"⚠️ Your payout request #{payout_id} was saved, but the admin notification could not be delivered. Your ₦{amount:,} remains reserved. Please contact support and quote this request ID.")
        except Exception:
            logging.exception("Payout submission failed for user %s", uid)
            send(chat, "⚠️ We couldn't submit this payout request. No success has been recorded. Please try again or contact support.")
        return
    if data.startswith("buy_"):
        # The admin account can also use the user-facing menu for testing.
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
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT balance FROM users WHERE id=%s FOR UPDATE", (uid,))
                user = cur.fetchone()
                if not user:
                    send(chat, "⚠️ Your account was not found. Please send /start first.")
                    return
                available = int(user.get("balance") or 0)
                price = int(plan["price"])
                if available < price:
                    send(chat,
                        "❌ 𝗜𝗡𝗦𝗨𝗙𝗙𝗜𝗖𝗜𝗘𝗡𝗧 𝗙𝗨𝗡𝗗𝗦\n"
                        "━━━━━━━━━━━━━━━━━━\n\n"
                        f"💎 Selected plan: {plan['name']}\n\n"
                        f"💳 Plan price: ₦{price:,}\n\n"
                        f"💰 Available balance: ₦{available:,}\n\n"
                        f"📉 Amount needed: ₦{price - available:,}\n\n"
                        "Please add funds before activating this plan.",
                        inline([[{"text": "➕ Add Funds", "callback_data": "start_deposit"}],
                                [{"text": "⬅️ Back to VIP Plans", "callback_data": "back_vips"}]]))
                    return
                expiry = datetime.utcnow() + timedelta(days=plan["days"])
                cur.execute("""
                    UPDATE users SET balance=balance-%s, vip_plan=%s, vip_until=%s
                    WHERE id=%s
                    RETURNING balance
                """, (price, key, expiry, uid))
                if not cur.fetchone():
                    raise RuntimeError("VIP balance deduction did not update the account")
                add_transaction(cur, uid, "membership_purchase", price,
                                f"{plan['name']} membership for {plan['days']} days")
        limit = DAILY_TASK_LIMITS.get(key, 1)
        send(chat,
            f"🎉 𝗩𝗜𝗣 𝗔𝗖𝗧𝗜𝗩𝗔𝗧𝗘𝗗\n━━━━━━━━━━━━━━━━━━\n"
            f"💎 Plan: {plan['name']}\n💳 Paid: ₦{price:,}\n"
            f"⏳ Expires: {expiry:%d %b %Y %H:%M} UTC\n"
            f"📝 Daily writing-task limit: {limit}\n"
            f"💰 Possible task rewards: up to ₦{limit*TASK_REWARD:,}/day, only for completed and approved tasks.",
            home_keyboard())
    except Exception:
        logging.exception("VIP purchase failed for user %s, plan %s", uid, key)
        send(chat, "⚠️ We couldn't complete the VIP purchase because the account could not be updated. No purchase confirmation was recorded. Please try again or contact support.")

def admin_callback(data, chat):
    if data.startswith("approve_"):
        sid = int(data.split("_")[1])
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT * FROM task_submissions WHERE id=%s AND status='pending' FOR UPDATE", (sid,))
                s = cur.fetchone()
                if not s:
                    send(chat, "Already processed or not found.")
                    return
                cur.execute("UPDATE users SET balance=balance+%s,total_task_rewards=total_task_rewards+%s WHERE id=%s",
                            (s["reward"], s["reward"], s["user_id"]))
                add_transaction(cur, s["user_id"], "task_reward", s["reward"], f"Approved task #{s['task_id']}")
                cur.execute("UPDATE task_submissions SET status='approved',processed=NOW() WHERE id=%s", (sid,))
        send(s["user_id"], f"🎉 Task approved! ₦{s['reward']:,} credited to your balance.")
        send(chat, "✅ Approved and credited once.")
    elif data.startswith("reject_"):
        sid = int(data.split("_")[1])
        set_state(ADMIN_ID, "reject_task", sid)
        send(chat, f"Send the rejection reason for task proof #{sid}.")
    elif data.startswith("depapprove_"):
        did = int(data.split("_")[1])
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT * FROM deposits WHERE id=%s AND status='pending' FOR UPDATE", (did,))
                d = cur.fetchone()
                if not d:
                    send(chat, "Already processed or not found.")
                    return
                cur.execute("UPDATE users SET balance=balance+%s WHERE id=%s", (d["amount"], d["user_id"]))
                add_transaction(cur, d["user_id"], "deposit", d["amount"], f"Verified deposit #{did}")
                cur.execute("UPDATE deposits SET status='approved',processed=NOW() WHERE id=%s", (did,))
        send(d["user_id"], f"✅ Deposit verified. ₦{d['amount']:,} added to your balance.")
        send(chat, "✅ Deposit verified and credited once.")
    elif data.startswith("depreject_"):
        did = int(data.split("_")[1])
        set_state(ADMIN_ID, "reject_deposit", did)
        send(chat, f"Send the rejection reason for deposit #{did}.")
    elif data.startswith("paydone_"):
        pid = int(data.split("_")[1])
        set_state(ADMIN_ID, "confirm_payout", pid)
        send(chat, f"Enter the actual payment reference for payout #{pid}.")
    elif data.startswith("payreject_"):
        pid = int(data.split("_")[1])
        set_state(ADMIN_ID, "reject_payout", pid)
        send(chat, f"Send the reason for declining payout #{pid}.")
    else:
        return

def handle_admin_state(message):
    if message.get("from", {}).get("id") != ADMIN_ID:
        return False
    state = get_state(ADMIN_ID)
    if not state["state"]:
        return False
    text = message.get("text", "").strip()
    chat = message["chat"]["id"]
    sid = int(state["data"]) if state["data"].isdigit() else 0
    kind = state["state"]
    if kind == "reject_task":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE task_submissions SET status='rejected',reason=%s,processed=NOW() WHERE id=%s AND status='pending' RETURNING user_id",
                            (text, sid))
                row = cur.fetchone()
        if row:
            send(row["user_id"], f"❌ Task proof rejected.\nReason: {text}")
        send(chat, "Rejection processed.")
    elif kind == "reject_deposit":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE deposits SET status='rejected',reason=%s,processed=NOW() WHERE id=%s AND status='pending' RETURNING user_id",
                            (text, sid))
                row = cur.fetchone()
        if row:
            send(row["user_id"], f"❌ Deposit rejected.\nReason: {text}")
        send(chat, "Deposit rejection processed.")
    elif kind == "confirm_payout":
        if len(text) < 3:
            send(chat, "Enter a valid payment reference.")
            return True
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE payouts SET status='paid',reference=%s,processed=NOW() WHERE id=%s AND status='pending' RETURNING user_id,amount",
                            (text, sid))
                row = cur.fetchone()
                if row:
                    add_transaction(cur, row["user_id"], "payout_paid", row["amount"], f"Payout #{sid}; reference {text}")
        if row:
            send(row["user_id"], f"✅ Your payout of ₦{row['amount']:,} has been marked paid.\nReference: {text}")
        send(chat, "Payout marked paid. Only do this after confirming the transfer.")
    elif kind == "reject_payout":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE payouts SET status='rejected',reason=%s,processed=NOW() WHERE id=%s AND status='pending' RETURNING user_id,amount",
                            (text, sid))
                row = cur.fetchone()
                if row:
                    cur.execute("UPDATE users SET balance=balance+%s WHERE id=%s", (row["amount"], row["user_id"]))
                    add_transaction(cur, row["user_id"], "payout_refund", row["amount"], f"Declined payout #{sid}; funds returned")
        if row:
            send(row["user_id"], f"❌ Payout declined.\nReason: {text}\n₦{row['amount']:,} returned to your balance.")
        send(chat, "Payout declined and reserved balance refunded.")
    elif kind == "admin_add_task":
        parts = text.split("|", 2)
        if len(parts) != 3 or not parts[0].strip() or not parts[1].strip():
            send(chat, "Format: Task name | Description | Link")
            return True
        with db() as c:
            with c.cursor() as cur:
                cur.execute("INSERT INTO tasks(title,description,link) VALUES(%s,%s,%s)",
                            tuple(p.strip() for p in parts))
        send(chat, "✅ Task added.")
    elif kind == "admin_bonus":
        amount = parse_amount(text)
        if amount is None or amount < 0:
            send(chat, "Enter a valid bonus amount.")
            return True
        with db() as c:
            with c.cursor() as cur:
                cur.execute("UPDATE settings SET value=%s WHERE key='daily_bonus'", (str(amount),))
        send(chat, f"✅ Daily bonus set to ₦{amount:,}. Ensure it is funded.")
    elif kind == "admin_broadcast":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT id FROM users WHERE blocked=FALSE")
                ids = [r["id"] for r in cur.fetchall()]
        sent = 0
        for uid in ids:
            if api("sendMessage", {"chat_id": uid, "text": text}).get("ok"):
                sent += 1
        send(chat, f"📣 Broadcast finished. Sent: {sent}/{len(ids)}")
    clear_state(ADMIN_ID)
    return True

def handle_admin_text(message):
    text = message.get("text", "").strip()
    chat = message["chat"]["id"]
    if text == "➕ Add Task":
        set_state(ADMIN_ID, "admin_add_task")
        send(chat, "Send: Task name | Description | Link")
    elif text == "📥 Pending Proofs":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("""
                    SELECT s.id,s.user_id,s.photo_id,t.title FROM task_submissions s
                    JOIN tasks t ON t.id=s.task_id WHERE s.status='pending' ORDER BY s.id
                """)
                rows = cur.fetchall()
        if not rows:
            send(chat, "No pending task proofs.")
        for r in rows:
            api("sendPhoto", {"chat_id": chat, "photo": r["photo_id"],
                "caption": f"Proof #{r['id']} | User {r['user_id']} | {r['title']}",
                "reply_markup": inline([[{"text": "Approve", "callback_data": f"approve_{r['id']}"},
                                          {"text": "Reject", "callback_data": f"reject_{r['id']}"}]])})
    elif text == "💳 Pending Deposits":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT * FROM deposits WHERE status='pending' ORDER BY id")
                rows = cur.fetchall()
        if not rows:
            send(chat, "No pending deposits.")
        for r in rows:
            api("sendPhoto", {"chat_id": chat, "photo": r["receipt_photo"],
                "caption": f"Deposit #{r['id']} | User {r['user_id']} | Claimed ₦{r['amount']:,}\nVerify the actual payment.",
                "reply_markup": inline([[{"text": "Verify & Credit", "callback_data": f"depapprove_{r['id']}"},
                                          {"text": "Reject", "callback_data": f"depreject_{r['id']}"}]])})
    elif text == "💸 Pending Payouts":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT * FROM payouts WHERE status='pending' ORDER BY id")
                rows = cur.fetchall()
        if not rows:
            send(chat, "No pending payouts.")
        for r in rows:
            send(chat, f"Payout #{r['id']}\nUser: {r['user_id']}\nAmount: ₦{r['amount']:,}\n"
                       f"{r['method']} | {r['account_name']} | {r['account_number']}",
                 inline([[{"text": "Mark paid", "callback_data": f"paydone_{r['id']}"},
                          {"text": "Decline & refund", "callback_data": f"payreject_{r['id']}"}]]))
    elif text == "📊 Dashboard":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM users"); users = cur.fetchone()["n"]
                cur.execute("SELECT COUNT(*) AS n FROM tasks WHERE active"); tasks = cur.fetchone()["n"]
                cur.execute("SELECT COUNT(*) AS n FROM deposits WHERE status='pending'"); deps = cur.fetchone()["n"]
                cur.execute("SELECT COUNT(*) AS n FROM payouts WHERE status='pending'"); pays = cur.fetchone()["n"]
                cur.execute("SELECT COUNT(*) AS n FROM task_submissions WHERE status='pending'"); proofs = cur.fetchone()["n"]
        send(chat, f"📊 ADMIN DASHBOARD\nUsers: {users}\nActive tasks: {tasks}\nPending deposits: {deps}\n"
                   f"Pending payouts: {pays}\nPending proofs: {proofs}", admin_keyboard())
    elif text == "👥 Users":
        with db() as c:
            with c.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS n FROM users")
                n = cur.fetchone()["n"]
        send(chat, f"👥 Registered users: {n}")
    elif text == "🎁 Set Daily Bonus":
        set_state(ADMIN_ID, "admin_bonus")
        send(chat, "Enter the daily bonus amount in naira. Use 0 to disable.")
    elif text == "📣 Broadcast":
        set_state(ADMIN_ID, "admin_broadcast")
        send(chat, "Send the broadcast text.")
    elif text == "🏠 Home":
        send(chat, "Main menu", home_keyboard())

@app.get("/")
def health():
    return "VIP BOT is running.", 200

@app.post("/webhook/" + WEBHOOK_SECRET)
def webhook():
    update = request.get_json(silent=True) or {}
    try:
        if "message" in update:
            handle_text(update["message"])
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
    except Exception:
        logging.exception("Webhook update failed; update=%s", update)
        try:
            message = update.get("message") or {}
            chat = (message.get("chat") or {}).get("id")
            if chat:
                send(chat, "⚠️ Something went wrong while processing that request. Please try again. If it keeps happening, contact support.")
            callback = update.get("callback_query") or {}
            callback_chat = ((callback.get("message") or {}).get("chat") or {}).get("id")
            if callback_chat:
                send(callback_chat, "⚠️ That action couldn't be completed. Please try again or contact support.")
        except Exception:
            logging.exception("Could not send webhook error notice")
    return jsonify(ok=True)

# Gunicorn imports app.py, so initialize and register webhook at import time.
init_db()
if BASE_URL:
    result = api("setWebhook", {
        "url": f"{BASE_URL}/webhook/{WEBHOOK_SECRET}",
        "allowed_updates": ["message", "callback_query"],
        "drop_pending_updates": False
    })
    logging.info("Webhook registration: %s", result)
else:
    logging.warning("RENDER_EXTERNAL_URL is not set; webhook registration skipped.")
