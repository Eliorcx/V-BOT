
import os
import secrets
import requests
import psycopg2
from flask import Flask, request
from psycopg2.extras import RealDictCursor

app = Flask(__name__)

TOKEN = os.environ["BOT_TOKEN"]
ADMIN_ID = int(os.environ["ADMIN_ID"])
SUPPORT_ID = int(os.environ["SUPPORT_ID"])
DATABASE_URL = os.environ["DATABASE_URL"]
SECRET = os.environ.get("WEBHOOK_SECRET", secrets.token_urlsafe(24))
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
API = f"https://api.telegram.org/bot{TOKEN}"


def db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)


def tg(method, data=None):
    try:
        r = requests.post(f"{API}/{method}", json=data or {}, timeout=25)
        return r.json()
    except Exception as e:
        print("Telegram error:", e)
        return {}


def send(chat, message, keyboard=None):
    data = {"chat_id": chat, "text": message}
    if keyboard:
        data["reply_markup"] = keyboard
    return tg("sendMessage", data)


def initialize():
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users(
                    id BIGINT PRIMARY KEY,
                    name TEXT,
                    username TEXT,
                    points INTEGER DEFAULT 0,
                    joined TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS tasks(
                    id SERIAL PRIMARY KEY,
                    title TEXT,
                    description TEXT,
                    link TEXT,
                    reward INTEGER,
                    active BOOLEAN DEFAULT TRUE
                );
                CREATE TABLE IF NOT EXISTS submissions(
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT REFERENCES users(id),
                    task_id INTEGER REFERENCES tasks(id),
                    photo TEXT,
                    status TEXT DEFAULT 'pending',
                    created TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(user_id,task_id)
                );
            """)
    print("Database initialized")


def menu():
    return {
        "keyboard": [
            [{"text": "👤 Profile"}, {"text": "⭐ My Points"}],
            [{"text": "📋 Tasks"}, {"text": "👥 Refer & Earn"}],
            [{"text": "🆘 Support"}]
        ],
        "resize_keyboard": True
    }


def register(user):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users(id,name,username)
                VALUES(%s,%s,%s)
                ON CONFLICT(id) DO UPDATE SET
                name=EXCLUDED.name,username=EXCLUDED.username
            """, (
                user["id"],
                user.get("first_name", ""),
                user.get("username", "")
            ))


def tasks(chat):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM tasks WHERE active=TRUE ORDER BY id DESC")
            rows = cur.fetchall()

    if not rows:
        send(chat, "No tasks available right now.")
        return

    for t in rows:
        send(chat,
             f"📋 {t['title']}\n\n{t['description']}\n\n"
             f"Reward: {t['reward']} points\n{t['link']}",
             {"inline_keyboard": [[{
                 "text": "Complete task",
                 "callback_data": f"task_{t['id']}"
             }]]})


def message_handler(m):
    user = m.get("from", {})
    if not user or user.get("is_bot"):
        return

    uid = user["id"]
    chat = m["chat"]["id"]
    text = m.get("text", "")

    register(user)

    if text.startswith("/start"):
        send(chat, "Welcome to VIP BOT!\nChoose an option below.", menu())
        return

    if text == "/admin" and uid == ADMIN_ID:
        send(chat,
             "ADMIN PANEL\n\n/addtask name | description | link | points\n/pending\n/users")
        return

    if text == "👤 Profile":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM users WHERE id=%s", (uid,))
                u = cur.fetchone()
        send(chat,
             f"👤 PROFILE\nName: {u['name']}\n"
             f"Username: @{u['username'] or 'None'}\n"
             f"ID: {uid}\nPoints: {u['points']}")
        return

    if text == "⭐ My Points":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT points FROM users WHERE id=%s", (uid,))
                p = cur.fetchone()["points"]
        send(chat, f"⭐ Your points: {p}")
        return

    if text == "📋 Tasks":
        tasks(chat)
        return

    if text == "👥 Refer & Earn":
        me = tg("getMe").get("result", {})
        send(chat, f"Invite link:\nhttps://t.me/{me.get('username')}?start=ref_{uid}")
        return

    if text == "🆘 Support":
        send(chat, "Send your support message now.")
        return

    if m.get("photo"):
        photo = m["photo"][-1]["file_id"]
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT * FROM submissions
                    WHERE user_id=%s AND status='awaiting_photo'
                    ORDER BY id DESC LIMIT 1
                """, (uid,))
                sub = cur.fetchone()

                if not sub:
                    send(chat, "Select a task before sending proof.")
                    return

                cur.execute("""
                    UPDATE submissions SET photo=%s,status='pending'
                    WHERE id=%s
                """, (photo, sub["id"]))

        tg("sendPhoto", {
            "chat_id": ADMIN_ID,
            "photo": photo,
            "caption": f"Proof #{sub['id']}\nUser: {uid}",
            "reply_markup": {
                "inline_keyboard": [[
                    {"text": "Approve", "callback_data": f"approve_{sub['id']}"},
                    {"text": "Reject", "callback_data": f"reject_{sub['id']}"}
                ]]
            }
        })
        send(chat, "Proof submitted. Please wait for admin review.")
        return

    if uid == ADMIN_ID and text.startswith("/addtask "):
        try:
            title, description, link, reward = [
                x.strip() for x in text[9:].split("|")
            ]
            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO tasks(title,description,link,reward)
                        VALUES(%s,%s,%s,%s)
                    """, (title, description, link, int(reward)))
            send(chat, "Task created successfully.")
        except Exception:
            send(chat, "Format:\n/addtask Name | Description | Link | Points")
        return

    if uid == ADMIN_ID and text == "/pending":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.id,s.user_id,t.title,t.reward
                    FROM submissions s JOIN tasks t ON t.id=s.task_id
                    WHERE s.status='pending'
                """)
                rows = cur.fetchall()
        for s in rows:
            send(chat, f"Proof #{s['id']}\nUser: {s['user_id']}\n"
                       f"Task: {s['title']}\nReward: {s['reward']}")
        if not rows:
            send(chat, "No pending proofs.")
        return

    if uid == ADMIN_ID and text == "/users":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS total FROM users")
                count = cur.fetchone()["total"]
        send(chat, f"Total registered users: {count}")
        return

    result = tg("forwardMessage", {
        "chat_id": SUPPORT_ID,
        "from_chat_id": chat,
        "message_id": m["message_id"]
    })
    if result.get("ok"):
        send(chat, "Your message has been forwarded to support.")


def callback_handler(c):
    data = c.get("data", "")
    uid = c["from"]["id"]
    chat = c["message"]["chat"]["id"]

    tg("answerCallbackQuery", {"callback_query_id": c["id"]})

    if data.startswith("task_"):
        task_id = int(data.split("_")[1])
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO submissions(user_id,task_id,status)
                    VALUES(%s,%s,'awaiting_photo')
                    ON CONFLICT(user_id,task_id) DO NOTHING
                    RETURNING id
                """, (uid, task_id))
                sub = cur.fetchone()

        if sub:
            send(chat, "Complete the task and send your screenshot here.")
        else:
            send(chat, "You already have a submission for this task.")
        return

    if uid != ADMIN_ID:
        return

    if data.startswith(("approve_", "reject_")):
        sid = int(data.split("_")[1])
        approve = data.startswith("approve_")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.*,t.reward FROM submissions s
                    JOIN tasks t ON t.id=s.task_id
                    WHERE s.id=%s AND s.status='pending'
                    FOR UPDATE
                """, (sid,))
                sub = cur.fetchone()

                if not sub:
                    send(chat, "This proof was already processed.")
                    return

                if approve:
                    cur.execute(
                        "UPDATE users SET points=points+%s WHERE id=%s",
                        (sub["reward"], sub["user_id"])
                    )
                    status = "approved"
                else:
                    status = "rejected"

                cur.execute(
                    "UPDATE submissions SET status=%s WHERE id=%s",
                    (status, sid)
                )

        if approve:
            send(sub["user_id"],
                 f"Your task was approved. {sub['reward']} points added!")
            send(chat, "Approved successfully.")
        else:
            send(sub["user_id"],
                 "Your task proof was rejected. Please contact support.")
            send(chat, "Rejected successfully.")


@app.route("/", methods=["GET"])
def home():
    return "VIP BOT is running."


@app.route("/webhook/" + SECRET, methods=["POST"])
def webhook():
    update = request.get_json(silent=True) or {}
    try:
        if "message" in update:
            message_handler(update["message"])
        elif "callback_query" in update:
            callback_handler(update["callback_query"])
    except Exception as e:
        print("Webhook processing error:", repr(e))
    return {"ok": True}


# Initialize database and register webhook when Gunicorn imports this file.
initialize()

if BASE_URL:
    result = tg("setWebhook", {
        "url": f"{BASE_URL}/webhook/{SECRET}",
        "drop_pending_updates": False
    })
    print("Webhook registration:", result)
else:
    print("WARNING: RENDER_EXTERNAL_URL is missing")
