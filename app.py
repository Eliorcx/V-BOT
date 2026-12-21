
import os
import json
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
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", secrets.token_urlsafe(24))

API = f"https://api.telegram.org/bot{TOKEN}"
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")


def db():
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)


def init_db():
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id BIGINT PRIMARY KEY,
                    name TEXT,
                    username TEXT,
                    points INTEGER DEFAULT 0,
                    joined TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    blocked BOOLEAN DEFAULT FALSE
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    id SERIAL PRIMARY KEY,
                    title TEXT,
                    description TEXT,
                    link TEXT,
                    reward INTEGER,
                    active BOOLEAN DEFAULT TRUE
                );

                CREATE TABLE IF NOT EXISTS submissions (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT REFERENCES users(id),
                    task_id INTEGER REFERENCES tasks(id),
                    photo TEXT,
                    status TEXT DEFAULT 'pending',
                    created TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(user_id, task_id)
                );

                CREATE TABLE IF NOT EXISTS activity (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    action TEXT,
                    details TEXT,
                    created TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)


def api(method, data=None):
    try:
        r = requests.post(
            f"{API}/{method}",
            json=data or {},
            timeout=25
        )
        return r.json()
    except requests.RequestException:
        return {}


def send(chat_id, text, keyboard=None):
    data = {"chat_id": chat_id, "text": text}
    if keyboard:
        data["reply_markup"] = keyboard
    return api("sendMessage", data)


def main_menu():
    return {
        "keyboard": [
            [{"text": "👤 Profile"}, {"text": "⭐ My Points"}],
            [{"text": "📋 Tasks"}, {"text": "🎁 Bonus"}],
            [{"text": "👥 Refer & Earn"}, {"text": "🆘 Support"}]
        ],
        "resize_keyboard": True
    }


def admin_menu():
    return {
        "inline_keyboard": [
            [{"text": "➕ Add Task", "callback_data": "addtask"}],
            [{"text": "📋 All Tasks", "callback_data": "alltasks"}],
            [{"text": "🕒 Pending Proofs", "callback_data": "pending"}],
            [{"text": "📊 Dashboard", "callback_data": "dashboard"}]
        ]
    }


def log(user_id, action, details=""):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO activity(user_id,action,details) VALUES(%s,%s,%s)",
                (user_id, action, details)
            )


def register(user):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users(id,name,username)
                VALUES(%s,%s,%s)
                ON CONFLICT(id) DO UPDATE SET
                name=EXCLUDED.name,
                username=EXCLUDED.username
            """, (
                user["id"],
                user.get("first_name", ""),
                user.get("username", "")
            ))


def is_admin(user_id):
    return int(user_id) == ADMIN_ID


def show_tasks(chat_id):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM tasks WHERE active=TRUE ORDER BY id DESC")
            tasks = cur.fetchall()

    if not tasks:
        send(chat_id, "There are no available tasks right now.")
        return

    for task in tasks:
        keyboard = {
            "inline_keyboard": [[
                {
                    "text": "View task",
                    "callback_data": f"task_{task['id']}"
                }
            ]]
        }
        send(
            chat_id,
            f"📋 {task['title']}\n\n{task['description']}\n\n"
            f"Reward: {task['reward']} points\n{task['link']}",
            keyboard
        )


def handle_message(message):
    user = message.get("from", {})
    chat_id = message["chat"]["id"]
    user_id = user["id"]
    text = message.get("text", "")

    register(user)

    if user.get("is_bot"):
        return

    if text == "/start":
        send(chat_id, "Welcome to VIP BOT!\nChoose an option below.", main_menu())
        return

    if text == "/admin" and is_admin(user_id):
        send(chat_id, "Admin Control Panel", admin_menu())
        return

    if text == "👤 Profile":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM users WHERE id=%s", (user_id,))
                u = cur.fetchone()

        send(
            chat_id,
            f"👤 PROFILE\n\n"
            f"Name: {u['name']}\n"
            f"Username: @{u['username'] or 'None'}\n"
            f"User ID: {user_id}\n"
            f"Points: {u['points']}"
        )
        return

    if text == "⭐ My Points":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT points FROM users WHERE id=%s", (user_id,))
                result = cur.fetchone()
        send(chat_id, f"⭐ Your available points: {result['points']}")
        return

    if text == "📋 Tasks":
        show_tasks(chat_id)
        return

    if text == "🎁 Bonus":
        send(chat_id, "Bonus claims are currently managed by the administrator.")
        return

    if text == "👥 Refer & Earn":
        me = api("getMe").get("result", {})
        username = me.get("username", "")
        send(chat_id, f"Your invite link:\nhttps://t.me/{username}?start=ref_{user_id}")
        return

    if text == "🆘 Support":
        send(chat_id, "Please send your support message.")
        return

    if message.get("photo"):
        photo_id = message["photo"][-1]["file_id"]
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id FROM submissions
                    WHERE user_id=%s AND status='awaiting_photo'
                    ORDER BY id DESC LIMIT 1
                """, (user_id,))
                sub = cur.fetchone()

                if sub:
                    cur.execute("""
                        UPDATE submissions SET photo=%s,status='pending'
                        WHERE id=%s
                    """, (photo_id, sub["id"]))
                    send(chat_id, "Your proof has been submitted for admin review.")
                    api("sendPhoto", {
                        "chat_id": ADMIN_ID,
                        "photo": photo_id,
                        "caption": f"Task proof submission #{sub['id']}\nUser ID: {user_id}",
                        "reply_markup": {
                            "inline_keyboard": [[
                                {"text": "Approve", "callback_data": f"approve_{sub['id']}"},
                                {"text": "Reject", "callback_data": f"reject_{sub['id']}"}
                            ]]
                        }
                    })
                    return

        send(chat_id, "Choose a task before submitting a screenshot.")
        return

    if is_admin(user_id) and text.startswith("/addtask "):
        parts = text.split("|")
        if len(parts) != 4:
            send(chat_id, "Format:\n/addtask Task name | Description | Link | Points")
            return
        try:
            title, description, link, reward = [x.strip() for x in parts]
            with db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO tasks(title,description,link,reward)
                        VALUES(%s,%s,%s,%s)
                    """, (title, description, link, int(reward)))
            send(chat_id, "Task added successfully.")
        except Exception:
            send(chat_id, "Could not add task. Check the format and points.")
        return

    # Forward ordinary support messages to the support account.
    if not is_admin(user_id):
        result = api("forwardMessage", {
            "chat_id": SUPPORT_ID,
            "from_chat_id": chat_id,
            "message_id": message["message_id"]
        })
        if result.get("ok"):
            send(chat_id, "Your message has been sent to support.")
        return


def handle_callback(callback):
    data = callback.get("data", "")
    user_id = callback["from"]["id"]
    chat_id = callback["message"]["chat"]["id"]
    message_id = callback["message"]["message_id"]

    api("answerCallbackQuery", {"callback_query_id": callback["id"]})

    if data.startswith("task_"):
        task_id = int(data.split("_")[1])
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM tasks WHERE id=%s AND active=TRUE", (task_id,))
                task = cur.fetchone()
                if not task:
                    send(chat_id, "This task is unavailable.")
                    return

                cur.execute("""
                    INSERT INTO submissions(user_id,task_id,status)
                    VALUES(%s,%s,'awaiting_photo')
                    ON CONFLICT(user_id,task_id) DO NOTHING
                    RETURNING id
                """, (user_id, task_id))
                sub = cur.fetchone()

                if not sub:
                    cur.execute("""
                        SELECT status FROM submissions
                        WHERE user_id=%s AND task_id=%s
                    """, (user_id, task_id))
                    existing = cur.fetchone()
                    send(chat_id, f"Your submission status: {existing['status']}")
                    return

        send(chat_id, "Complete the task, then send your screenshot proof here.")
        return

    if not is_admin(user_id):
        send(chat_id, "Only the administrator can use this control.")
        return

    if data == "addtask":
        send(chat_id, "Send:\n/addtask Task name | Description | Link | Points")
        return

    if data == "alltasks":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM tasks ORDER BY id DESC")
                tasks = cur.fetchall()
        if not tasks:
            send(chat_id, "No tasks created yet.")
        else:
            for t in tasks:
                send(chat_id, f"#{t['id']} {t['title']}\nReward: {t['reward']} points\nActive: {t['active']}")
        return

    if data == "pending":
        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.*,t.title,t.reward
                    FROM submissions s JOIN tasks t ON t.id=s.task_id
                    WHERE s.status='pending'
                """)
                rows = cur.fetchall()
        if not rows:
            send(chat_id, "No pending proofs.")
        for s in rows:
            send(chat_id, f"Submission #{s['id']}\nUser: {s['user_id']}\nTask: {s['title']}\nReward: {s['reward']} points")
        return

    if data.startswith("approve_") or data.startswith("reject_"):
        submission_id = int(data.split("_")[1])
        approve = data.startswith("approve_")

        with db() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT s.*,t.reward FROM submissions s
                    JOIN tasks t ON t.id=s.task_id
                    WHERE s.id=%s AND s.status='pending'
                    FOR UPDATE
                """, (submission_id,))
                sub = cur.fetchone()

                if not sub:
                    send(chat_id, "This submission has already been processed.")
                    return

                if approve:
                    cur.execute(
                        "UPDATE users SET points=points+%s WHERE id=%s",
                        (sub["reward"], sub["user_id"])
                    )
                    cur.execute(
                        "UPDATE submissions SET status='approved' WHERE id=%s",
                        (submission_id,)
                    )
                    send(sub["user_id"], f"Your task proof was approved! {sub['reward']} points have been added.")
                    send(chat_id, "Proof approved and points credited.")
                else:
                    cur.execute(
                        "UPDATE submissions SET status='rejected' WHERE id=%s",
                        (submission_id,)
                    )
                    send(sub["user_id"], "Your task proof was rejected. Please contact support for details.")
                    send(chat_id, "Proof rejected.")


@app.route("/", methods=["GET"])
def home():
    return "VIP BOT is running."


@app.route("/webhook/" + WEBHOOK_SECRET, methods=["POST"])
def webhook():
    update = request.get_json(silent=True) or {}
    try:
        if "message" in update:
            handle_message(update["message"])
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
    except Exception as error:
        print("Update error:", error)
    return {"ok": True}


if __name__ == "__main__":
    init_db()

    if BASE_URL:
        api("setWebhook", {
            "url": f"{BASE_URL}/webhook/{WEBHOOK_SECRET}"
        })

    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
