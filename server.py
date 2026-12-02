import asyncio
import hashlib
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
from datetime import datetime

import websockets

# BASE_DIR — где лежит упакованный client.html (в exe это _MEIPASS-архив)
# APP_DIR  — папка рядом с программой: БД и личный звук уведомлений живут там,
#            чтобы сохранялись между запусками и файл звука можно было менять
IS_FROZEN = getattr(sys, "frozen", False)
BASE_DIR = os.path.join(getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(__file__))))
APP_DIR = os.path.dirname(os.path.abspath(sys.executable if IS_FROZEN else __file__))

# Путь к БД: если задан DB_DIR (постоянный том Railway/Docker volume) — БД живёт там
# и не теряется при передеплое; иначе рядом с приложением.
DB_DIR = os.environ.get("DB_DIR", "").strip()
if DB_DIR:
    os.makedirs(DB_DIR, exist_ok=True)
    DB_FILE = os.path.join(DB_DIR, "messenger.db")
else:
    DB_FILE = os.path.join(APP_DIR, "messenger.db")
HOST = "0.0.0.0"
HTTP_PORT = 8080
WS_PORT = 8081


# ========== БАЗА ДАННЫХ ==========
def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            phone TEXT UNIQUE NOT NULL,
            login TEXT UNIQUE,
            password_hash TEXT NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            avatar TEXT NOT NULL DEFAULT '',
            friend_code TEXT UNIQUE,
            tg_author TEXT NOT NULL DEFAULT '',
            bio TEXT NOT NULL DEFAULT '',
            tag TEXT NOT NULL DEFAULT '',
            last_seen REAL NOT NULL DEFAULT 0,
            created TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pending_codes (
            phone TEXT PRIMARY KEY,
            code TEXT NOT NULL,
            expires INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS chats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT,
            is_group INTEGER NOT NULL DEFAULT 0,
            is_channel INTEGER NOT NULL DEFAULT 0,
            owner_id INTEGER NOT NULL DEFAULT 0,
            is_public INTEGER NOT NULL DEFAULT 0,
            invite TEXT,
            avatar TEXT NOT NULL DEFAULT '',
            bio TEXT NOT NULL DEFAULT '',
            is_saved INTEGER NOT NULL DEFAULT 0,
            created TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS chat_members (
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            role TEXT NOT NULL DEFAULT 'member',
            PRIMARY KEY (chat_id, user_id)
        );
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            sender_id INTEGER NOT NULL,
            body TEXT NOT NULL,
            type TEXT NOT NULL DEFAULT 'text',
            ts REAL NOT NULL,
            reply_to INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS stories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            media TEXT NOT NULL DEFAULT '',
            caption TEXT NOT NULL DEFAULT '',
            ts REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS files (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            owner_id INTEGER NOT NULL,
            name TEXT NOT NULL DEFAULT '',
            mime TEXT NOT NULL DEFAULT '',
            data BLOB NOT NULL,
            ts REAL NOT NULL
        );
        """
    )
    # миграция: добавляем колонки профиля, если их ещё нет (для существующих баз)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
    if "avatar" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN avatar TEXT NOT NULL DEFAULT ''")
    if "friend_code" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN friend_code TEXT")
    if "tg_author" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN tg_author TEXT NOT NULL DEFAULT ''")
    if "last_seen" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN last_seen REAL NOT NULL DEFAULT 0")
    if "bio" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN bio TEXT NOT NULL DEFAULT ''")
    if "tag" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN tag TEXT NOT NULL DEFAULT ''")
    if "email" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN email TEXT")
    if "login" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN login TEXT")
    if "device_id" not in cols:
        conn.execute("ALTER TABLE users ADD COLUMN device_id TEXT")
    # для существующих пользователей подставляем login из name (если пусто)
    conn.execute("UPDATE users SET login = name WHERE login IS NULL OR login = ''")
    # таблица сессий (запомнить меня)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL,
            expires INTEGER NOT NULL
        );"""
    )
    # отношения между пользователями: блокировка, беззвучный, контакт
    conn.execute(
        """CREATE TABLE IF NOT EXISTS user_relations (
            user_id INTEGER NOT NULL,
            other_id INTEGER NOT NULL,
            blocked INTEGER NOT NULL DEFAULT 0,
            muted INTEGER NOT NULL DEFAULT 0,
            is_contact INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (user_id, other_id)
        );"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS chat_read (
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            last_read_ts REAL NOT NULL DEFAULT 0,
            PRIMARY KEY (chat_id, user_id)
        );"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS message_reactions (
            chat_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            emoji TEXT NOT NULL,
            PRIMARY KEY (message_id, user_id)
        );"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS chat_archive (
            user_id INTEGER NOT NULL,
            chat_id INTEGER NOT NULL,
            ts REAL NOT NULL DEFAULT 0,
            PRIMARY KEY (user_id, chat_id)
        );"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS chat_bans (
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            PRIMARY KEY (chat_id, user_id)
        );"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS pinned_messages (
            chat_id INTEGER PRIMARY KEY,
            message_id INTEGER NOT NULL
        );"""
    )
    # глобальный бан пользователя по его неизменному ID (только админ может банить)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS banned (
            user_id INTEGER PRIMARY KEY,
            reason TEXT NOT NULL DEFAULT ''
        );"""
    )
    # миграция колонок chats (каналы)
    ccols = {r[1] for r in conn.execute("PRAGMA table_info(chats)").fetchall()}
    if "is_saved" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN is_saved INTEGER NOT NULL DEFAULT 0")
    if "is_channel" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN is_channel INTEGER NOT NULL DEFAULT 0")
    if "owner_id" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN owner_id INTEGER NOT NULL DEFAULT 0")
    if "is_public" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN is_public INTEGER NOT NULL DEFAULT 0")
    if "invite" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN invite TEXT")
    if "avatar" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN avatar TEXT NOT NULL DEFAULT ''")
    if "bio" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN bio TEXT NOT NULL DEFAULT ''")
    if "is_readme" not in ccols:
        conn.execute("ALTER TABLE chats ADD COLUMN is_readme INTEGER NOT NULL DEFAULT 0")
    # миграция колонок chat_members (роль)
    mcols = {r[1] for r in conn.execute("PRAGMA table_info(chat_members)").fetchall()}
    if "role" not in mcols:
        conn.execute("ALTER TABLE chat_members ADD COLUMN role TEXT NOT NULL DEFAULT 'member'")
    # миграция колонок messages (тип)
    mscols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
    if "type" not in mscols:
        conn.execute("ALTER TABLE messages ADD COLUMN type TEXT NOT NULL DEFAULT 'text'")
    if "reply_to" not in mscols:
        conn.execute("ALTER TABLE messages ADD COLUMN reply_to INTEGER NOT NULL DEFAULT 0")
    if "fwd_from" not in mscols:
        conn.execute("ALTER TABLE messages ADD COLUMN fwd_from INTEGER NOT NULL DEFAULT 0")
    if "fwd_ts" not in mscols:
        conn.execute("ALTER TABLE messages ADD COLUMN fwd_ts INTEGER NOT NULL DEFAULT 0")
    if "ttl" not in mscols:
        conn.execute("ALTER TABLE messages ADD COLUMN ttl INTEGER NOT NULL DEFAULT 0")
    conn.commit()
    conn.close()


def hash_password(pw):
    return hashlib.sha256(pw.encode("utf-8")).hexdigest()


def valid_login(login):
    """Ник: только латиница, цифры, подчёркивание/точка/дефис, 3-20 символов.
    Без кириллицы, без пробелов, без «абракадабры» (без гласных не допускаем)."""
    import re as _re
    s = (login or "").strip()
    if len(s) < 3 or len(s) > 20:
        return False
    if not _re.match(r"^[A-Za-z][A-Za-z0-9_.-]*$", s):
        return False
    # требуем хотя бы одну гласную латиницы — отсекаем бессмысленные наборы согласных
    if not _re.search(r"[aeiouAEIOU]", s):
        return False
    return True


def valid_password(pw):
    """Пароль: 4-16 символов."""
    return isinstance(pw, str) and 4 <= len(pw) <= 16


def valid_phone(phone):
    """Проверка формата российского мобильного номера.
    Принимаем +7XXXXXXXXXX / 8XXXXXXXXXX / 7XXXXXXXXXX. Приводим к 10 цифрам,
    девятый код должен быть мобильным (9xx, диапазон 90-99). Существование
    конкретного номера без обращения к оператору проверить нельзя,
    поэтому отклоняем очевидно неверные (малый размер, не 9-й код)."""
    digits = "".join(ch for ch in phone if ch.isdigit())
    if len(digits) == 11 and digits[0] in ("7", "8"):
        digits = digits[1:]
    if len(digits) != 10:
        return False
    if not digits.startswith("9"):
        return False
    # блокируем заведомо служебный диапазон 940 (не мобильный общего доступа)
    if digits.startswith("940"):
        return False
    return True


def now_ts():
    return datetime.now().timestamp()


def is_banned(user_id):
    """True, если пользователь с этим ID находится в глобальном бане."""
    if not user_id:
        return False
    conn = get_db()
    row = conn.execute("SELECT 1 FROM banned WHERE user_id=?", (int(user_id),)).fetchone()
    conn.close()
    return row is not None


def get_ban_reason(user_id):
    """Возвращает причину бана или пустую строку, если бан не применялся."""
    if not user_id:
        return ""
    conn = get_db()
    row = conn.execute("SELECT reason FROM banned WHERE user_id=?", (int(user_id),)).fetchone()
    conn.close()
    return (row["reason"] or "") if row else ""


def ban_user(user_id, reason=""):
    """Добавляет пользователя в глобальный бан и разрывает его активные подключения."""
    conn = get_db()
    conn.execute("INSERT OR REPLACE INTO banned(user_id, reason) VALUES(?,?)",
                 (int(user_id), str(reason)[:200]))
    conn.commit()
    conn.close()
    for ws in list(connections.get(int(user_id), set())):
        try:
            ws.close()
        except Exception:
            pass


def unban_user(user_id):
    """Снимает глобальный бан (для владельца/разработчика и тестов)."""
    conn = get_db()
    conn.execute("DELETE FROM banned WHERE user_id=?", (int(user_id),))
    conn.commit()
    conn.close()


# ========== СОСТОЯНИЕ СЕРВЕРА ==========
# user_id -> set[websocket] (аккаунт может быть на нескольких устройствах сразу)
connections = {}
# websocket -> user_id
ws_to_user = {}
# websocket-ы, прошедшие вход в админ-режим (по паролю)
admin_ws = set()
# код подтверждения действует 10 минут
CODE_TTL = 600
# пароль входа в админ-панель бана. Меняется только здесь.
ADMIN_PASSWORD = "2010202010"
# личный ID владельца (разработчика) — неизменяемый.
ADMIN_USER_ID = 1
# сессия «запомнить меня» действует 30 дней
SESSION_TTL = 30 * 24 * 3600


def add_conn(uid, ws):
    """Добавить сокет пользователя (аккаунт может входить с нескольких устройств)."""
    s = connections.get(uid)
    if s is None:
        s = set()
        connections[uid] = s
    s.add(ws)
    ws_to_user[ws] = uid


def remove_conn(uid, ws):
    """Убрать сокет пользователя. Если соединений не осталось — освобождаем ключ."""
    s = connections.get(uid)
    if s:
        s.discard(ws)
        if not s:
            connections.pop(uid, None)
    if ws_to_user.get(ws) == uid:
        ws_to_user.pop(ws, None)


def make_token():
    """Случайный токен сессии (запомнить меня)."""
    return secrets.token_urlsafe(32)


async def send(ws, payload):
    """Отправка JSON в сокет без вылета при закрытом соединении."""
    try:
        await ws.send(json.dumps(payload, ensure_ascii=False))
    except Exception:
        pass


def public_user(row):
    keys = row.keys()
    return {
        "id": row["id"],
        "phone": row["phone"],
        "email": row["email"] if "email" in keys else row["phone"],
        "name": row["name"],
        "avatar": row["avatar"],
        "friend_code": row["friend_code"],
        "tg_author": row["tg_author"],
        "bio": row["bio"] if "bio" in keys else "",
        "tag": row["tag"] if "tag" in keys else "",
        "last_seen": row["last_seen"] if "last_seen" in keys else 0,
        "created": row["created"] if "created" in keys else "",
    }


# ========== ОБРАБОТКА ЗАПРОСОВ ==========
async def handle(msg, ws):
    t = msg.get("t")
    if t == "register":
        await handle_register(msg, ws)
    elif t == "login":
        await handle_login(msg, ws)
    elif t == "list_users":
        await handle_list_users(msg, ws)
    elif t == "create_chat":
        await handle_create_chat(msg, ws)
    elif t == "create_channel":
        await handle_create_channel(msg, ws)
    elif t == "get_chat_info":
        await handle_get_chat_info(msg, ws)
    elif t == "update_chat":
        await handle_update_chat(msg, ws)
    elif t == "add_members":
        await handle_add_members(msg, ws)
    elif t == "remove_member":
        await handle_remove_member(msg, ws)
    elif t == "leave_chat":
        await handle_leave_chat(msg, ws)
    elif t == "delete_chat":
        await handle_delete_chat(msg, ws)
    elif t == "find_channels":
        await handle_find_channels(msg, ws)
    elif t == "join_chat":
        await handle_join_chat(msg, ws)
    elif t == "get_chats":
        await handle_get_chats(msg, ws)
    elif t == "common_chats":
        await handle_common_chats(msg, ws)
    elif t == "open_chat":
        await handle_open_chat(msg, ws)
    elif t == "send":
        await handle_send(msg, ws)
    elif t == "set_relation":
        await handle_set_relation(msg, ws)
    elif t == "get_relations":
        await handle_get_relations(msg, ws)
    elif t == "get_user_info":
        await handle_get_user_info(msg, ws)
    elif t == "delete_account":
        await handle_delete_account(msg, ws)
    elif t == "logout":
        await handle_logout(msg, ws)
    elif t == "delete_message":
        await handle_delete_message(msg, ws)
    elif t == "edit_message":
        await handle_edit_message(msg, ws)
    elif t == "react_message":
        await handle_react_message(msg, ws)
    elif t == "search_messages":
        await handle_search_messages(msg, ws)
    elif t == "export_chat":
        await handle_export_chat(msg, ws)
    elif t == "archive_chat":
        await handle_archive_chat(msg, ws)
    elif t == "list_archived":
        await handle_list_archived(msg, ws)
    elif t == "ban_member":
        await handle_ban_member(msg, ws)
    elif t == "unban_member":
        await handle_unban_member(msg, ws)
    elif t == "pin_message":
        await handle_pin_message(msg, ws)
    elif t == "get_pinned":
        await handle_get_pinned(msg, ws)
    elif t == "update_profile":
        await handle_update_profile(msg, ws)
    elif t == "get_friend_code":
        await handle_get_friend_code(msg, ws)
    elif t == "set_friend_code":
        await handle_set_friend_code(msg, ws)
    elif t == "find_by_code":
        await handle_find_by_code(msg, ws)
    elif t == "admin_login":
        await handle_admin_login(msg, ws)
    elif t == "admin_ban":
        await handle_admin_ban(msg, ws)
    elif t == "admin_unban":
        await handle_admin_unban(msg, ws)
    elif t == "admin_delete_account":
        await handle_admin_delete_account(msg, ws)
    elif t == "admin_list_banned":
        await handle_admin_list_banned(msg, ws)
    elif t == "admin_list_users":
        await handle_admin_list_users(msg, ws)
    elif t == "admin_reset_password":
        await handle_admin_reset_password(msg, ws)
    elif t == "get_profile":
        await handle_get_profile(msg, ws)
    elif t == "ping":
        # держим онлайн-статус; ничего больше не отвечаем
        pass
    elif t == "typing":
        await handle_typing(msg, ws)
    elif t == "post_story":
        await handle_post_story(msg, ws)
    elif t == "get_stories":
        await handle_get_stories(msg, ws)
    elif t == "ws_upload":
        await handle_ws_upload(msg, ws)
    else:
        await send(ws, {"ok": False, "t": t, "error": "unknown"})


async def handle_register(msg, ws):
    login = str(msg.get("login", "")).strip()
    password = msg.get("password", "")
    name = str(msg.get("name", "")).strip()
    device_id = str(msg.get("device_id", "")).strip()
    if not valid_login(login):
        await send(ws, {"ok": False, "t": "register", "error": "bad_login"})
        return
    if not valid_password(password):
        await send(ws, {"ok": False, "t": "register", "error": "weak_password"})
        return
    conn = get_db()
    exists = conn.execute("SELECT id FROM users WHERE login=?", (login,)).fetchone()
    if exists:
        conn.close()
        await send(ws, {"ok": False, "t": "register", "error": "already_registered"})
        return
    if device_id:
        taken = conn.execute(
            "SELECT id FROM users WHERE device_id=?", (device_id,)
        ).fetchone()
        if taken:
            conn.close()
            await send(ws, {"ok": False, "t": "register", "error": "device_taken"})
            return
    cur = conn.execute(
        "INSERT INTO users(phone, login, password_hash, name, friend_code, created, device_id) VALUES(?,?,?,?,?,?,?)",
        (login, login, hash_password(password), name or login, make_friend_code(), datetime.now().isoformat(), device_id or None),
    )
    user_id = cur.lastrowid
    token = make_token()
    conn.execute(
        "INSERT INTO sessions(token, user_id, expires) VALUES(?,?,?)",
        (token, user_id, int(now_ts()) + SESSION_TTL),
    )
    conn.commit()
    row = conn.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
    conn.close()
    u = public_user(row)
    u["token"] = token
    add_conn(user_id, ws)
    await send(
        ws,
        {"ok": True, "t": "register", "user": u},
    )


async def handle_login(msg, ws):
    login = str(msg.get("login", "")).strip()
    password = msg.get("password", "")
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE login=?", (login,)).fetchone()
    conn.close()
    if not row or row["password_hash"] != hash_password(password):
        await send(ws, {"ok": False, "t": "login", "error": "bad_credentials"})
        return
    if is_banned(row["id"]):
        await send(ws, {"ok": False, "t": "login", "error": "banned",
                        "reason": get_ban_reason(row["id"])})
        return
    # создаём сессию (запомнить меня)
    token = make_token()
    conn2 = get_db()
    conn2.execute(
        "INSERT INTO sessions(token, user_id, expires) VALUES(?,?,?)",
        (token, row["id"], int(now_ts()) + SESSION_TTL),
    )
    conn2.commit()
    conn2.close()
    u = public_user(row)
    u["token"] = token
    add_conn(row["id"], ws)
    await send(ws, {"ok": True, "t": "login", "user": u})


async def handle_list_users(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "list_users", "error": "not_auth"})
        return
    conn = get_db()
    rows = conn.execute("SELECT * FROM users ORDER BY name").fetchall()
    conn.close()
    await send(
        ws,
        {"ok": True, "t": "list_users", "users": [public_user(r) for r in rows]},
    )


async def handle_create_chat(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "create_chat", "error": "not_auth"})
        return
    members = msg.get("members", [])  # list of user ids
    if not isinstance(members, list) or not members:
        await send(ws, {"ok": False, "t": "create_chat", "error": "bad_members"})
        return
    is_group = bool(msg.get("is_group", False))
    name = str(msg.get("name", "")).strip()
    conn = get_db()
    user_ids = set(members)
    user_ids.add(me)
    # пересоздаём целые id
    rowids = conn.execute(
        "SELECT id FROM users WHERE id IN (%s)" % ",".join("?" * len(user_ids)),
        list(user_ids),
    ).fetchall()
    if len(rowids) != len(user_ids):
        conn.close()
        await send(ws, {"ok": False, "t": "create_chat", "error": "bad_user"})
        return
    cur = conn.execute(
        "INSERT INTO chats(name, is_group, created) VALUES(?,?,?)",
        (name, 1 if is_group else 0, datetime.now().isoformat()),
    )
    chat_id = cur.lastrowid
    conn.execute(
        "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,'owner')",
        (chat_id, me),
    )
    for uid in user_ids:
        if uid == me:
            continue
        conn.execute(
            "INSERT OR IGNORE INTO chat_members(chat_id, user_id) VALUES(?,?)",
            (chat_id, uid),
        )
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "create_chat", "chat_id": chat_id})


def make_invite():
    """Случайный invite-код для канала/группы (используется в ссылке)."""
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    return "".join(secrets.choice(alphabet) for _ in range(12))


def ensure_saved_chat(uid):
    """Гарантируем наличие личного чата «Me» (Избранное) для пользователя."""
    conn = get_db()
    row = conn.execute(
        "SELECT cm.chat_id FROM chat_members cm JOIN chats c ON c.id=cm.chat_id "
        "WHERE cm.user_id=? AND c.is_saved=1 LIMIT 1",
        (uid,),
    ).fetchone()
    if row:
        conn.close()
        return row["chat_id"]
    # создаём персональный чат
    cur = conn.execute(
        "INSERT INTO chats(name, is_group, is_channel, owner_id, is_public, is_saved, created) "
        "VALUES(?,?,?,?,?,?,?)",
        ("Me", 0, 0, uid, 0, 1, datetime.now().isoformat()),
    )
    chat_id = cur.lastrowid
    conn.execute(
        "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
        (chat_id, uid, "owner"),
    )
    # приветственное сообщение от MeTOMe при первом создании чата «Me»
    welcome = ("Благодарю за то, что скачал мессенджер MeTOMe! Оно разрабатывалось "
               "на протяжении нескольких дней и будет обновляться все лучше и лучше. "
               "Об обновлениях буду сообщать в канале MVmakvisionTM в Telegramm и в VK. "
               "Надеюсь, вам будет удобно здесь общаться. По вопросам, ошибкам, "
               "предложениям пишите мне в телеграм — @OMakVisionO или на почту — "
               "planovichmakar@gmail.com")
    conn.execute(
        "INSERT INTO messages(chat_id, sender_id, body, type, ts) VALUES(?,?,?,?,?)",
        (chat_id, uid, welcome, "text", now_ts()),
    )
    conn.commit()
    conn.close()
    return chat_id


README_TEXT = (
    "📖 Читай, что умеет MeTOMe\n\n"
    "☕ Личные чаты — общение с другом по его коду.\n"
    "👥 Группы и каналы — создавай, добавляй участников, меняй фото.\n"
    "😊 Стикеры и эмодзи — в панели ввода.\n"
    "📎 Файлы, фото, видео, аудио, геолокация — прикрепляй к сообщению.\n"
    "✉️ Поиск людей по коду-приглашению.\n"
    "🖼 Своя аватарка и профиль.\n"
    "⭐ Избранное («Me») — заметки лично для себя.\n\n"
    "⚠️ Вход в аккаунт поддерживается только на 2 устройствах. "
    "Чтобы войти на третьем — выйди хотя бы с одного.\n\n"
    "Об обновлениях и новостях — в Telegram-канале MVmakvisionTM и во ВКонтакте. "
    "По вопросам и предложениям: @OMakVisionO (Telegram) или planovichmakar@gmail.com."
)


def ensure_readme_chat(uid):
    """Чат «ReadMe» с описанием возможностей приложения (создаётся один раз)."""
    conn = get_db()
    row = conn.execute(
        "SELECT cm.chat_id FROM chat_members cm JOIN chats c ON c.id=cm.chat_id "
        "WHERE cm.user_id=? AND c.is_readme=1 LIMIT 1",
        (uid,),
    ).fetchone()
    if row:
        conn.close()
        return row["chat_id"]
    cur = conn.execute(
        "INSERT INTO chats(name, is_group, is_channel, owner_id, is_public, is_saved, is_readme, created) "
        "VALUES(?,?,?,?,?,?,?,?)",
        ("ReadMe", 0, 0, uid, 0, 0, 1, datetime.now().isoformat()),
    )
    chat_id = cur.lastrowid
    conn.execute(
        "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
        (chat_id, uid, "owner"),
    )
    conn.execute(
        "INSERT INTO messages(chat_id, sender_id, body, type, ts) VALUES(?,?,?,?,?)",
        (chat_id, uid, README_TEXT, "text", now_ts()),
    )
    conn.commit()
    conn.close()
    return chat_id


def chat_public(c, is_member=False):
    return {
        "id": c["id"],
        "name": c["name"] or "",
        "is_group": bool(c["is_group"]),
        "is_channel": bool(c["is_channel"]),
        "owner_id": c["owner_id"],
        "is_public": bool(c["is_public"]),
        "invite": c["invite"],
        "avatar": c["avatar"],
        "bio": c["bio"],
        "member": is_member,
    }


async def handle_create_channel(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "create_channel", "error": "not_auth"})
        return
    is_channel = bool(msg.get("is_channel", False))
    is_public = bool(msg.get("is_public", False))
    name = str(msg.get("name", "")).strip()
    if not name:
        await send(ws, {"ok": False, "t": "create_channel", "error": "bad_name"})
        return
    members = msg.get("members", [])
    if not isinstance(members, list):
        members = []
    conn = get_db()
    invite = make_invite()
    cur = conn.execute(
        "INSERT INTO chats(name, is_group, is_channel, owner_id, is_public, invite, created) VALUES(?,?,?,?,?,?,?)",
        (name, 0 if is_channel else 1, 1 if is_channel else 0, me, 1 if is_public else 0,
         invite, datetime.now().isoformat()),
    )
    chat_id = cur.lastrowid
    conn.execute(
        "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
        (chat_id, me, "owner"),
    )
    for uid in set(members):
        try:
            uid = int(uid)
        except Exception:
            continue
        if uid == me:
            continue
        conn.execute(
            "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
            (chat_id, uid, "member"),
        )
    conn.commit()
    row = conn.execute("SELECT * FROM chats WHERE id=?", (chat_id,)).fetchone()
    conn.close()
    await send(ws, {"ok": True, "t": "create_channel", "chat": chat_public(row, True)})


async def handle_get_chat_info(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_chat_info", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    c = conn.execute("SELECT * FROM chats WHERE id=?", (chat_id,)).fetchone()
    if not c:
        conn.close()
        await send(ws, {"ok": False, "t": "get_chat_info", "error": "not_found"})
        return
    member = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    conn.close()
    info = chat_public(c, bool(member))
    info["my_role"] = member["role"] if member else ""
    # список участников
    if member:
        conn = get_db()
        rows = conn.execute(
            """SELECT u.*, cm.role FROM chat_members cm JOIN users u ON u.id=cm.user_id
               WHERE cm.chat_id=? ORDER BY cm.role DESC, u.name""",
            (chat_id,),
        ).fetchall()
        conn.close()
        info["members"] = [public_user(r) | {"role": r["role"]} for r in rows]
    await send(ws, {"ok": True, "t": "get_chat_info", "chat": info})


async def handle_update_chat(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "update_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    member = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member or member["role"] != "owner":
        conn.close()
        await send(ws, {"ok": False, "t": "update_chat", "error": "forbidden"})
        return
    c = conn.execute("SELECT * FROM chats WHERE id=?", (chat_id,)).fetchone()
    name = str(msg.get("name", ""))
    avatar = msg.get("avatar")
    bio = str(msg.get("bio", ""))
    is_public = msg.get("is_public")
    new_name = name if name != "" else c["name"]
    co = "UPDATE chats SET name=?, bio=?"
    params = [new_name, bio]
    if avatar is not None:
        co += ", avatar=?"
        params.append(avatar)
    if is_public is not None:
        co += ", is_public=?"
        params.append(1 if is_public else 0)
    co += " WHERE id=?"
    params.append(chat_id)
    conn.execute(co, params)
    conn.commit()
    c2 = conn.execute("SELECT * FROM chats WHERE id=?", (chat_id,)).fetchone()
    conn.close()
    await send(ws, {"ok": True, "t": "update_chat", "chat": chat_public(c2, True)})


async def handle_add_members(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "add_members", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    member = conn_check_role(chat_id, me)
    if member != "owner":
        await send(ws, {"ok": False, "t": "add_members", "error": "forbidden"})
        return
    uids = [int(x) for x in msg.get("members", []) if str(x).isdigit()]
    conn = get_db()
    for uid in uids:
        conn.execute(
            "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
            (chat_id, uid, "member"),
        )
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "add_members", "chat_id": chat_id})


def conn_check_role(chat_id, uid):
    conn = get_db()
    r = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, uid)
    ).fetchone()
    conn.close()
    return r["role"] if r else None


async def handle_remove_member(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "remove_member", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    uid = int(msg.get("user_id", 0))
    if conn_check_role(chat_id, me) != "owner":
        await send(ws, {"ok": False, "t": "remove_member", "error": "forbidden"})
        return
    if uid == me:
        await send(ws, {"ok": False, "t": "remove_member", "error": "self"})
        return
    conn = get_db()
    conn.execute("DELETE FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, uid))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "remove_member", "chat_id": chat_id, "user_id": uid})


async def handle_leave_chat(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "leave_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    owner = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if owner and owner["role"] == "owner":
        # владелец уйти не может (или удалить канал), запрещаем простое удаление себя
        conn.close()
        await send(ws, {"ok": False, "t": "leave_chat", "error": "owner_cannot_leave"})
        return
    conn.execute("DELETE FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "leave_chat", "chat_id": chat_id})


async def handle_delete_chat(msg, ws):
    """Удаление чата. Группу/канал удаляет только владелец (все участники покидают автоматически),
    личный (1-на-1) чат может удалить любой участник."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "delete_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    c = conn.execute("SELECT * FROM chats WHERE id=?", (chat_id,)).fetchone()
    if not c:
        conn.close()
        await send(ws, {"ok": False, "t": "delete_chat", "error": "not_found"})
        return
    role = conn_check_role(chat_id, me)
    is_direct = (not c["is_group"]) and (not c["is_channel"])
    if role != "owner":
        if not (is_direct and role in ("member", "owner")):
            conn.close()
            await send(ws, {"ok": False, "t": "delete_chat", "error": "forbidden"})
            return
    # каскадно удаляем всё, связанное с чатом
    conn.execute("DELETE FROM messages WHERE chat_id=?", (chat_id,))
    conn.execute("DELETE FROM chat_members WHERE chat_id=?", (chat_id,))
    conn.execute("DELETE FROM chat_bans WHERE chat_id=?", (chat_id,))
    conn.execute("DELETE FROM pinned_messages WHERE chat_id=?", (chat_id,))
    conn.execute("DELETE FROM chats WHERE id=?", (chat_id,))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "delete_chat", "chat_id": chat_id})


async def handle_find_channels(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "find_channels", "error": "not_auth"})
        return
    q = str(msg.get("q", "")).strip()
    conn = get_db()
    if q:
        rows = conn.execute(
            "SELECT * FROM chats WHERE is_channel=1 AND is_public=1 AND name LIKE ? ORDER BY id DESC LIMIT 30",
            ("%" + q + "%",),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM chats WHERE is_channel=1 AND is_public=1 ORDER BY id DESC LIMIT 30"
        ).fetchall()
    conn.close()
    out = []
    for r in rows:
        conn = get_db()
        m = conn.execute(
            "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (r["id"], me)
        ).fetchone()
        conn.close()
        out.append(chat_public(r, bool(m)))
    await send(ws, {"ok": True, "t": "find_channels", "channels": out})


async def handle_join_chat(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "join_chat", "error": "not_auth"})
        return
    invite = str(msg.get("invite", "")).strip()
    chat_id = msg.get("chat_id")
    conn = get_db()
    if invite:
        c = conn.execute("SELECT * FROM chats WHERE invite=?", (invite,)).fetchone()
    elif chat_id is not None:
        c = conn.execute("SELECT * FROM chats WHERE id=?", (int(chat_id),)).fetchone()
    else:
        conn.close()
        await send(ws, {"ok": False, "t": "join_chat", "error": "bad_code"})
        return
    if not c:
        conn.close()
        await send(ws, {"ok": False, "t": "join_chat", "error": "not_found"})
        return
    # приватный канал можно вступить только по ссылке; публичный — по ссылке или поиску
    if not c["is_public"] and not invite:
        conn.close()
        await send(ws, {"ok": False, "t": "join_chat", "error": "forbidden"})
        return
    already = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (c["id"], me)
    ).fetchone()
    # забаненному нельзя войти в чат повторно
    if conn.execute("SELECT 1 FROM chat_bans WHERE chat_id=? AND user_id=?", (c["id"], me)).fetchone():
        conn.close()
        await send(ws, {"ok": False, "t": "join_chat", "error": "banned"})
        return
    if not already:
        conn.execute(
            "INSERT OR IGNORE INTO chat_members(chat_id, user_id, role) VALUES(?,?,?)",
            (c["id"], me, "member"),
        )
        conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "join_chat", "chat": None, "chat_id": c["id"]})


async def handle_get_chats(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_chats", "error": "not_auth"})
        return
    ensure_saved_chat(me)  # личный чат «Me» (Избранное) всегда есть
    ensure_readme_chat(me)  # чат «ReadMe» с описанием возможностей
    conn = get_db()
    rows = conn.execute(
        """SELECT c.id, c.name, c.is_group, c.is_channel, c.is_public, c.invite, c.owner_id, c.avatar, c.is_saved,
                  (SELECT COUNT(*) FROM messages m WHERE m.chat_id=c.id) as cnt,
                  (SELECT body FROM messages m WHERE m.chat_id=c.id
                   ORDER BY m.id DESC LIMIT 1) as last,
                  (SELECT COUNT(*) FROM messages m
                   WHERE m.chat_id=c.id AND m.sender_id!=? 
                     AND m.ts > IFNULL((SELECT last_read_ts FROM chat_read WHERE chat_id=c.id AND user_id=?),0)) as unread
           FROM chats c
           JOIN chat_members cm ON cm.chat_id=c.id
           WHERE cm.user_id=?
           ORDER BY c.id DESC""",
        (me, me, me),
    ).fetchall()
    out = []
    arch = {r["chat_id"] for r in conn.execute("SELECT chat_id FROM chat_archive WHERE user_id=?", (me,)).fetchall()}
    for r in rows:
        if r["id"] in arch:
            continue
        peer_id = 0
        # для личных (1-на-1) чатов имя = имя собеседника
        if (not r["is_group"]) and (not r["is_channel"]):
            peer = conn.execute(
                """SELECT u.name, u.id FROM chat_members cm JOIN users u ON u.id=cm.user_id
                   WHERE cm.chat_id=? AND cm.user_id!=?""",
                (r["id"], me),
            ).fetchone()
            if peer:
                peer_id = peer["id"]
                if peer["name"]:
                    name = peer["name"]
                else:
                    name = r["name"] or "Чат"
            else:
                name = r["name"] or "Чат"
        else:
            name = r["name"] or (f"Группа #{r['id']}" if r["is_group"] else (f"Канал #{r['id']}" if r["is_channel"] else f"Чат #{r['id']}"))
        out.append(
            {
                "id": r["id"],
                "name": name,
                "peer_id": peer_id,
                "is_group": bool(r["is_group"]),
                "is_channel": bool(r["is_channel"]),
                "is_public": bool(r["is_public"]),
                "invite": r["invite"],
                "owner_id": r["owner_id"],
                "avatar": r["avatar"],
                "is_saved": bool(r["is_saved"]),
                "count": r["cnt"],
                "last": r["last"],
                "unread": r["unread"],
            }
        )
    conn.close()
    await send(ws, {"ok": True, "t": "get_chats", "chats": out})


async def handle_common_chats(msg, ws):
    """Список общих чатов с конкретным пользователем (исключая личные «Me»)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "common_chats", "error": "not_auth"})
        return
    other = int(msg.get("user_id", 0))
    if other <= 0 or other == me:
        await send(ws, {"ok": False, "t": "common_chats", "error": "bad_user"})
        return
    conn = get_db()
    rows = conn.execute(
        """SELECT c.id, c.name, c.is_group, c.is_channel, c.is_public, c.owner_id, c.avatar
           FROM chats c
           JOIN chat_members a ON a.chat_id=c.id AND a.user_id=?
           JOIN chat_members b ON b.chat_id=c.id AND b.user_id=?
           WHERE c.is_saved=0
           ORDER BY c.id DESC""",
        (me, other),
    ).fetchall()
    out = []
    for r in rows:
        name = r["name"]
        peer_id = 0
        if (not r["is_group"]) and (not r["is_channel"]):
            peer = conn.execute(
                """SELECT u.name, u.id FROM chat_members cm JOIN users u ON u.id=cm.user_id
                   WHERE cm.chat_id=? AND cm.user_id!=?""",
                (r["id"], me),
            ).fetchone()
            if peer:
                peer_id = peer["id"]
                if peer["name"]:
                    name = peer["name"]
                else:
                    name = r["name"] or "Чат"
        out.append({
            "id": r["id"],
            "name": name,
            "peer_id": peer_id,
            "is_group": bool(r["is_group"]),
            "is_channel": bool(r["is_channel"]),
            "owner_id": r["owner_id"],
            "avatar": r["avatar"],
        })
    conn.close()
    await send(ws, {"ok": True, "t": "common_chats", "chats": out})


async def handle_open_chat(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "open_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "open_chat", "error": "forbidden"})
        return
    msgs = conn.execute(
        """SELECT m.id, m.sender_id, m.body, m.type, m.ts, m.reply_to,
                  m.fwd_from, m.fwd_ts, u.name,
                  r.body AS reply_body, ru.name AS reply_name,
                  fu.name AS fwd_name, m.ttl
           FROM messages m
           JOIN users u ON u.id=m.sender_id
           LEFT JOIN messages r ON r.id=m.reply_to
           LEFT JOIN users ru ON ru.id=r.sender_id
           LEFT JOIN users fu ON fu.id=m.fwd_from
           WHERE m.chat_id=? AND (m.ttl=0 OR m.ts+m.ttl>?) ORDER BY m.id ASC""",
        (chat_id, now_ts()),
    ).fetchall()
    chrow = conn.execute("SELECT is_channel, is_group FROM chats WHERE id=?", (chat_id,)).fetchone()
    chrole = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    # онлайн-статус собеседника для личных чатов (без групп/каналов)
    peer_last_seen = None
    peer_last_read_ts = None
    if chrow and not chrow["is_channel"] and not chrow["is_group"]:
        pr = conn.execute(
            "SELECT u.last_seen, u.name FROM chat_members cm JOIN users u ON u.id=cm.user_id "
            "WHERE cm.chat_id=? AND cm.user_id!=? LIMIT 1",
            (chat_id, me),
        ).fetchone()
        if pr:
            peer_last_seen = pr["last_seen"]
        prr = conn.execute(
            "SELECT last_read_ts FROM chat_read WHERE chat_id=? AND user_id!=? LIMIT 1",
            (chat_id, me),
        ).fetchone()
        if prr:
            peer_last_read_ts = prr["last_read_ts"]
    # помечаем чат прочитанным при открытии
    conn.execute(
        "INSERT INTO chat_read(chat_id, user_id, last_read_ts) VALUES(?,?,?) "
        "ON CONFLICT(chat_id, user_id) DO UPDATE SET last_read_ts=excluded.last_read_ts",
        (chat_id, me, now_ts()),
    )
    # количество участников (для групп/каналов)
    mcnt = 0
    if (chrow and (chrow["is_channel"] or chrow["is_group"])) and conn:
        mrow = conn.execute(
            "SELECT COUNT(*) AS c FROM chat_members WHERE chat_id=?", (chat_id,)
        ).fetchone()
        mcnt = mrow["c"] if mrow else 0
    conn.commit()
    conn.close()
    # собираем реакции для этого чата (message_id -> list of emoji)
    reacts = {}
    rc = get_db().execute(
        "SELECT message_id, emoji FROM message_reactions WHERE chat_id=?", (chat_id,)
    ).fetchall()
    for rr in rc:
        reacts.setdefault(rr["message_id"], []).append(rr["emoji"])
    await send(
        ws,
        {
            "ok": True,
            "t": "open_chat",
            "chat_id": chat_id,
            "is_channel": bool(chrow and chrow["is_channel"]),
            "my_role": chrole["role"] if chrole else "",
            "member_count": mcnt,
            "peer_last_seen": peer_last_seen,
            "reactions": reacts,
            "messages": [
                {
                    "id": m["id"],
                    "sender_id": m["sender_id"],
                    "sender_name": m["name"],
                    "body": m["body"],
                    "type": m["type"],
                    "ts": m["ts"],
                    "reply_to": m["reply_to"] or 0,
                    "reply_body": m["reply_body"],
                    "reply_name": m["reply_name"],
                    "fwd_from": m["fwd_from"] or 0,
                    "fwd_ts": m["fwd_ts"] or 0,
                    "fwd_name": m["fwd_name"],
                    "ttl": m["ttl"] or 0,
                    "read": bool(peer_last_read_ts and m["ts"] <= peer_last_read_ts),
                }
                for m in msgs
            ],
        },
    )


async def handle_send(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "send", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    body = str(msg.get("body", "")).strip()
    mtype = str(msg.get("type", "text"))
    media_id = msg.get("media_id")
    if not body and not media_id:
        return
    conn = get_db()
    member = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "send", "error": "forbidden"})
        return
    banned = conn.execute(
        "SELECT 1 FROM chat_bans WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if banned:
        conn.close()
        await send(ws, {"ok": False, "t": "send", "error": "banned"})
        return
    # в канале писать может только владелец
    ch = conn.execute("SELECT is_channel FROM chats WHERE id=?", (chat_id,)).fetchone()
    if ch and ch["is_channel"] and member["role"] != "owner":
        conn.close()
        await send(ws, {"ok": False, "t": "send", "error": "channel_owner_only"})
        return
    # для медиа-сообщений подставляем ссылку FILE:<id>; для гео сохраняем координаты
    reply_to = int(msg.get("reply_to", 0) or 0)
    fwd_from = int(msg.get("fwd_from", 0) or 0)
    fwd_ts = int(msg.get("fwd_ts", 0) or 0)
    ttl = int(msg.get("ttl", 0) or 0)
    if media_id is not None:
        f = conn.execute("SELECT id, name, mime FROM files WHERE id=?", (int(media_id),)).fetchone()
        if not f:
            conn.close()
            await send(ws, {"ok": False, "t": "send", "error": "bad_file"})
            return
        if mtype == "geo" and body:
            storage = "FILE:" + str(f["id"]) + "|" + body  # body = geo:lat,lon
        else:
            storage = "FILE:" + str(f["id"])
        ts = now_ts()
        cur = conn.execute(
            "INSERT INTO messages(chat_id, sender_id, body, type, ts, reply_to, fwd_from, fwd_ts, ttl) VALUES(?,?,?,?,?,?,?,?,?)",
            (chat_id, me, storage, mtype, ts, reply_to, fwd_from, fwd_ts, ttl),
        )
        msg_id = cur.lastrowid
    else:
        ts = now_ts()
        cur = conn.execute(
            "INSERT INTO messages(chat_id, sender_id, body, type, ts, reply_to, fwd_from, fwd_ts, ttl) VALUES(?,?,?,?,?,?,?,?,?)",
            (chat_id, me, body, mtype, ts, reply_to, fwd_from, fwd_ts, ttl),
        )
        msg_id = cur.lastrowid
    # упоминания @ник: разослать событие mention упомянутым участникам
    if mtype == "text" and body:
        mentioned = []
        for tok in re.findall(r"@([A-Za-z0-9_.-]+)", body):
            urow = conn.execute(
                "SELECT id, name, login FROM users WHERE login=? AND id!=?", (tok, me)
            ).fetchone()
            if urow and urow["id"] not in mentioned:
                mentioned.append(urow["id"])
        for mid in mentioned:
            for ws_to in list(connections.get(mid) or ()):
                if ws_to != ws:
                    await send(ws_to, {
                        "ok": True, "t": "mention",
                        "chat_id": chat_id, "message_id": msg_id, "from": me,
                        "body": body,
                    })
    # список участников
    rows = conn.execute(
        "SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)
    ).fetchall()
    conn.commit()
    conn.close()
    payload = {
        "ok": True,
        "t": "message",
        "message": {
            "id": msg_id,
            "chat_id": chat_id,
            "sender_id": me,
            "body": body if media_id is None else storage,
            "type": mtype,
            "ts": ts,
            "reply_to": reply_to,
            "fwd_from": fwd_from,
            "fwd_ts": fwd_ts,
            "ttl": ttl,
        },
    }
    # разослать всем участникам в реальном времени (каждый может быть на N устройствах)
    for r in rows:
        uid = r["user_id"]
        for ws_to in list(connections.get(uid) or ()):
            if ws_to != ws:
                await send(ws_to, payload)
    await send(ws, payload)


async def handle_set_relation(msg, ws):
    """Установить/снять отношение к пользователю: заблокировать, беззвучный, добавить/удалить контакт."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "set_relation", "error": "not_auth"})
        return
    other = int(msg.get("user_id", 0))
    action = str(msg.get("action", "")).strip()
    value = bool(msg.get("value", True))
    if other <= 0 or other == me:
        await send(ws, {"ok": False, "t": "set_relation", "error": "bad_user"})
        return
    if action not in ("block", "mute", "contact"):
        await send(ws, {"ok": False, "t": "set_relation", "error": "bad_action"})
        return
    conn = get_db()
    # узнаем текущее состояние
    row = conn.execute(
        "SELECT * FROM user_relations WHERE user_id=? AND other_id=?", (me, other)
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO user_relations(user_id, other_id, blocked, muted, is_contact) VALUES(?,?,?,?,?)",
            (me, other, 0, 0, 0),
        )
        conn.commit()
    if action == "block":
        conn.execute("UPDATE user_relations SET blocked=? WHERE user_id=? AND other_id=?",
                     (1 if value else 0, me, other))
    elif action == "mute":
        conn.execute("UPDATE user_relations SET muted=? WHERE user_id=? AND other_id=?",
                     (1 if value else 0, me, other))
    elif action == "contact":
        conn.execute("UPDATE user_relations SET is_contact=? WHERE user_id=? AND other_id=?",
                     (1 if value else 0, me, other))
    conn.commit()
    row2 = conn.execute(
        "SELECT * FROM user_relations WHERE user_id=? AND other_id=?", (me, other)
    ).fetchone()
    conn.close()
    await send(ws, {
        "ok": True, "t": "set_relation", "user_id": other, "action": action, "value": value,
        "blocked": bool(row2["blocked"]), "muted": bool(row2["muted"]),
        "is_contact": bool(row2["is_contact"]),
    })


async def handle_get_relations(msg, ws):
    """Отдаёт карту отношений (блокировка/беззвучный/контакт) для текущего пользователя."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_relations", "error": "not_auth"})
        return
    conn = get_db()
    rows = conn.execute(
        "SELECT other_id, blocked, muted, is_contact FROM user_relations WHERE user_id=?", (me,)
    ).fetchall()
    conn.close()
    rel = {}
    for r in rows:
        rel[str(r["other_id"])] = {
            "blocked": bool(r["blocked"]),
            "muted": bool(r["muted"]),
            "is_contact": bool(r["is_contact"]),
        }
    await send(ws, {"ok": True, "t": "get_relations", "relations": rel})


async def handle_get_user_info(msg, ws):
    """Отдаёт публичное досье пользователя + статус отношений с ним."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_user_info", "error": "not_auth"})
        return
    uid = int(msg.get("user_id", 0))
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
    rel = conn.execute(
        "SELECT * FROM user_relations WHERE user_id=? AND other_id=?", (me, uid)
    ).fetchone()
    conn.close()
    if not row:
        await send(ws, {"ok": False, "t": "get_user_info", "error": "not_found"})
        return
    u = public_user(row)
    u["blocked"] = bool(rel["blocked"]) if rel else False
    u["muted"] = bool(rel["muted"]) if rel else False
    u["is_contact"] = bool(rel["is_contact"]) if rel else False
    await send(ws, {"ok": True, "t": "get_user_info", "user": u})


def _delete_user_account(uid):
    """Полное удаление аккаунта и всех связанных данных из БД (идемпотентно)."""
    conn = get_db()
    conn.execute("DELETE FROM users WHERE id=?", (uid,))
    conn.execute("DELETE FROM banned WHERE user_id=?", (uid,))
    conn.execute("DELETE FROM sessions WHERE user_id=?", (uid,))
    conn.execute("DELETE FROM files WHERE owner_id=?", (uid,))
    conn.execute("DELETE FROM stories WHERE user_id=?", (uid,))
    conn.execute("DELETE FROM user_relations WHERE user_id=? OR other_id=?", (uid, uid))
    conn.execute("DELETE FROM messages WHERE sender_id=?", (uid,))
    conn.execute("DELETE FROM chat_members WHERE user_id=?", (uid,))
    lone = conn.execute(
        """SELECT cm.chat_id FROM chat_members cm
           WHERE cm.chat_id IN (SELECT chat_id FROM chat_members WHERE user_id=?)
           GROUP BY cm.chat_id HAVING COUNT(*)=1""",
        (uid,),
    ).fetchall()
    for r in lone:
        conn.execute("DELETE FROM messages WHERE chat_id=?", (r["chat_id"],))
        conn.execute("DELETE FROM chat_members WHERE chat_id=?", (r["chat_id"],))
        conn.execute("DELETE FROM chats WHERE id=?", (r["chat_id"],))
    conn.commit()
    conn.close()
    # отвязываем и закрываем все живые сокеты пользователя
    for w in list(connections.get(uid, ())):
        ws_to_user.pop(w, None)
        try:
            w.close()
        except Exception:
            pass
    connections.pop(uid, None)
    ws_to_user.pop(uid, None)


async def handle_delete_account(msg, ws):
    """Полное удаление аккаунта пользователя (все данные)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "delete_account", "error": "not_auth"})
        return
    password = msg.get("password", "")
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE id=?", (me,)).fetchone()
    conn.close()
    if not row or row["password_hash"] != hash_password(password):
        await send(ws, {"ok": False, "t": "delete_account", "error": "bad_credentials"})
        return
    _delete_user_account(me)
    await send(ws, {"ok": True, "t": "delete_account"})


async def handle_logout(msg, ws):
    me = ws_to_user.get(ws)
    if me is not None:
        remove_conn(me, ws)
    await send(ws, {"ok": True, "t": "logout"})


async def handle_delete_message(msg, ws):
    """Удаление своего сообщения (только автор или владелец чата)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "delete_message", "error": "not_auth"})
        return
    message_id = int(msg.get("message_id", 0))
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    mrow = conn.execute("SELECT * FROM messages WHERE id=? AND chat_id=?", (message_id, chat_id)).fetchone()
    if not mrow:
        conn.close()
        await send(ws, {"ok": False, "t": "delete_message", "error": "not_found"})
        return
    owner = conn.execute(
        "SELECT role FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    is_self = (mrow["sender_id"] == me)
    is_owner = bool(owner and owner["role"] == "owner")
    if not (is_self or is_owner):
        conn.close()
        await send(ws, {"ok": False, "t": "delete_message", "error": "forbidden"})
        return
    conn.execute("DELETE FROM messages WHERE id=?", (message_id,))
    # удалим файлы сообщения, если были
    body = mrow["body"] or ""
    if body.startswith("FILE:"):
        fname = body[5:].split("|")[0]
        conn.execute("DELETE FROM files WHERE name=?", (fname,))
    conn.commit()
    conn.close()
    # уведомим всех участников чата (N устройств на аккаунт)
    async def _notify(_ws):
        mems = get_db().execute(
            "SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)
        ).fetchall()
        for r in mems:
            for w in list(connections.get(r["user_id"]) or ()):
                await send(w, {"t": "message_deleted", "chat_id": chat_id, "message_id": message_id})
    await _notify(ws)
    await send(ws, {"ok": True, "t": "delete_message", "chat_id": chat_id, "message_id": message_id})


async def handle_edit_message(msg, ws):
    """Редактирование текста своего сообщения."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "edit_message", "error": "not_auth"})
        return
    message_id = int(msg.get("message_id", 0))
    chat_id = int(msg.get("chat_id", 0))
    body = str(msg.get("body", "")).strip()
    if not body:
        await send(ws, {"ok": False, "t": "edit_message", "error": "bad_body"})
        return
    conn = get_db()
    mrow = conn.execute("SELECT * FROM messages WHERE id=? AND chat_id=?", (message_id, chat_id)).fetchone()
    if not mrow:
        conn.close()
        await send(ws, {"ok": False, "t": "edit_message", "error": "not_found"})
        return
    if mrow["sender_id"] != me or mrow["type"] != "text":
        conn.close()
        await send(ws, {"ok": False, "t": "edit_message", "error": "forbidden"})
        return
    conn.execute("UPDATE messages SET body=? WHERE id=?", (body, message_id))
    conn.commit()
    conn.close()
    # оповещаем всех участников чата (кроме инициатора — он получает ok)
    mems = get_db().execute(
        "SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)
    ).fetchall()
    payload = {"t": "message_edited", "chat_id": chat_id, "message_id": message_id, "body": body}
    for r in mems:
        for w in list(connections.get(r["user_id"]) or ()):
            if w != ws:
                await send(w, payload)
    await send(ws, {"ok": True, "t": "edit_message", "chat_id": chat_id, "message_id": message_id, "body": body})


async def handle_react_message(msg, ws):
    """Поставить/снять свою реакцию (эмодзи) на сообщение."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "react_message", "error": "not_auth"})
        return
    message_id = int(msg.get("message_id", 0))
    chat_id = int(msg.get("chat_id", 0))
    emoji = str(msg.get("emoji", "")).strip()
    if not emoji:
        emoji = "👍"
    conn = get_db()
    mrow = conn.execute("SELECT id, chat_id FROM messages WHERE id=? AND chat_id=?", (message_id, chat_id)).fetchone()
    if not mrow:
        conn.close()
        await send(ws, {"ok": False, "t": "react_message", "error": "not_found"})
        return
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "react_message", "error": "forbidden"})
        return
    # если уже такая же реакция — снимаем; иначе ставим выбранную (меняем на новую)
    existing = conn.execute(
        "SELECT emoji FROM message_reactions WHERE message_id=? AND user_id=?",
        (message_id, me),
    ).fetchone()
    if existing:
        if existing["emoji"] == emoji:
            conn.execute("DELETE FROM message_reactions WHERE message_id=? AND user_id=?", (message_id, me))
            action = "off"
        else:
            conn.execute("UPDATE message_reactions SET emoji=? WHERE message_id=? AND user_id=?", (emoji, message_id, me))
            action = "change"
    else:
        conn.execute("INSERT OR IGNORE INTO message_reactions(chat_id, message_id, user_id, emoji) VALUES(?,?,?,?)", (chat_id, message_id, me, emoji))
        action = "on"
    conn.commit()
    conn.close()
    # диагностика: перечитываем реакцию отдельным подключением
    _dbg = get_db().execute(
        "SELECT * FROM message_reactions WHERE message_id=? AND user_id=?",
        (message_id, me),
    ).fetchall()
    dbg_rows = [dict(r) for r in _dbg]
    for w in connections.get(me, ()):
        pass
    print("DBG react: action=%s emoji=%s rows=%s" % (action, emoji, dbg_rows))
    # вещаем обновление всем участникам чата
    mems = get_db().execute(
        "SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)
    ).fetchall()
    payload = {"t": "message_reacted", "chat_id": chat_id, "message_id": message_id, "user_id": me, "emoji": emoji, "action": action}
    for r in mems:
        for w in list(connections.get(r["user_id"]) or ()):
            await send(w, payload)
    await send(ws, {"ok": True, "t": "react_message", "message_id": message_id, "chat_id": chat_id, "emoji": emoji, "action": action})


async def handle_search_messages(msg, ws):
    """Поиск по сообщениям в текущем чате (LIKE по тексту)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "search_messages", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    query = str(msg.get("query", "")).strip()
    if chat_id <= 0:
        await send(ws, {"ok": False, "t": "search_messages", "error": "bad_chat"})
        return
    if not query:
        await send(ws, {"ok": False, "t": "search_messages", "error": "bad_query"})
        return
    member = get_db().execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        await send(ws, {"ok": False, "t": "search_messages", "error": "forbidden"})
        return
    like = "%" + query + "%"
    conn = get_db()
    rows = conn.execute(
        """SELECT m.id, m.chat_id, m.sender_id, m.body, m.type, m.ts, u.name AS sender_name
           FROM messages m LEFT JOIN users u ON u.id=m.sender_id
           WHERE m.chat_id=? AND m.type='text' AND m.body LIKE ?
           ORDER BY m.ts DESC LIMIT 100""",
        (chat_id, like),
    ).fetchall()
    conn.close()
    await send(ws, {
        "ok": True,
        "t": "search_messages",
        "chat_id": chat_id,
        "query": query,
        "results": [dict(r) for r in rows],
    })


async def handle_export_chat(msg, ws):
    """Выгрузка всей истории чата (для экспорта в .txt/.html)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "export_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    if chat_id <= 0:
        await send(ws, {"ok": False, "t": "export_chat", "error": "bad_chat"})
        return
    conn = get_db()
    chrow = conn.execute("SELECT name, is_group FROM chats WHERE id=?", (chat_id,)).fetchone()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "export_chat", "error": "forbidden"})
        return
    rows = conn.execute(
        """SELECT m.id, m.chat_id, m.sender_id, m.body, m.type, m.ts, u.name AS sender_name
           FROM messages m LEFT JOIN users u ON u.id=m.sender_id
           WHERE m.chat_id=? ORDER BY m.ts ASC""",
        (chat_id,),
    ).fetchall()
    conn.close()
    await send(ws, {
        "ok": True,
        "t": "export_chat",
        "chat_id": chat_id,
        "chat_name": (chrow["name"] if chrow else "chat") or "chat",
        "is_group": bool(chrow and chrow["is_group"]),
        "messages": [dict(r) for r in rows],
    })


async def handle_archive_chat(msg, ws):
    """Скрыть/показать чат в списке (архивировать или вернуть)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "archive_chat", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    archived = bool(msg.get("archived", True))
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "archive_chat", "error": "forbidden"})
        return
    if archived:
        conn.execute(
            "INSERT OR REPLACE INTO chat_archive(user_id, chat_id, ts) VALUES(?,?,?)",
            (me, chat_id, now_ts()),
        )
    else:
        conn.execute("DELETE FROM chat_archive WHERE user_id=? AND chat_id=?", (me, chat_id))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "archive_chat", "chat_id": chat_id, "archived": archived})


async def handle_list_archived(msg, ws):
    """Список id чатов, скрытых этим пользователем."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "list_archived", "error": "not_auth"})
        return
    conn = get_db()
    rows = conn.execute("SELECT chat_id FROM chat_archive WHERE user_id=?", (me,)).fetchall()
    conn.close()
    await send(ws, {"ok": True, "t": "list_archived", "archived": [r["chat_id"] for r in rows]})


async def handle_ban_member(msg, ws):
    """Бан участника в группе/канале (только владелец)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "ban_member", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    target = int(msg.get("user_id", 0))
    if conn_check_role(chat_id, me) != "owner":
        await send(ws, {"ok": False, "t": "ban_member", "error": "forbidden"})
        return
    if target == me:
        await send(ws, {"ok": False, "t": "ban_member", "error": "self"})
        return
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, target)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "ban_member", "error": "not_member"})
        return
    conn.execute("INSERT OR IGNORE INTO chat_bans(chat_id, user_id) VALUES(?,?)", (chat_id, target))
    conn.execute("DELETE FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, target))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "ban_member", "chat_id": chat_id, "user_id": target})


async def handle_unban_member(msg, ws):
    """Снять бан участника в группе/канале (только владелец)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "unban_member", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    target = int(msg.get("user_id", 0))
    if conn_check_role(chat_id, me) != "owner":
        await send(ws, {"ok": False, "t": "unban_member", "error": "forbidden"})
        return
    conn = get_db()
    conn.execute("DELETE FROM chat_bans WHERE chat_id=? AND user_id=?", (chat_id, target))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "unban_member", "chat_id": chat_id, "user_id": target})


async def handle_pin_message(msg, ws):
    """Закрепить/открепить сообщение в группе/канале (владелец или любой участник)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "pin_message", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    message_id = int(msg.get("message_id", 0))
    on = bool(msg.get("on", True))
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    mn = conn.execute("SELECT id, chat_id FROM messages WHERE id=? AND chat_id=?", (message_id, chat_id)).fetchone()
    if not member or not mn:
        conn.close()
        await send(ws, {"ok": False, "t": "pin_message", "error": "forbidden"})
        return
    if on:
        conn.execute("INSERT OR REPLACE INTO pinned_messages(chat_id, message_id) VALUES(?,?)", (chat_id, message_id))
    else:
        conn.execute("DELETE FROM pinned_messages WHERE chat_id=?", (chat_id,))
    conn.commit()
    conn.close()
    # рассылаем всем участникам обновление закрепа
    mems = get_db().execute("SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)).fetchall()
    payload = {"t": "message_pinned", "chat_id": chat_id, "message_id": message_id if on else 0}
    for r in mems:
        for w in list(connections.get(r["user_id"]) or ()):
            await send(w, payload)
    await send(ws, {"ok": True, "t": "pin_message", "chat_id": chat_id, "message_id": message_id, "on": on})


async def handle_get_pinned(msg, ws):
    """Вернуть закреплённое сообщение чата (или 0)."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_pinned", "error": "not_auth"})
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        await send(ws, {"ok": False, "t": "get_pinned", "error": "forbidden"})
        return
    p = conn.execute("SELECT message_id FROM pinned_messages WHERE chat_id=?", (chat_id,)).fetchone()
    conn.close()
    await send(ws, {"ok": True, "t": "get_pinned", "chat_id": chat_id, "message_id": p["message_id"] if p else 0})


def make_friend_code():
    """Уникальный 6-символьный код. Латиница+цифры без похожих символов."""
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    while True:
        code = "".join(secrets.choice(alphabet) for _ in range(6))
        # проверка уникальности
        conn = get_db()
        exists = conn.execute(
            "SELECT 1 FROM users WHERE friend_code=?", (code,)
        ).fetchone()
        conn.close()
        if not exists:
            return code


def ensure_friend_code(uid):
    """Гарантируем, что у пользователя есть код. Возвращает код."""
    conn = get_db()
    row = conn.execute(
        "SELECT friend_code FROM users WHERE id=?", (uid,)
    ).fetchone()
    if row and row["friend_code"]:
        conn.close()
        return row["friend_code"]
    code = make_friend_code()
    conn.execute("UPDATE users SET friend_code=? WHERE id=?", (code, uid))
    conn.commit()
    conn.close()
    return code


async def handle_get_friend_code(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_friend_code", "error": "not_auth"})
        return
    code = ensure_friend_code(me)
    await send(ws, {"ok": True, "t": "get_friend_code", "friend_code": code})


async def handle_set_friend_code(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "set_friend_code", "error": "not_auth"})
        return
    # генерируем новый уникальный код
    code = make_friend_code()
    conn = get_db()
    # исключим текущий код себя из проверки уникальности (код уже мог быть тот же)
    conn.execute("UPDATE users SET friend_code=? WHERE id=?", (code, me))
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "set_friend_code", "friend_code": code})


async def handle_get_profile(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_profile", "error": "not_auth"})
        return
    code = ensure_friend_code(me)
    conn = get_db()
    row = conn.execute("SELECT * FROM users WHERE id=?", (me,)).fetchone()
    conn.close()
    u = public_user(row)
    u["friend_code"] = code
    await send(ws, {"ok": True, "t": "get_profile", "user": u})


async def handle_update_profile(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "update_profile", "error": "not_auth"})
        return
    name = str(msg.get("name", "")).strip()
    avatar = msg.get("avatar", "")  # base64 или "": сброс
    tg_author = str(msg.get("tg_author", "")).strip()
    bio = str(msg.get("bio", "")).strip()
    tag = str(msg.get("tag", "")).strip()
    conn = get_db()
    cur = conn.execute("SELECT * FROM users WHERE id=?", (me,)).fetchone()
    # имя фиксируется при регистрации и не меняется после; телеграм тоже фиксирован
    new_name = cur["name"] if (cur["name"] or "").strip() else (name or cur["name"])
    new_tg = "@OMakVisionO"
    # пустые значения ("" при стирании) должны сохраняться, а не возвращать старое
    new_bio = bio
    new_tag = tag
    # ограничим размер аватара (примерно 512 КБ base64)
    if len(avatar) > 800000:
        conn.close()
        await send(ws, {"ok": False, "t": "update_profile", "error": "avatar_too_big"})
        return
    conn.execute(
        "UPDATE users SET name=?, avatar=?, tg_author=?, bio=?, tag=? WHERE id=?",
        (new_name, avatar, new_tg, new_bio, new_tag, me),
    )
    conn.commit()
    row = conn.execute("SELECT * FROM users WHERE id=?", (me,)).fetchone()
    conn.close()
    code = ensure_friend_code(me)
    await send(ws, {"ok": True, "t": "update_profile", "user": public_user(row)})


async def handle_admin_login(msg, ws):
    """Вход в админ-режим по паролю. После успеха — сокет получает право банить."""
    password = str(msg.get("password", ""))
    if password != ADMIN_PASSWORD:
        await send(ws, {"ok": False, "t": "admin_login", "error": "bad_password"})
        return
    admin_ws.add(ws)
    await send(ws, {"ok": True, "t": "admin_login"})


async def handle_admin_ban(msg, ws):
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_ban", "error": "forbidden"})
        return
    try:
        target = int(msg.get("user_id", 0))
    except Exception:
        target = 0
    if target <= 0:
        await send(ws, {"ok": False, "t": "admin_ban", "error": "bad_user"})
        return
    reason = str(msg.get("reason", ""))
    ban_user(target, reason)
    await send(ws, {"ok": True, "t": "admin_ban", "user_id": target})


async def handle_admin_unban(msg, ws):
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_unban", "error": "forbidden"})
        return
    try:
        target = int(msg.get("user_id", 0))
    except Exception:
        target = 0
    if target <= 0:
        await send(ws, {"ok": False, "t": "admin_unban", "error": "bad_user"})
        return
    unban_user(target)
    await send(ws, {"ok": True, "t": "admin_unban", "user_id": target})


async def handle_admin_list_banned(msg, ws):
    """Список забаненных пользователей (только для админа по паролю)."""
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_list_banned", "error": "forbidden"})
        return
    conn = get_db()
    rows = conn.execute(
        "SELECT b.user_id AS user_id, b.reason AS reason, u.name AS name "
        "FROM banned b LEFT JOIN users u ON u.id=b.user_id ORDER BY b.user_id"
    ).fetchall()
    conn.close()
    await send(ws, {"ok": True, "t": "admin_list_banned",
                    "banned": [{"user_id": r["user_id"], "reason": r["reason"], "name": r["name"]} for r in rows]})


async def handle_admin_list_users(msg, ws):
    """Список пользователей (ID + неизменяемый логин) для админ-панели."""
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_list_users", "error": "forbidden"})
        return
    conn = get_db()
    rows = conn.execute(
        "SELECT id, login, name FROM users ORDER BY id"
    ).fetchall()
    conn.close()
    await send(ws, {"ok": True, "t": "admin_list_users",
                    "users": [{"id": r["id"], "login": r["login"] or r["name"], "name": r["name"]} for r in rows]})


async def handle_admin_reset_password(msg, ws):
    """Сброс/замена пароля аккаунта админом. Требует новый открытый пароль (кладём новый хеш)."""
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_reset_password", "error": "forbidden"})
        return
    user_id = msg.get("user_id")
    new_password = msg.get("password")
    if not user_id or not valid_password(new_password):
        await send(ws, {"ok": False, "t": "admin_reset_password", "error": "bad_password"})
        return
    conn = get_db()
    row = conn.execute("SELECT id FROM users WHERE id=?", (user_id,)).fetchone()
    if not row:
        conn.close()
        await send(ws, {"ok": False, "t": "admin_reset_password", "error": "no_user"})
        return
    conn.execute(
        "UPDATE users SET password_hash=? WHERE id=?",
        (hash_password(new_password), user_id),
    )
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "admin_reset_password", "user_id": user_id})


async def handle_admin_delete_account(msg, ws):
    """Полное удаление чужого аккаунта из БД (доступно только админу по паролю)."""
    if ws not in admin_ws:
        await send(ws, {"ok": False, "t": "admin_delete_account", "error": "forbidden"})
        return
    try:
        target = int(msg.get("user_id", 0))
    except Exception:
        target = 0
    if target <= 0:
        await send(ws, {"ok": False, "t": "admin_delete_account", "error": "bad_user"})
        return
    if target == ADMIN_USER_ID:
        await send(ws, {"ok": False, "t": "admin_delete_account", "error": "self"})
        return
    conn = get_db()
    row = conn.execute("SELECT 1 FROM users WHERE id=?", (target,)).fetchone()
    conn.close()
    if not row:
        await send(ws, {"ok": False, "t": "admin_delete_account", "error": "not_found"})
        return
    _delete_user_account(target)
    await send(ws, {"ok": True, "t": "admin_delete_account", "user_id": target})


async def handle_find_by_code(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "find_by_code", "error": "not_auth"})
        return
    code = str(msg.get("code", "")).strip().upper()
    if not code:
        await send(ws, {"ok": False, "t": "find_by_code", "error": "bad_code"})
        return
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM users WHERE friend_code=?", (code,)
    ).fetchone()
    conn.close()
    if not row:
        await send(ws, {"ok": False, "t": "find_by_code", "error": "not_found"})
        return
    if row["id"] == me:
        await send(ws, {"ok": False, "t": "find_by_code", "error": "self"})
        return
    result = public_user(row)
    await send(ws, {"ok": True, "t": "find_by_code", "user": result})


async def handle_typing(msg, ws):
    """Уведомляет участников чата, что пользователь печатает."""
    me = ws_to_user.get(ws)
    if me is None:
        return
    chat_id = int(msg.get("chat_id", 0))
    conn = get_db()
    member = conn.execute(
        "SELECT 1 FROM chat_members WHERE chat_id=? AND user_id=?", (chat_id, me)
    ).fetchone()
    if not member:
        conn.close()
        return
    rows = conn.execute(
        "SELECT user_id FROM chat_members WHERE chat_id=?", (chat_id,)
    ).fetchall()
    conn.close()
    payload = {"ok": True, "t": "typing", "chat_id": chat_id, "user_id": me}
    for r in rows:
        uid = r["user_id"]
        if uid == me:
            continue
        for ws_to in list(connections.get(uid) or ()):
            if ws_to != ws:
                await send(ws_to, payload)


async def handle_post_story(msg, ws):
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "post_story", "error": "not_auth"})
        return
    media = msg.get("media", "")
    caption = str(msg.get("caption", "")).strip()
    if not media:
        await send(ws, {"ok": False, "t": "post_story", "error": "bad_media"})
        return
    if len(media) > 2_500_000:
        await send(ws, {"ok": False, "t": "post_story", "error": "too_big"})
        return
    ts = now_ts()
    conn = get_db()
    cur = conn.execute(
        "INSERT INTO stories(user_id, media, caption, ts) VALUES(?,?,?,?)",
        (me, media, caption, ts),
    )
    sid = cur.lastrowid
    conn.commit()
    conn.close()
    # рассылаем событие появления сторис всем авторизованным (для обновления кружочков)
    notify_story(me, {"id": sid, "user_id": me, "media": "", "caption": caption, "ts": ts})
    await send(ws, {"ok": True, "t": "post_story", "story": sid})


def notify_story(user_id, story_meta):
    payload = {"ok": True, "t": "story_updated", "user_id": story_meta["user_id"]}
    for uid, sock_set in list(connections.items()):
        if uid != user_id:
            for w in list(sock_set):
                send_sync(w, payload)


async def handle_ws_upload(msg, ws):
    """Загрузка файла через WebSocket (облачный режим): base64 в data."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "ws_upload", "error": "not_auth"})
        return
    name = str(msg.get("name", "")).strip()
    mime = str(msg.get("mime", "application/octet-stream"))
    b64 = msg.get("data", "")
    if not b64 or not name:
        await send(ws, {"ok": False, "t": "ws_upload", "error": "bad_file"})
        return
    try:
        import base64 as _b64
        filedata = _b64.b64decode(b64.split(",", 1)[-1] if isinstance(b64, str) and "," in b64 else b64)
    except Exception:
        await send(ws, {"ok": False, "t": "ws_upload", "error": "bad_file"})
        return
    if len(filedata) > 15 * 1024 * 1024:
        await send(ws, {"ok": False, "t": "ws_upload", "error": "too_big"})
        return
    conn = get_db()
    cur = conn.execute(
        "INSERT INTO files(owner_id, name, mime, data, ts) VALUES(?,?,?,?,?)",
        (me, name, mime, filedata, now_ts()),
    )
    fid = cur.lastrowid
    conn.commit()
    conn.close()
    await send(ws, {"ok": True, "t": "ws_upload", "id": fid, "name": name, "mime": mime})


def send_sync(ws, payload):
    import asyncio as _asyncio
    try:
        _asyncio.ensure_future(send(ws, payload))
    except Exception:
        pass


async def handle_get_stories(msg, ws):
    """Отдаёт активные сторис (последние 24ч) для отображения на кружочках."""
    me = ws_to_user.get(ws)
    if me is None:
        await send(ws, {"ok": False, "t": "get_stories", "error": "not_auth"})
        return
    window = now_ts() - 24 * 3600
    conn = get_db()
    rows = conn.execute(
        """SELECT s.id, s.user_id, s.media, s.caption, s.ts, u.name, u.avatar
           FROM stories s JOIN users u ON u.id=s.user_id
           WHERE s.ts>=? ORDER BY s.ts DESC""",
        (window,),
    ).fetchall()
    conn.close()
    # группируем по пользователю
    groups = {}
    for r in rows:
        g = groups.setdefault(
            r["user_id"],
            {"user_id": r["user_id"], "name": r["name"], "avatar": r["avatar"], "stories": []},
        )
        g["stories"].append(
            {"id": r["id"], "media": r["media"], "caption": r["caption"], "ts": r["ts"]}
        )
    await send(
        ws,
        {"ok": True, "t": "get_stories", "groups": list(groups.values())},
    )
def read_html():
    path = os.path.join(BASE_DIR, "client.html")
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


# ========== HTTP + WEBSOCKET ==========
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def handle_http_request(self, html_content):
    """HTTP-ответ для одного запроса. self — объект запроса с path/headers/wfile."""
    path = self.path
    if path in ("/", "/index.html") or path.startswith("/?"):
        data = html_content
        ctype = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    elif path.startswith("/file/"):
        fid = path.split("/", 3)[-1].split("?")[0]
        try:
            fid = int(fid)
        except Exception:
            self.send_response(400); self.end_headers(); return
        conn = get_db()
        f = conn.execute("SELECT id, name, mime, data FROM files WHERE id=?", (fid,)).fetchone()
        conn.close()
        if not f:
            self.send_response(404); self.end_headers(); return
        self.send_response(200)
        self.send_header("Content-Type", f["mime"] or "application/octet-stream")
        self.send_header("Content-Length", str(len(f["data"])))
        self.end_headers()
        self.wfile.write(f["data"])
    elif path.startswith("/qrlib/"):
        fname = path.split("/", 3)[-1].split("?")[0]
        if fname not in ("qrcode.min.js", "jsQR.min.js"):
            self.send_response(404); self.end_headers(); return
        fp = os.path.join(APP_DIR, fname)
        if not os.path.exists(fp):
            fp = os.path.join(BASE_DIR, fname)
        if os.path.exists(fp):
            with open(fp, "rb") as f:
                data = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_response(404); self.end_headers()
    elif path.startswith("/notification."):
        fname = path.lstrip("/").split("?")[0]
        data = None
        fp = os.path.join(APP_DIR, fname)
        if os.path.exists(fp):
            with open(fp, "rb") as f:
                data = f.read()
        else:
            fp2 = os.path.join(BASE_DIR, fname)
            if os.path.exists(fp2):
                with open(fp2, "rb") as f:
                    data = f.read()
        if data is not None:
            ctype = "audio/wav" if fname.endswith(".wav") else "audio/mpeg"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_response(404); self.end_headers()
    else:
        self.send_response(404); self.end_headers()


def serve_client():
    html = read_html()
    content = html.encode("utf-8")

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            handle_http_request(self, content)

        def do_POST(self):
            # загрузка файла: multipart/form-data, поля name, mime, user_id, file
            if not self.path.startswith("/upload"):
                self.send_response(404)
                self.end_headers()
                return
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0 or length > 15 * 1024 * 1024:
                self.send_response(413)
                self.end_headers()
                return
            body = self.rfile.read(length)
            # простой разбор multipart
            ctype = self.headers.get("Content-Type", "")
            boundary = None
            for part in ctype.split(";"):
                part = part.strip()
                if part.startswith("boundary="):
                    boundary = part[len("boundary="):].strip('"')
            if not boundary:
                self.send_response(400)
                self.end_headers()
                return
            delim = ("--" + boundary).encode()
            name = ""
            mime = "application/octet-stream"
            filedata = b""
            uid = 0
            for chunk in body.split(delim):
                chunk = chunk.strip(b"\r\n")
                if not chunk or chunk == b"--":
                    continue
                try:
                    hdr, data = chunk.split(b"\r\n\r\n", 1)
                except Exception:
                    continue
                disp = ""
                for line in hdr.split(b"\r\n"):
                    ls = line.decode("latin1")
                    if ls.lower().startswith("content-disposition:"):
                        disp = ls
                def _param(s, key):
                    for tok in s.split(";"):
                        tok = tok.strip()
                        if tok.startswith(key + "="):
                            return tok[len(key) + 1:].strip('"')
                    return ""
                fname_p = _param(disp, "filename")
                if fname_p:
                    name = fname_p
                    filedata = data
                else:
                    field = _param(disp, "name")
                    if field == "mime":
                        mime = data.decode("utf-8", "replace")
                    elif field == "user_id":
                        try:
                            uid = int(data.decode())
                        except Exception:
                            uid = 0
            if not name or not filedata or uid <= 0:
                self.send_response(400)
                self.end_headers()
                return
            conn = get_db()
            cur = conn.execute(
                "INSERT INTO files(owner_id, name, mime, data, ts) VALUES(?,?,?,?,?)",
                (uid, name, mime, filedata, now_ts()),
            )
            fid = cur.lastrowid
            conn.commit()
            conn.close()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            body_out = json.dumps({"ok": True, "id": fid, "name": name, "mime": mime}).encode("utf-8")
            self.send_header("Content-Length", str(len(body_out)))
            self.end_headers()
            self.wfile.write(body_out)

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer((HOST, HTTP_PORT), H)
    srv.serve_forever()


async def ws_handler(ws):
    # первый фрейм после коннекта — пустой; пользователь авторизуется вызовом входа
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except Exception:
            continue
        t = msg.get("t")
        # активность авторизованного пользователя обновляет last_seen (онлайн)
        me_here = ws_to_user.get(ws)
        if me_here is not None and t != "ping":
            try:
                ca = get_db()
                ca.execute("UPDATE users SET last_seen=? WHERE id=?", (now_ts() + 90, me_here))
                ca.commit()
                ca.close()
            except Exception:
                pass
        # после успешного login/register привязываем сокет к user
        if t != "authorize":
            await handle(msg, ws)
        # поддержка явной авторизации: по токену (запомнить меня) или по user_id
        if t == "authorize":
            conn = get_db()
            uid = None
            u = None
            token = msg.get("token")
            if token:
                s = conn.execute(
                    "SELECT user_id FROM sessions WHERE token=? AND expires>?", (token, now_ts())
                ).fetchone()
                if s:
                    uid = s["user_id"]
                    u = conn.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
            if u is None:
                try:
                    uid2 = int(msg.get("user_id", 0))
                except Exception:
                    uid2 = 0
                u = conn.execute("SELECT * FROM users WHERE id=?", (uid2,)).fetchone()
                if u:
                    uid = uid2
            conn.close()
            if u is not None and uid is not None:
                if is_banned(uid):
                    await send(ws, {"ok": False, "t": "authorize", "error": "banned",
                                    "reason": get_ban_reason(uid)})
                    continue
                cur_conns = connections.get(uid)
                active = len(cur_conns) if cur_conns else 0
                already = cur_conns is not None and ws in cur_conns
                # поддерживается только 2 устройства: если уже есть 2 и это новое — отказ
                if active >= 2 and not already:
                    await send(ws, {"ok": False, "t": "authorize", "error": "device_limit"})
                    continue
                add_conn(uid, ws)
                conn2 = get_db()
                conn2.execute("UPDATE users SET last_seen=? WHERE id=?",
                              (now_ts() + 90, uid))
                conn2.commit()
                conn2.close()
                await send(ws, {"ok": True, "t": "authorize", "user": public_user(u)})
            else:
                await send(ws, {"ok": False, "t": "authorize", "error": "bad_user"})
            continue


def purge_inactive():
    """Удаляет аккаунты, не активные дольше 31 дня, и все их данные."""
    cutoff = now_ts() - 31 * 24 * 3600
    conn = get_db()
    rows = conn.execute("SELECT id FROM users WHERE last_seen < ?", (cutoff,)).fetchall()
    for r in rows:
        uid = r["id"]
        conn.execute("DELETE FROM users WHERE id=?", (uid,))
        conn.execute("DELETE FROM sessions WHERE user_id=?", (uid,))
        conn.execute("DELETE FROM files WHERE owner_id=?", (uid,))
        conn.execute("DELETE FROM stories WHERE user_id=?", (uid,))
        conn.execute("DELETE FROM user_relations WHERE user_id=? OR other_id=?", (uid, uid))
        conn.execute("DELETE FROM messages WHERE sender_id=?", (uid,))
        conn.execute("DELETE FROM chat_members WHERE user_id=?", (uid,))
        lone = conn.execute(
            """SELECT cm.chat_id FROM chat_members cm
               WHERE cm.chat_id IN (SELECT chat_id FROM chat_members WHERE user_id=?)
               GROUP BY cm.chat_id HAVING COUNT(*)=1""",
            (uid,),
        ).fetchall()
        for cl in lone:
            conn.execute("DELETE FROM messages WHERE chat_id=?", (cl["chat_id"],))
            conn.execute("DELETE FROM chat_members WHERE chat_id=?", (cl["chat_id"],))
            conn.execute("DELETE FROM chats WHERE id=?", (cl["chat_id"],))
    conn.commit()
    conn.close()
    if rows:
        print(f"Автоудаление: {len(rows)} неактивных аккаунтов")


async def main():
    init_db()
    purge_inactive()  # автоудаление неактивных аккаунтов (>31 дня)
    cloud = os.environ.get("CLOUD", "").lower() in ("1", "true", "yes")
    if not cloud:
        # локальный режим: HTTP на 8080 + WS на 8081
        import webbrowser
        # открываем сайт мессенджера заранее (до старта сервера), чтобы браузер
        # гарантированно открылся — сервер успеет запуститься к моменту загрузки
        try:
            webbrowser.open(f"http://localhost:{HTTP_PORT}")
        except Exception:
            pass
        threading.Thread(target=serve_client, daemon=True).start()
        try:
            async with websockets.serve(handler, HOST, WS_PORT, max_size=5 * 1024 * 1024):
                print(f"MeTOMe server:")
                print(f"  client: http://localhost:{HTTP_PORT}")
                print(f"  ws:     ws://localhost:{WS_PORT}")
                await asyncio.Future()
        except OSError as e:
            # порт уже занят (например, мессенджер уже запущен) — вместо окна
            # ошибки 10048 просто тихо завершаем второй экземпляр
            print("MeTOMe уже запущен (порт занят), второй экземпляр закрывается.")
            try:
                webbrowser.open(f"http://localhost:{HTTP_PORT}")
            except Exception:
                pass
    else:
        # облачный режим: единый порт PORT. И HTTP, и WebSocket живут на websockets;
        # файлы передаются через WebSocket (base64), обычные GET (HTML/файлы) — process_request.
        port = int(os.environ.get("PORT", "8080"))
        html = read_html().encode("utf-8")

        def http_response(path):
            # возвращает (status, headers_list, body) или None
            if path in ("/", "/index.html"):
                return (200, [("Content-Type", "text/html; charset=utf-8")], html)
            if path.startswith("/file/"):
                fid = path.split("/", 3)[-1]
                try:
                    fid = int(fid)
                except Exception:
                    return (400, [], b"")
                conn = get_db()
                f = conn.execute("SELECT mime, data FROM files WHERE id=?", (fid,)).fetchone()
                conn.close()
                if f:
                    return (200, [("Content-Type", f["mime"] or "application/octet-stream")], f["data"])
                return (404, [], b"")
            if path.startswith("/notification."):
                fname = path.lstrip("/")
                fp = os.path.join(APP_DIR, fname)
                if not os.path.exists(fp):
                    fp = os.path.join(BASE_DIR, fname)
                if os.path.exists(fp):
                    with open(fp, "rb") as f:
                        data = f.read()
                    ctype = "audio/wav" if fname.endswith(".wav") else "audio/mpeg"
                    return (200, [("Content-Type", ctype)], data)
                return (404, [], b"")
            if path.startswith("/upload"):
                # в облаке загрузка файлов идёт через WebSocket
                return (405, [], b"")
            return (404, [], b"")

        async def process_request(conn, request):
            # request — объект Request (.path/.method/.headers)
            try:
                upg = request.headers.get("Upgrade", "")
            except Exception:
                upg = ""
            if "websocket" in upg.lower():
                return None
            try:
                from websockets.http11 import Response as _Resp, Headers as _Headers
            except Exception:
                _Resp = None
            path = getattr(request, "path", "").split("?", 1)[0]
            res = http_response(path)
            if res is not None:
                status, hlist, body = res
                if _Resp is not None:
                    h = _Headers()
                    for k, v in hlist:
                        h[k] = v
                    return _Resp(status, "OK" if status == 200 else "Error", h, body)
                return (status, hlist, body)
            return None

        async def combined(ws):
            await ws_handler(ws)

        async with websockets.serve(combined, HOST, port, max_size=5 * 1024 * 1024,
                                    process_request=process_request):
            print(f"MeTOMe cloud server on :{port}")
            await asyncio.Future()


async def handler(ws):
    try:
        await ws_handler(ws)
    finally:
        admin_ws.discard(ws)
        uid = ws_to_user.get(ws)
        if uid is not None:
            remove_conn(uid, ws)
        else:
            ws_to_user.pop(ws, None)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("shutdown")