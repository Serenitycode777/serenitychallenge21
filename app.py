"""Серенити Мун – марафон: приём оплаты + табличка для Милы.

Не трогает сам кабинет участниц (это следующий этап) – только:
- приём формы Venmo/Zelle (POST /register)
- приём вебхука Stripe (POST /webhook/stripe)
- админ-табличка со списком и кнопкой "отметить оплаченным" (GET /admin)

Настройки: .env (см. .env.example). Без реальных ключей Stripe/Resend
всё работает в тестовом режиме – только без реальной отправки.
"""
import asyncio
import base64
import csv
import hashlib
import hmac
import html
import io
import json
import os
import re
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import asyncpg
from aiohttp import web, ClientSession

HERE = Path(__file__).parent
ENV = HERE / ".env"
if ENV.exists():
    for line in ENV.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())

SECRET = os.environ.get("PLATFORM_SECRET", "").encode()
HOST = os.environ.get("PLATFORM_HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", os.environ.get("PLATFORM_PORT", "8091")))  # Render задаёт PORT сам
COOKIE_SECURE = os.environ.get("COOKIE_SECURE", "0") == "1"
COOKIE = "mila_admin"
SESSION_DAYS = 14

ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")  # обычный текст, задаётся в Render → Environment

STRIPE_WEBHOOK_SECRET = os.environ.get("STRIPE_WEBHOOK_SECRET", "")
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "")  # resend.com
MAIL_FROM = os.environ.get("MAIL_FROM", "")  # напр. marathon@serenitymoonevents.com
MAIL_REPLY_TO = os.environ.get("MAIL_REPLY_TO", "")  # куда попадают ответы участниц
CHANNEL_INVITE_LINK = os.environ.get("CHANNEL_INVITE_LINK", "")  # обычная (не одноразовая) ссылка на телеграм-канал
DATABASE_URL = os.environ.get("DATABASE_URL", "")  # supabase/postgres connection string
SUPABASE_URL = os.environ.get("SUPABASE_URL", "")  # напр. https://xxxx.supabase.co
SUPABASE_ANON_KEY = os.environ.get("SUPABASE_ANON_KEY", "")  # публичный (anon/publishable) ключ – НЕ service_role

# пул подключений к базе — создаётся асинхронно при старте (см. on_startup), пока сервер
# не поднялся — DB_POOL == None
DB_POOL: asyncpg.Pool | None = None


async def init_db(app):
    global DB_POOL
    if not DATABASE_URL:
        raise SystemExit("Нет DATABASE_URL в .env – нужна строка подключения к supabase/postgres, см. .env.example")
    DB_POOL = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, statement_cache_size=0)
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS signups (
        id SERIAL PRIMARY KEY,
        name TEXT, email TEXT, email_norm TEXT, instagram TEXT, phone TEXT, comment TEXT,
        method TEXT,                 -- stripe | venmo | zelle
        amount REAL,
        status TEXT DEFAULT 'ждёт',  -- ждёт | оплачено
        invite_sent INTEGER DEFAULT 0,
        note TEXT,
        created DOUBLE PRECISION, confirmed DOUBLE PRECISION
    )""")
    await DB_POOL.execute("CREATE INDEX IF NOT EXISTS idx_email_norm ON signups(email_norm)")

    # ---- контент-админка (2026-10-16): папки/темы/материалы/эфиры/мероприятия Милы ----
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS folders (
        id TEXT PRIMARY KEY, name TEXT NOT NULL, description TEXT DEFAULT '',
        sort INTEGER DEFAULT 0, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS themes (
        id TEXT PRIMARY KEY, label TEXT NOT NULL, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS materials (
        id SERIAL PRIMARY KEY, folder_id TEXT REFERENCES folders(id) ON DELETE CASCADE,
        title TEXT NOT NULL, format TEXT, tags JSONB DEFAULT '[]',
        day INTEGER,
        url TEXT,              -- внешняя ссылка (если формат "ссылка")
        storage_key TEXT,      -- путь в supabase storage (если файл реально загружен)
        calendar_event_id INTEGER, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS calendar_events (
        id SERIAL PRIMARY KEY, date DATE NOT NULL, title TEXT NOT NULL,
        type TEXT, time TEXT, link TEXT, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS mila_events (
        id SERIAL PRIMARY KEY, title TEXT NOT NULL, date_place TEXT NOT NULL,
        link TEXT, color TEXT DEFAULT 'lav', created DOUBLE PRECISION
    )""")

    # ---- кабинет участниц (2026-10-19): профиль / выбранные привычки / ежедневные отметки.
    # id профиля = id из Supabase Auth (auth.users.id, uuid) — заполняется при реальной
    # регистрации, когда подключим supabase auth (ещё не подключено на момент создания).
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS profiles (
        id UUID PRIMARY KEY, email TEXT UNIQUE NOT NULL, email_norm TEXT NOT NULL,
        name TEXT DEFAULT '', age INTEGER, city TEXT DEFAULT '', bio TEXT DEFAULT '',
        photo_url TEXT, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("CREATE INDEX IF NOT EXISTS idx_profiles_email_norm ON profiles(email_norm)")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS habit_selections (
        id SERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
        name TEXT NOT NULL, config JSONB DEFAULT '{}', sort INTEGER DEFAULT 0, created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("CREATE INDEX IF NOT EXISTS idx_habit_sel_user ON habit_selections(user_id)")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS daily_logs (
        id SERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
        log_date DATE NOT NULL, habits_done JSONB DEFAULT '[]',
        closed BOOLEAN DEFAULT FALSE, closed_at DOUBLE PRECISION,
        UNIQUE(user_id, log_date)
    )""")
    await DB_POOL.execute("CREATE INDEX IF NOT EXISTS idx_daily_logs_user ON daily_logs(user_id)")
    await DB_POOL.execute("ALTER TABLE daily_logs ADD COLUMN IF NOT EXISTS habits_meta JSONB")
    # ---- письма: тексты автоматических писем (правятся в админке) и запланированные рассылки ----
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS email_templates (
        key TEXT PRIMARY KEY, subject TEXT NOT NULL, body TEXT NOT NULL, updated DOUBLE PRECISION
    )""")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS scheduled_emails (
        id SERIAL PRIMARY KEY, subject TEXT NOT NULL, body TEXT NOT NULL,
        send_at DOUBLE PRECISION NOT NULL, audience TEXT NOT NULL DEFAULT 'paid',
        status TEXT NOT NULL DEFAULT 'scheduled', sent_count INTEGER DEFAULT 0, failed_count INTEGER DEFAULT 0,
        total_count INTEGER DEFAULT 0, sent_at DOUBLE PRECISION, created DOUBLE PRECISION, error TEXT
    )""")
    await DB_POOL.execute("ALTER TABLE scheduled_emails ADD COLUMN IF NOT EXISTS recipients TEXT")
    # фактический список получательниц отправленного письма: [{name, email, ok}]
    await DB_POOL.execute("ALTER TABLE scheduled_emails ADD COLUMN IF NOT EXISTS sent_to TEXT")
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS day_notes (
        id SERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
        note_date DATE NOT NULL, text TEXT NOT NULL DEFAULT '', updated DOUBLE PRECISION,
        UNIQUE(user_id, note_date)
    )""")

    # ---- заявки с сайта клуба serenitymoonevents.com (вкладка «CRM main» в админке) ----
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS club_signups (
        id SERIAL PRIMARY KEY, name TEXT, email TEXT, email_norm TEXT, phone TEXT,
        program TEXT, message TEXT, note TEXT DEFAULT '', done BOOLEAN DEFAULT FALSE,
        created DOUBLE PRECISION
    )""")
    await DB_POOL.execute("ALTER TABLE club_signups ADD COLUMN IF NOT EXISTS fm_news BOOLEAN DEFAULT FALSE")

    # ---- глобальные настройки платформы (ключ-значение) — напр. "cabinet_opens_at" (unix-время,
    # разовое открытие доступа всем оплатившим разом, см. 2026-10-13 решение в памяти проекта) ----
    await DB_POOL.execute("""CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY, value TEXT
    )""")
    # поля для карточки автора (topics/photo) — добавлены позже исходной таблицы folders
    await DB_POOL.execute("ALTER TABLE folders ADD COLUMN IF NOT EXISTS topics TEXT DEFAULT ''")
    await DB_POOL.execute("ALTER TABLE materials ADD COLUMN IF NOT EXISTS close_day INTEGER")
    await DB_POOL.execute("ALTER TABLE calendar_events ADD COLUMN IF NOT EXISTS record_link TEXT")
    await DB_POOL.execute("ALTER TABLE calendar_events ADD COLUMN IF NOT EXISTS record_pass TEXT")
    await DB_POOL.execute("ALTER TABLE materials ADD COLUMN IF NOT EXISTS lang TEXT DEFAULT ''")
    await DB_POOL.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS free BOOLEAN DEFAULT FALSE")
    # галочка «Emails» в CRM – отдельная аудитория для запланированных писем
    await DB_POOL.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS emails BOOLEAN DEFAULT FALSE")
    await DB_POOL.execute("ALTER TABLE profiles ADD COLUMN IF NOT EXISTS last_seen DOUBLE PRECISION")
    # галочка «News» во вкладке «Участницы» – кому слать запланированные письма-новости
    await DB_POOL.execute("ALTER TABLE profiles ADD COLUMN IF NOT EXISTS news BOOLEAN DEFAULT FALSE")
    await DB_POOL.execute("ALTER TABLE folders ADD COLUMN IF NOT EXISTS photo_url TEXT")
    await DB_POOL.execute("ALTER TABLE folders ADD COLUMN IF NOT EXISTS dot_color TEXT DEFAULT ''")
    # описание мероприятия Милы — добавлено позже исходной таблицы mila_events
    await DB_POOL.execute("ALTER TABLE mila_events ADD COLUMN IF NOT EXISTS description TEXT DEFAULT ''")
    # фото + раздельные дата/место (вместо единой строки date_place) — добавлено позже
    await DB_POOL.execute("ALTER TABLE mila_events ADD COLUMN IF NOT EXISTS photo_url TEXT")
    await DB_POOL.execute("ALTER TABLE mila_events ADD COLUMN IF NOT EXISTS date_label TEXT DEFAULT ''")
    await DB_POOL.execute("ALTER TABLE mila_events ADD COLUMN IF NOT EXISTS place_label TEXT DEFAULT ''")
    await backfill_sent_to()



async def close_db(app):
    if DB_POOL:
        await DB_POOL.close()


def normalize_email(e: str) -> str:
    return (e or "").strip().lower()


# ---------- материалы ----------
MARATHON_START_DEFAULT = "2026-10-19"  # используется, пока в settings нет значения "marathon_start" (задаётся в админке)
MARATHON_TZ = "America/New_York"
INTRO_FOLDER_ID = "662d1a2b85"  # папка "До начала марафона" — обычная папка материалов, жёстко привязана к карточке


async def get_marathon_start() -> str:
    return await get_setting("marathon_start", MARATHON_START_DEFAULT)


def _jsonb(v):
    """asyncpg по умолчанию отдаёт jsonb как голую строку, не питоновский объект."""
    if isinstance(v, str):
        try:
            return json.loads(v)
        except (TypeError, ValueError):
            return v
    return v


async def load_materials_from_db() -> dict:
    folders = await DB_POOL.fetch("SELECT * FROM folders ORDER BY sort, name")
    materials = await DB_POOL.fetch("SELECT * FROM materials ORDER BY day NULLS FIRST, id")
    authors = {
        f["id"]: {"name": f["name"], "topics": f["topics"] or "", "desc": f["description"] or "",
                   "photo": f["photo_url"], "color": f["dot_color"] or ""}
        for f in folders
    }
    mats = [
        {"id": str(m["id"]), "author": m["folder_id"], "title": m["title"],
         "type": m["format"] or "link", "tags": _jsonb(m["tags"]) or [], "day": m["day"],
         "close_day": m["close_day"] if "close_day" in m.keys() else None,
         "lang": (m["lang"] or "") if "lang" in m.keys() else "", "url": m["url"] or "#",
         "created": m["created"]}
        for m in materials
    ]
    return {"marathon_start": await get_marathon_start(), "timezone": MARATHON_TZ, "authors": authors, "materials": mats}


def marathon_day_today(marathon_start: str, tz_name: str) -> int:
    """День марафона "сегодня" (1 = старт). Может быть <1 (до старта) или >21
    (после финиша) – страница сама решает, что в этом случае показать."""
    start = date.fromisoformat(marathon_start)
    now = datetime.now(ZoneInfo(tz_name)).date()
    return (now - start).days + 1



# ---------- почта (не падает без ключей — просто логирует) ----------
QR_PATHS = {"venmo": HERE / "qr-venmo.jpg", "zelle": HERE / "qr-zelle.jpg"}


SYSTEM_EMAILS = {
    "qr": {
        "title": "QR-код для оплаты (Venmo / Zelle)",
        "when": "сразу после заявки на сайте, если выбрана оплата Venmo или Zelle (QR-код прикладывается автоматически)",
        "placeholders": "{имя}, {способ}",
        "subject": "Serenity Moon – QR-код для оплаты ({способ})",
        "body": ("Привет, {имя}! \n\n"
                 "Спасибо за заявку на марафон «Начни сегодня» 💗 \n\n"
                 "Высылаю код оплаты через {способ}. QR-код во вложении. \n"
                 "После оплаты пришли, пожалуйста, чек в личные сообщения Миле @milaserenity в Телеграм.\n\n"
                 "До скорой встречи! ✨\n"
                 "Мила и команда Serenity Moon"),
    },
    "access": {
        "title": "Доступ к марафону",
        "when": "сразу после подтверждения оплаты: Stripe – автоматически, Venmo/Zelle – когда нажимаешь «Отметить оплаченным» в CRM",
        "placeholders": "{имя}, {ссылка} – ссылка на Telegram-канал",
        "subject": "Serenity Moon – доступ к марафону",
        "body": ("Привет, {имя}! \n\n"
                 "Как здорово, что ты решила присоединиться к нашему 21-дневному марафону «Начни сегодня»!\n\n"
                 "🟣 Вход в наш закрытый Telegram-канал, где будет проходить марафон по ссылке:\n\n"
                 "{ссылка}\n\n"
                 "🌿 Что дальше?\n\n"
                 "Наш марафон стартует 9 ноября!\n\n"
                 "1 ноября ты получишь на эту же почту ссылку для доступа к онлайн-платформе со всеми материалами и практиками. "
                 "Ссылка также будет опубликована в нашем Telegram-канале.\n\n"
                 "Очень рада, что ты с нами! 💗\n\n"
                 "До скорой встречи!\n"
                 "Мила и команда Serenity Moon"),
    },
}

EMAIL_AUDIENCES = {
    "paid": "оплатившие",
    "waiting": "ждут оплату",
    "all": "все из CRM",
    "free": "Free",
    "news": "News (галочка в «Участницах»)",
    "news1": "news1 (галочка в CRM main)",
    "emails": "Emails (галочка в CRM)",
    "fm_news": "FMnews (галочка в Full moon)",
    "fm_all": "все заявки Full moon",
    "fm_crm": "news1 из CRM main",
    "fm_emails": "Emails из CRM",
}
EMAIL_PICK_AUDIENCES = ("free", "news", "news1", "emails", "fm_news", "fm_all", "fm_crm", "fm_emails")


async def get_email_template(key: str):
    d = SYSTEM_EMAILS[key]
    row = None
    try:
        row = await DB_POOL.fetchrow("SELECT subject, body FROM email_templates WHERE key=$1", key)
    except Exception:
        row = None
    if row:
        return row["subject"], row["body"]
    return d["subject"], d["body"]


def fill_email(text: str, values: dict) -> str:
    for k, v in values.items():
        text = text.replace("{" + k + "}", v or "")
    return text


async def resend_send(to_email: str, subject: str, body: str, attachments=None):
    """Отправка одного письма через Resend. Возвращает (ok, текст ошибки)."""
    if not (RESEND_API_KEY and MAIL_FROM):
        print(f"[DEV] письмо для {to_email} не отправлено (нет RESEND_API_KEY/MAIL_FROM): {subject}")
        return False, "no_mail_config"
    payload = {"from": MAIL_FROM, "to": [to_email], "subject": subject, "text": body}
    if attachments:
        payload["attachments"] = attachments
    if MAIL_REPLY_TO:
        payload["reply_to"] = MAIL_REPLY_TO
    try:
        async with ClientSession() as s:
            async with s.post(
                "https://api.resend.com/emails",
                headers={"Content-Type": "application/json", "Authorization": f"Bearer {RESEND_API_KEY}"},
                data=json.dumps(payload),
            ) as resp:
                if resp.status >= 300:
                    data = await resp.text()
                    print(f"[ПРЕДУПРЕЖДЕНИЕ] письмо не ушло ({resp.status}): {data}")
                    return False, f"{resp.status}: {data[:200]}"
    except Exception as e:
        return False, str(e)[:200]
    return True, ""


async def send_payment_qr_email(to_email: str, name: str, method: str):
    """Дублирует QR-код на почту сразу после заявки (venmo/zelle) – на случай если
    человек закроет страницу до оплаты и потеряет код."""
    method_title = "Venmo" if method == "venmo" else "Zelle"
    subject, body = await get_email_template("qr")
    values = {"имя": name if name else "дорогая участница", "способ": method_title}
    attachments = []
    qr_path = QR_PATHS.get(method)
    if qr_path and qr_path.exists():
        attachments.append({
            "filename": f"{method}-qr.jpg",
            "content": base64.b64encode(qr_path.read_bytes()).decode(),
        })
    await resend_send(to_email, fill_email(subject, values), fill_email(body, values), attachments)


async def send_access_email(to_email: str, name: str):
    invite = CHANNEL_INVITE_LINK or "[DEV] ссылка появится, как только настроим CHANNEL_INVITE_LINK"
    subject, body = await get_email_template("access")
    values = {"имя": name if name else "дорогая участница", "ссылка": invite}
    await resend_send(to_email, fill_email(subject, values), fill_email(body, values))


async def _chosen_rows(recipients):
    """Получательницы, выбранные в письме при сохранении – независимо от того, как галочки
    Free/News/Emails поменяют потом (их можно перенастраивать под следующее письмо)."""
    chosen = []
    for e in recipients:
        n = normalize_email(e)
        if n and n not in chosen:
            chosen.append(n)
    names = {}
    for r in await DB_POOL.fetch("SELECT email_norm, name FROM signups WHERE email_norm = ANY($1::text[]) ORDER BY id", chosen):
        if r["name"]:
            names[r["email_norm"]] = r["name"]
    for r in await DB_POOL.fetch("SELECT email_norm, name FROM profiles WHERE email_norm = ANY($1::text[])", chosen):
        if r["name"] and r["email_norm"] not in names:
            names[r["email_norm"]] = r["name"]
    for r in await DB_POOL.fetch("SELECT email_norm, name FROM club_signups WHERE email_norm = ANY($1::text[]) ORDER BY id", chosen):
        if r["name"] and r["email_norm"] not in names:
            names[r["email_norm"]] = r["name"]
    return [{"name": names.get(n, ""), "email": n} for n in chosen]


async def _email_audience_rows(audience: str, recipients=None):
    if audience in EMAIL_PICK_AUDIENCES and recipients is not None:
        return await _chosen_rows(recipients)
    if audience in ("fm_news", "fm_all"):
        q = ("SELECT DISTINCT ON (email_norm) name, email FROM club_signups "
             "WHERE COALESCE(email,'') <> '' AND program ~* '(олнолуни|full\\s*moon)' ")
        if audience == "fm_news":
            q += "AND fm_news=TRUE "
        return await DB_POOL.fetch(q + "ORDER BY email_norm, id DESC")
    if audience == "fm_crm":  # те же галочки news1 в CRM main – письмо из папки Full moon
        audience = "news1"
    if audience == "fm_emails":  # те же галочки Emails в CRM – письмо из папки Full moon
        audience = "emails"
    if audience == "news":
        rows = await DB_POOL.fetch(
            "SELECT DISTINCT ON (email_norm) name, email FROM profiles "
            "WHERE news=TRUE AND COALESCE(email,'') <> '' ORDER BY email_norm, created DESC")
        if recipients is not None:
            chosen = {normalize_email(e) for e in recipients}
            rows = [r for r in rows if normalize_email(r["email"]) in chosen]
        return rows
    if audience == "news1":
        rows = await DB_POOL.fetch(
            "SELECT DISTINCT ON (email_norm) name, email FROM club_signups "
            "WHERE done=TRUE AND COALESCE(email,'') <> '' ORDER BY email_norm, id DESC")
        if recipients is not None:
            chosen = {normalize_email(e) for e in recipients}
            rows = [r for r in rows if normalize_email(r["email"]) in chosen]
        return rows
    base = "SELECT DISTINCT ON (email_norm) name, email FROM signups WHERE COALESCE(email,'') <> '' "
    if audience in ("free", "emails"):
        rows = await DB_POOL.fetch(base + f"AND {audience}=TRUE ORDER BY email_norm, id DESC")
        if recipients is not None:
            chosen = {normalize_email(e) for e in recipients}
            rows = [r for r in rows if normalize_email(r["email"]) in chosen]
        return rows
    if audience == "paid":
        q = base + "AND status='оплачено' ORDER BY email_norm, id DESC"
    elif audience == "waiting":
        q = base + ("AND email_norm NOT IN (SELECT email_norm FROM signups WHERE status='оплачено' AND email_norm IS NOT NULL) "
                    "ORDER BY email_norm, id DESC")
    else:
        q = base + "ORDER BY email_norm, id DESC"
    return await DB_POOL.fetch(q)


async def backfill_sent_to():
    """Для писем, отправленных до появления sent_to, восстанавливаем список: выбранные вручную
    получательницы, иначе – аудитория на момент отправки (кто был в базе к тому времени)."""
    rows = await DB_POOL.fetch("SELECT * FROM scheduled_emails WHERE status='sent' AND sent_to IS NULL")
    for row in rows:
        try:
            chosen = json.loads(row["recipients"]) if row["recipients"] else None
        except Exception:
            chosen = None
        cutoff = row["sent_at"] or row["send_at"] or time.time()
        if chosen is not None:
            people = await _chosen_rows(chosen)
        elif row["audience"] == "news":
            people = await DB_POOL.fetch(
                "SELECT DISTINCT ON (email_norm) name, email FROM profiles WHERE news=TRUE AND COALESCE(email,'')<>'' "
                "AND created <= $1 ORDER BY email_norm, created DESC", cutoff)
        else:
            base = "SELECT DISTINCT ON (email_norm) name, email FROM signups WHERE COALESCE(email,'')<>'' AND created <= $1 "
            aud = row["audience"]
            if aud in ("free", "emails"):
                q = base + f"AND {aud}=TRUE "
            elif aud == "paid":
                q = base + "AND status='оплачено' "
            elif aud == "waiting":
                q = base + ("AND email_norm NOT IN (SELECT email_norm FROM signups WHERE status='оплачено' "
                            "AND email_norm IS NOT NULL AND created <= $1) ")
            else:
                q = base
            people = await DB_POOL.fetch(q + "ORDER BY email_norm, id DESC", cutoff)
        sent_to = [{"name": (p["name"] or ""), "email": p["email"], "ok": True} for p in people]
        await DB_POOL.execute("UPDATE scheduled_emails SET sent_to=$2 WHERE id=$1",
                              row["id"], json.dumps(sent_to, ensure_ascii=False))


async def process_due_emails():
    rows = await DB_POOL.fetch(
        "UPDATE scheduled_emails SET status='sending' WHERE id IN "
        "(SELECT id FROM scheduled_emails WHERE status='scheduled' AND send_at <= $1) RETURNING *",
        time.time(),
    )
    for row in rows:
        try:
            chosen = json.loads(row["recipients"]) if row["recipients"] else None
        except Exception:
            chosen = None
        recipients = await _email_audience_rows(row["audience"], chosen)
        ok_n, fail_n, last_err = 0, 0, ""
        sent_to = []
        await DB_POOL.execute("UPDATE scheduled_emails SET total_count=$2 WHERE id=$1", row["id"], len(recipients))
        for r in recipients:
            values = {"имя": (r["name"] or "").strip() or "дорогая участница", "ссылка": CHANNEL_INVITE_LINK or ""}
            ok, err = await resend_send(r["email"], fill_email(row["subject"], values), fill_email(row["body"], values))
            if ok:
                ok_n += 1
            else:
                fail_n += 1
                last_err = err
            sent_to.append({"name": (r["name"] or ""), "email": r["email"], "ok": bool(ok)})
            await asyncio.sleep(0.6)  # лимит Resend – не больше 2 писем в секунду
        await DB_POOL.execute(
            "UPDATE scheduled_emails SET status=$2, sent_count=$3, failed_count=$4, sent_at=$5, error=$6, sent_to=$7 WHERE id=$1",
            row["id"], "sent" if ok_n or not fail_n else "failed", ok_n, fail_n, time.time(), last_err or None,
            json.dumps(sent_to, ensure_ascii=False),
        )


async def email_scheduler_loop():
    while True:
        try:
            await process_due_emails()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[ПРЕДУПРЕЖДЕНИЕ] рассылка: {e}")
        await asyncio.sleep(60)


async def start_email_scheduler(app):
    app["email_task"] = asyncio.create_task(email_scheduler_loop())


async def stop_email_scheduler(app):
    t = app.get("email_task")
    if t:
        t.cancel()


# ---------- сессия админа ----------
def sign(payload: str) -> str:
    sig = hmac.new(SECRET, payload.encode(), hashlib.sha256).hexdigest()[:32]
    return base64.urlsafe_b64encode(f"{payload}.{sig}".encode()).decode()


def check_session(token: str) -> bool:
    try:
        payload, sig = base64.urlsafe_b64decode(token.encode()).decode().rsplit(".", 1)
        good = hmac.new(SECRET, payload.encode(), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, good):
            return False
        issued = float(payload.split(":")[1])
        return time.time() - issued <= SESSION_DAYS * 86400
    except Exception:
        return False


def authed(request) -> bool:
    return check_session(request.cookies.get(COOKIE, ""))


FAILS = {}
MAX_FAILS, WINDOW = 8, 600


def too_many(ip) -> bool:
    now = time.time()
    FAILS[ip] = [t for t in FAILS.get(ip, []) if now - t < WINDOW]
    return len(FAILS[ip]) >= MAX_FAILS


E = html.escape
HEADERS = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Frame-Options": "DENY",
}


def html_response(text, status=200):
    return web.Response(text=text, status=status, content_type="text/html", headers=HEADERS)


# ---------- страницы ----------
def login_page(error: str = "") -> str:
    err = f'<p style="color:#A9752E;font-size:14px;">{E(error)}</p>' if error else ""
    return f"""<!doctype html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex, nofollow">
<title>Вход – заявки марафона</title>
<style>
body{{margin:0;font-family:Inter,system-ui,sans-serif;background:#F7F4F1;color:#352F3D;
display:flex;align-items:center;justify-content:center;min-height:100vh}}
.card{{background:#fff;border:1px solid #E7E1DC;border-radius:16px;padding:32px;width:280px}}
input{{width:100%;box-sizing:border-box;padding:10px 12px;border:1px solid #E7E1DC;border-radius:8px;
font-size:15px;margin-top:6px}}
button{{margin-top:16px;width:100%;background:#7C6A9C;color:#fff;border:none;border-radius:8px;
padding:11px;font-size:14px;cursor:pointer}}
</style></head><body>
<div class="card">
<h2 style="margin:0 0 4px;font-size:18px;">Заявки марафона</h2>
<p style="margin:0;font-size:13px;color:#8A8390;">только для Милы и Ники</p>
<form method="post" action="/admin/login">
<label style="font-size:13px;">Пароль</label>
<input type="password" name="password" required autofocus>
{err}
<button type="submit">Войти</button>
</form>
</div></body></html>"""


# Админка — одна статичная страница, отдаётся этим же сервером под cookie-сессией /admin;
# все данные (CRM, материалы, календарь, мероприятия, письма, настройки) — через /api/admin/*.
CABINET_APP_HTML = """<!doctype html><html lang="ru"><head><meta charset=utf8><meta name=viewport content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">
<title>Serenity Moon</title><script>
(function(){
var L=/^\\/eng(\\/|$)/.test(location.pathname)?'en':'ru'; try{localStorage.setItem('sm_lang',L)}catch(e){}
window.SM_LANG=L;
var D={"Смотреть запись": "Watch recording", "Скоро будет…": "Coming soon…", "эфир прошёл · запись готова": "session ended · recording ready", "эфир прошёл · запись скоро": "session ended · recording soon", "Запись этого эфира появится здесь совсем скоро – загляни чуть позже 💛": "The recording of this session will appear here very soon – check back a little later 💛", "Telegram Канал": "Telegram Channel", "неделя 4 · бонусная": "week 4 · bonus", "из 28": "of 28", "28-дневный марафон": "28-day marathon", "+1 за день со 100% привычек · максимум 28": "+1 for a day with 100% of habits · max 28", "Мастермайнд": "Mastermind", "\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c \u0432 \u0444\u043e\u0442\u043e": "Save to Photos", "\u041a\u0430\u0440\u0442\u043e\u0447\u043a\u0430 \u0441\u043e\u0445\u0440\u0430\u043d\u0435\u043d\u0430": "Card saved", "\u041d\u0430 iPhone \u0432\u044b\u0431\u0435\u0440\u0438 \u00ab\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c \u0438\u0437\u043e\u0431\u0440\u0430\u0436\u0435\u043d\u0438\u0435\u00bb \u2013 \u043a\u0430\u0440\u0442\u043e\u0447\u043a\u0430 \u043f\u043e\u043f\u0430\u0434\u0451\u0442 \u0432 \u0424\u043e\u0442\u043e": "On iPhone choose \u201cSave Image\u201d \u2013 the card goes to Photos", "\u041a\u0430\u0440\u0442\u0438\u043d\u043a\u0430 \u0441\u043a\u043e\u043f\u0438\u0440\u043e\u0432\u0430\u043d\u0430 \u2013 \u0432\u0441\u0442\u0430\u0432\u044c \u0435\u0451 \u0432 \u0447\u0430\u0442": "Image copied \u2013 paste it in the chat", "\u041a\u0430\u0440\u0442\u0438\u043d\u043a\u0430 \u0441\u043e\u0445\u0440\u0430\u043d\u0435\u043d\u0430 \u2013 \u043f\u0440\u0438\u043a\u0440\u0435\u043f\u0438 \u0435\u0451 \u0432 \u0447\u0430\u0442\u0435": "Image saved \u2013 attach it in the chat", "Личный кабинет участницы марафона «Начни сегодня!»": "Participant account for the “Start Today!” marathon", "Вход в кабинет": "Sign in", "Марафон «Начни сегодня!» · Serenity Moon": "“Start Today!” Marathon · Serenity Moon", "Введите email": "Enter email", "Пароль": "Password", "Введите пароль": "Enter password", "показать пароль": "show password", "Повтори пароль": "Repeat password", "Забыла пароль?": "Forgot password?", "Войти": "Sign in", "Первый раз?": "First time here?", "Зарегистрироваться": "Sign up", "Восстановление пароля": "Password recovery", "Пришлём ссылку на email, по ней можно будет задать новый пароль": "We’ll email you a link to set a new password", "Отправить ссылку": "Send link", "← назад ко входу": "← back to sign in", "Новый пароль": "New password", "Придумай новый пароль для входа в кабинет": "Create a new password for your account", "Сохранить и войти": "Save and sign in", "Загружаем кабинет…": "Loading your account…", "Сегодня": "Today", "Прогресс": "Progress", "Материалы": "Materials", "Расписание": "Schedule", "Профиль": "Profile", "Мой прогресс": "My progress", "Марафон «Начни сегодня!»": "“Start Today!” Marathon", "День": "Day", "из 21": "of 21", "как начисляются бриллианты": "how diamonds are earned", "Кристаллы": "Crystals", "Дней до финала": "Days to finish", "Твой путь — 21 день": "Your path — 21 days", "что значит цвет": "what the colors mean", "неделя 1": "week 1", "неделя 2": "week 2", "неделя 3": "week 3", "Ближайшие достижения": "Upcoming achievements", "как открываются звёзды и галочки за мастермайнд": "how stars and mastermind checkmarks unlock", "Кодовое слово": "Code word", "Мои привычки": "My habits", "Выбрано 5 привычек": "5 habits selected", "Продолжить": "Continue", "По привычкам": "By habit", "Раньше тоже делала": "Did this before too", "Канал": "Channel", "Чат": "Chat", "Изменить": "Edit", "из": "of", "выполнено": "done", "Время для себя любимой": "Time just for you", "Без учёта сна": "Sleep not included", "всего мин": "total min", "вечер – хорошее время заглянуть к себе": "evening is a good time to check in with yourself", "Поделиться": "Share", "Избранные материалы": "Favorite materials", "Смотреть": "View", "Поиск материалов": "Search materials", "Фильтры материалов": "Material filters", "Формат": "Format", "Любой": "Any", "Видео": "Video", "Аудио": "Audio", "Категория": "Category", "Любая": "Any", "Сбросить": "Reset", "Применить": "Apply", "по папке": "by folder", "До начала марафона": "Before the marathon starts", "Важная информация, как получить максимальную пользу от материалов": "Important info on how to get the most out of the materials", "предыдущий месяц": "previous month", "следующий месяц": "next month", "Пн": "Mo", "Вт": "Tu", "Ср": "We", "Чт": "Th", "Пт": "Fr", "Сб": "Sa", "Вс": "Su", "мероприятия": "events", "Выйти из кабинета": "Sign out", "назад": "back", "день": "day", "завершён": "complete", "Ты держишь ритм ✨": "You’re keeping the rhythm ✨", "привычек выполнено сегодня": "habits done today", "«Маленькие шаги каждый день создают большие результаты»": "“Small steps every day create big results”", "Ура! 🎉 Ты это сделала!": "Yay! 🎉 You did it!", "неделя 1 пройдена": "week 1 complete", "Поздравляю, ты прошла неделю марафона – и за это получаешь звезду": "Congratulations, you’ve completed the first week of the marathon – and you earn a star", "Забрать звезду": "Claim your star", "редактировать привычку": "edit habit", "название привычки...": "habit name...", "дни недели": "days of the week", "Все дни выбраны по умолчанию. Нажми на день, чтобы исключить его из расписания привычки.": "All days are selected by default. Tap a day to remove it from this habit’s schedule.", "пн": "mo", "вт": "tu", "ср": "we", "чт": "th", "пт": "fr", "сб": "sa", "вс": "su", "сколько минут занимает": "how many minutes it takes", "мин.": "min.", "учитывать количество": "track a quantity", "число за день – стаканы, км, шаги...": "amount per day – glasses, km, steps...", "количество": "amount", "Уже выбрано максимум 5 привычек – сначала убери одну": "You’ve already chosen the maximum of 5 habits – remove one first", "сохранить": "save", "удалить": "delete", "Тело": "Body", "Каждую ночь": "Every night", "7-8 час.": "7-8 hrs", "Ложитесь спать до 10-11 вечера. Это поможет вам лучше спать и повысить уровень энергии по утрам. Поддержание постоянного циркадного ритма чрезвычайно полезно для здоровья.": "Go to bed by 10-11 pm. It will help you sleep better and feel more energetic in the morning. Keeping a steady circadian rhythm is extremely good for your health.", "Во сне тело восстанавливается, а мозг закрепляет всё, что ты узнала и прожила за день – без этого остальные привычки держатся хуже.": "During sleep the body recovers and the brain consolidates everything you learned and lived through during the day – without it, other habits are harder to keep.", "Стакан тёплой воды": "A glass of warm water", "Утро": "Morning", "1 мин.": "1 min", "Натощак выпивайте 1 стакан тёплой воды (можно с лимоном). Запускает организм и помогает ему проснуться.": "Drink 1 glass of warm water on an empty stomach (lemon is optional). It switches the body on and helps it wake up.", "После ночи организм немного обезвожен – вода мягко запускает обмен веществ и пищеварение.": "After the night the body is slightly dehydrated – water gently starts metabolism and digestion.", "100 прыжков на месте": "100 jumps in place", "2 мин.": "2 min", "Опускайтесь на полную стопу. Отличный вариант запуска организма по утрам.": "Land on your whole foot. A great way to start the body in the morning.", "Короткая физическая встряска утром усиливает кровообращение и помогает проснуться без кофеина.": "A short physical shake-up in the morning boosts circulation and helps you wake up without caffeine.", "Пить 1,5-2 литра воды": "Drink 1.5-2 liters of water", "В течение дня": "Throughout the day", "1,5-2 л.": "1.5-2 L", "Пей воду маленькими порциями на протяжении дня, не дожидаясь жажды. Поддерживает энергию, кожу и работу всех систем организма.": "Drink water in small portions throughout the day, without waiting until you’re thirsty. Supports energy, skin and every system in the body.", "Даже лёгкое обезвоживание снижает концентрацию и энергию – регулярная вода держит тело в тонусе весь день.": "Even mild dehydration lowers focus and energy – drinking water regularly keeps the body in tone all day.", "Контрастный/холодный душ": "Contrast/cold shower", "5 мин.": "5 min", "Принятие холодного душа укрепляет иммунитет, стимулирует кровообращение, повышает энергию и настроение, снимает воспаления.": "A cold shower strengthens immunity, stimulates circulation, lifts energy and mood, and reduces inflammation.", "Резкая смена температуры тренирует сосуды и нервную систему – со временем это ощущается как прилив бодрости.": "A sharp temperature change trains blood vessels and the nervous system – over time it feels like a rush of energy.", "Массаж щёткой": "Dry brushing", "Ежедневно": "Daily", "3-5 мин.": "3-5 min", "Не менее 1 раза, лучше 2 раза утром и вечером. Улучшает лимфоток и кровообращение в тканях.": "At least once, ideally twice – morning and evening. Improves lymph flow and circulation in the tissues.", "Лимфоток не имеет собственного «насоса» и двигается только за счёт движения – сухой массаж стимулирует его механически.": "Lymph has no “pump” of its own and only moves with movement – dry brushing stimulates it mechanically.", "10 000 шагов в день": "10,000 steps a day", "Помогает укрепить мышечный каркас, поддерживать вес и улучшает снабжение тканей кислородом.": "Helps strengthen your muscles, maintain your weight and improves oxygen supply to the tissues.", "Регулярная ходьба – один из самых простых способов поддерживать сердце и обмен веществ без нагрузки на суставы.": "Regular walking is one of the simplest ways to support your heart and metabolism without stressing your joints.", "Регулярные тренировки": "Regular workouts", "2-3 раза в неделю": "2-3 times a week", "20-40 мин.": "20-40 min", "Укрепляют сердце и лёгкие, повышают выносливость и физическую силу, поддерживают здоровый вес и способствуют психологическому благополучию.": "Strengthen the heart and lungs, build endurance and strength, support a healthy weight and contribute to psychological well-being.", "Физическая нагрузка не только укрепляет тело, но и снижает уровень стресса через выброс эндорфинов.": "Exercise not only strengthens the body but also lowers stress by releasing endorphins.", "Опускание на пятки": "Heel drops", "Любое время дня": "Any time of day", "2-3 мин.": "2-3 min", "Приподняться на 2-3 см и резко опускаться на пятки. Выполняется в быстром темпе.": "Rise 2-3 cm onto your toes and drop sharply onto your heels. Done at a quick pace.", "Короткая вибрация через пятки мягко стимулирует кровообращение и лимфоток, не отнимая много времени.": "A short vibration through the heels gently stimulates circulation and lymph flow without taking much time.", "Простукивание тимуса": "Thymus tapping", "Тимус играет ключевую роль в развитии и функционировании иммунных клеток. Регулярное простукивание улучшает кровообращение и лимфообращение, а также стимулирует его функции.": "The thymus plays a key role in the development and function of immune cells. Regular tapping improves blood and lymph circulation and also stimulates its function.", "Простой телесный ритуал, который помогает поддерживать иммунитет без дополнительных затрат времени.": "A simple body ritual that helps support immunity without taking extra time.", "Тряска ног и рук лёжа на спине": "Shaking arms and legs lying on your back", "Помогает улучшить кровообращение, стимулирует лимфатическую систему, способствует снятию напряжения и стресса, повышает энергию и снимает усталость.": "Helps improve circulation, stimulates the lymphatic system, releases tension and stress, boosts energy and relieves fatigue.", "Мягкая встряска телу помогает «сбросить» напряжение, накопленное за день, без нагрузки на суставы.": "A gentle shake helps the body “drop” the tension built up during the day, without stressing the joints.", "Растирание ушей": "Ear rubbing", "Регулярно": "Regularly", "1-2 мин.": "1-2 min", "Массаж ушной раковины, где находятся акупунктурные точки. Снимает напряжение, улучшает кровообращение, снижает стресс и головную боль.": "Massage of the ear, where acupuncture points are located. Relieves tension, improves circulation, reduces stress and headaches.", "На ушах сосредоточено много акупунктурных точек – короткий массаж быстро снимает напряжение.": "The ears hold many acupuncture points – a short massage quickly relieves tension.", "Стояние на аппликаторе (Кузнецова/Ляпко/Садху)": "Standing on an acupressure mat (Kuznetsov/Lyapko/Sadhu)", "2-10 мин.": "2-10 min", "Статичный массаж ступней способствует улучшению кровообращения, снятию напряжения и боли, стимуляции эндорфинов и повышению энергии.": "Static foot massage improves circulation, relieves tension and pain, stimulates endorphins and boosts energy.", "Воздействие на точки стоп с утра бодрит не хуже чашки кофе, без нагрузки на нервную систему.": "Stimulating the points on your feet in the morning energizes you as well as a cup of coffee, without straining the nervous system.", "Массаж живота «Наули»": "“Nauli” belly massage", "5-10 мин.": "5-10 min", "Вакуум живота помогает стимуляции пищеварительной системы, улучшению обмена веществ и снятию напряжения.": "The abdominal vacuum helps stimulate the digestive system, improve metabolism and release tension.", "Мягкая стимуляция живота поддерживает пищеварение и снимает лишнее напряжение в этой зоне.": "Gentle stimulation of the belly supports digestion and releases extra tension in this area.", "Питание": "Nutrition", "Сбалансированная еда": "Balanced meals", "Всегда": "Always", "Полезное питание – ключевой элемент здорового образа жизни. Стремитесь к сбалансированному соотношению углеводов, белков и жиров. Слушайте своё тело.": "Healthy eating is a key part of a healthy lifestyle. Aim for a balanced ratio of carbs, protein and fats. Listen to your body.", "Стабильное питание убирает резкие скачки энергии и голода, из-за которых труднее держать остальные привычки.": "Steady eating removes sharp swings in energy and hunger that make other habits harder to keep.", "Без сахара": "No sugar", "Весь день": "All day", "Старайся избегать сахара и сладких перекусов в течение дня. Меньше резких скачков энергии – и легче держать остальные привычки марафона.": "Try to avoid sugar and sweet snacks during the day. Fewer energy spikes – and it’s easier to keep your other marathon habits.", "Резкий подъём сахара в крови даёт короткий всплеск энергии и такой же резкий спад – без него день ровнее.": "A sharp rise in blood sugar gives a short burst of energy followed by an equally sharp crash – without it, the day is steadier.", "Уход и красота": "Care & beauty", "Ванна с Эпсом солью": "Epsom salt bath", "1 раз в неделю": "Once a week", "Отличный вариант снять стресс, расслабиться, повысить тонус кожи и улучшить обмен веществ.": "A great way to relieve stress, relax, tone the skin and improve metabolism.", "Тёплая вода расслабляет мышцы, а сама пауза даёт нервной системе время переключиться с режима «делать» на «отдыхать».": "Warm water relaxes the muscles, and the pause itself gives the nervous system time to switch from “doing” to “resting”.", "5-7 мин.": "5-7 min", "Держите ложку кокосового масла во рту сколько сможете. Отличный детокс, а ещё помогает отбелить зубы.": "Hold a spoonful of coconut oil in your mouth for as long as you can. A great detox that also helps whiten teeth.", "Простой ритуал ухода, который легко встроить в уже существующую утреннюю рутину, не добавляя отдельного времени.": "A simple care ritual that easily fits into your existing morning routine without adding separate time.", "Уход за лицом": "Facial care", "10-15 мин.": "10-15 min", "Ежедневный массаж лица и зоны декольте. Прекрасный способ сохранить молодость и красоту.": "Daily massage of the face and décolleté. A wonderful way to stay young and beautiful.", "Уход работает по накоплению – эффект заметен не сразу, а именно от повторения, а не от одного раза.": "Care works cumulatively – the effect isn’t visible right away, it comes from repetition, not from a single time.", "Спокойствие": "Calm", "Улучшает общее состояние здоровья, включает техники дыхания и медитации, способствующие расслаблению ума и тела.": "Improves overall health and includes breathing and meditation techniques that relax the mind and body.", "Осознанное дыхание переключает нервную систему из режима тревоги в режим покоя за считанные минуты.": "Conscious breathing switches the nervous system from anxiety mode to rest mode in just minutes.", "Дыхательная практика": "Breathing practice", "Несколько глубоких осознанных вдохов и выдохов. Быстро снижает напряжение и возвращает внимание в тело.": "A few deep, conscious inhales and exhales. Quickly lowers tension and brings your attention back to the body.", "Медленный выдох напрямую сигналит нервной системе, что можно расслабиться – самый быстрый доступный инструмент против стресса.": "A slow exhale directly signals the nervous system that it’s safe to relax – the fastest tool available against stress.", "Дневник благодарностей": "Gratitude journal", "Помогает сместить фокус внимания с негативных аспектов жизни на позитивные, замечать и ценить мелочи и радости.": "Helps shift your focus from the negative sides of life to the positive ones, noticing and appreciating little things and joys.", "Фокус на хорошем – тренируемый навык: чем чаще его замечаешь, тем легче это даётся со временем.": "Focusing on the good is a trainable skill: the more often you notice it, the easier it becomes over time.", "Улыбайся своему отражению в зеркале": "Smile at your reflection in the mirror", "В любое время": "Any time", "Сколько хотите": "As much as you like", "Расслабляет мышцы лица и шеи, помогает на разных уровнях учиться принимать и любить себя.": "Relaxes the muscles of the face and neck, and helps you learn to accept and love yourself on many levels.", "Маленький жест заботы к себе, который со временем меняет внутренний разговор с собой.": "A small gesture of self-care that changes your inner dialogue over time.", "Быть на природе": "Time in nature", "Как можно чаще": "As often as possible", "Ходить босыми ногами по траве, обниматься с деревьями :)": "Walk barefoot on the grass, hug trees :)", "Контакт с природой – один из самых простых и доступных способов снизить уровень стресса.": "Contact with nature is one of the simplest and most accessible ways to lower stress.", "Развитие": "Growth", "Прочитать новое": "Read something new", "30-45 мин.": "30-45 min", "Всего 30 минут чтения в день могут развить вашу концентрацию и критическое мышление.": "Just 30 minutes of reading a day can develop your focus and critical thinking.", "Чтение – небольшая тренировка для концентрации, которая слабеет от бесконечного скролла.": "Reading is a little workout for focus, which weakens with endless scrolling.", "Изучение иностранного языка": "Learning a foreign language", "10-20 мин.": "10-20 min", "Повышает когнитивные способности, развивает мозг, улучшает память и способствует саморазвитию.": "Boosts cognitive abilities, develops the brain, improves memory and supports personal growth.", "Новый язык – нагрузка для мозга, похожая на тренировку тела, только для памяти и мышления.": "A new language is a workout for the brain, like training the body, only for memory and thinking.", "Близкие": "Loved ones", "Время с семьёй/детьми": "Time with family/children", "Это важно! Качественное время с близкими – один из главных приоритетов.": "This matters! Quality time with loved ones is one of the top priorities.", "Качественное присутствие рядом с близкими – один из самых стабильных источников ощущения благополучия.": "Being truly present with loved ones is one of the most reliable sources of well-being.", "Дом и порядок": "Home & order", "Уборка": "Tidying up", "Немного порядка вокруг – немного порядка внутри. Не обязательно генеральная уборка, достаточно малого.": "A little order around you – a little order inside. No need for a deep clean, a little is enough.", "Порядок вокруг снижает визуальный шум – меньше отвлекающих раздражителей для внимания.": "Order around you reduces visual noise – fewer distractions for your attention.", "Полить растения": "Water the plants", "Разобрать вещи": "Declutter", "Убери то, что давно не нужно. Меньше лишнего – больше свободного пространства и внимания.": "Get rid of what you haven’t needed for a long time. Less clutter – more free space and attention.", "Лишние вещи вокруг незаметно забирают немного внимания каждый раз, когда попадаются на глаза.": "Extra things around you quietly take a bit of your attention every time you see them.", "Планирование": "Planning", "Утро/Вечер": "Morning/Evening", "В твоей жизни будет меньше хаоса, если ты будешь планировать.": "There will be less chaos in your life if you plan.", "Несколько минут планирования снимают тревогу неопределённости и экономят силы на решения в течение дня.": "A few minutes of planning relieve the anxiety of uncertainty and save energy for decisions during the day.", "Без вредного": "Less of the harmful", "По желанию": "Optional", "Сократи бесцельный скролл – освободившееся время и внимание можно отдать себе.": "Cut down on aimless scrolling – the time and attention you free up can go to yourself.", "Бесцельный скролл истощает внимание почти так же, как многозадачность – пауза в нём освобождает ресурс для себя.": "Aimless scrolling drains attention almost as much as multitasking – a break from it frees up energy for yourself.", "Ты уже на верном пути": "You’re already on the right path", "Твоя энергия становится яснее": "Your energy is getting clearer", "Маленькие шаги ведут к большим переменам": "Small steps lead to big changes", "Ты заботишься о себе, и это важно": "You take care of yourself, and that matters", "Доверяй своему ритму": "Trust your rhythm", "Ты сияешь изнутри": "You shine from within", "Сегодня – хороший день для тишины": "Today is a good day for silence", "Ты становишься устойчивее с каждым днём": "You’re getting steadier every day", "Дисциплина – это проявление любви к себе": "Discipline is an act of self-love", "Каждый день укрепляет твою решимость. Продолжай!": "Every day strengthens your resolve. Keep going!", "Пропустить день – это нормально, ты не начинаешь с нуля": "Skipping a day is okay – you’re not starting from zero", "Вчера был непростой день – сегодня можно просто начать заново": "Yesterday was a hard day – today you can simply start again", "Один пропуск ничего не перечёркивает – ты всё ещё в пути": "One missed day doesn’t erase anything – you’re still on the path", "Заботиться о себе – не значит делать всё идеально": "Taking care of yourself doesn’t mean doing everything perfectly", "Так держать! Привычка становится частью твоей жизни.": "Keep it up! The habit is becoming part of your life.", "Так держать, это уже настоящая привычка": "Keep it up, this is already a real habit", "Твоя последовательность вдохновляет – продолжай в том же духе": "Your consistency is inspiring – keep going the same way", "Ты создаёшь привычку, которая работает на тебя.": "You’re building a habit that works for you.", "Здорово! Шаг за шагом ты приближаешься к своей цели! ✨": "Wonderful! Step by step you’re getting closer to your goal! ✨", "Сегодня уже 15 человек нашли время позаботиться о себе и выполнили хотя бы 2 привычки 💛": "Today 15 people have already found time to take care of themselves and completed at least 2 habits 💛", "У тебя ещё есть время на себя сегодня – 15 человек уже нашли эти пару минут 💛": "You still have time for yourself today – 15 people have already found those few minutes 💛", "15 человек сегодня выбрали заботу о себе вместо спешки 💛": "15 people chose self-care over rushing today 💛", "Маленький шаг – уже победа. сегодня его сделали 15 человек 💛": "A small step is already a win. 15 people took it today 💛", "Любовь к себе не требует больших шагов – можно начать всего с десяти минут 💛": "Self-love doesn’t need big steps – you can start with just ten minutes 💛", "15 человек сегодня выбрали себя, хотя бы немного 💛": "15 people chose themselves today, even just a little 💛", "Ты справишься, даже если день был непростым – 15 человек сегодня тоже справились 💛": "You’ll manage, even if the day was hard – 15 people managed today too 💛", "Ты не обязана успевать всё – сегодня 15 человек позаботились о себе хотя бы немного 💛": "You don’t have to do everything – today 15 people took care of themselves at least a little 💛", "Забота о себе может быть совсем маленькой – сегодня это доказали 15 человек 💛": "Self-care can be very small – 15 people proved it today 💛", "15 человек сегодня нашли время для себя – ты тоже умеешь это находить 💛": "15 people found time for themselves today – you know how to find it too 💛", "присоединяйся, когда будешь готова": "join in when you’re ready", "сделай свой шаг, когда будет удобно": "take your step when it suits you", "начни с того, что по силам сегодня": "start with what feels doable today", "просто попробуй – дальше будет легче": "just try – it gets easier from there", "просто вернись к себе, когда будет время": "just come back to yourself when you have time", "дней": "days", "Получено": "Received", "Впереди": "Ahead", "✓ бриллиант получен (+3 💎)": "✓ diamond received (+3 💎)", "кодовое слово из эфира": "code word from the live session", "неверное слово": "wrong word", "Получить 💎": "Get 💎", "Бриллианты 💎": "Diamonds 💎", "Набери": "Collect", "21–27 бриллиантов": "21–27 diamonds", "– и участвуешь в розыгрыше подарков. Главное – не пропускать дни, идеальных случаев может и не быть.": "– and you enter the gift draw. The main thing is not to skip days; perfect days may not always happen.", "+1 за день со 100% привычек · максимум 21": "+1 for a day with 100% of habits · max 21", "+3 за мастермайнд по кодовому слову · 2 эфира": "+3 for a mastermind with the code word · 2 sessions", "Будь честна с собой: цель марафона не в розыгрыше, а в том, чтобы изменить свою жизнь.": "Be honest with yourself: the goal of the marathon isn’t the draw, it’s changing your life.", "Достижения": "Achievements", "Три звезды открываются по неделям марафона – на 7-й, 14-й и 21-й день. Просто дойди до этого дня, и звезда станет твоей.": "Three stars unlock by marathon weeks – on day 7, 14 and 21. Just reach that day and the star is yours.", "Две галочки «ММ» – за мастермайнды. Нажми на галочку и впиши кодовое слово, которое Мила назовёт на эфире – получишь +3 бриллианта.": "Two “MM” checkmarks are for the masterminds. Tap a checkmark and enter the code word Mila says during the live session – you’ll get +3 diamonds.", "Карта 21 дня": "21-day map", "Чем темнее квадратик – тем больше привычек в этот день закрыто. Серый – день ещё не начат или ничего не отмечено, светлый – закрыто немного, насыщенный бирюзовый – почти всё или всё.": "The darker the square, the more habits were completed that day. Gray – the day hasn’t started or nothing is checked, light – a few done, deep teal – almost all or all.", "Мастермайнды": "Masterminds", "Мастермайнд 1": "Mastermind 1", "мастермайнд": "mastermind", "Мастермайнд 2": "Mastermind 2", "сессия истекла – войди снова": "session expired – please sign in again", "янв": "Jan", "фев": "Feb", "мар": "Mar", "апр": "Apr", "мая": "May", "июн": "Jun", "июл": "Jul", "авг": "Aug", "сен": "Sep", "окт": "Oct", "ноя": "Nov", "дек": "Dec", "Январь": "January", "Февраль": "February", "Март": "March", "Апрель": "April", "Май": "May", "Июнь": "June", "Июль": "July", "Август": "August", "Сентябрь": "September", "Октябрь": "October", "Ноябрь": "November", "Декабрь": "December", "час": "hour", "мин": "min", "минут": "minutes", "минута": "minute", "минуты": "minutes", "минуту": "minute", "часа": "hours", "часов": "hours", "ч": "h", "ч.": "h", "вечером": "evening", "все папки": "all folders", "Избранное": "Favorites", "Узнать больше →": "Learn more →", "пока нет мероприятий": "no events yet", "Поздравляю, ты прошла две недели марафона – и за это получаешь звезду": "Congratulations, you’ve completed two weeks of the marathon – and you earn a star", "Поздравляю, ты прошла марафон полностью – и за это получаешь звезду": "Congratulations, you’ve completed the whole marathon – and you earn a star", "неделя 2 пройдена": "week 2 complete", "марафон завершён": "marathon complete", "не удалось загрузить кабинет, попробуй ещё раз": "couldn’t load your account, please try again", "не нашли оплату на этот email – напиши организатору марафона": "we couldn’t find a payment for this email – please contact the marathon organizer", "такой email уже зарегистрирован – попробуй войти": "this email is already registered – try signing in", "неверный email или пароль": "wrong email or password", "проверь email и пароль": "check your email and password", "подтверди email по ссылке из письма, потом попробуй войти": "confirm your email using the link in the message, then try signing in", "не получилось войти, попробуй ещё раз": "couldn’t sign in, please try again", "не получилось зарегистрироваться, попробуй ещё раз": "couldn’t sign up, please try again", "Регистрация": "Sign up", "Уже есть аккаунт?": "Already have an account?", "введи email": "enter your email", "если такой email зарегистрирован – письмо со ссылкой уже в пути, проверь почту": "if this email is registered, a message with a link is on its way – check your inbox", "не получилось связаться с сервером, попробуй ещё раз": "couldn’t reach the server, please try again", "пароль минимум 6 символов": "password must be at least 6 characters", "пароли не совпадают": "passwords don’t match", "не получилось сохранить пароль – ссылка могла устареть, запроси новую": "couldn’t save the password – the link may have expired, request a new one", "заполни email и пароль (минимум 6 символов)": "enter email and password (at least 6 characters)", "готово! проверь почту, подтверди email и затем войди": "done! check your inbox, confirm your email and then sign in", "· сегодня": "· today", "Только начинаешь путь – вперёд, шаг за шагом": "Just starting the path – forward, step by step", "Ты в начале пути марафона – продолжай в своём темпе": "You’re at the start of the marathon – keep going at your own pace", "Ты уже прошла треть пути марафона – продолжай в своём темпе": "You’ve already done a third of the marathon – keep going at your own pace", "Ты уже прошла больше половины пути марафона – продолжай в своём темпе": "You’ve already done more than half of the marathon – keep going at your own pace", "Ты прошла весь марафон – поздравляю!": "You’ve completed the whole marathon – congratulations!", "(сегодня)": "(today)", "21-дневный марафон": "21-day marathon", "Этот день ещё не наступил – загляни сюда, когда он начнётся.": "This day hasn’t come yet – check back when it starts.", "В этот день привычки ещё не были выбраны.": "No habits were chosen on this day yet.", "День закрыт": "Day closed", "День закрыт (нажми чтобы открыть)": "Day closed (tap to reopen)", "Закрыть день": "Close the day", "всего ч": "total h", "Пока не выбраны привычки – нажми «Изменить».": "No habits chosen yet – tap “Edit”.", "Все привычки на сегодня отмечены ✨": "All habits for today are checked ✨", "Сегодня нет запланированных привычек – день отдыха 🌙": "No habits planned for today – a rest day 🌙", "осталось сегодня – начни с одной, дальше будет легче": "left for today – start with one, it gets easier", "осталось сегодня 💗": "left for today 💗", "Ура! Ты справилась! 💗": "Yay! You made it! 💗", "Ты в процессе, и этого достаточно": "You’re in the process, and that’s enough", "Хорошо, до встречи": "Okay, see you", "Отлично, увидимся завтра": "Great, see you tomorrow", "Выбери привычки": "Choose habits", "Выбери свои первые привычки": "Choose your first habits", "Добро пожаловать в Serenity Moon 🌙": "Welcome to Serenity Moon 🌙", "Своя привычка – добавлено вручную, подробностей нет.": "Your own habit – added manually, no details.", "Когда": "When", "Сколько": "How long", "Почему это работает": "Why it works", "в день": "a day", "Перед тем как подтвердить свой выбор, ещё раз просмотри список. Убедись, что количество привычек и время на их выполнение реалистичны для тебя.": "Before confirming your choice, look through the list once more. Make sure the number of habits and the time they take are realistic for you.", "Помни: лучше меньше, но регулярно! 💚": "Remember: less, but regularly! 💚", "не сегодня": "not today", "Свои привычки": "My own habits", "+ добавить свою привычку": "+ add your own habit", "Выбери хотя бы одну привычку, чтобы сохранить": "Choose at least one habit to save", "Начать марафон 🌙": "Start the marathon 🌙", "Сохранить": "Save", "Ссылки": "Links", "Скачать": "Download", "Не получилось скачать – попробуй ещё раз": "Couldn’t download – please try again", "Не получилось поделиться – попробуй ещё раз": "Couldn’t share – please try again", "На этом устройстве поделиться файлом нельзя – мы его скачали, отправь его из загрузок": "Sharing files isn’t supported on this device – we downloaded it instead, you can send it from your downloads", "Прежняя привычка": "Previous habit", "Выдели 2–7 минут в день на просмотр писем: удали ненужные, ответь на важные и наведи порядок во входящих. Можно с помощью ИИ.": "Set aside 2–7 minutes a day to go through your emails: delete what you don’t need, reply to what matters and tidy up your inbox. AI can help.", "2-7 мин.": "2-7 min", "Откажись от кофе на время марафона – замени его тёплой водой, травяным чаем или цикорием. Меньше тревожности, ровнее энергия и лучше сон.": "Give up coffee for the marathon – swap it for warm water, herbal tea or chicory. Less anxiety, steadier energy and better sleep.", "Без кофеина нервная система отдыхает от постоянной стимуляции – энергия становится ровнее, а сон глубже.": "Without caffeine your nervous system gets a break from constant stimulation – your energy becomes steadier and your sleep deeper.", "Сон 7-8 часов": "Sleep 7–8 hours", "Отказ от кофе": "No coffee", "Полоскание полости рта кокосовым маслом": "Coconut oil pulling", "Йога/медитации": "Yoga/meditation", "Уборка дома": "Tidying the home", "Разбор имейлов": "Email clean-up", "Без соцсетей после 8 вечера": "No social media after 8 pm", "Приподняться на 2-3 см и резко опускаться на пятки. Выполняется в быстром темпе. ВНИМАНИЕ: нельзя выполнять беременным.": "Rise 2-3 cm onto your toes and drop sharply onto your heels. Done at a quick pace. CAUTION: not to be done during pregnancy.", "Снижает информационную перегрузку, помогает избавиться от накопившихся дел, улучшает концентрацию и создаёт ощущение порядка и контроля.": "Reduces information overload, helps clear pending tasks, improves focus and creates a sense of order and control.", "1-3 мин.": "1-3 min", "15-30 мин.": "15-30 min", "10-30 мин.": "10-30 min", "Поддержка": "Support", "не в этот день": "not this day", "Мои заметки": "My notes", "Прошлые заметки": "Earlier notes", "сохранено ✓": "saved ✓", "не сохранено": "not saved", "сохраняю…": "saving…", "свернуть ▴": "collapse ▴", "развернуть ▾": "expand ▾", "Как прошёл день? Что заметила, что помогло…": "How was your day? What did you notice, what helped…", "Заметка дня – только для тебя": "Note of the day – only you can see it", "изменить": "edit", "пустая заметка удалится": "an empty note will be deleted", "не получилось сохранить – попробуй ещё раз": "couldn’t save – please try again", "раньше тоже делала": "did this before too", "каждый день": "every day", "дни не заданы": "no days set", "Пока нет активных привычек": "No active habits yet", "была в твоём списке ранее": "was on your list before", "новая привычка": "new habit", "Выбрано": "Selected", "привычка": "habit", "привычек": "habits", "Маленькие шаги каждый день —": "Small steps every day —", "путь к большим переменам": "the path to big changes", "МАРАФОН «НАЧНИ СЕГОДНЯ!»": "“START TODAY!” MARATHON", "привычек сегодня": "habits today", "ДЕНЬ": "DAY", "карточка дня": "day card", "Поделиться в чат": "Share to chat", "Мой день": "My day", "марафона «Начни сегодня!»": "of the “Start Today!” marathon", "Картинка сохранена, открываю чат…": "Image saved, opening the chat…", "Материал": "Material", "Новое": "New", "· скачать": "· download", "в избранное": "to favorites", "Дни встреч": "Meeting days", "Zoom-встреча": "Zoom meeting", "прошёл · запись скоро": "ended · recording coming soon", "Открыть Zoom": "Open Zoom", "Практики и материалы": "Practices and materials", "Ничего не нашлось": "Nothing found", "← назад": "← back", "Убрать материал из избранного?": "Remove this material from favorites?", "Убрать": "Remove", "Открыто": "Open", "Доступ к файлу открывается в день разблокировки.": "Access to the file opens on the unlock day.", "← к материалам": "← to materials", "Открыть материал →": "Open material →", "Загружаю…": "Loading…", "Не получилось открыть файл. Попробуй ещё раз через минуту – если не поможет, напиши нам.": "Couldn’t open the file. Try again in a minute – if that doesn’t help, write to us.", "материал": "material", "открыть в отдельной вкладке": "open in a new tab", "Текст скоро добавим.": "Text coming soon.", "Добавь своё имя": "Add your name", "редактировать": "edit", "Удалить фото профиля?": "Delete profile photo?", "Удалить": "Delete", "Редактировать профиль": "Edit profile", "имя и фамилия": "first and last name", "возраст": "age", "город": "city", "о себе": "about me", "Отмена": "Cancel", "Язык · Language": "Язык · Language"};
var R=[["^День (\\\\d+) \\\\(сегодня\\\\)$", "Day $1 (today)"], ["^День (\\\\d+) · (.+?) · сегодня$", "Day $1 · $2 · today"], ["^День (\\\\d+) · (.+)$", "Day $1 · $2"], ["^День (\\\\d+)$", "Day $1"], ["^(\\\\d+) дней$", "$1 days"], ["^ММ (\\\\d+)$", "MM $1"], ["^Мастермайнд (\\\\d+)$", "Mastermind $1"], ["^(\\\\d+) из (\\\\d+)$", "$1 of $2"], ["^Выбрано 1 привычка$", "1 habit selected"], ["^Выбрано (\\\\d+) привычк(?:а|и|ек)$", "$1 habits selected"], ["^выбрано (\\\\d+) · ~(.+) в день$", "$1 selected · ~$2 a day"], ["^выбрано (\\\\d+)$", "$1 selected"], ["^🌿 Выбери от 1 до (\\\\d+) привычек, которые ты готова выполнять ежедневно в течение 21 дня\\\\.$", "🌿 Choose 1 to $1 habits you’re ready to do every day for 21 days."], ["^с (\\\\d+ [A-Za-z]+)$", "from $1"], ["^Открыто (\\\\d+ [A-Za-z]+)$", "Open since $1"], ["^Показать ещё · осталось (\\\\d+)$", "Show more · $1 left"], ["^сегодня в (.+?) –$", "today at $1 –"], ["^сегодня –$", "today –"], ["^← к материалам (.*)$", "← back to $1"], ["^(.*) · редактировать$", "$1 · edit"], ["^Мой день (\\\\d+) марафона «Начни сегодня!»$", "My day $1 of the “Start Today!” marathon"], ["^(\\\\d+) (?:минут|минута|минуты)$", "$1 min"], ["^(\\\\d+) (?:час|часа|часов)$", "$1 h"], ["^(\\\\d+) (?:час|часа|часов) (\\\\d+) минут$", "$1 h $2 min"]].map(function(r){return [new RegExp(r[0]),r[1]];});
var CYR=/[А-Яа-яЁё]/;
var NT={}; Object.keys(D).forEach(function(key){ var n=key.match(/\\d+/g); if(n){ NT[key.replace(/\\d+/g,'#')]=[n,D[key]]; } });
function norm(s){return s.replace(/ /g,' ').replace(/\\s+/g,' ').trim();}
function T(s){
  if(L!=='en'||s==null) return s; s=String(s); if(!CYR.test(s)) return s;
  var k=norm(s); if(D[k]!=null) return D[k];
  var m=k.match(/^«(.+)»$/); if(m&&D[m[1]]!=null) return '“'+D[m[1]]+'”';
  for(var i=0;i<R.length;i++){ if(R[i][0].test(k)) return k.replace(R[i][0],R[i][1]); }
  var nums=k.match(/\\d+/g);
  if(nums){ var tk=k.replace(/\\d+/g,'#'), e=NT[tk]; if(e){ var out=e[1], map={}; e[0].forEach(function(o,ix){ if(nums[ix]!=null) map[o]=nums[ix]; }); return out.replace(/\\d+/g,function(x){ return map[x]!=null?map[x]:x; }); } }
  var op=k.match(/^🔒 Откроется (.+)$/); if(op) return '🔒 Opens on '+op[1];
  var cl=k.match(/^🔒 Доступ закрыт после (.+)$/); if(cl) return '🔒 Access closed after '+cl[1];
  if(k==='закрыто') return 'closed';
  var mm=k.match(/^(.+) · скачать$/); if(mm) return T(mm[1])+' · download';
  if(k.indexOf(', ')>0){ var parts=k.split(', '), ok=true, tr=parts.map(function(x){ var t=D[x]; if(t==null) ok=false; return t; }); if(ok) return tr.join(', '); }
  return s;
}
window.T=T;
if(L!=='en') return;
document.documentElement.lang='en';
var ATTR=['placeholder','title','aria-label','alt'];
function trNode(n){
  var v=n.nodeValue; if(!v||!CYR.test(v)) return;
  var p=n.parentNode; if(p&&(p.nodeName==='SCRIPT'||p.nodeName==='STYLE'||p.nodeName==='TEXTAREA')) return; if(p&&p.closest&&p.closest('.notr')) return;
  var t=T(v); if(t!==v){ n.nodeValue=v.match(/^\\s*/)[0]+t+v.match(/\\s*$/)[0]; }
}
function trAttrs(el){
  if(!el.getAttribute) return;
  for(var i=0;i<ATTR.length;i++){ var a=el.getAttribute(ATTR[i]); if(a&&CYR.test(a)){ var t=T(a); if(t!==a) el.setAttribute(ATTR[i],t); } }
}
function walk(root){
  if(root.nodeType===3){trNode(root);return;}
  if(root.nodeType!==1||root.nodeName==='SCRIPT'||root.nodeName==='STYLE') return;
  trAttrs(root);
  var w=document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT|NodeFilter.SHOW_TEXT), n;
  while((n=w.nextNode())){ if(n.nodeType===3) trNode(n); else trAttrs(n); }
}
var cp=CanvasRenderingContext2D.prototype, fT=cp.fillText, mT=cp.measureText;
cp.fillText=function(t,x,y,mw){ return mw===undefined ? fT.call(this,T(t),x,y) : fT.call(this,T(t),x,y,mw); };
cp.measureText=function(t){ return mT.call(this,T(t)); };
var oA=window.alert; window.alert=function(msg){ return oA.call(window,T(msg)); };
function start(){
  walk(document.body); document.title=T(document.title);
  new MutationObserver(function(ms){
    for(var i=0;i<ms.length;i++){ var m=ms[i];
      if(m.type==='characterData') trNode(m.target);
      else if(m.type==='attributes') trAttrs(m.target);
      else for(var j=0;j<m.addedNodes.length;j++) walk(m.addedNodes[j]);
    }
  }).observe(document.body,{subtree:true,childList:true,characterData:true,attributes:true,attributeFilter:ATTR});
}
if(document.body) start(); else document.addEventListener('DOMContentLoaded',start);
})();
</script>
<link rel="icon" type="image/jpeg" href="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/app-icon.jpg">
<link rel="apple-touch-icon" href="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/app-icon.jpg">
<meta property="og:title" content="Serenity Moon">
<meta property="og:description" content="Личный кабинет участницы марафона «Начни сегодня!»">
<meta property="og:image" content="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/app-icon.jpg">
<meta property="og:type" content="website">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Cormorant+Garamond:ital,wght@0,500;0,600;1,500;1,600&family=Montserrat:wght@400;500;600&display=swap">
<style>:root{color-scheme:light;box-sizing:border-box;padding-top:env(safe-area-inset-top,0px);padding-bottom:env(safe-area-inset-bottom,0px)}html{scroll-padding-top:env(safe-area-inset-top,0px)}body{margin:0;padding:0;font:14px -apple-system,BlinkMacSystemFont,sans-serif;background:#faf9f5;color:#141413}img{max-width:100%}[hidden]:not([hidden=until-found i]){display:none!important}</style></head><body>
<style>
:root{
  --lav:#AA9DB8; --lav-ink:#6B5A7C; --sage:#6A9993; --sage-ink:#3F6660;
  --sand:#CBBAA8; --sand-ink:#8A6F55; --ink:#332E3D; --ink-soft:#6B6475;
  --bg:#FAF6F1; --surface:#FFFFFF; --surface-2:#F4F5F6; --line:#E6E8E9;
  --shadow:0 10px 30px -14px rgba(51,46,61,.22); color-scheme:light;
  --h0:#ECEFEC; --h0-text:#6B6475; --h30:#B6CFC6; --h30-text:#3F6660;
  --h60:#7FA89C; --h60-text:#FFFFFF; --h100:#6A9993; --h100-text:#FFFFFF; --h-future:#F4F5F6;
  --sys: "Montserrat",-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,system-ui,"Helvetica Neue",Arial,sans-serif;
  --font-head: "Cormorant Garamond",Georgia,"Times New Roman",serif;
}
*{box-sizing:border-box}
.btn:active,.editlink:active,.close-x:active,.chip:active,.habchip:active,
.evt-row:active,.hday:active,.mcard:active,.evcard a:active{transform:scale(.96)}
.btn,.editlink,.close-x,.chip,.habchip{transition:transform .1s}
button,a,.btn{-webkit-user-select:none;user-select:none;-webkit-touch-callout:none;touch-action:manipulation}
html,body{height:100%;touch-action:pan-x pan-y}
body{margin:0;background:var(--bg);color:var(--ink);font-family:var(--sys)}
h1,h2,h3{font-family:var(--font-head);font-weight:600;letter-spacing:-.01em;margin:0;text-wrap:balance}
.eyebrow{font-family:var(--font-head);font-style:italic;font-size:13px;color:var(--lav-ink);margin:0 0 4px}

.app{max-width:460px;margin:0 auto;min-height:100%;display:flex;flex-direction:column;position:relative;z-index:1}
/* сакральная геометрия тонкими зелёными линиями – фон страниц «Сегодня» и «Прогресс» */
#geoBg{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden;display:none}
body.bg-geo #geoBg{display:block}
#geoBg svg{position:absolute;fill:none;stroke:#6A9993;stroke-width:1;vector-effect:non-scaling-stroke;opacity:.2}
#geoBg .geo-shape{animation:geoDrift var(--dur,60s) ease-in-out infinite alternate;transform-origin:50% 50%}
@keyframes geoDrift{0%{transform:translate(0,0) rotate(var(--r0,0deg)) scale(1)}100%{transform:translate(var(--dx,12px),var(--dy,-16px)) rotate(var(--r1,12deg)) scale(1.04)}}
@media (prefers-reduced-motion:reduce){ #geoBg .geo-shape{animation:none} }
@media (min-width:900px){ body.bg-geo main{background:transparent} }
.app[hidden]{display:none}
.topbar{padding:10px 18px 6px;padding-top:calc(10px + env(safe-area-inset-top,0px));display:flex;flex-direction:column;align-items:center;gap:4px;text-align:center}
.topbar .mark{width:30px;height:30px;object-fit:contain}
.topbar .name{font-family:var(--font-head);font-weight:600;font-size:16px;letter-spacing:.02em}
.name small{display:block;font-weight:400;font-size:10px;color:var(--ink-soft);letter-spacing:.02em;margin-top:1px}
.marathon-eyebrow{display:block;text-align:center;margin:0 0 20px}
.marathon-eyebrow span{display:inline-block;padding:7px 18px;border-radius:999px;
  background:linear-gradient(90deg,var(--lav),var(--sage));box-shadow:var(--shadow);
  font-family:var(--sys);font-size:11px;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:#fff}
/* Материалы, Расписание и Профиль – на фирменном зелёном фоне */
body.bg-green{background:linear-gradient(165deg,#7AA6A0 0%,#6A9993 45%,#5E8C86 100%) fixed}
body.bg-green .topbar .name,body.bg-green .page-title,body.bg-green .sectitle{color:#fff}
body.bg-green .name small{color:rgba(255,255,255,.8)}
@media (min-width:900px){ body.bg-green main{background:transparent} }
body.bg-green .mlist-title span,body.bg-green .flabel{color:#fff}
body.bg-green .folder-back{color:#fff}
body.bg-green .folder-back + .mcard h3{color:#fff}
body.bg-green .folder-back + .mcard .topics,body.bg-green .folder-back + .mcard .foot span{color:rgba(255,255,255,.92)}
body.bg-green .folder-back + .mcard .dot:empty{background:rgba(255,255,255,.18)}
body.bg-green #tab-materials > .note,body.bg-green #matList > .note,body.bg-green #tab-materials p.note{color:rgba(255,255,255,.9)}
body.bg-green .mlist-title::before,body.bg-green .mlist-title::after{background:rgba(255,255,255,.45)}
body.bg-green #logoutBtn{color:#fff;border-color:rgba(255,255,255,.6);background:transparent}
.page-title{font-family:var(--font-head);font-weight:600;font-size:34px;color:var(--sage-ink);
  margin:0 auto 6px;text-wrap:balance;text-align:center;text-transform:uppercase}
.cal-card{padding:16px 14px 14px;max-width:380px;margin:0 auto 10px}
.cal-head{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.cal-head h3{font-family:var(--font-head);font-weight:600;font-size:19px;color:var(--ink);margin:0}
.cal-nav{display:flex;gap:8px}
.cal-nav button{width:30px;height:30px;border-radius:50%;border:none;background:var(--surface-2);color:var(--ink-soft);
  font-size:16px;line-height:1;cursor:pointer;display:flex;align-items:center;justify-content:center;font-family:var(--sys)}
.cal-nav button:active{transform:scale(.92)}
.cal-weekdays{display:grid;grid-template-columns:repeat(7,1fr);margin-bottom:6px}
.cal-weekdays span{text-align:center;font-size:10.5px;font-weight:600;color:var(--ink-soft);text-transform:uppercase}
.cal-grid{display:grid;grid-template-columns:repeat(7,1fr);row-gap:6px}
.cal-day{height:34px;display:flex;align-items:center;justify-content:center}
.cal-day span{width:30px;height:30px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:13px;color:var(--ink)}
.cal-day.ev span{color:#fff;font-weight:600}
.cal-legend{display:flex;align-items:center;gap:7px;margin-top:12px;padding-top:12px;border-top:1px solid var(--line);
  font-size:12px;color:var(--ink-soft)}
.cal-dot{width:11px;height:11px;border-radius:50%;flex-shrink:0}

main{flex:1;padding:0 18px calc(88px + min(16px, env(safe-area-inset-bottom,0px)))}
.screen[hidden]{display:none}

.bottomnav{
  position:fixed; left:0; right:0; bottom:0; display:flex; justify-content:center; z-index:30;
  padding-bottom:min(16px, env(safe-area-inset-bottom,0px));
  background:var(--surface); border-top:1px solid var(--line);
  box-shadow:0 -8px 24px -16px rgba(51,46,61,.25);
}
.bottomnav .inner{
  width:100%; max-width:460px; display:flex; padding-top:6px;
}
.navbtn{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;
  padding:11px 4px 9px;min-height:48px;background:transparent;border:none;border-radius:12px;
  color:var(--ink-soft);font-family:var(--sys);font-size:11.5px;font-weight:400;cursor:pointer;
  transform:scale(1);transition:background-color .15s ease-in-out,color .15s ease-in-out,transform .15s ease-in-out;
  -webkit-user-select:none;user-select:none;-webkit-tap-highlight-color:transparent}
.navbtn svg{width:22px;height:22px;color:currentColor}
.navbtn:active{transform:scale(.98)}
.navbtn.active{background:rgba(106,153,147,.13);border:1px solid rgba(106,153,147,.45);color:var(--sage-ink);font-weight:600}
@media (hover:hover){
  .navbtn:hover{background:rgba(0,0,0,.04);color:var(--ink)}
  .navbtn.active:hover{background:rgba(106,153,147,.2)}
}
.bottomnav .navbtn{min-height:48px}
.bottomnav .navbtn.active{font-weight:500}
.bottomnav .navbtn.active svg{transform:scale(1.05)}
@keyframes navTapBounce{0%{transform:scale(1)}40%{transform:scale(1.1)}70%{transform:scale(.97)}100%{transform:scale(1.05)}}
.bottomnav .navbtn svg.tapbounce{animation:navTapBounce .32s cubic-bezier(.34,1.56,.64,1)}
@media (prefers-reduced-motion: reduce){
  .bottomnav .navbtn svg.tapbounce{animation:none}
  .navbtn, .navbtn svg{transition:none}
}

/* ---------- десктоп: боковое меню ---------- */
.sidebar{display:none}
@media (min-width:900px){
  body{background:var(--bg)}
  .app{max-width:none;margin:0;flex-direction:row;align-items:flex-start;min-height:100vh}
  .topbar{display:none}
  .sidebar{
    display:flex;flex-direction:column;gap:2px;width:240px;flex-shrink:0;
    position:sticky;top:0;align-self:flex-start;height:100vh;padding:28px 14px;
    background:var(--bg);box-sizing:border-box
  }
  .sidebar .brand{display:flex;align-items:center;gap:10px;padding:4px 10px 22px}
  .sidebar .brand .mark{width:28px;height:28px;object-fit:contain}
  .sidebar .brand .name{font-family:var(--sys);font-weight:600;font-size:15px}
  .sidebar .navbtn{
    flex:none;flex-direction:row;justify-content:flex-start;align-items:center;gap:12px;width:100%;
    padding:11px 14px;min-height:auto;font-size:14px;font-weight:400;color:var(--ink-soft);
    text-align:left;margin:0
  }
  .sidebar .navbtn svg{width:18px;height:18px;flex-shrink:0}
  .sidebar .navbtn.active{font-weight:500}
  .sidebar .navbtn.active svg{transform:none}
  .bottomnav{display:none}
  main{
    flex:1;min-width:0;padding:0;background:var(--bg);min-height:100vh;box-sizing:border-box
  }
  .maininner{max-width:960px;margin:0 auto;padding:40px 48px 60px;box-sizing:border-box}
}

/* главная */
.dayhero{padding:18px;margin-bottom:10px}
.dh-top{display:flex;justify-content:space-between;align-items:baseline;margin-bottom:10px}
.dh-title{font-size:15px;font-weight:700}
.dh-pct{font-size:12px;color:var(--ink-soft)}
.dh-pill{height:12px;border-radius:999px;background:var(--surface-2);overflow:hidden}
.dh-pill i{display:block;height:100%;border-radius:999px;background:linear-gradient(90deg,var(--lav),var(--sage));transition:width .5s}
.dh-sub{font-size:12.5px;color:var(--ink-soft);line-height:1.4;margin-top:10px}
.heatcard{background:var(--surface);border:1px solid var(--line);border-radius:16px;padding:13px 14px;box-shadow:var(--shadow);margin-bottom:10px}
.heatcard h3{font-size:12.5px;margin-bottom:7px;font-family:var(--sys);font-weight:600}
.weeklbl{font-size:9.5px;font-weight:400;text-transform:uppercase;letter-spacing:.06em;color:var(--ink-soft);opacity:.75;margin:7px 0 4px}
.weeklbl:first-of-type{margin-top:0}
.heatgrid{display:grid;grid-template-columns:repeat(7,1fr);gap:5px;margin-bottom:4px}
.hday{aspect-ratio:1;border-radius:7px;display:flex;align-items:center;justify-content:center;font-size:10px;
  font-weight:600;cursor:pointer;border:1.5px solid transparent;position:relative}
.hday-main{display:flex;flex-direction:column;align-items:center;line-height:1.05}
.hday-dd{font-size:16px;font-weight:700}
.hday-mm{font-size:8.5px;font-weight:500;opacity:.9;margin-top:1px}
.heatgrid.wk4{--h0:#EFEBF4;--h0-text:#6B6475;--h30:#D9CEE7;--h30-text:#5C4F73;--h60:#B3A2CC;--h60-text:#FFFFFF;--h100:#8E7BAE;--h100-text:#FFFFFF;--h-future:#F7F4FA}
.weeklbl.wk4l{color:#8E7BAE}
.hday.d0{background:var(--h0);color:var(--h0-text)}
.hday.d30{background:var(--h30);color:var(--h30-text)}
.hday.d60{background:var(--h60);color:var(--h60-text)}
.hday.d100{background:var(--h100);color:var(--h100-text)}
.hday.future{background:var(--h-future);border:1px solid var(--line);color:var(--ink-soft);font-weight:400}
.hday.istoday{border-color:#D4A94C;border-width:2.5px;box-shadow:0 0 0 4px rgba(212,169,76,.4),0 0 14px rgba(212,169,76,.5)}
.hday-check{display:flex;align-items:center;justify-content:center}
.hday-check svg{width:17px;height:17px;flex-shrink:0}

.info-hint{width:20px;height:20px;border-radius:50%;border:1.5px solid var(--lav);background:var(--surface);
  color:var(--lav-ink);font-size:11.5px;font-weight:700;cursor:pointer;flex-shrink:0;display:inline-flex;
  align-items:center;justify-content:center;line-height:1;padding:0;font-family:var(--sys)}
h3 .info-hint{margin-left:6px;vertical-align:middle}

.statrow{display:grid;grid-template-columns:1fr 1fr;gap:7px;margin-bottom:10px}
.stat-card{position:relative;border-radius:16px;padding:16px;color:#fff;min-height:92px;box-shadow:var(--shadow);
  background-image:linear-gradient(90deg,var(--sage),var(--lav));background-size:210% 100%}
.stat-card.sage-grad{background-position:left center}
.stat-card.lav-grad{background-position:right center}
.stat-top{display:flex;align-items:center;gap:8px;margin-bottom:6px}
.stat-icon{font-size:22px;line-height:1}
.stat-icon svg{width:20px;height:20px}
.stat-val{font-family:var(--sys);font-size:25px;font-weight:700;line-height:1}
.stat-val .stat-max{font-size:15px;font-weight:500;opacity:.85;margin-left:2px}
.stat-lbl{font-size:11px;text-transform:uppercase;letter-spacing:.04em;opacity:.9;margin-top:5px}
.info-hint.light{border-color:rgba(255,255,255,.6);background:rgba(255,255,255,.15);color:#fff}
.stat-card .info-hint{position:absolute;top:13px;right:13px}

.starsrow{display:flex;align-items:flex-start;gap:0;padding:4px 0 0}
.star-item{display:flex;flex-direction:column;align-items:center;gap:4px;flex-shrink:0}
.star-connector{flex:1;height:0;min-width:8px;border-top:1.5px dashed var(--line);margin-top:12px}
.star-icon{width:24px;height:24px;display:flex;align-items:center;justify-content:center;font-size:19px;
  filter:grayscale(1);opacity:.35;line-height:1;flex-shrink:0}
.star-icon.unlocked{filter:none;opacity:1}
.star-day{font-size:8.5px;color:var(--ink-soft);white-space:nowrap}
.ach-mm-check{width:24px;height:24px;border-radius:50%;background:var(--surface-2);border:1.5px solid var(--line);
  display:flex;align-items:center;justify-content:center;color:var(--ink-soft);font-size:11px;cursor:pointer;flex-shrink:0}
.ach-mm-check.active{background:var(--sage);border-color:var(--sage);color:#fff;cursor:default}

.mm-cardrow{display:grid;grid-template-columns:1fr 1fr;gap:7px;margin-bottom:10px}
.mm-card{display:flex;flex-direction:column;align-items:flex-start;gap:10px}
.mm-card-top{display:flex;align-items:center;gap:10px}
.mm-card-icon{width:34px;height:34px;border-radius:50%;background:rgba(170,157,184,.3);display:flex;align-items:center;justify-content:center;flex-shrink:0;color:#6E4FA0}
.mm-card-icon svg{width:21px;height:21px}
.mm-card-title{font-family:var(--font-head);font-weight:600;font-size:14.5px;color:var(--ink)}
.mm-card-status{display:inline-flex;align-items:center;gap:5px;font-size:11.5px;font-weight:600;border-radius:999px;padding:4px 10px}
.mm-card-status svg{width:11px;height:11px;flex-shrink:0}
.mm-card-status.locked{color:var(--ink-soft);background:var(--surface-2)}
.mm-card-status.open{color:var(--lav-ink);background:rgba(170,157,184,.16)}
.mm-card-status.done{color:var(--sage-ink);background:rgba(106,153,147,.14)}
.hc-row-icon{width:38px;height:38px;border-radius:50%;background:var(--surface-2);display:flex;align-items:center;justify-content:center;flex-shrink:0;color:var(--ink-soft)}
.hc-row-icon svg{width:17px;height:17px}
.hc-row-title{font-family:var(--font-head);font-weight:600;font-size:15.5px;color:var(--ink)}
.hc-row-sub{font-size:12px;color:var(--ink-soft);margin-top:1px}
.hc-row-chev{width:16px;height:16px;color:var(--ink-soft);flex-shrink:0}

.mm-row{display:flex;align-items:center;gap:8px;padding:10px 0;border-top:1px solid var(--line)}
.mm-row:first-child{border-top:none}
.mm-field{flex:1}
.mm-input{width:100%;font-size:13px;padding:8px 10px;border:1px solid var(--line);border-radius:10px;font-family:var(--sys)}
.mm-input:focus{outline:none;border-color:var(--lav);box-shadow:0 0 0 3px rgba(170,157,184,.18)}
.mm-err{font-size:10.5px;color:#a8443a;margin:3px 0 0}
.mm-btn{font-size:12.5px;font-weight:600;padding:8px 12px;border-radius:10px;border:none;background:var(--lav);color:#fff;cursor:pointer;flex-shrink:0;font-family:var(--sys)}
.mm-done{font-size:12.5px;color:var(--sage-ink);font-weight:600;flex:1}

.mm-code-habits-row{display:grid;grid-template-columns:1fr 1fr;gap:7px;margin:4px 0 14px}
.mm-code-habits-row.single{grid-template-columns:1fr}
.mm-half{display:flex;flex-direction:column;gap:8px}
.mm-half-title{font-family:var(--sys);font-weight:700;font-size:11.5px;color:var(--ink-soft);text-transform:uppercase;letter-spacing:.03em;margin:0}
.mm-half .mm-row{display:flex;flex-direction:column;align-items:stretch;gap:8px;padding:0;border-top:none}
.mm-half .mm-field{width:100%}
.mm-half .mm-btn{width:100%;padding:9px 12px;text-align:center}
.mm-half .mm-done{font-size:12px}
.hc-row-compact{position:relative;display:grid;grid-template-columns:auto 1fr auto;
  grid-template-areas:"icon title chev" "icon sub chev";align-items:center;column-gap:12px;row-gap:1px;
  background:var(--surface);border:1px solid var(--line);border-radius:16px;padding:12px 14px;
  box-shadow:var(--shadow);cursor:pointer;font-family:var(--sys);text-align:left;width:100%}
.hc-row-compact .hc-row-icon{grid-area:icon;width:48px;height:48px;margin:0;
  background:rgba(170,157,184,.3);color:#6E4FA0}
.hc-row-compact .hc-row-icon svg{width:25px;height:25px}
.hc-row-compact .hc-row-title{grid-area:title;align-self:end}
.hc-row-compact .hc-row-sub{grid-area:sub;align-self:start}
.hc-row-compact .hc-row-chev{grid-area:chev}

/* сегодня */
.chanchat-row{display:flex;gap:8px;justify-content:center;margin:0 0 14px}
.chanchat-btn{display:flex;align-items:center;gap:6px;font-family:var(--sys);font-size:12.5px;font-weight:600;
  color:var(--lav-ink);background:rgba(170,157,184,.12);border-radius:999px;padding:8px 16px;
  text-decoration:none;flex:1;max-width:160px;justify-content:center}
.chanchat-btn svg{width:14px;height:14px;flex-shrink:0}
#chanLinkBtn,#chatLinkBtn{border:1.5px solid #D9B44A;box-shadow:0 0 0 3px rgba(226,196,110,.22),0 3px 10px -2px rgba(212,169,60,.35);
  white-space:nowrap;max-width:190px}
.affirm-card{position:relative;display:flex;align-items:center;gap:16px;overflow:hidden;
  background:linear-gradient(90deg,var(--sage),var(--lav));border-radius:18px;padding:20px 22px;
  box-shadow:var(--shadow);color:#fff;margin:10px 0 18px}
.affirm-date{flex:0 0 auto;text-align:center;line-height:1;position:relative;z-index:1}
.affirm-date .num{font-family:var(--font-head);font-size:38px;font-weight:600;line-height:1}
.affirm-date .mon{font-size:10.5px;font-weight:600;letter-spacing:.05em;text-transform:uppercase;opacity:.85;margin-top:3px}
.affirm-divider{flex:0 0 auto;width:1px;align-self:stretch;background:rgba(255,255,255,.4)}
.mat-feature-icon.pin{background:transparent;border:none}
.mat-feature-icon.pin svg{width:36px;height:36px}
.affirm-date .dr{position:relative;width:70px;height:70px;margin:0 auto}
.affirm-date .dr svg{position:absolute;inset:0;width:100%;height:100%}
.affirm-date .dr-in{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center}
.affirm-date:not(.noring) .num{font-size:30px}
.affirm-date .dr-cap{display:inline-block;margin-top:7px;background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.5);border-radius:999px;padding:3px 9px;font-family:var(--sys);font-size:10px;font-weight:700;letter-spacing:.07em;color:#fff;white-space:nowrap}
.affirm-date .dr-cap b{color:#F3D58E;font-weight:800}
.affirm-date.noring .dr{width:auto;height:auto}
.affirm-date.noring .dr svg,.affirm-date.noring .dr-cap{display:none}
.affirm-date.noring .dr-in{position:static}
.affirm-body{flex:1;min-width:0;position:relative;z-index:1;text-align:center}
.affirm-body .txt{font-family:var(--font-head);font-style:italic;font-size:19px;font-weight:600;line-height:1.3}
.checklist{background:var(--surface);border:1px solid var(--line);border-radius:18px;padding:10px 12px;box-shadow:var(--shadow);margin-bottom:16px}
.hab{display:flex;align-items:center;gap:12px;padding:11px 10px;border-radius:12px;margin:2px 0;transition:.15s;cursor:pointer;-webkit-user-select:none;user-select:none;background:var(--surface-2)}
.hab.done{background:rgba(170,157,184,.14)}
.day-closed .hab:not(.done):not(.hab-off) .markvisual{border:none;background:rgba(224,82,95,.12)}
.day-closed .hab:not(.done):not(.hab-off) .markvisual::before,.day-closed .hab:not(.done):not(.hab-off) .markvisual::after{content:"";position:absolute;left:50%;top:50%;width:13px;height:2.4px;margin:-1.2px 0 0 -6.5px;border-radius:2px;background:#E0525F;transform:rotate(45deg)}
.day-closed .hab:not(.done):not(.hab-off) .markvisual::after{transform:rotate(-45deg)}
.hab.hab-off{cursor:default;opacity:.55}
.hab.hab-off .hab-text{color:var(--ink-soft)}
.habits-card .checklist{background:none;border:none;box-shadow:none;padding:12px 0 0;margin-bottom:0}
.markvisual{width:24px;height:24px;border-radius:50%;border:1.3px solid var(--ink-soft);background:var(--surface);
  display:flex;align-items:center;justify-content:center;flex-shrink:0;transition:.15s;overflow:hidden}
.markvisual svg{width:13px;height:13px;opacity:0;transition:.15s;flex-shrink:0}
.markwrap{position:relative;width:40px;height:40px;margin-left:-8px;flex-shrink:0}
.markwrap input{position:absolute;inset:0;opacity:0;margin:0;cursor:pointer;z-index:1}
.markwrap .markvisual{position:absolute;top:50%;left:50%;margin:-12px 0 0 -12px}
.markwrap input:checked + .markvisual, .markvisual.on{background:linear-gradient(135deg,var(--lav),var(--sage));border-color:transparent;
  animation:markpop .32s ease}
.markwrap input:checked + .markvisual svg, .markvisual.on svg{opacity:1}
@keyframes markpop{0%{transform:scale(.7)}55%{transform:scale(1.18)}100%{transform:scale(1)}}
@media (prefers-reduced-motion: reduce){
  .markwrap input:checked + .markvisual, .markvisual.on{animation:none}
}
.hab-text{font-size:15px;flex:1}
.hab.done .hab-text{color:var(--lav-ink);text-decoration:line-through;font-weight:500}
.habits-card{background:var(--surface);border:1px solid var(--line);border-radius:16px;padding:16px;margin:4px 0 14px;box-shadow:var(--shadow)}
.habits-card-top{display:flex;align-items:flex-start;justify-content:space-between;gap:10px;margin-bottom:10px}
.habits-card-top h3{margin:0;font-family:var(--font-head);font-weight:600;font-size:20px;color:var(--ink);line-height:1.25}
.hc-edit{display:inline-flex;align-items:center;gap:6px;background:var(--surface-2);border:none;border-radius:999px;
  padding:8px 14px;font-size:12.5px;font-weight:600;color:var(--lav-ink);cursor:pointer;font-family:var(--sys);flex-shrink:0}
.hc-edit svg{width:13px;height:13px;flex-shrink:0}
.hc-progress-row{font-size:13px;color:var(--ink-soft);margin-bottom:8px}
.hc-progress-row b{color:var(--sage-ink);font-weight:700}
.hc-bar-row{display:flex;align-items:center;gap:10px;margin-bottom:4px}
.hc-bar{flex:1;height:9px;border-radius:999px;background:var(--surface-2);overflow:hidden}
.hc-bar i{display:block;height:100%;border-radius:999px;background:var(--sage);transition:width .4s}
.hc-bar-pct{font-size:12.5px;font-weight:700;color:var(--ink-soft);flex-shrink:0}
.hc-time-row{display:flex;align-items:center;gap:12px;padding-top:12px;margin-top:8px;border-top:1px solid var(--line)}
.hc-time-icon{width:38px;height:38px;border-radius:50%;background:rgba(106,153,147,.14);display:flex;align-items:center;justify-content:center;flex-shrink:0}
.hc-time-icon svg{width:17px;height:17px;color:var(--sage-ink)}
.hc-time-val{font-family:var(--font-head);font-weight:600;font-size:18px;color:var(--ink);text-transform:uppercase;letter-spacing:.04em}
.hc-time-sub{font-size:11.5px;color:var(--ink-soft);margin-top:1px}
.hc-time-num{min-width:58px;height:54px;padding:0 8px;border-radius:14px;background:var(--sage);color:#fff;display:flex;flex-direction:column;align-items:center;justify-content:center;flex-shrink:0;box-shadow:0 6px 14px -6px rgba(63,102,96,.55)}
.hc-time-num b{font-family:var(--font-head);font-weight:700;font-size:24px;line-height:1}
.hc-time-num.missed{background:linear-gradient(135deg,#E2C47E,#C9A458);box-shadow:0 6px 14px -6px rgba(185,140,58,.6)}
.hc-time-num b.long{font-size:20px}
.hc-time-num span{font-family:var(--sys);font-size:9.5px;font-weight:600;letter-spacing:.04em;text-transform:uppercase;opacity:.9;margin-top:3px}
.habits-card-status{display:flex;align-items:flex-start;gap:8px;margin-top:10px;padding-top:10px;
  border-top:1px solid var(--line);font-size:13.5px;color:var(--ink-soft);line-height:1.4}
.hab-badge{display:inline-flex;align-items:center;gap:4px;font-size:11.5px;font-weight:600;color:var(--sage-ink);
  background:rgba(106,153,147,.14);border-radius:999px;padding:5px 10px;flex-shrink:0;white-space:nowrap}
.hab-badge svg{width:11px;height:11px;flex-shrink:0}
.hab-badge.sleep{color:var(--lav-ink);background:rgba(170,157,184,.16)}
.hab-badge.off{color:var(--ink-soft);background:var(--surface-2);font-weight:500}
.hcs-pill{font-size:12px;font-weight:700;color:var(--sage-ink);background:rgba(106,153,147,.13);
  border-radius:999px;padding:3px 10px;flex-shrink:0;margin-top:1px}
.editlink{background:none;border:none;color:var(--lav-ink);font-size:13.5px;font-weight:600;cursor:pointer;font-family:var(--sys)}
.pickcat{margin-bottom:20px}
.pickcat h4{font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--ink-soft);margin-bottom:9px}
.chipgrid{display:flex;flex-wrap:wrap;gap:8px}
.habchip{display:inline-flex;align-items:center;gap:6px;padding:8px 8px 8px 14px;border:1.5px solid var(--line);
  border-radius:999px;cursor:pointer;background:var(--surface);transition:background-color .15s,border-color .15s}
.habchip span.htxt{font-size:13px;color:var(--ink)}
.habchip.checked{background:var(--sage);border-color:var(--sage)}
.habchip.checked span.htxt{color:#fff}
.habchip .hinfo{width:19px;height:19px;border-radius:50%;border:1.5px solid var(--lav);background:var(--surface);color:var(--lav-ink);
  font-size:11px;font-weight:700;flex-shrink:0;cursor:pointer;display:flex;align-items:center;justify-content:center}
.habchip.checked .hinfo{background:rgba(255,255,255,.3);color:#fff}
.pickintro{background:var(--surface);padding:0 0 16px;font-size:12.5px;color:var(--ink-soft);text-align:center;line-height:1.5}
.pickintro p{margin:0 0 8px}
.pickintro p:last-child{margin-bottom:0;color:var(--sage-ink);font-weight:600}
.addhabit-btn{display:inline-flex;align-items:center;gap:6px;border:none;border-radius:999px;
  background:linear-gradient(135deg,#FDF0CB,#F0C869 55%,#D79F42);color:#3D2F10;box-shadow:0 8px 18px -10px rgba(176,125,42,.7);font-size:13px;font-weight:600;padding:9px 16px;
  cursor:pointer;font-family:var(--sys);margin-top:6px;transition:transform .1s}
.addhabit-btn:active{transform:scale(.97)}
.pick-cnt{display:flex;align-items:center;gap:12px;border-radius:16px;padding:12px 14px;margin:0 0 16px;background:linear-gradient(135deg,#F1F8F5,#E3F1EC);border:1.5px solid #BCD9D0}
.pick-cnt-n{flex:none;font:600 28px/1 'Cormorant Garamond',Georgia,serif;color:#B07D2A}
.pick-cnt-n small{font-size:16px;color:#C9A35A}
.pick-cnt-t{flex:1;min-width:0;font-size:13px;color:var(--ink);line-height:1.35}
.pick-cnt-t b{display:block;font-size:14px;font-weight:700}
.pick-cnt-dots{display:flex;gap:5px;margin-top:7px}
.pick-cnt-dots i{width:18px;height:6px;border-radius:9px;background:#CFE3DD}
.pick-cnt-dots i.on{background:linear-gradient(90deg,#F0C869,#D79F42)}
.pick-total{text-align:center;font-size:12.5px;font-weight:600;color:var(--sage-ink);margin:0 0 10px}
.savepick{width:100%;border:none;background:var(--lav);color:#fff;border-radius:999px;padding:13px;font-weight:600;
  font-size:13.5px;cursor:pointer;position:sticky;bottom:0}
.actions{display:flex;gap:10px;margin-top:16px;margin-bottom:10px}
.btn{flex:1;border:none;border-radius:999px;padding:13px;font-family:var(--sys);font-weight:600;
  font-size:14px;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:7px}
.btn svg{width:15px;height:15px}
.btn.primary{background:var(--lav);color:#fff}
.btn.primary.grad{background:linear-gradient(90deg,var(--lav),var(--sage))}
.btn.primary:disabled{background:var(--surface-2);color:var(--ink-soft);cursor:default}
.btn.primary.is-closed{background:var(--surface-2);color:var(--ink-soft)}
.btn.ghost{background:var(--surface);border:1px solid var(--line);color:var(--ink)}
.share-out{margin-top:14px;padding-bottom:calc(22px + env(safe-area-inset-bottom,0px))}
.share-out img{width:100%;border-radius:16px;border:1px solid var(--line);box-shadow:var(--shadow)}
@media (min-width:900px){
  .share-out img{width:260px;display:block;margin:0 auto}
}
/* окно «поделиться»: выше, картинка ужимается по высоте экрана – кнопка «Поделиться в чат» всегда видна */
.panel.info-panel.share-panel{max-height:calc(100vh - 24px);max-height:calc(100dvh - 24px)}
#shareOverlayBody{padding:14px 18px 0;overflow-y:auto;flex:1 1 auto;min-height:0}
.share-out img{display:block;margin:0 auto;width:auto;max-width:100%;object-fit:contain;
  max-height:calc(100vh - 200px - env(safe-area-inset-bottom,0px));max-height:calc(100dvh - 200px - env(safe-area-inset-bottom,0px))}
#shareOverlay{padding:12px}
.share-acts{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin-top:14px}
.share-acts .btn{width:auto;flex:1 1 0;max-width:200px;padding:10px 14px;font-size:13.5px}
.share-hint{margin:8px 0 0;text-align:center;font-size:11.5px;color:var(--ink-soft)}
.evening-rem{display:flex;gap:10px;border:1.5px dashed var(--line);border-radius:14px;padding:13px 15px;margin-top:14px}
.evening-rem svg{width:17px;height:17px;color:var(--sage-ink);flex-shrink:0;margin-top:1px}
.evening-rem .lead{font-size:13px;font-weight:600;color:var(--ink);margin-bottom:4px}
.evening-rem .txt{font-size:12.5px;color:var(--ink-soft);line-height:1.4}

/* материалы */
a.evt-row{display:flex;text-decoration:none;color:inherit;cursor:pointer}
.evt-row{display:flex;align-items:center;gap:10px;padding:13px;background:var(--surface);border:1px solid var(--line);box-shadow:var(--shadow);border-radius:16px;margin:10px 0}
.evt-row:first-of-type{border-top:none}
.evt-date{width:58px;flex-shrink:0;text-align:center;border-radius:12px;padding:9px 4px;color:#fff}
.evt-date .d{font-family:var(--font-head);font-size:32px;font-weight:600;line-height:1;color:#fff}
.evt-date .l{font-size:10px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;color:#fff;opacity:.9;margin-top:2px}
.evt-icon{width:32px;height:32px;border-radius:50%;background:rgba(170,157,184,.3);display:flex;align-items:center;justify-content:center;flex-shrink:0}
.evt-icon svg{width:15px;height:15px;color:#6E4FA0}
.evt-body{flex:1;min-width:0}
.evt-tag{display:flex;align-items:center;gap:5px;font-size:10.5px;color:var(--ink-soft);margin-bottom:1px}
.evt-tag svg{width:13px;height:13px;flex-shrink:0;color:#6E4FA0}
.evt-ttl{font-size:13.5px;font-weight:600}
.evt-meta{font-size:11px;color:var(--ink-soft);margin-top:1px}
.evt-go{display:inline-flex;align-items:center;gap:5px;color:var(--sage-ink);background:#fff;border:1.5px solid var(--sage);font-size:12px;font-weight:600;border-radius:999px;padding:8px 14px;flex-shrink:0;white-space:nowrap}
.evt-go svg{width:14px;height:14px;flex-shrink:0}
.evt-date.c-e0,.cal-day.ev.c-e0 span,.cal-dot.c-e0{background:linear-gradient(135deg,#6A9993,#AA9DB8)}
.evt-date.c-e1,.cal-day.ev.c-e1 span,.cal-dot.c-e1{background:linear-gradient(135deg,#AA9DB8,#8E7AA6)}
.evt-date.c-e2,.cal-day.ev.c-e2 span,.cal-dot.c-e2{background:linear-gradient(135deg,#CBBAA8,#C9A458)}
.evt-date.c-e3,.cal-day.ev.c-e3 span,.cal-dot.c-e3{background:linear-gradient(135deg,#6A9993,#3F6660)}
.evt-date.c-e4,.cal-day.ev.c-e4 span,.cal-dot.c-e4{background:linear-gradient(135deg,#B3A0C9,#7D62AE)}
.evt-date.c-e5,.cal-day.ev.c-e5 span,.cal-dot.c-e5{background:linear-gradient(135deg,#86B0A9,#9A86B4)}
.evt-date.c-e6,.cal-day.ev.c-e6 span,.cal-dot.c-e6{background:linear-gradient(135deg,#7FA8A1,#D2B57A)}
.evt-row.past{opacity:.85}
.evt-row.past .evt-date{filter:grayscale(.35);opacity:.8}
.evt-go.evt-rec{background:var(--sage);border-color:var(--sage);color:#fff}
.evt-row.has-pass{flex-wrap:wrap}.evt-row.past.has-pass{opacity:1}
.evt-pass{flex-basis:100%;display:flex;align-items:center;justify-content:space-between;gap:10px;padding:7px 7px 7px 14px;border-radius:999px;background:#F4F0F8;border:1px dashed #AA9DB8;font-size:13px;color:var(--ink);cursor:pointer}
.evt-pass-t{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.evt-pass b{font-weight:700;letter-spacing:.04em;user-select:all;-webkit-user-select:all}
.evt-copy{flex:none;border:none;border-radius:999px;padding:5px 10px;background:#8E82A3;color:#fff;font:600 11px/1 inherit;cursor:pointer}
.evt-copy.ok{background:var(--sage)}
.evt-bell{flex:none;width:30px;height:30px;border-radius:50%;background:#D6453D;color:#fff;display:flex;align-items:center;justify-content:center;
  box-shadow:0 0 0 4px rgba(214,69,61,.16);animation:bellRing 2.4s ease-in-out infinite;transform-origin:50% 15%}
.evt-bell svg{width:16px;height:16px}
.evt-bell-badge{position:absolute;top:-9px;right:-9px;width:26px;height:26px;border:2px solid #fff}
.evt-bell-badge svg{width:14px;height:14px}
.evt-row.is-soon{border-color:#E9A39E;box-shadow:0 0 0 3px rgba(214,69,61,.10),var(--shadow)}
.evt-soon-txt{display:block;font-size:11px;font-weight:700;color:#C23A33;margin-top:2px}
@keyframes bellRing{0%,60%,100%{transform:rotate(0)}8%{transform:rotate(14deg)}16%{transform:rotate(-12deg)}24%{transform:rotate(9deg)}32%{transform:rotate(-6deg)}40%{transform:rotate(3deg)}}
.evt-toast{position:fixed;left:50%;top:calc(12px + env(safe-area-inset-top,0px));transform:translate(-50%,-140%);z-index:60;width:calc(100% - 24px);max-width:440px;
  display:flex;align-items:center;gap:12px;background:#fff;border:1.5px solid #E9A39E;border-radius:18px;padding:12px 12px 12px 14px;
  box-shadow:0 18px 40px -16px rgba(0,0,0,.35);transition:transform .35s cubic-bezier(.2,.9,.3,1.2)}
.evt-toast.show{transform:translate(-50%,0)}
.evt-toast .evt-bell{width:40px;height:40px}
.evt-toast .evt-bell svg{width:20px;height:20px}
.evt-toast-body{flex:1;min-width:0;font-size:13px;line-height:1.35;color:var(--ink)}
.evt-toast-body b{display:block;font-size:14px}
.evt-toast-go{flex:none;border:1.5px solid #D79F42;border-radius:999px;padding:9px 13px;font-size:12px;font-weight:700;text-decoration:none;font-family:inherit}
.evt-row.is-soon .evt-go,.evt-toast-go{background:linear-gradient(135deg,#FDF0CB 0%,#F0C869 55%,#D79F42 100%);color:#3D2F10;border-color:#D79F42;animation:goldFlash 1.4s ease-in-out infinite}
@keyframes goldFlash{0%,100%{box-shadow:0 0 0 0 rgba(240,200,105,.0);filter:brightness(1)}50%{box-shadow:0 0 0 6px rgba(240,200,105,.45),0 0 18px 2px rgba(215,159,66,.55);filter:brightness(1.12)}}
.evt-toast-x{flex:none;background:none;border:none;color:var(--ink-soft);font-size:16px;cursor:pointer;padding:4px}
@media (prefers-reduced-motion:reduce){ .evt-bell,.evt-row.is-soon .evt-go,.evt-toast-go{animation:none} .evt-toast{transition:none} }
.evt-alert{display:flex;align-items:center;gap:12px;margin:0 0 16px;padding:14px;border-radius:18px;text-decoration:none;color:var(--ink);
  background:linear-gradient(135deg,#FFF8E8,#FBEBCB);border:1.5px solid #E9C46A;box-shadow:0 12px 26px -16px rgba(176,125,42,.6)}
.evt-alert[hidden]{display:none}
.evt-alert-ic{flex:none;width:42px;height:42px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#fff;
  background:#D6453D;box-shadow:0 0 0 4px rgba(214,69,61,.16);animation:bellRing 2.4s ease-in-out infinite;transform-origin:50% 15%}
.evt-alert-ic svg{width:21px;height:21px}
.evt-alert-tx{flex:1;min-width:0;display:flex;flex-direction:column}
.evt-alert-k{font-size:11px;font-weight:700;letter-spacing:.12em;text-transform:uppercase;color:#B07D2A}
.evt-alert-tx b{font-size:16px;font-weight:700;margin:2px 0;line-height:1.25}
.evt-alert-w{font-size:13px;color:var(--ink-soft)}
.evt-alert-go{flex:none;background:#4F7A75;color:#fff;border-radius:999px;padding:10px 14px;font-weight:700;font-size:13px;white-space:nowrap}
.evt-alert.is-live .evt-alert-go,.evt-alert.is-soon .evt-alert-go{background:linear-gradient(135deg,#FDF0CB 0%,#F0C869 55%,#D79F42 100%);color:#3D2F10;animation:goldFlash 1.4s ease-in-out infinite}
@media (prefers-reduced-motion:reduce){ .evt-alert-ic,.evt-alert-go{animation:none!important} }
.mat-layout{display:block}
@media (min-width:900px){
  .mat-layout{display:flex;gap:20px;align-items:flex-start}
  .mat-main{flex:1;min-width:0}
}
.search-filter-row{display:flex;gap:8px;align-items:flex-start;position:relative;margin:10px 0 16px}
.search-wrap{position:relative;flex:1;margin:0}
.search-box{width:100%;font-size:14px;color:var(--ink);background:var(--surface);border:1px solid var(--line);
  border-radius:14px;padding:13px 16px 13px 42px;box-shadow:var(--shadow);font-family:var(--sys)}
.search-icon{position:absolute;left:15px;top:50%;transform:translateY(-50%);width:16px;height:16px;color:var(--ink-soft)}
.search-drop{position:absolute;left:0;right:0;top:calc(100% + 6px);background:var(--surface);border:1px solid var(--line);
  border-radius:14px;box-shadow:var(--shadow);overflow:hidden;z-index:30}
.search-drop[hidden]{display:none}
.sr-item{display:flex;gap:10px;padding:11px 14px;cursor:pointer;font-size:13px;border-top:1px solid var(--line)}
.sr-item:first-child{border-top:none}
.sr-item:hover{background:var(--surface-2)}
.filters-toggle{display:flex;align-items:center;gap:10px;width:100%;background:var(--surface);border:1px solid var(--line);
  border-radius:14px;padding:13px 16px;font-size:14px;font-weight:600;color:var(--ink);cursor:pointer;
  font-family:var(--sys);box-shadow:var(--shadow);margin:0 0 16px}
.filters-toggle-icon{display:flex;color:var(--sage-ink);flex-shrink:0}
.filters-toggle-icon svg{width:17px;height:17px}
.filters-toggle-label{flex:1;text-align:left}
.filters-toggle-chev{display:flex;color:var(--ink-soft);flex-shrink:0;transition:transform .15s}
.filters-toggle-chev svg{width:16px;height:16px}
.filters-toggle.active{border-color:var(--sage);color:var(--sage-ink)}
.filters-toggle.active .filters-toggle-icon{color:var(--sage-ink)}
.filters-toggle.open .filters-toggle-chev{transform:rotate(180deg)}
.filters-panel{background:var(--surface-2);border:1px solid var(--line);border-radius:16px;padding:14px;margin:-10px 0 16px;
  display:flex;flex-direction:column;gap:12px}
.filters-panel[hidden]{display:none}
.filters-field{display:flex;align-items:center;justify-content:space-between;gap:10px}
.filters-label{font-size:13.5px;color:var(--ink-soft);flex-shrink:0}
.filters-select-wrap{position:relative;flex:1;max-width:200px}
.filters-select{width:100%;appearance:none;-webkit-appearance:none;font-family:var(--sys);font-size:13.5px;color:var(--ink);
  background:var(--surface);border:1px solid var(--line);border-radius:12px;padding:9px 30px 9px 12px;cursor:pointer}
.filters-select-chev{position:absolute;right:10px;top:50%;transform:translateY(-50%);width:14px;height:14px;
  color:var(--ink-soft);pointer-events:none}
.filters-actions{display:flex;align-items:center;justify-content:space-between;gap:10px;padding-top:4px;border-top:1px solid var(--line)}
.filters-reset{background:none;border:none;font-family:var(--sys);font-size:13px;font-weight:600;color:var(--lav-ink);
  cursor:pointer;padding:6px 0}
.filters-apply{background:var(--sage);border:none;border-radius:999px;color:#fff;font-family:var(--sys);font-size:13.5px;
  font-weight:600;padding:10px 22px;cursor:pointer}
.folder-back{display:inline-flex;align-items:center;gap:4px;font-size:12.5px;font-weight:600;color:var(--ink-soft);
  cursor:pointer;margin:2px 0 8px}
.filter-row{display:flex;flex-direction:column;gap:10px;margin:18px 0}
.filter-row .chipset{display:grid;grid-template-columns:repeat(auto-fill,minmax(102px,1fr));gap:10px}
#folderChips{gap:14px 6px;padding-top:7px}
.flabel{font-size:11px;text-transform:uppercase;letter-spacing:.06em;color:var(--ink-soft);width:100%}
.chip{font-size:12.5px;font-weight:500;color:var(--ink);background:var(--surface);border:1px solid var(--line);
  border-radius:999px;padding:6px 13px;cursor:pointer;font-family:var(--sys)}
.chip.active{background:var(--lav);border-color:var(--lav);color:#fff}
.chip.folder{position:relative;display:flex;align-items:center;justify-content:center;gap:6px;text-align:center;font-size:13px;
  font-weight:600;border-radius:4px 12px 12px 12px;padding:10px 8px;min-height:42px;border:none;
  box-shadow:0 6px 14px -8px rgba(30,52,50,.45)}
/* «ушко» папки сверху слева */
.chip.folder{border:1px solid #E2C46E}
.chip.folder::before{content:"";position:absolute;left:-1px;top:-8px;width:44%;height:9px;background:inherit;
  border:1px solid #E2C46E;border-bottom:none;border-radius:7px 9px 0 0}
.chip.folder.active,.chip.folder.active::before{border-color:#C9A13F}
.chip.folder.active{background:linear-gradient(135deg,#F3DC94 0%,#E2BE62 45%,#C9A13F 100%);color:#4A3560;
  box-shadow:0 8px 20px -8px rgba(110,80,20,.65),inset 0 1px 0 rgba(255,255,255,.6)}
.chip.folder.active::before{background:#F0D88C}
/* лёгкий фиолетовый градиент по золоту (без анимации) */
.chip.folder.active::after{content:"";position:absolute;inset:0;border-radius:inherit;pointer-events:none;
  background:linear-gradient(135deg,rgba(150,110,205,0) 35%,rgba(150,110,205,.30) 100%)}
.chip.folder.active[data-f="__fav__"] svg{color:#B3415A}
.chip.folder[data-f="__fav__"] svg{width:15px;height:15px;flex-shrink:0;color:#D9707A}

.mcard{background:var(--surface);border:1px solid var(--line);box-shadow:0 2px 8px -4px rgba(51,46,61,.18);border-radius:14px;padding:16px;cursor:pointer;
  display:flex;gap:14px;align-items:flex-start}
.mcard[hidden]{display:none}
.dot{width:36px;height:36px;border-radius:50%;flex-shrink:0;overflow:hidden}
.dot img{width:100%;height:100%;object-fit:cover}
.mcard.mila .dot{background:var(--lav)} .mcard.maria .dot{background:var(--sage)}
.mcard.anna .dot{background:var(--sand)} .mcard.extra .dot{background:linear-gradient(135deg,var(--lav),var(--sage) 55%,var(--sand))}
.mcard .body{flex:1;min-width:0}
.mcard h3{font-size:16.5px;font-weight:600;text-transform:uppercase}
.mcard .topics{font-size:12px;color:var(--ink-soft);margin-top:2px}
.mcard .foot{display:flex;justify-content:space-between;font-size:11.5px;color:var(--ink-soft);margin-top:8px}

/* профиль */
.avatar-row{display:flex;flex-direction:column;align-items:center;margin:14px 0 20px}
.avatar{width:84px;height:84px;border-radius:50%;background:linear-gradient(135deg,var(--lav),var(--sand));
  display:flex;align-items:center;justify-content:center;color:#fff;position:relative;cursor:pointer}
.avatar svg{width:28px;height:28px}
.avatar .remove{position:absolute;top:-2px;right:-2px;width:22px;height:22px;border-radius:50%;background:var(--surface);
  border:1.5px solid var(--line);display:flex;align-items:center;justify-content:center;cursor:pointer;color:var(--ink-soft)}
.avatar .remove svg{width:11px;height:11px}
.avatar .camera{position:absolute;bottom:-2px;right:-2px;width:26px;height:26px;background:var(--surface);
  border:1px solid var(--line);border-radius:50%;display:flex;align-items:center;justify-content:center;color:var(--ink-soft)}
.avatar .camera svg{width:13px;height:13px}
.avatar img{position:absolute;inset:0;width:100%;height:100%;border-radius:50%;object-fit:cover}
.field{margin-bottom:14px}
.field label{display:block;font-size:11.5px;color:var(--ink-soft);margin-bottom:6px;text-transform:uppercase;letter-spacing:.05em}
.field input, .field textarea{
  width:100%;font-family:var(--sys);font-size:14px;color:var(--ink);background:var(--surface);
  border:1px solid var(--line);border-radius:12px;padding:11px 14px;resize:none
}
.field textarea{min-height:76px}
.optional{font-size:11px;color:var(--ink-soft);font-style:italic;font-family:var(--sys);margin:-10px 0 18px}
.sectitle{font-size:13px;font-weight:600;color:var(--ink-soft);text-transform:uppercase;letter-spacing:.06em;margin:22px 0 12px}
.profcard{background:var(--surface);border:1px solid var(--line);border-radius:18px;padding:20px;box-shadow:var(--shadow);margin-bottom:18px}
.profcard .sectitle{margin-top:0}
.v3{display:flex;align-items:center;gap:13px;cursor:pointer}
.v3-txt{flex:1;font-size:14px;font-weight:600}
.v3-txt small{display:block;font-weight:400;font-size:11.5px;color:var(--ink-soft);margin-top:1px}
.prof-tiles{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin:-8px 0 0}
.prof-tile{display:flex;align-items:center;gap:8px;background:var(--surface);border:1px solid var(--line);border-radius:18px;
  padding:12px 10px;box-shadow:var(--shadow);cursor:pointer;text-decoration:none;color:var(--ink);font-family:var(--sys);
  font-size:13.5px;font-weight:600;text-align:left;min-width:0;-webkit-tap-highlight-color:transparent}
.prof-tile:active{transform:scale(.98)}
.prof-tile .pt-ic{width:36px;height:36px;border-radius:50%;display:flex;align-items:center;justify-content:center;flex-shrink:0}
.prof-tile .pt-ic svg{width:18px;height:18px}
.prof-tile .pt-ic.lav{background:#EFE9F3;color:var(--lav-ink)}
.prof-tile .pt-ic.sage{background:#E5EEEC;color:var(--sage-ink)}
.prof-tile .pt-lbl{flex:1;min-width:0;line-height:1.25;overflow-wrap:anywhere}
.prof-tile .chev{width:14px;height:14px;color:var(--ink-soft);flex-shrink:0}
.v3 .chev{width:16px;height:16px;color:var(--ink-soft);flex-shrink:0}
.editform .field:last-of-type{margin-bottom:0}
.editform .savebtn{width:100%;border:none;background:var(--lav);color:#fff;border-radius:999px;padding:12px;
  font-weight:600;font-size:13.5px;cursor:pointer;margin-top:4px}
.evcard{background:var(--surface);border:1px solid var(--line);border-radius:18px;overflow:hidden;box-shadow:var(--shadow);margin-bottom:12px}
.evcard .ph{height:150px;background:linear-gradient(135deg,var(--sage),var(--lav));background-size:cover;background-position:center}
.evcard .b{display:flex;gap:14px;padding:16px}
.evcard .datebadge{flex-shrink:0;width:64px;min-height:56px;border-radius:14px;background:var(--surface-2);
  display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:6px 4px}
.evcard .datebadge .num{font-family:var(--font-head);font-size:30px;font-weight:600;color:var(--lav-ink);line-height:1}
.evcard .datebadge .mon{font-size:10.5px;color:var(--ink-soft);margin-top:2px}
.evcard .info{flex:1;min-width:0}
.evcard .info h4{font-family:var(--sys);font-size:15.5px;font-weight:600;margin:0 0 4px}
.evcard .place{display:flex;align-items:center;gap:4px;font-size:12.5px;color:var(--ink-soft);margin-bottom:8px}
.evcard .place svg{width:13px;height:13px;flex-shrink:0}
.evcard .desc{font-size:13px;color:var(--ink-soft);line-height:1.5;margin:0 0 8px}
.evcard a{display:inline-flex;align-items:center;gap:5px;font-size:12.5px;font-weight:600;color:var(--lav-ink);text-decoration:none}

/* overlays – центрированное модальное окно с цветной шапкой */
.overlay{position:fixed;inset:0;background:rgba(26,21,33,.5);display:flex;align-items:center;justify-content:center;
  z-index:40;opacity:0;pointer-events:none;transition:.2s;padding:20px}
.overlay.open{opacity:1;pointer-events:auto}
.panel{position:relative;background:var(--surface);width:100%;max-width:460px;border-radius:24px;overflow:hidden;
  max-height:min(640px,86vh);display:flex;flex-direction:column;transform:scale(.95);transition:.2s;
  box-shadow:0 30px 70px -24px rgba(0,0,0,.45)}
.overlay.open .panel{transform:scale(1)}
.panel-head2{position:relative;background:linear-gradient(135deg,var(--lav),var(--sage) 130%);padding:20px 50px 18px 22px;color:#fff;flex-shrink:0}
.panel-head2.has-back{padding-left:64px}
.panel-head2.has-back .close-x{display:none}
.panel-head2 .eyebrow2{font-family:var(--sys);font-style:italic;font-size:12px;opacity:.85;margin:0 0 4px}
.panel-head2 h2{font-size:19px;color:#fff}
.close-x{position:absolute;top:50%;right:10px;transform:translateY(-50%);background:rgba(255,255,255,.22);border:none;width:40px;height:40px;
  border-radius:50%;color:#fff;font-size:15px;cursor:pointer;display:flex;align-items:center;justify-content:center}
.back-arrow{position:absolute;top:50%;left:10px;transform:translateY(-50%);background:rgba(255,255,255,.22);border:none;width:40px;height:40px;
  border-radius:50%;color:#fff;font-size:17px;cursor:pointer;display:flex;align-items:center;justify-content:center}
#overlayBody{padding:18px 22px calc(22px + env(safe-area-inset-bottom,0px));overflow-y:auto}
.info-panel{max-width:400px;max-height:min(480px,80vh)}
.info-close{top:14px;transform:none;background:var(--surface-2);border:1px solid var(--line);color:var(--ink-soft)}
#infoOverlayBody{padding:46px 22px calc(20px + env(safe-area-inset-bottom,0px));overflow-y:auto}
#infoOverlayBody .info-title{font-size:18px;font-weight:600;color:var(--ink);margin:0 0 12px}
.info-meta{display:flex;gap:8px;margin-bottom:12px}
.info-meta>div{flex:1;background:var(--surface-2);border-radius:12px;padding:9px 12px}
.info-meta .lbl{font-size:10.5px;text-transform:uppercase;letter-spacing:.05em;color:var(--sage-ink);font-weight:600;margin-bottom:3px}
.info-meta .val{font-size:12.5px;color:var(--ink);line-height:1.3}
#infoOverlayBody .info-desc{font-size:13px;color:var(--ink-soft);line-height:1.55}
#infoOverlayBody .info-rules{margin-top:10px}
#infoOverlayBody .info-rule{font-size:13px;color:var(--ink);padding:10px 0;border-top:1px solid var(--line)}
#infoOverlayBody .info-rule:first-child{border-top:none;padding-top:4px}
.info-why{margin-top:14px;padding-top:14px;border-top:1px solid var(--line)}
.info-why-lbl{font-size:10.5px;text-transform:uppercase;letter-spacing:.05em;color:var(--sage-ink);font-weight:600;margin-bottom:5px}
.info-why-txt{font-size:12.5px;color:var(--ink-soft);line-height:1.55;font-style:italic}
.sub{color:var(--ink-soft);font-size:13px;margin:2px 0 18px}
.mat{display:flex;align-items:center;gap:12px;padding:13px 14px;background:var(--surface);border:1px solid var(--line);box-shadow:0 2px 8px -4px rgba(51,46,61,.18);border-radius:14px;margin:7px 0}
.mat:first-of-type{border-top:none}
.mat.is-locked{opacity:.55}
.mat-icon{width:34px;height:34px;border-radius:10px;background:var(--surface-2);flex-shrink:0;display:flex;align-items:center;justify-content:center}
.mat-icon svg{width:16px;height:16px;flex-shrink:0}
.mat-body{flex:1;min-width:0}
.mat-title{font-size:14px;font-weight:500;line-height:1.35}
.mat-tags{font-size:12.5px;color:var(--ink-soft);margin-top:3px}
.mat-embed{margin:4px 0 10px;position:relative}
.mat-embed-loading{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;background:#fff;border-radius:12px;z-index:1;transition:opacity .25s ease}
.mat-embed-loading.hide{opacity:0;pointer-events:none}
.mat-spinner{width:26px;height:26px;border-radius:50%;border:3px solid var(--line);border-top-color:var(--sage);animation:matSpin .8s linear infinite}
@keyframes matSpin{to{transform:rotate(360deg)}}
.mat-embed-fallback{display:block;text-align:center;font-size:11.5px;color:var(--ink-soft);margin-top:8px;flex-shrink:0}
.aud-acts{display:flex;gap:8px;margin-top:12px}
.aud-btn{flex:1;display:inline-flex;align-items:center;justify-content:center;gap:7px;border:1.5px solid var(--sage);background:var(--surface);color:var(--sage-ink);border-radius:999px;padding:10px 12px;font-family:var(--sys);font-size:13px;font-weight:600;cursor:pointer}
.aud-btn svg{width:16px;height:16px;flex-shrink:0}
.aud-btn:disabled{opacity:.55;cursor:default}
.aud-msg{font-size:12px;color:var(--ink-soft);text-align:center;margin-top:8px}
.panel.force-tall{height:min(640px,86vh)}
#overlayBody.no-scroll{overflow:hidden;display:flex;flex-direction:column;flex:1;min-height:0}
#overlayBody.no-scroll > *{flex-shrink:0}
#overlayBody.no-scroll .mat-embed.is-frame{flex:1;min-height:0;display:flex;flex-direction:column;margin-bottom:0}
.mat-embed.is-frame iframe{flex:1;width:100%;min-height:0;border:1px solid var(--line);border-radius:12px;display:block}
.mat-status{font-size:12px;font-weight:600;padding:4px 10px;border-radius:999px;white-space:nowrap;align-self:flex-start;display:inline-flex;align-items:center;gap:4px}
.mat-status svg{width:11px;height:11px;flex-shrink:0}
.mat-status.open{background:var(--surface-2);color:var(--sage-ink)}
.mat-status.locked{background:var(--surface-2);color:var(--ink-soft)}
.mat-new{display:inline-block;margin-left:6px;font-size:10px;font-weight:700;color:#fff;background:var(--lav);
  border-radius:999px;padding:2px 7px;vertical-align:middle}
.note{font-size:12.5px;color:var(--ink-soft);background:var(--surface-2);border-radius:10px;padding:10px 14px;margin-top:4px;line-height:1.5}
.mlist-title{display:flex;align-items:center;gap:10px;margin:4px 0 10px}
.mlist-title::before,.mlist-title::after{content:"";flex:1;height:1px;background:var(--line)}
.mlist-title span{font-family:var(--font-head);font-weight:600;font-size:15px;letter-spacing:.02em;text-transform:uppercase;color:var(--ink);white-space:nowrap}
.mat-more-btn{display:block;width:100%;margin:6px 0 4px;padding:11px;border:1.5px solid var(--line);border-radius:999px;
  background:var(--surface);color:var(--lav-ink);font-size:13px;font-weight:600;cursor:pointer;font-family:var(--sys)}
.mat-feature{display:flex;align-items:center;gap:12px;width:100%;text-align:left;padding:14px;background:var(--surface);
  border:1px solid var(--line);box-shadow:var(--shadow);border-radius:16px;margin:12px 0;cursor:pointer;font-family:var(--sys)}
.mat-feature-icon{width:48px;height:48px;border-radius:50%;background:var(--surface-2);display:flex;align-items:center;
  justify-content:center;flex-shrink:0;color:var(--sage-ink)}
.mat-feature-icon svg{width:22px;height:22px}
.mat-feature-body{flex:1;min-width:0}
.mat-feature-title{font-family:var(--font-head);font-weight:600;font-size:15px;color:var(--ink);text-transform:uppercase}
.mat-feature-desc{font-size:12px;color:var(--ink-soft);margin-top:3px;line-height:1.4}
.mat-feature-arrow{width:36px;height:36px;border-radius:50%;background:rgba(170,157,184,.16);display:flex;align-items:center;
  justify-content:center;flex-shrink:0;color:var(--lav-ink)}
.mat-feature-arrow svg{width:16px;height:16px}
.fav-card{display:flex;align-items:center;gap:12px;width:100%;text-align:left;padding:14px;background:var(--surface);
  border:1px solid var(--line);box-shadow:var(--shadow);border-radius:16px;margin:14px 0;cursor:pointer;font-family:var(--sys)}
.fav-card-icon{width:48px;height:48px;border-radius:50%;background:rgba(170,157,184,.16);display:flex;align-items:center;
  justify-content:center;flex-shrink:0;color:var(--lav-ink)}
.fav-card-icon svg{width:22px;height:22px}
.fav-card .fav-card-icon{background:rgba(217,112,122,.13);color:#D9707A}
.fav-card .fav-card-icon svg{fill:rgba(217,112,122,.22)}
.fav-card-title{flex:1;min-width:0;font-family:var(--font-head);font-weight:600;font-size:18px;color:var(--ink);line-height:1.3;text-transform:uppercase;letter-spacing:.04em}
.fav-card-btn{display:flex;align-items:center;gap:4px;flex-shrink:0;background:var(--surface-2);border:none;border-radius:999px;
  padding:9px 16px;font-family:var(--sys);font-size:13px;font-weight:600;color:var(--lav-ink)}
.fav-card-btn svg{width:14px;height:14px}
.nt-card{background:var(--surface);border:1px solid var(--line);border-radius:18px;box-shadow:var(--shadow);padding:14px;margin-top:12px}
.nt-head{display:flex;align-items:center;gap:12px}
.nt-ic{width:48px;height:48px;border-radius:50%;background:rgba(106,153,147,.14);color:#4F7A75;display:flex;align-items:center;justify-content:center;flex-shrink:0}
.nt-ic svg{width:21px;height:21px}
.nt-title{flex:1;min-width:0;font-family:var(--font-head);font-weight:600;font-size:18px;text-transform:uppercase;letter-spacing:.04em;color:var(--ink);line-height:1.3}
.nt-day{font-family:var(--sys);font-size:12px;color:var(--ink-soft);background:var(--surface-2);border-radius:999px;padding:5px 10px;flex-shrink:0}
.nt-area{display:block;width:100%;box-sizing:border-box;margin-top:12px;border:1px solid var(--line);background:var(--surface-2);border-radius:14px;padding:11px 13px;font-family:var(--sys);font-size:14.5px;color:var(--ink);min-height:62px;resize:none;line-height:1.4;outline:none;overflow:hidden}
.nt-area:focus{border-color:rgba(106,153,147,.55);background:var(--surface)}
.nt-row{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-top:8px}
.nt-hint{font-family:var(--sys);font-size:12px;color:var(--ink-soft)}
.nt-hint.ok{color:var(--sage-ink)}
.nt-hint.warn{color:#B3415A}
.nt-save{border:none;background:linear-gradient(135deg,var(--lav),var(--sage));color:#fff;font-family:var(--sys);font-weight:600;font-size:13px;border-radius:999px;padding:8px 16px;cursor:pointer;flex-shrink:0}
.nt-save:disabled{opacity:.55;cursor:default}
.nt-save.ghost{background:var(--surface-2);color:var(--ink)}
.nt-prev{margin-top:12px;border-top:1px solid var(--line);padding-top:10px}
.nt-prev-h{display:flex;justify-content:space-between;width:100%;border:none;background:none;padding:0;cursor:pointer;font-family:var(--sys);font-size:12.5px;font-weight:600;color:var(--sage-ink)}
.nt-item{display:flex;gap:10px;align-items:flex-start;padding:9px 0;border-bottom:1px dashed var(--line)}
.nt-item:last-child{border-bottom:none;padding-bottom:2px}
.nt-d{flex-shrink:0;width:44px;text-align:center;background:rgba(170,157,184,.16);color:#6E4FA0;border-radius:10px;padding:4px 0;font-family:var(--sys);font-size:11px;font-weight:600;line-height:1.2}
.nt-d b{display:block;font-size:15px}
.nt-t{flex:1;min-width:0;font-family:var(--sys);font-size:13.5px;color:var(--ink);line-height:1.4;white-space:pre-wrap;word-break:break-word;padding-top:2px}
.nt-ed{flex-shrink:0;border:none;background:none;color:var(--ink-soft);cursor:pointer;padding:3px;border-radius:8px;display:flex}
.nt-ed svg{width:16px;height:16px}
.nt-edit{flex:1;min-width:0}
.nt-edit .nt-area{margin-top:0;min-height:54px}
.nt-edit .nt-row{justify-content:flex-end}
.nt-strip{display:flex;gap:6px;margin-top:12px;overflow-x:auto;padding:2px 2px 4px;scrollbar-width:none;-webkit-overflow-scrolling:touch}
.nt-strip::-webkit-scrollbar{display:none}
.nt-strip:empty{display:none}
.nt-chip{flex-shrink:0;width:34px;height:34px;border-radius:50%;border:none;display:flex;align-items:center;justify-content:center;font-family:var(--sys);font-size:12.5px;font-weight:600;background:var(--surface-2);color:var(--ink-soft);position:relative;cursor:pointer;padding:0}
.nt-chip.has::after{content:"";position:absolute;bottom:3px;left:50%;margin-left:-2.5px;width:5px;height:5px;border-radius:50%;background:var(--sage)}
.nt-chip.today{box-shadow:inset 0 0 0 1.5px rgba(106,153,147,.6);color:var(--sage-ink)}
.nt-chip.on{background:linear-gradient(135deg,var(--lav),var(--sage));color:#fff;box-shadow:none}
.nt-chip.on::after{background:#fff}
.nt-chip:disabled{opacity:.4;cursor:default}
.mitem{position:relative;display:flex;align-items:center;gap:12px;padding:12px;background:var(--surface);border:1px solid var(--line);box-shadow:var(--shadow);border-radius:16px;margin:10px 0;cursor:pointer}
.mitem.is-locked{cursor:pointer}
.mitem.is-locked .mitem-thumb,.mitem.is-locked .mitem-title,.mitem.is-locked .mitem-author,.mitem.is-locked .mitem-meta{opacity:.55}
.mitem-lock{position:absolute;top:8px;right:8px;width:30px;height:30px;border:none;background:transparent;display:flex;align-items:center;justify-content:center;color:var(--lav-ink);cursor:pointer;z-index:1}
.mitem-lock svg{width:17px;height:17px}
.mlock-note{margin-top:6px;font-size:12.5px;font-weight:600;color:var(--lav-ink);background:rgba(170,157,184,.16);border-radius:10px;padding:6px 10px;display:inline-block}
.mitem-fav{position:absolute;top:8px;right:8px;width:30px;height:30px;border:none;background:transparent;display:flex;align-items:center;justify-content:center;color:var(--ink-soft);cursor:pointer;z-index:1}
.mitem-fav svg{width:18px;height:18px}
.mitem-fav.on{color:#E0525F}
.mitem-thumb{width:58px;height:58px;border-radius:13px;flex-shrink:0;display:flex;align-items:center;justify-content:center;position:relative}
.mitem-play{width:28px;height:28px;border-radius:50%;background:rgba(255,255,255,.92);display:flex;align-items:center;justify-content:center}
.mitem-play svg{width:12px;height:12px;color:var(--ink);margin-left:1px}
.mitem-doc svg{width:20px;height:20px;color:#fff}
.mitem-body{flex:1;min-width:0}
.mitem-title{font-size:14px;font-weight:600;line-height:1.3;padding-right:26px}
.mitem-author{font-size:12px;color:var(--ink-soft);margin-top:2px}
.mitem-meta{display:flex;align-items:center;gap:5px;font-size:11.5px;color:var(--ink-soft);margin-top:4px}
.mitem-meta svg{width:12px;height:12px;flex-shrink:0}

/* finish-day modal */
.fd-overlay{position:fixed;inset:0;background:rgba(26,21,33,.5);display:flex;align-items:center;justify-content:center;
  z-index:50;opacity:0;pointer-events:none;transition:.2s;padding:20px}
.fd-overlay.open{opacity:1;pointer-events:auto}
.fd-card{width:100%;max-width:330px;background:linear-gradient(170deg,var(--lav) 0%,var(--sage) 120%);
  border-radius:26px;padding:30px 24px 24px;text-align:center;color:#fff;transform:scale(.96);transition:.22s;
  box-shadow:0 24px 60px -20px rgba(0,0,0,.4)}
.fd-overlay.open .fd-card{transform:scale(1)}
.fd-moon{width:42px;height:42px;margin:0 auto 12px}
.fd-day{font-size:12.5px;opacity:.85;margin-bottom:6px}
.fd-praise{font-family:var(--sys);font-weight:600;font-size:22px;margin-bottom:16px}
.fd-stat{background:rgba(255,255,255,.16);border-radius:14px;padding:13px;margin-bottom:14px}
.fd-stat .num{font-family:var(--sys);font-size:24px;font-weight:600;font-variant-numeric:tabular-nums}
.fd-stat .lbl{font-size:11px;opacity:.85;margin-top:2px}
.fd-quote{font-family:var(--sys);font-style:italic;font-size:13px;line-height:1.5;opacity:.95;margin-bottom:12px}
.fd-btn{width:100%;background:rgba(255,255,255,.95);color:var(--lav-ink);border:none;border-radius:999px;
  padding:12px;font-weight:600;font-size:13px;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:7px}
.fd-btn svg{width:14px;height:14px}

/* модалка: получение звезды */
.star-overlay{position:fixed;inset:0;background:rgba(26,21,33,.5);display:flex;align-items:center;justify-content:center;
  z-index:50;opacity:0;pointer-events:none;transition:.2s;padding:20px}
.star-overlay.open{opacity:1;pointer-events:auto}
.star-card{width:100%;max-width:300px;background:var(--surface);border-radius:22px;padding:26px 22px;text-align:center;
  transform:scale(.96);transition:.22s;box-shadow:0 24px 60px -20px rgba(0,0,0,.4)}
.star-overlay.open .star-card{transform:scale(1)}
.star-eyebrow{font-size:11px;color:var(--ink-soft);text-transform:uppercase;letter-spacing:.07em;margin-bottom:10px}
.star-big{font-size:46px;margin-bottom:8px;line-height:1}
.star-card h2{font-size:16px;font-weight:700;margin:0 0 14px;font-family:var(--sys)}
.star-progress{display:flex;justify-content:center;gap:10px;margin-bottom:18px}
.star-progress span{font-size:24px;filter:grayscale(1);opacity:.3}
.star-progress span.on{filter:none;opacity:1}
.star-card button{width:100%;border:none;background:var(--sage);color:#fff;border-radius:999px;padding:13px;
  font-weight:600;font-size:13.5px;cursor:pointer;font-family:var(--sys)}

/* модалка: создать/редактировать привычку */
.hm-backdrop{position:fixed;inset:0;z-index:55;background:rgba(51,46,61,.35);backdrop-filter:blur(4px);-webkit-backdrop-filter:blur(4px);
  display:flex;align-items:center;justify-content:center;padding:16px;opacity:0;pointer-events:none;transition:.2s}
.hm-backdrop.open{opacity:1;pointer-events:auto}
.hm-card{max-width:440px;width:100%;border-radius:24px;padding:24px;background:var(--surface);
  display:flex;flex-direction:column;gap:20px;transform:scale(.96);transition:.2s;
  box-shadow:0 30px 70px -24px rgba(51,46,61,.4);max-height:88vh;overflow-y:auto;font-family:var(--sys)}
.hm-backdrop.open .hm-card{transform:scale(1)}
.hm-head{display:flex;justify-content:space-between;align-items:center}
.hm-title{font-weight:500;font-size:18px;color:var(--ink)}
.hm-close{background:none;border:none;color:var(--ink-soft);font-size:16px;cursor:pointer;line-height:1;padding:4px}
@media (hover:hover){ .hm-close:hover{color:var(--ink)} }
.hm-row1{display:flex;align-items:center;gap:12px}
.hm-nameinput{width:100%;height:48px;border-radius:16px;padding:0 16px;background:var(--surface-2);
  border:1px solid var(--line);font-weight:500;font-size:14px;color:var(--ink);font-family:var(--sys)}
.hm-nameinput::placeholder{color:var(--ink-soft)}
.hm-days-head{font-weight:500;font-size:14px;color:var(--ink)}
.hm-days-sub{font-size:12px;color:var(--ink-soft);margin:1px 0 10px}
.hm-daysgrid{display:flex;align-items:center;justify-content:space-between;gap:4px}
.hm-day{width:40px;height:40px;border-radius:50%;display:flex;align-items:center;justify-content:center;
  font-size:12px;font-weight:500;transition:.15s;border:none;cursor:pointer;background:var(--surface-2);color:var(--ink-soft);font-family:var(--sys)}
.hm-day.active{background:var(--lav);color:#fff}
@media (hover:hover){ .hm-day:not(.active):hover{background:var(--line)} }
.hm-qty{background:var(--surface-2);border-radius:16px;padding:16px;border:1px solid var(--line);display:flex;flex-direction:column;gap:0}
.hm-qty-head{display:flex;justify-content:space-between;align-items:center;gap:10px}
.hm-qty-title{font-weight:500;font-size:14px;color:var(--ink)}
.hm-qty-sub{font-size:12px;color:var(--ink-soft);margin-top:2px}
.hm-switch{position:relative;width:42px;height:24px;border-radius:999px;background:var(--line);
  border:none;cursor:pointer;flex-shrink:0;transition:.2s;padding:0}
.hm-switch::after{content:"";position:absolute;top:2px;left:2px;width:20px;height:20px;border-radius:50%;
  background:#fff;box-shadow:0 1px 3px rgba(51,46,61,.3);transition:.2s}
.hm-switch.on{background:var(--lav)}
.hm-switch.on::after{transform:translateX(18px)}
.hm-qty-expand{display:flex;flex-direction:column;gap:12px;overflow:hidden;max-height:300px;opacity:1;
  transition:max-height .25s ease,opacity .2s ease,padding-top .25s ease,margin-top .25s ease;
  padding-top:12px;margin-top:12px;border-top:1px solid var(--line)}
.hm-qty-expand.collapsed{max-height:0;opacity:0;padding-top:0;margin-top:0;border-top-color:transparent;pointer-events:none}
.hm-qty-line{display:flex;justify-content:space-between;align-items:center}
.hm-qty-line .lbl{font-size:14px;color:var(--ink-soft)}
.hm-stepper{display:inline-flex;align-items:center;gap:12px;background:var(--surface-2);border-radius:999px;padding:4px 12px;font-size:14px;font-weight:500;color:var(--ink)}
.hm-stepper button{background:none;border:none;font-size:16px;color:var(--ink);cursor:pointer;width:18px;height:18px;
  display:flex;align-items:center;justify-content:center;line-height:1;font-family:var(--sys)}
.hm-stepper-input{border:none;background:transparent;text-align:center;width:34px;font-size:14px;font-weight:500;
  color:var(--ink);font-family:var(--sys);padding:0;-moz-appearance:textfield}
.hm-stepper-input::-webkit-outer-spin-button,.hm-stepper-input::-webkit-inner-spin-button{-webkit-appearance:none;margin:0}
.hm-unit-input{border:1px solid var(--line);background:var(--surface);border-radius:999px;text-align:right;
  font-size:14px;font-weight:500;color:var(--ink);width:84px;padding:5px 12px;font-family:var(--sys)}
.hm-unit-input::placeholder{color:var(--ink-soft)}
.hm-unit-input:focus{outline:none;border-color:var(--lav)}
.hm-footer{display:flex;flex-direction:column;gap:8px}
.hm-save{width:100%;padding:13.5px;background:var(--lav);color:#fff;border:none;border-radius:16px;font-weight:500;
  font-size:14px;cursor:pointer;transition:transform .1s;font-family:var(--sys)}
.hm-save:active{transform:scale(.98)}
.hm-delete{width:100%;padding:11px;border-radius:12px;font-weight:500;font-size:13px;border:none;cursor:pointer;
  font-family:var(--sys);transition:background-color .15s;background:#fef2f2;color:#ef4444}
@media (hover:hover){ .hm-delete:hover{background:#fee2e2} }
.byhab-row{display:flex;align-items:center;gap:10px;padding:10px 0;border-top:1px solid var(--line)}
.byhab-row:first-of-type{border-top:none}
.byhab-ring{position:relative;width:30px;height:30px;flex-shrink:0}
.byhab-ring svg{width:30px;height:30px;transform:rotate(-90deg)}
.byhab-body{flex:1;min-width:0}
.byhab-name{font-size:13.5px;font-weight:500;color:var(--ink)}
.byhab-sub{font-size:11px;color:var(--ink-soft);margin-top:1px}
.byhab-right{text-align:right;flex-shrink:0}
.byhab-pct{font-size:13.5px;font-weight:600;color:var(--sage-ink)}
.byhab-fr{font-size:10.5px;color:var(--ink-soft)}
.past-row{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:9px 0;border-top:1px solid var(--line);opacity:.7}
.past-row:first-of-type{border-top:none}
.past-name{font-size:13.5px;color:var(--ink)}
.past-sub{font-size:11px;color:var(--ink-soft)}

.authscreen{max-width:400px;margin:0 auto;min-height:100%;display:flex;flex-direction:column;
  align-items:center;justify-content:center;padding:32px 20px;box-sizing:border-box}
.authscreen[hidden]{display:none}
.authscreen .mark{width:140px;object-fit:contain;margin-bottom:16px}
.authscreen h1{font-family:var(--font-head);font-weight:600;font-size:32px;color:var(--sage-ink);margin:0 0 8px;text-align:center}
.authscreen .sub{font-size:14.5px;color:var(--lav-ink);text-align:center;margin-bottom:24px;line-height:1.5}
.authcard{background:var(--surface);border:1px solid var(--line);border-radius:24px;padding:28px;
  box-shadow:0 20px 44px -22px rgba(51,46,61,.22);width:100%}
.authcard .field{margin-bottom:18px}
.authcard .field label{display:block;font-size:15px;font-weight:500;color:var(--ink);margin-bottom:8px}
.authcard .field input{width:100%;font-family:var(--sys);font-size:14.5px;color:var(--ink);background:var(--surface-2);
  border:1px solid var(--line);border-radius:14px;padding:15px 44px 15px 17px}
.authcard .field input::placeholder{color:var(--ink-soft)}
.pwd-wrap{position:relative}
.pwd-eye{position:absolute;right:8px;top:50%;transform:translateY(-50%);background:none;border:none;
  display:flex;align-items:center;justify-content:center;cursor:pointer;padding:8px;color:var(--sage-ink);line-height:1}
.pwd-eye svg{width:20px;height:20px}
.auth-err{font-size:12px;color:#a8443a;margin:0 0 10px;line-height:1.4}
.auth-err[hidden]{display:none}
#authForgotWrap{text-align:right;margin:-8px 0 20px!important}
#authForgotWrap button{text-decoration:underline}
.auth-submit{width:100%;border:none;background:linear-gradient(90deg,var(--sage),var(--lav));color:#fff;border-radius:999px;padding:17px;
  font-weight:600;font-size:16px;cursor:pointer;font-family:var(--sys);margin-top:4px}
.auth-submit:disabled{opacity:.6;cursor:default}
.auth-switch{text-align:center;font-size:14px;color:var(--ink);margin-top:20px}
.auth-switch button{background:none;border:none;color:var(--lav-ink);font-weight:600;cursor:pointer;font-family:var(--sys);font-size:14px;padding:0;text-decoration:underline}
.auth-loading{text-align:center;color:var(--ink-soft);font-size:13px;padding:40px 0}
</style>

<div class="authscreen" id="authScreen" hidden>
  <img class="mark" src="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/logo.png" alt="Serenity Moon">
  <h1 id="authTitle">Вход в кабинет</h1>
  <p class="sub" id="authSub">Марафон «Начни сегодня!» · Serenity Moon</p>
  <form class="authcard" id="authForm">
    <p class="auth-err" id="authErr" hidden></p>
    <div class="field"><label>Email</label><input type="email" id="authEmail" name="email" autocomplete="email" placeholder="Введите email"></div>
    <div class="field"><label>Пароль</label><div class="pwd-wrap">
      <input type="password" id="authPassword" name="password" autocomplete="current-password" placeholder="Введите пароль">
      <button type="button" class="pwd-eye" id="authPwdEye" aria-label="показать пароль"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 12s3.8-7 10-7 10 7 10 7-3.8 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/></svg></button>
    </div></div>
    <div class="field" id="authPassword2Field" hidden><label>Повтори пароль</label><div class="pwd-wrap">
      <input type="password" id="authPassword2" name="password2" autocomplete="new-password" placeholder="Повтори пароль">
      <button type="button" class="pwd-eye" id="authPwdEye2" aria-label="показать пароль"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 12s3.8-7 10-7 10 7 10 7-3.8 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/></svg></button>
    </div></div>
    <p class="auth-switch" id="authForgotWrap" style="margin:-2px 0 4px"><button id="authForgotBtn" type="button">Забыла пароль?</button></p>
    <button class="auth-submit" id="authSubmit" type="submit">Войти</button>
  </form>
  <p class="auth-switch"><span id="authSwitchHint">Первый раз?</span> <button id="authSwitchMode" type="button">Зарегистрироваться</button></p>
</div>

<div class="authscreen" id="recoverScreen" hidden>
  <img class="mark" src="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/logo.png" alt="Serenity Moon">
  <h1>Восстановление пароля</h1>
  <p class="sub">Пришлём ссылку на email, по ней можно будет задать новый пароль</p>
  <form class="authcard" id="recoverForm">
    <p class="auth-err" id="recoverErr" hidden></p>
    <div class="field"><label>Email</label><input type="email" id="recoverEmail" name="email" autocomplete="email" placeholder="Введите email"></div>
    <button class="auth-submit" id="recoverSubmit" type="submit">Отправить ссылку</button>
  </form>
  <p class="auth-switch"><button id="recoverBack" type="button">← назад ко входу</button></p>
</div>

<div class="authscreen" id="newPasswordScreen" hidden>
  <img class="mark" src="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/logo.png" alt="Serenity Moon">
  <h1>Новый пароль</h1>
  <p class="sub">Придумай новый пароль для входа в кабинет</p>
  <form class="authcard" id="newPasswordForm">
    <p class="auth-err" id="newPasswordErr" hidden></p>
    <div class="field"><label>Новый пароль</label><div class="pwd-wrap">
      <input type="password" id="newPassword1" name="password" autocomplete="new-password" placeholder="Введите пароль">
      <button type="button" class="pwd-eye" id="newPwdEye1" aria-label="показать пароль"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 12s3.8-7 10-7 10 7 10 7-3.8 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/></svg></button>
    </div></div>
    <div class="field"><label>Повтори пароль</label><div class="pwd-wrap">
      <input type="password" id="newPassword2" name="password2" autocomplete="new-password" placeholder="Повтори пароль">
      <button type="button" class="pwd-eye" id="newPwdEye2" aria-label="показать пароль"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M2 12s3.8-7 10-7 10 7 10 7-3.8 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/></svg></button>
    </div></div>
    <button class="auth-submit" id="newPasswordSubmit" type="submit">Сохранить и войти</button>
  </form>
</div>

<div class="authscreen" id="authLoading" hidden><p class="auth-loading">Загружаем кабинет…</p></div>

<div id="geoBg" aria-hidden="true"></div>
<div class="app" id="mainApp" hidden>
  <nav class="sidebar">
    <div class="brand">
      <img class="mark" src="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/logo.png" alt="Serenity Moon">
      <span class="name">Serenity Moon</span>
    </div>
    <button class="navbtn active" data-tab="today">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="5"/><path d="M12 2.5v2.5M12 19v2.5M4.5 12H2M22 12h-2.5M5.5 5.5l1.8 1.8M16.7 16.7l1.8 1.8M18.5 5.5l-1.8 1.8M7.3 16.7l-1.8 1.8"/></svg>
      Сегодня</button>
    <button class="navbtn" data-tab="home">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M4 20V14.5M9.5 20V9M15 20V12M20 20V5.5"/></svg>
      Прогресс</button>
    <button class="navbtn" data-tab="materials">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="7" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/><rect x="13" y="13" width="7" height="7" rx="1.5"/></svg>
      Материалы</button>
    <button class="navbtn" data-tab="schedule">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3.5" y="5" width="17" height="15" rx="2"/><path d="M3.5 9.5h17M8 3v4M16 3v4"/></svg>
      Расписание</button>
    <button class="navbtn" data-tab="profile">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8.5" r="3.5"/><path d="M4.5 20c1.5-4 4.5-6 7.5-6s6 2 7.5 6"/></svg>
      Профиль</button>
  </nav>

  <div class="topbar">
    <img class="mark" src="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/logo.png" alt="Serenity Moon">
    <span class="name">Serenity Moon</span>
  </div>

  <main><div class="maininner">
    <section class="screen" id="tab-home" hidden>
      <h1 class="page-title">Мой прогресс</h1>
      <div class="marathon-eyebrow"><span>Марафон «Начни сегодня!»</span></div>
      <div class="hcard dayhero heatcard">
        <div class="dh-top"><span class="dh-title">День <span id="bigDayTxt">8</span> из 21</span><span class="dh-pct" id="dayPct">38%</span></div>
        <div class="dh-pill"><i id="dayPillFill"></i></div>
        <div class="dh-sub" id="daySub"></div>
      </div>
      <div class="statrow">
        <div class="stat-card sage-grad" id="diamondCard">
          <button class="info-hint light" id="diamondInfoBtn" type="button" aria-label="как начисляются бриллианты">?</button>
          <div class="stat-top">
            <div class="stat-icon">💎</div>
            <div class="stat-val"><span id="diamondVal">0</span><span class="stat-max">/34</span></div>
          </div>
          <div class="stat-lbl">Кристаллы</div>
        </div>

        <div class="stat-card lav-grad" id="countdownCard">
          <div class="stat-top">
            <div class="stat-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3.5" y="5" width="17" height="15" rx="2"/><path d="M3.5 9.5h17M8 3v4M16 3v4"/></svg></div>
            <div class="stat-val"><span id="countdownVal">0</span></div>
          </div>
          <div class="stat-lbl">Дней до финала</div>
        </div>
      </div>

      <div class="heatcard" id="heatmapCard" style="position:relative">
        <h3>Твой путь — 21 день</h3>
        <button class="info-hint" id="heatmapInfoBtn" type="button" aria-label="что значит цвет" style="position:absolute;top:13px;right:13px">?</button>
        <div class="weeklbl" id="weeklbl1">неделя 1</div>
        <div class="heatgrid" id="heatgrid1"></div>
        <div class="weeklbl" id="weeklbl2">неделя 2</div>
        <div class="heatgrid" id="heatgrid2"></div>
        <div class="weeklbl" id="weeklbl3">неделя 3</div>
        <div class="heatgrid" id="heatgrid3"></div>
        <div class="weeklbl wk4l" id="weeklbl4">неделя 4 · бонусная</div>
        <div class="heatgrid wk4" id="heatgrid4"></div>
      </div>

      <div class="heatcard" id="achCard">
        <h3>Ближайшие достижения<button class="info-hint" id="achInfoBtn" type="button" aria-label="как открываются звёзды и галочки за мастермайнд">?</button></h3>
        <div class="starsrow" id="starsRow"></div>
      </div>

      <div class="mm-cardrow" id="mmCardRow"></div>

      <div class="mm-code-habits-row" id="mmCodeHabitsRow">
        <div class="heatcard mm-half" id="mmCodeCard" hidden>
          <h4 class="mm-half-title" id="mmCodeTitle">Кодовое слово</h4>
          <div id="mmCodeBody"></div>
        </div>

        <button class="heatcard mm-half hc-row-compact" id="editHabitsBtn" type="button">
          <div class="hc-row-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="4" y="5" width="16" height="15" rx="2.5"/><path d="M8 10h8M8 14h5"/></svg></div>
          <div class="hc-row-title">Мои привычки</div>
          <div class="hc-row-sub" id="profileHabitsCount">Выбрано 5 привычек</div>
          <svg class="hc-row-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </button>
      </div>
      <div class="chanchat-row">
        <a class="chanchat-btn" data-tg="channel" target="_blank" rel="noopener">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M21.5 4.2 2.9 11.4c-.9.4-.9 1.6.1 1.9l4.6 1.5 1.8 5.4c.3.8 1.3 1 1.9.4l2.6-2.5 4.7 3.5c.7.5 1.7.1 1.9-.7L23 5.6c.2-1-.7-1.8-1.5-1.4Z"/></svg>
          Канал</a>
        <a class="chanchat-btn" data-tg="chat" target="_blank" rel="noopener">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 12c0-4.4 3.8-8 8.5-8s8.5 3.6 8.5 8-3.8 8-8.5 8c-1.1 0-2.2-.2-3.1-.6L4 20l1.1-4.3C4.4 14.6 4 13.3 4 12Z"/></svg>
          Чат</a>
        <a class="chanchat-btn" id="supportBtn" href="mailto:serenitymooncircle@gmail.com?subject=I%20have%20questions%20about%20the%20marathon%2Fplatform">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3" y="5.5" width="18" height="13" rx="2.5"/><path d="m4 7.5 8 5.5 8-5.5"/></svg>
          Поддержка</a>
      </div>

      <button class="btn primary grad" id="progressContinueBtn" type="button" style="width:100%;margin-bottom:14px;display:flex;align-items:center;justify-content:center;gap:8px">
        Продолжить
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M5 12h14M13 6l6 6-6 6"/></svg>
      </button>

      <div class="heatcard" id="byHabitCard">
        <h3>По привычкам</h3>
        <div id="byHabitList"></div>
      </div>

      <div class="heatcard" id="pastHabitsCard" hidden>
        <h3>Раньше тоже делала</h3>
        <div id="pastHabitsList"></div>
      </div>
    </section>

    <section class="screen" id="tab-today">
      <h1 class="page-title">Сегодня</h1>
      <div class="marathon-eyebrow"><span>Марафон «Начни сегодня!»</span></div>
      <div class="affirm-card">
        <div class="affirm-date noring" id="affirmDateBox"><div class="dr"><svg viewBox="0 0 70 70" aria-hidden="true"><circle cx="35" cy="35" r="31" fill="rgba(255,255,255,.08)" stroke="rgba(255,255,255,.25)" stroke-width="3.5"/><circle id="affirmArc" cx="35" cy="35" r="31" fill="none" stroke="#F3D58E" stroke-width="3.5" stroke-linecap="round" stroke-dasharray="0 999" transform="rotate(-90 35 35)"/><circle id="affirmDot" cx="35" cy="4" r="4.2" fill="#fff" stroke="#F3D58E" stroke-width="2"/></svg><div class="dr-in"><div class="num" id="affirmDateNum"></div><div class="mon" id="affirmDateMon"></div></div></div><div class="dr-cap" id="affirmDayCap"></div></div>
        <div class="affirm-divider"></div>
        <div class="affirm-body"><div class="txt" id="affirmText"></div></div>
      </div>
      <div class="chanchat-row">
        <a class="chanchat-btn" id="chanLinkBtn" data-tg="channel" target="_blank" rel="noopener">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M21.5 4.2 2.9 11.4c-.9.4-.9 1.6.1 1.9l4.6 1.5 1.8 5.4c.3.8 1.3 1 1.9.4l2.6-2.5 4.7 3.5c.7.5 1.7.1 1.9-.7L23 5.6c.2-1-.7-1.8-1.5-1.4Z"/></svg>
          Telegram Канал</a>
        <a class="chanchat-btn" id="chatLinkBtn" data-tg="chat" target="_blank" rel="noopener">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 12c0-4.4 3.8-8 8.5-8s8.5 3.6 8.5 8-3.8 8-8.5 8c-1.1 0-2.2-.2-3.1-.6L4 20l1.1-4.3C4.4 14.6 4 13.3 4 12Z"/></svg>
          Чат</a>
      </div>
      <a class="evt-alert" id="todayEventAlert" target="_blank" rel="noopener" hidden>
        <span class="evt-alert-ic" id="todayEventIc"></span>
        <span class="evt-alert-tx"><span class="evt-alert-k" id="todayEventK">Сегодня эфир</span><b id="todayEventTtl"></b><span class="evt-alert-w" id="todayEventW"></span></span>
        <span class="evt-alert-go" id="todayEventGo">Zoom →</span>
      </a>
      <div class="habits-card">
        <div class="habits-card-top">
          <h3 id="habitsHeading">Мои привычки</h3>
          <button class="hc-edit" id="addHabitBtn" type="button">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M16.5 4.5 19.5 7.5 8 19H5V16Z"/></svg>
            Изменить</button>
        </div>
        <div id="hcSummary" hidden>
          <div class="hc-progress-row"><b id="hcDoneNum">0</b> из <b id="hcTotalNum">0</b> выполнено</div>
          <div class="hc-bar-row"><div class="hc-bar"><i id="hcBarFill" style="width:0%"></i></div><span class="hc-bar-pct" id="hcBarPct">0%</span></div>
          <div class="hc-time-row" id="hcTimeRow" hidden>
            <div class="hc-time-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/></svg></div>
            <div style="flex:1;min-width:0"><div class="hc-time-val" id="hcTimeVal">Время для себя любимой</div><div class="hc-time-sub" id="hcTimeSub" hidden>Без учёта сна</div></div>
            <div class="hc-time-num"><b id="hcTimeNum"></b><span id="hcTimeUnit">всего мин</span></div>
          </div>
        </div>
        <div class="habits-card-status"><span class="hcs-pill" id="dayStatusPill" hidden></span><span id="dayStatus"></span></div>
        <div class="checklist" id="checklist"></div>
      </div>
      <div class="actions">
        <button class="btn primary" id="closeDayBtn"></button>
        <button class="btn ghost" id="shareBtn">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="18" cy="5" r="2.3"/><circle cx="6" cy="12" r="2.3"/><circle cx="18" cy="19" r="2.3"/><path d="M8 10.8 16 6.2M8 13.2l8 4.6"/></svg>
          Поделиться
        </button>
      </div>
      <div class="evening-rem" id="eveningRem" hidden>
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>
        <div>
          <div class="lead">вечер – хорошее время заглянуть к себе</div>
          <div class="txt"><span id="socialOpener"></span> <span id="socialCloser"></span></div>
        </div>
      </div>
      <button class="fav-card" id="favMaterialsBtn" type="button">
        <span class="fav-card-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M12 20.5s-7.5-4.6-9.8-9.3C.7 7.8 2.4 4.5 5.7 4c2-.3 3.8.7 4.8 2.3C11.5 4.7 13.3 3.7 15.3 4c3.3.5 5 3.8 3.5 7.2C16.5 15.9 12 20.5 12 20.5Z"/></svg></span>
        <span class="fav-card-title">Избранные материалы</span>
        <span class="fav-card-btn">Смотреть <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg></span>
      </button>
      <div class="nt-card" id="notesCard">
        <div class="nt-head"><span class="nt-ic"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M4 20h4L19 9a2.1 2.1 0 0 0-3-3L5 17v3Z"/><path d="m14.5 7.5 3 3"/></svg></span><span class="nt-title">Мои заметки</span><span class="nt-day" id="noteTodayLbl"></span></div>
        <div class="nt-strip" id="noteStrip"></div>
        <textarea class="nt-area" id="noteToday" maxlength="2000" rows="2" placeholder="Как прошёл день? Что заметила, что помогло…"></textarea>
        <div class="nt-row"><span class="nt-hint" id="noteTodayHint">Заметка дня – только для тебя</span><button class="nt-save" id="noteTodaySave" type="button">Сохранить</button></div>
        <div class="nt-prev" id="notesPrev" hidden>
          <button class="nt-prev-h" id="notesPrevToggle" type="button"><span><span>Прошлые заметки</span> · <span id="notesPrevCount"></span></span><span id="notesPrevTgl">свернуть ▴</span></button>
          <div id="notesPrevList"></div>
        </div>
      </div>
    </section>

    <section class="screen" id="tab-materials" hidden>
      <h1 class="page-title">Материалы</h1>
      <div class="marathon-eyebrow"><span>Марафон «Начни сегодня!»</span></div>
      <div class="mat-layout">
        <div class="mat-main">
          <div class="search-filter-row">
            <div class="search-wrap">
              <svg class="search-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/></svg>
              <input class="search-box" id="searchBox" type="text" placeholder="Поиск материалов" autocomplete="off">
              <div class="search-drop" id="searchDrop" hidden></div>
            </div>
          </div>
          <button class="filters-toggle" id="filtersToggleBtn" type="button">
            <span class="filters-toggle-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 7h16M4 12h16M4 17h16"/><circle cx="8" cy="7" r="2" fill="currentColor" stroke="none"/><circle cx="13" cy="12" r="2" fill="currentColor" stroke="none"/><circle cx="16" cy="17" r="2" fill="currentColor" stroke="none"/></svg></span>
            <span class="filters-toggle-label" id="filtersToggleLabel">Фильтры материалов</span>
            <span class="filters-toggle-chev"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m6 9 6 6 6-6"/></svg></span>
          </button>
          <div class="filters-panel" id="filtersPanel" hidden>
            <div class="filters-field">
              <span class="filters-label">Формат</span>
              <div class="filters-select-wrap">
                <select id="formatSelect" class="filters-select">
                  <option value="all">Любой</option>
                  <option value="link">Ссылки</option>
                  <option value="audio">Аудио</option>
                  <option value="pdf">PDF</option>
                </select>
                <svg class="filters-select-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m6 9 6 6 6-6"/></svg>
              </div>
            </div>
            <div class="filters-field">
              <span class="filters-label">Категория</span>
              <div class="filters-select-wrap">
                <select id="categorySelect" class="filters-select">
                  <option value="all">Любая</option>
                </select>
                <svg class="filters-select-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m6 9 6 6 6-6"/></svg>
              </div>
            </div>
            <div class="filters-actions">
              <button type="button" class="filters-reset" id="filtersResetBtn">Сбросить</button>
              <button type="button" class="filters-apply" id="filtersApplyBtn">Применить</button>
            </div>
          </div>
          <div class="filter-row"><span class="flabel">по папке</span><div class="chipset" id="folderChips"></div></div>
          <button class="mat-feature" id="matFeatureBtn" type="button">
            <div class="mat-feature-icon pin"><svg viewBox="0 0 24 24" fill="none" stroke-linecap="round"><path d="M12.6 11.4 4.5 19.5" stroke="#6E4FA0" stroke-width="1.6"/><circle cx="15.5" cy="8.5" r="5" fill="#E0525F"/><circle cx="14" cy="7" r="1.4" fill="#fff" fill-opacity=".55"/></svg></div>
            <div class="mat-feature-body">
              <div class="mat-feature-title">До начала марафона</div>
              <div class="mat-feature-desc">Важная информация, как получить максимальную пользу от материалов</div>
            </div>
            <div class="mat-feature-arrow"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M5 12h14M13 6l6 6-6 6"/></svg></div>
          </button>
          <div id="mflat"></div>
        </div>
      </div>
    </section>

    <section class="screen" id="tab-schedule" hidden>
      <h1 class="page-title">Расписание</h1>
      <div class="marathon-eyebrow"><span>Марафон «Начни сегодня!»</span></div>
      <div class="heatcard cal-card">
        <div class="cal-head">
          <h3 id="calMonthLabel"></h3>
          <div class="cal-nav">
            <button type="button" id="calPrevBtn" aria-label="предыдущий месяц">&#8249;</button>
            <button type="button" id="calNextBtn" aria-label="следующий месяц">&#8250;</button>
          </div>
        </div>
        <div class="cal-weekdays"><span>Пн</span><span>Вт</span><span>Ср</span><span>Чт</span><span>Пт</span><span>Сб</span><span>Вс</span></div>
        <div class="cal-grid" id="calGrid"></div>
        <div class="cal-legend" id="calLegend"></div>
      </div>
      <div id="eventsList"></div>
    </section>

    <section class="screen" id="tab-profile" hidden>
      <h1 class="page-title">Профиль</h1>
      <div class="marathon-eyebrow"><span>Марафон «Начни сегодня!»</span></div>
      <input type="file" id="avatarFileInput" accept="image/*" hidden>
      <div class="avatar-row">
        <div class="avatar" id="mainAvatar">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8.5" r="3.5"/><path d="M4.5 20c1.5-4 4.5-6 7.5-6s6 2 7.5 6"/></svg>
          <div class="remove" hidden><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M6 6l12 12M18 6 6 18"/></svg></div>
          <div class="camera"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="7" width="18" height="13" rx="2.5"/><circle cx="12" cy="13.5" r="3.5"/><path d="M8 7l1.5-2.5h5L16 7"/></svg></div>
        </div>
      </div>

      <div class="profcard v3" id="v3tile">
        <div class="v3-txt">Ника Кузнецова<small>34 · Durham · редактировать</small></div>
        <svg class="chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
      </div>
      <div class="prof-tiles">
        <button class="prof-tile" id="profFavBtn" type="button">
          <span class="pt-ic lav"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M12 20s-7.5-4.6-7.5-10.1A4.4 4.4 0 0 1 12 7.1a4.4 4.4 0 0 1 7.5 2.8C19.5 15.4 12 20 12 20Z"/></svg></span>
          <span class="pt-lbl">Избранное</span>
          <svg class="chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </button>
        <a class="prof-tile" id="profSupportBtn" href="mailto:serenitymooncircle@gmail.com?subject=I%20have%20questions%20about%20the%20marathon%2Fplatform">
          <span class="pt-ic sage"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M4.5 14v-2a7.5 7.5 0 0 1 15 0v2"/><rect x="3.5" y="13" width="4" height="6" rx="1.6"/><rect x="16.5" y="13" width="4" height="6" rx="1.6"/><path d="M18.5 19c0 1.5-1.8 2.5-4.5 2.5h-1.5"/></svg></span>
          <span class="pt-lbl">Поддержка</span>
          <svg class="chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </a>
      </div>
      <div class="lang-card"><span class="lang-lbl">Язык · Language</span><div class="lang-sw" id="langSwitch"><button type="button" data-lang="ru">Русский</button><button type="button" data-lang="en">English</button></div></div>

      <div class="sectitle">мероприятия</div>
      <div id="profileMilaEvents"></div>
      <button class="editlink" id="logoutBtn" type="button" style="display:block;margin:18px auto 0">Выйти из кабинета</button>
    </section>
  </div></main>

  <nav class="bottomnav"><div class="inner">
    <button class="navbtn active" data-tab="today">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="5"/><path d="M12 2.5v2.5M12 19v2.5M4.5 12H2M22 12h-2.5M5.5 5.5l1.8 1.8M16.7 16.7l1.8 1.8M18.5 5.5l-1.8 1.8M7.3 16.7l-1.8 1.8"/></svg>
      Сегодня</button>
    <button class="navbtn" data-tab="home">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M4 20V14.5M9.5 20V9M15 20V12M20 20V5.5"/></svg>
      Прогресс</button>
    <button class="navbtn" data-tab="materials">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="4" y="4" width="7" height="7" rx="1.5"/><rect x="13" y="4" width="7" height="7" rx="1.5"/><rect x="4" y="13" width="7" height="7" rx="1.5"/><rect x="13" y="13" width="7" height="7" rx="1.5"/></svg>
      Материалы</button>
    <button class="navbtn" data-tab="schedule">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3.5" y="5" width="17" height="15" rx="2"/><path d="M3.5 9.5h17M8 3v4M16 3v4"/></svg>
      Расписание</button>
    <button class="navbtn" data-tab="profile">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8.5" r="3.5"/><path d="M4.5 20c1.5-4 4.5-6 7.5-6s6 2 7.5 6"/></svg>
      Профиль</button>
  </div></nav>
</div>

<div class="overlay" id="overlay"><div class="panel">
  <div class="panel-head2">
    <button class="back-arrow" id="overlayBackBtn" type="button" aria-label="назад" hidden>&#8592;</button>
    <button class="close-x" id="closePanel" type="button">&#10005;</button>
    <p class="eyebrow2" id="overlayEyebrow" hidden></p>
    <h2 id="overlayTitle"></h2>
  </div>
  <div id="overlayBody"></div>
</div></div>

<div class="overlay" id="infoOverlay"><div class="panel info-panel">
  <button class="close-x info-close" id="closeInfoPanel" type="button">&#10005;</button>
  <div id="infoOverlayBody"></div>
</div></div>

<div class="overlay" id="shareOverlay"><div class="panel info-panel share-panel">
  <button class="close-x info-close" id="closeShareOverlay" type="button">&#10005;</button>
  <div id="shareOverlayBody"></div>
</div></div>

<div class="fd-overlay" id="fdOverlay"><div class="fd-card">
  <svg class="fd-moon" viewBox="0 0 24 24" fill="none"><path d="M20 14.5A8.5 8.5 0 1 1 9.5 4a7 7 0 0 0 10.5 10.5Z" fill="#fff"/></svg>
  <p class="fd-day">день <span id="fdDay">8</span> завершён</p>
  <h2 class="fd-praise" id="fdPraise">Ты держишь ритм ✨</h2>
  <div class="fd-stat"><div class="num"><span id="fdDone">0</span>/<span id="fdTotal">5</span></div><div class="lbl">привычек выполнено сегодня</div></div>
  <p class="fd-quote">«Маленькие шаги каждый день создают большие результаты»</p>
  <button class="fd-btn" id="fdClose">
    <svg viewBox="0 0 24 24" fill="none"><path d="M20 14.5A8.5 8.5 0 1 1 9.5 4a7 7 0 0 0 10.5 10.5Z" fill="currentColor"/></svg>
    <span id="fdCloseText">Ура! &#127881; Ты это сделала!</span></button>
</div></div>

<div class="star-overlay" id="starOverlay"><div class="star-card">
  <div class="star-eyebrow" id="starEyebrow">неделя 1 пройдена</div>
  <div class="star-big">⭐</div>
  <h2 id="starTitle">Поздравляю, ты прошла неделю марафона – и за это получаешь звезду</h2>
  <div class="star-progress" id="starProgress"></div>
  <button id="starClose" type="button">Забрать звезду</button>
</div></div>

<div class="hm-backdrop" id="habitModalBackdrop">
  <div class="hm-card">
    <div class="hm-head">
      <span class="hm-title" id="habitModalTitle">редактировать привычку</span>
      <button class="hm-close" id="habitModalClose" type="button">&#10005;</button>
    </div>

    <div class="hm-row1">
      <input class="hm-nameinput" id="habitNameInput" type="text" placeholder="название привычки...">
    </div>

    <div>
      <div class="hm-days-head">дни недели</div>
      <div class="hm-days-sub">Все дни выбраны по умолчанию. Нажми на день, чтобы исключить его из расписания привычки.</div>
      <div class="hm-daysgrid" id="habitDaysGrid">
        <button class="hm-day" data-d="0" type="button">пн</button>
        <button class="hm-day" data-d="1" type="button">вт</button>
        <button class="hm-day" data-d="2" type="button">ср</button>
        <button class="hm-day" data-d="3" type="button">чт</button>
        <button class="hm-day" data-d="4" type="button">пт</button>
        <button class="hm-day" data-d="5" type="button">сб</button>
        <button class="hm-day" data-d="6" type="button">вс</button>
      </div>
    </div>

    <div class="hm-qty">
      <div class="hm-qty-line" id="habitMinutesLine">
        <span class="lbl">сколько минут занимает</span>
        <input class="hm-unit-input" id="habitMinutesInput" type="number" inputmode="numeric" min="0" placeholder="0 мин.">
      </div>
      <div class="hm-qty-head" style="margin-top:14px;padding-top:14px;border-top:1px solid var(--line)">
        <div>
          <div class="hm-qty-title">учитывать количество</div>
          <div class="hm-qty-sub">число за день – стаканы, км, шаги...</div>
        </div>
        <button class="hm-switch" id="habitQtyToggle" type="button"></button>
      </div>
      <div class="hm-qty-expand collapsed" id="habitQtyExpand">
        <div class="hm-qty-line">
          <span class="lbl">количество</span>
          <span class="hm-stepper">
            <button type="button" data-step="-1" data-target="target">–</button>
            <input class="hm-stepper-input" id="habitTargetVal" type="number" inputmode="numeric" min="1" value="8">
            <button type="button" data-step="1" data-target="target">+</button>
          </span>
        </div>
      </div>
    </div>

    <p class="note" id="habitModalWarn" hidden style="margin:0">Уже выбрано максимум 5 привычек – сначала убери одну</p>

    <div class="hm-footer">
      <button class="hm-save" id="habitSaveBtn" type="button">сохранить</button>
      <button class="hm-delete" id="habitDeleteBtn" type="button">удалить</button>
    </div>
  </div>
</div>

<script>
/* ---------- блокировка зума на десктопе (моб. зум убран через viewport) ---------- */
document.addEventListener("wheel", e=>{ if(e.ctrlKey) e.preventDefault(); }, {passive:false});
document.addEventListener("keydown", e=>{
  if((e.ctrlKey||e.metaKey) && ["+","-","=","0"].includes(e.key)) e.preventDefault();
});

/* ---------- каталог привычек (справочник, не пользовательские данные) ---------- */
const CATALOG = {
  "Тело": [
    {name:"Сон 7-8 часов",when:"Каждую ночь",dur:"7-8 час.",noTime:true,min:0,desc:"Ложитесь спать до 10-11 вечера. Это поможет вам лучше спать и повысить уровень энергии по утрам. Поддержание постоянного циркадного ритма чрезвычайно полезно для здоровья.",why:"Во сне тело восстанавливается, а мозг закрепляет всё, что ты узнала и прожила за день – без этого остальные привычки держатся хуже."},
    {name:"Стакан тёплой воды",when:"Утро",dur:"1 мин.",min:1,desc:"Натощак выпивайте 1 стакан тёплой воды (можно с лимоном). Запускает организм и помогает ему проснуться.",why:"После ночи организм немного обезвожен – вода мягко запускает обмен веществ и пищеварение."},
    {name:"100 прыжков на месте",when:"Утро",dur:"2 мин.",min:2,desc:"Опускайтесь на полную стопу. Отличный вариант запуска организма по утрам.",why:"Короткая физическая встряска утром усиливает кровообращение и помогает проснуться без кофеина."},
    {name:"Пить 1,5-2 литра воды",when:"В течение дня",dur:"1,5-2 л.",min:5,desc:"Пей воду маленькими порциями на протяжении дня, не дожидаясь жажды. Поддерживает энергию, кожу и работу всех систем организма.",why:"Даже лёгкое обезвоживание снижает концентрацию и энергию – регулярная вода держит тело в тонусе весь день."},
    {name:"Контрастный/холодный душ",when:"Утро",dur:"5 мин.",min:5,desc:"Принятие холодного душа укрепляет иммунитет, стимулирует кровообращение, повышает энергию и настроение, снимает воспаления.",why:"Резкая смена температуры тренирует сосуды и нервную систему – со временем это ощущается как прилив бодрости."},
    {name:"Массаж щёткой",when:"Ежедневно",dur:"3-5 мин.",min:3,desc:"Не менее 1 раза, лучше 2 раза утром и вечером. Улучшает лимфоток и кровообращение в тканях.",why:"Лимфоток не имеет собственного «насоса» и двигается только за счёт движения – сухой массаж стимулирует его механически."},
    {name:"10 000 шагов в день",when:"Ежедневно",dur:"В течение дня",min:10,desc:"Помогает укрепить мышечный каркас, поддерживать вес и улучшает снабжение тканей кислородом.",why:"Регулярная ходьба – один из самых простых способов поддерживать сердце и обмен веществ без нагрузки на суставы."},
    {name:"Регулярные тренировки",when:"2-3 раза в неделю",dur:"20-40 мин.",min:20,desc:"Укрепляют сердце и лёгкие, повышают выносливость и физическую силу, поддерживают здоровый вес и способствуют психологическому благополучию.",why:"Физическая нагрузка не только укрепляет тело, но и снижает уровень стресса через выброс эндорфинов."},
    {name:"Опускание на пятки",when:"Любое время дня",dur:"1-3 мин.",min:1,desc:"Приподняться на 2-3 см и резко опускаться на пятки. Выполняется в быстром темпе. ВНИМАНИЕ: нельзя выполнять беременным.",why:"Короткая вибрация через пятки мягко стимулирует кровообращение и лимфоток, не отнимая много времени."},
    {name:"Простукивание тимуса",when:"Любое время дня",dur:"1-3 мин.",min:1,desc:"Тимус играет ключевую роль в развитии и функционировании иммунных клеток. Регулярное простукивание улучшает кровообращение и лимфообращение, а также стимулирует его функции.",why:"Простой телесный ритуал, который помогает поддерживать иммунитет без дополнительных затрат времени."},
    {name:"Тряска ног и рук лёжа на спине",when:"Ежедневно",dur:"2-3 мин.",min:2,desc:"Помогает улучшить кровообращение, стимулирует лимфатическую систему, способствует снятию напряжения и стресса, повышает энергию и снимает усталость.",why:"Мягкая встряска телу помогает «сбросить» напряжение, накопленное за день, без нагрузки на суставы."},
    {name:"Растирание ушей",when:"Регулярно",dur:"1-2 мин.",min:1,desc:"Массаж ушной раковины, где находятся акупунктурные точки. Снимает напряжение, улучшает кровообращение, снижает стресс и головную боль.",why:"На ушах сосредоточено много акупунктурных точек – короткий массаж быстро снимает напряжение."},
    {name:"Стояние на аппликаторе (Кузнецова/Ляпко/Садху)",when:"Утро",dur:"2-10 мин.",min:3,desc:"Статичный массаж ступней способствует улучшению кровообращения, снятию напряжения и боли, стимуляции эндорфинов и повышению энергии.",why:"Воздействие на точки стоп с утра бодрит не хуже чашки кофе, без нагрузки на нервную систему."},
    {name:"Массаж живота «Наули»",when:"Регулярно",dur:"1-3 мин.",min:1,desc:"Вакуум живота помогает стимуляции пищеварительной системы, улучшению обмена веществ и снятию напряжения.",why:"Мягкая стимуляция живота поддерживает пищеварение и снимает лишнее напряжение в этой зоне."}
  ],
  "Питание": [
    {name:"Сбалансированная еда",when:"Ежедневно",dur:"Всегда",min:5,desc:"Полезное питание – ключевой элемент здорового образа жизни. Стремитесь к сбалансированному соотношению углеводов, белков и жиров. Слушайте своё тело.",why:"Стабильное питание убирает резкие скачки энергии и голода, из-за которых труднее держать остальные привычки."},
    {name:"Без сахара",when:"Ежедневно",dur:"Весь день",min:0,desc:"Старайся избегать сахара и сладких перекусов в течение дня. Меньше резких скачков энергии – и легче держать остальные привычки марафона.",why:"Резкий подъём сахара в крови даёт короткий всплеск энергии и такой же резкий спад – без него день ровнее."},
    {name:"Отказ от кофе",when:"Ежедневно",dur:"Весь день",min:0,desc:"Откажись от кофе на время марафона – замени его тёплой водой, травяным чаем или цикорием. Меньше тревожности, ровнее энергия и лучше сон.",why:"Без кофеина нервная система отдыхает от постоянной стимуляции – энергия становится ровнее, а сон глубже."}
  ],
  "Уход и красота": [
    {name:"Ванна с Эпсом солью",when:"1 раз в неделю",dur:"30-45 мин.",min:30,desc:"Отличный вариант снять стресс, расслабиться, повысить тонус кожи и улучшить обмен веществ.",why:"Тёплая вода расслабляет мышцы, а сама пауза даёт нервной системе время переключиться с режима «делать» на «отдыхать»."},
    {name:"Полоскание полости рта кокосовым маслом",when:"Регулярно",dur:"5-7 мин.",min:5,desc:"Держите ложку кокосового масла во рту сколько сможете. Отличный детокс, а ещё помогает отбелить зубы.",why:"Простой ритуал ухода, который легко встроить в уже существующую утреннюю рутину, не добавляя отдельного времени."},
    {name:"Уход за лицом",when:"Ежедневно",dur:"10-15 мин.",min:10,desc:"Ежедневный массаж лица и зоны декольте. Прекрасный способ сохранить молодость и красоту.",why:"Уход работает по накоплению – эффект заметен не сразу, а именно от повторения, а не от одного раза."}
  ],
  "Спокойствие": [
    {name:"Йога/медитации",when:"Ежедневно",dur:"15-30 мин.",min:15,desc:"Улучшает общее состояние здоровья, включает техники дыхания и медитации, способствующие расслаблению ума и тела.",why:"Осознанное дыхание переключает нервную систему из режима тревоги в режим покоя за считанные минуты."},
    {name:"Дыхательная практика",when:"Любое время дня",dur:"3-5 мин.",min:3,desc:"Несколько глубоких осознанных вдохов и выдохов. Быстро снижает напряжение и возвращает внимание в тело.",why:"Медленный выдох напрямую сигналит нервной системе, что можно расслабиться – самый быстрый доступный инструмент против стресса."},
    {name:"Дневник благодарностей",when:"Ежедневно",dur:"5-10 мин.",min:5,desc:"Помогает сместить фокус внимания с негативных аспектов жизни на позитивные, замечать и ценить мелочи и радости.",why:"Фокус на хорошем – тренируемый навык: чем чаще его замечаешь, тем легче это даётся со временем."},
    {name:"Улыбайся своему отражению в зеркале",when:"В любое время",dur:"Сколько хотите",min:1,desc:"Расслабляет мышцы лица и шеи, помогает на разных уровнях учиться принимать и любить себя.",why:"Маленький жест заботы к себе, который со временем меняет внутренний разговор с собой."},
    {name:"Быть на природе",when:"Как можно чаще",dur:"Сколько хотите",min:10,desc:"Ходить босыми ногами по траве, обниматься с деревьями :)",why:"Контакт с природой – один из самых простых и доступных способов снизить уровень стресса."}
  ],
  "Развитие": [
    {name:"Прочитать новое",when:"Регулярно",dur:"10-30 мин.",min:15,desc:"Всего 30 минут чтения в день могут развить вашу концентрацию и критическое мышление.",why:"Чтение – небольшая тренировка для концентрации, которая слабеет от бесконечного скролла."},
    {name:"Изучение иностранного языка",when:"Регулярно",dur:"10-20 мин.",min:10,desc:"Повышает когнитивные способности, развивает мозг, улучшает память и способствует саморазвитию.",why:"Новый язык – нагрузка для мозга, похожая на тренировку тела, только для памяти и мышления."}
  ],
  "Близкие": [
    {name:"Время с семьёй/детьми",when:"Регулярно",dur:"Сколько хотите",min:15,desc:"Это важно! Качественное время с близкими – один из главных приоритетов.",why:"Качественное присутствие рядом с близкими – один из самых стабильных источников ощущения благополучия."}
  ],
  "Дом и порядок": [
    {name:"Уборка дома",when:"Регулярно",dur:"10-15 мин.",min:10,desc:"Немного порядка вокруг – немного порядка внутри. Не обязательно генеральная уборка, достаточно малого.",why:"Порядок вокруг снижает визуальный шум – меньше отвлекающих раздражителей для внимания."},
    {name:"Разбор имейлов",when:"Ежедневно",dur:"2-7 мин.",min:5,desc:"Выдели 2–7 минут в день на просмотр писем: удали ненужные, ответь на важные и наведи порядок во входящих. Можно с помощью ИИ.",why:"Снижает информационную перегрузку, помогает избавиться от накопившихся дел, улучшает концентрацию и создаёт ощущение порядка и контроля."},
    {name:"Разобрать вещи",when:"Регулярно",dur:"10-15 мин.",min:10,desc:"Убери то, что давно не нужно. Меньше лишнего – больше свободного пространства и внимания.",why:"Лишние вещи вокруг незаметно забирают немного внимания каждый раз, когда попадаются на глаза."},
    {name:"Планирование",when:"Утро/Вечер",dur:"5-10 мин.",min:5,desc:"В твоей жизни будет меньше хаоса, если ты будешь планировать.",why:"Несколько минут планирования снимают тревогу неопределённости и экономят силы на решения в течение дня."}
  ],
  "Без вредного": [
    {name:"Без соцсетей после 8 вечера",when:"Ежедневно",dur:"По желанию",min:0,desc:"Сократи бесцельный скролл – освободившееся время и внимание можно отдать себе.",why:"Бесцельный скролл истощает внимание почти так же, как многозадачность – пауза в нём освобождает ресурс для себя."}
  ]
};
function findHabitMeta(name){
  for(const items of Object.values(CATALOG)){
    const found = items.find(h=>h.name===name);
    if(found) return found;
  }
  return null;
}
const MAX_HABITS = 5;
const ICONS_CHECK = '<svg viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="3" style="width:13px;height:13px"><path d="M5 12.5 9.5 17 19 7"/></svg>';
const AFFIRMATIONS = ["Ты уже на верном пути","Твоя энергия становится яснее","Маленькие шаги ведут к большим переменам",
  "Ты заботишься о себе, и это важно","Доверяй своему ритму","Ты сияешь изнутри","Сегодня – хороший день для тишины","Ты становишься устойчивее с каждым днём","Дисциплина – это проявление любви к себе","Каждый день укрепляет твою решимость. Продолжай!"];
const AFFIRM_SUPPORT = ["Пропустить день – это нормально, ты не начинаешь с нуля","Вчера был непростой день – сегодня можно просто начать заново",
  "Один пропуск ничего не перечёркивает – ты всё ещё в пути","Заботиться о себе – не значит делать всё идеально"];
const AFFIRM_CELEBRATE = ["Так держать! Привычка становится частью твоей жизни.","Так держать, это уже настоящая привычка",
  "Твоя последовательность вдохновляет – продолжай в том же духе","Ты создаёшь привычку, которая работает на тебя.","Здорово! Шаг за шагом ты приближаешься к своей цели! ✨"];
const SOCIAL_OPENERS = [
  "Сегодня уже 15 человек нашли время позаботиться о себе и выполнили хотя бы 2 привычки 💛",
  "У тебя ещё есть время на себя сегодня – 15 человек уже нашли эти пару минут 💛",
  "15 человек сегодня выбрали заботу о себе вместо спешки 💛",
  "Маленький шаг – уже победа. сегодня его сделали 15 человек 💛",
  "Любовь к себе не требует больших шагов – можно начать всего с десяти минут 💛",
  "15 человек сегодня выбрали себя, хотя бы немного 💛",
  "Ты справишься, даже если день был непростым – 15 человек сегодня тоже справились 💛",
  "Ты не обязана успевать всё – сегодня 15 человек позаботились о себе хотя бы немного 💛",
  "Забота о себе может быть совсем маленькой – сегодня это доказали 15 человек 💛",
  "15 человек сегодня нашли время для себя – ты тоже умеешь это находить 💛"
];
const SOCIAL_CLOSERS = [
  "присоединяйся, когда будешь готова",
  "сделай свой шаг, когда будет удобно",
  "начни с того, что по силам сегодня",
  "просто попробуй – дальше будет легче",
  "просто вернись к себе, когда будет время"
];
function hashStr(s){ let h=0; for(let i=0;i<s.length;i++){ h=(h*31+s.charCodeAt(i))|0; } return Math.abs(h); }
function todayCount(){ return 9 + (hashStr("day"+TODAY) % 17); }

const STAR_DAYS = [7, 14, 21];
function renderStars(){
  const starNodes = STAR_DAYS.map(d=>{
    const unlocked = TODAY >= d;
    return `<div class="star-item"><div class="star-icon ${unlocked?'unlocked':''}">⭐</div><div class="star-day">${d} дней</div></div>`;
  });
  const mmNodes = MASTERMIND_MATERIALS.map(m=>{
    const done = !!(STATE.mastermind && STATE.mastermind[m.mmId]);
    return `<div class="star-item"><span class="ach-mm-check ${done?'active':''}">✓</span><div class="star-day">ММ ${m.mmId}</div></div>`;
  });
  document.getElementById("starsRow").innerHTML = [...starNodes, ...mmNodes].join('<div class="star-connector"></div>');
  renderMmCards();
  renderMmCodeCard();
}
const MM_ICON_LOCK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="5" y="10.5" width="14" height="9.5" rx="2"/><path d="M8 10.5V8a4 4 0 0 1 8 0v2.5"/></svg>';
const MM_ICON_CHECK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M5 12.5 9.5 17 19 7"/></svg>';
function mmStatus(m){
  const done = !!(STATE.mastermind && STATE.mastermind[m.mmId]);
  return done ? {cls:"done", icon:MM_ICON_CHECK, text:"Получено"} : {cls:"locked", icon:MM_ICON_LOCK, text:"Впереди"};
}
function renderMmCards(){
  document.getElementById("mmCardRow").innerHTML = MASTERMIND_MATERIALS.map(m=>{
    const s = mmStatus(m);
    return `<div class="heatcard mm-card">
      <div class="mm-card-top">
        <div class="mm-card-icon"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.1" stroke-linecap="round" stroke-linejoin="round"><path d="M14.6 4.6H5.2a1.7 1.7 0 0 0-1.7 1.7v10.2h16.2v-6.4"/><path d="M5.7 6.8v7.6h11.8v-4"/><path d="M1.8 16.5h19.6v.9a1.6 1.6 0 0 1-1.6 1.6H3.4a1.6 1.6 0 0 1-1.6-1.6z"/><path d="M10 16.6v.6h3.2v-.6"/><rect x="7.5" y="8.8" width="4.8" height="3.7" rx=".8"/><path d="m12.3 10 1.9-1.1v3.5l-1.9-1.1"/><circle cx="18.8" cy="5.2" r="3.7"/><g stroke-width=".85" transform="rotate(-45 18.8 5.2)"><rect x="16.5" y="4.3" width="2.8" height="1.8" rx=".9"/><rect x="18.3" y="4.3" width="2.8" height="1.8" rx=".9"/></g></svg></div>
        <div class="mm-card-title">Мастермайнд ${m.mmId}</div>
      </div>
      <span class="mm-card-status ${s.cls}">${s.icon}${s.text}</span>
    </div>`;
  }).join("");
}
function renderMmCodeCard(){
  const pending = MASTERMIND_MATERIALS.find(m => !(STATE.mastermind && STATE.mastermind[m.mmId]));
  const card = document.getElementById("mmCodeCard");
  const row = document.getElementById("mmCodeHabitsRow");
  card.hidden = !pending;
  if(row) row.classList.toggle("single", !pending);
  if(!pending) return;
  document.getElementById("mmCodeBody").innerHTML = mmCodeBoxHtml(pending.mmId);
  wireMmCodeBox(pending.mmId, ()=>{ renderStars(); renderProgress(); });
}
function mastermindBonus(){ return Object.keys(STATE.mastermind||{}).filter(k=>STATE.mastermind[k]).length * 3; }
function mmCodeBoxHtml(mmId){
  if(STATE.mastermind && STATE.mastermind[String(mmId)]) return `<div class="mm-row"><span class="mm-done">✓ бриллиант получен (+3 💎)</span></div>`;
  return `<div class="mm-row">
    <div class="mm-field"><input class="mm-input" type="text" placeholder="кодовое слово из эфира" id="mmInput${mmId}">
    <p class="mm-err" id="mmErr${mmId}" hidden>неверное слово</p></div>
    <button class="mm-btn" type="button" data-mmid="${mmId}">Получить 💎</button></div>`;
}
function wireMmCodeBox(mmId, onSuccess){
  const btn = document.querySelector('.mm-btn[data-mmid="'+mmId+'"]');
  if(!btn) return;
  btn.addEventListener("click", async ()=>{
    const input = document.getElementById("mmInput"+mmId);
    const val = (input.value||"").trim().toLowerCase();
    if(!val) return;
    try{
      const resp = await apiFetch("/api/cabinet/mastermind", {method:"POST", body:{mm_id:String(mmId), code: val}});
      const data = await resp.json();
      if(resp.ok && data.ok){
        STATE.mastermind = data.mastermind;
        playPopSound();
        if(onSuccess) onSuccess(); else openMaterialDetail("mastermind", mmId-1);
        renderProgress();
      } else {
        document.getElementById("mmErr"+mmId).hidden = false;
        input.style.borderColor = "#a8443a";
      }
    }catch(e){ /* unauthorized уже обработан в apiFetch */ }
  });
}

function showInfoSimple(title, html){
  document.getElementById("infoOverlayBody").innerHTML = `<p class="info-title">${title}</p><p class="info-desc">${html}</p>`;
  document.getElementById("infoOverlay").classList.add("open");
}
document.getElementById("diamondInfoBtn").addEventListener("click", ()=>{
  playPopSound();
  showInfoSimple("Бриллианты 💎", `Набери <b>21–27 бриллиантов</b> – и участвуешь в розыгрыше подарков. Главное – не пропускать дни, идеальных случаев может и не быть.
    <div class="info-rules">
      <div class="info-rule">+1 за день со 100% привычек · максимум 28</div>
      <div class="info-rule">+3 за мастермайнд по кодовому слову · 2 эфира</div>
    </div>
    <p class="info-desc" style="font-style:italic;margin-top:12px;padding-top:12px;border-top:1px solid var(--line)">Будь честна с собой: цель марафона не в розыгрыше, а в том, чтобы изменить свою жизнь.</p>`);
});
document.getElementById("achInfoBtn").addEventListener("click", ()=>{
  playPopSound();
  showInfoSimple("Достижения", "Три звезды открываются по неделям марафона – на 7-й, 14-й и 21-й день. Просто дойди до этого дня, и звезда станет твоей.<br><br>Две галочки «ММ» – за мастермайнды. Нажми на галочку и впиши кодовое слово, которое Мила назовёт на эфире – получишь +3 бриллианта.");
});
document.getElementById("heatmapInfoBtn").addEventListener("click", ()=>{
  playPopSound();
  showInfoSimple("Карта 21 дня", "Чем темнее квадратик – тем больше привычек в этот день закрыто. Серый – день ещё не начат или ничего не отмечено, светлый – закрыто немного, насыщенный бирюзовый – почти всё или всё.");
});

const ICONS = {
  video:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="2.5" y="5.5" width="13" height="13" rx="2.5"/><path d="M18.5 9.5 21.5 7v10l-3-2.5"/></svg>',
  audio:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 10v4h3.5L13 18V6L7.5 10H4Z"/><path d="M16.5 9a4 4 0 0 1 0 6"/></svg>',
  pdf:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M6 2.5h8l4.5 4.5V21a.5.5 0 0 1-.5.5H6a.5.5 0 0 1-.5-.5V3a.5.5 0 0 1 .5-.5Z"/><path d="M14 2.5V7h4.5"/></svg>',
  lock:'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="5" y="10.5" width="14" height="9.5" rx="2"/><path d="M8 10.5V8a4 4 0 0 1 8 0v2.5"/></svg>'
};
ICONS.link = ICONS.video;  // ссылки (Zoom, YouTube и т.п.) – значок видеокамеры
ICONS.play = '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M8 5v14l11-7-11-7Z"/></svg>';
const MASTERMIND_MATERIALS = [
  {author:"mastermind",title:"Мастермайнд 1",type:"video",tags:["мастермайнд"],day:3,mmId:"1",url:"#"},
  {author:"mastermind",title:"Мастермайнд 2",type:"video",tags:["мастермайнд"],day:15,mmId:"2",url:"#"}
];

/* ---------- звуковой отклик (Web Audio API, без внешних файлов) ---------- */
let _popCtx = null;
function playPopSound(){
  try{
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if(!AudioCtx) return;
    if(!_popCtx) _popCtx = new AudioCtx();
    if(_popCtx.state === "suspended") _popCtx.resume();
    const t = _popCtx.currentTime;
    const osc = _popCtx.createOscillator();
    const gain = _popCtx.createGain();
    osc.type = "sine";
    osc.frequency.setValueAtTime(550, t);
    osc.frequency.exponentialRampToValueAtTime(150, t + 0.04);
    gain.gain.setValueAtTime(0.15, t);
    gain.gain.exponentialRampToValueAtTime(0.01, t + 0.04);
    osc.connect(gain); gain.connect(_popCtx.destination);
    osc.start(t); osc.stop(t + 0.05);
  }catch(e){}
}

/* ---------- оверлей: общая шапка ---------- */
function openOverlay(title, eyebrow){
  document.getElementById("overlayTitle").textContent = title;
  const eb = document.getElementById("overlayEyebrow");
  eb.hidden = !eyebrow;
  eb.textContent = eyebrow || "";
  document.getElementById("overlay").classList.add("open");
  document.getElementById("overlayBackBtn").hidden = true;
  document.querySelector(".panel-head2").classList.remove("has-back");
  document.getElementById("overlayBody").classList.remove("no-scroll");
  document.querySelector(".panel").classList.remove("force-tall");
}

/* ---------- навигация: централизованный state + персистентность ---------- */
const TAB_KEY = "serenityActiveTab";
/* ---- фон: меркаба, цветок жизни, тор, куб Метатрона ---- */
let geoClipN = 0;
function geoFlower(r){ // классический цветок жизни: 19 кругов, лепестки по краю дорисованы дугами следующего кольца
  const ring = n => { const c = []; if(!n) return [[0,0]];
    for(let k=0; k<6; k++){ const a = Math.PI/3*k + Math.PI/6, b = Math.PI/3*(k+2) + Math.PI/6;
      for(let j=0; j<n; j++) c.push([r*(n*Math.cos(a) + j*Math.cos(b)), r*(n*Math.sin(a) + j*Math.sin(b))]); }
    return c; };
  const inner = ring(0).concat(ring(1), ring(2)), outer = ring(3);
  const circ = p => `<circle cx="${p[0].toFixed(2)}" cy="${p[1].toFixed(2)}" r="${r}"/>`;
  const id = "geoFol" + (++geoClipN);
  return `<defs><clipPath id="${id}">${inner.map(circ).join("")}</clipPath></defs>` +
    inner.map(circ).join("") + `<g clip-path="url(#${id})">${outer.map(circ).join("")}</g>` +
    `<circle cx="0" cy="0" r="${3*r}"/>`;
}
function geoMetatron(r){ // 13 кругов + все соединяющие линии
  const pts = [[0,0]];
  for(let k=0;k<6;k++){ const a=Math.PI/3*k+Math.PI/6; pts.push([2*r*Math.cos(a),2*r*Math.sin(a)]); }
  for(let k=0;k<6;k++){ const a=Math.PI/3*k+Math.PI/6; pts.push([4*r*Math.cos(a),4*r*Math.sin(a)]); }
  let out = pts.map(p=>`<circle cx="${p[0].toFixed(2)}" cy="${p[1].toFixed(2)}" r="${r}"/>`).join("");
  for(let i=0;i<pts.length;i++) for(let j=i+1;j<pts.length;j++)
    out += `<line x1="${pts[i][0].toFixed(2)}" y1="${pts[i][1].toFixed(2)}" x2="${pts[j][0].toFixed(2)}" y2="${pts[j][1].toFixed(2)}"/>`;
  return out;
}
function geoMerkaba(r){ // звёздный тетраэдр: два треугольника + внутренние рёбра
  const tri = off => [0,1,2].map(k=>{ const a=-Math.PI/2+off+k*2*Math.PI/3; return [r*Math.cos(a), r*Math.sin(a)]; });
  const A = tri(0), B = tri(Math.PI);
  const poly = P => `<polygon points="${P.map(p=>p[0].toFixed(2)+","+p[1].toFixed(2)).join(" ")}"/>`;
  let out = poly(A) + poly(B);
  A.concat(B).forEach(p=>{ out += `<line x1="0" y1="0" x2="${p[0].toFixed(2)}" y2="${p[1].toFixed(2)}"/>`; });
  out += `<circle cx="0" cy="0" r="${r}"/>`;
  return out;
}
function geoTorus(r){ // тор: 24 круга вокруг центра
  let out = "";
  for(let k=0;k<24;k++){ const a=Math.PI*2*k/24; out += `<circle cx="${(r*0.5*Math.cos(a)).toFixed(2)}" cy="${(r*0.5*Math.sin(a)).toFixed(2)}" r="${(r*0.5).toFixed(2)}"/>`; }
  return out + `<circle cx="0" cy="0" r="${r}"/>`;
}
let geoDrawn = "";
function drawGeoBg(){
  const desk = window.matchMedia && matchMedia("(min-width:900px)").matches, mode = desk ? "d" : "m";
  if(geoDrawn === mode) return; geoDrawn = mode;
  const box = document.getElementById("geoBg"); if(!box) return;
  // [фигура, размер (vmin), left, top, поворот от/до, сдвиг x/y, длительность, прозрачность]
  const shapes = desk ? [ // компьютер: больше фигур, меньше размер, левее не заходим (там меню)
    [geoFlower(33),   34, "21%", "3%",  0,  12, "12px","16px", 70, .2],
    [geoMetatron(20), 30, "79%", "6%",  8,  24, "-14px","12px", 80, .17],
    [geoTorus(100),   32, "70%", "57%", 0,  18, "-14px","-12px", 90, .17],
    [geoMetatron(20), 22, "23%", "60%", 20, 36, "10px","-12px", 75, .15],
    [geoFlower(33),   20, "50%", "78%", 10, 24, "12px","-8px", 85, .15],
    [geoTorus(100),   18, "88%", "36%", 0,  14, "-8px","10px", 65, .14]
  ] : [ // телефон: 3 крупные фигуры
    [geoFlower(33),   77, "62%", "-14%", 0,  14, "14px","18px", 70, .22],
    [geoMetatron(20), 58, "-16%", "30%", 10, 26, "18px","-12px", 80, .16],
    [geoTorus(100),   70, "60%", "62%", 0,  20, "-16px","-14px", 90, .18]
  ];
  box.innerHTML = shapes.map(([g,size,l,t,r0,r1,dx,dy,dur,op])=>
    `<svg class="geo-shape" viewBox="-110 -110 220 220" style="left:${l};top:${t};width:${size}vmin;height:${size}vmin;opacity:${op};--r0:${r0}deg;--r1:${r1}deg;--dx:${dx};--dy:${dy};--dur:${dur}s">${g}</svg>`
  ).join("");
}
window.addEventListener("resize", ()=>{ if(document.body.classList.contains("bg-geo")) drawGeoBg(); });
function setActiveTab(tab, opts){
  opts = opts || {};
  const screen = document.getElementById("tab-"+tab);
  if(!screen) return;
  document.querySelectorAll(".navbtn").forEach(b=>{
    const isActive = b.dataset.tab === tab;
    b.classList.toggle("active", isActive);
    if(isActive) b.setAttribute("aria-current","page"); else b.removeAttribute("aria-current");
  });
  document.querySelectorAll(".screen").forEach(s=>s.hidden = true);
  screen.hidden = false;
  document.body.classList.toggle("bg-green", ["materials","schedule","profile"].includes(tab));
  document.body.classList.toggle("bg-geo", tab === "today" || tab === "home");
  if(tab === "today" || tab === "home") drawGeoBg();
  if(opts.persist !== false){
    try{ localStorage.setItem(TAB_KEY, tab); }catch(e){}
    try{
      const url = new URL(location.href);
      url.searchParams.set("tab", tab);
      history.replaceState(null, "", url);
    }catch(e){}
  }
}
document.querySelectorAll(".navbtn").forEach(btn=>{
  btn.addEventListener("click", ()=>{
    setActiveTab(btn.dataset.tab);
    playPopSound();
    if(btn.closest(".bottomnav")){
      const icon = btn.querySelector("svg");
      icon.classList.remove("tapbounce");
      void icon.offsetWidth;
      icon.classList.add("tapbounce");
    }
  });
});
document.getElementById("favMaterialsBtn").addEventListener("click", ()=>{
  playPopSound();
  setActiveTab("materials");
  setActiveFolder("__fav__");
});
document.getElementById("profFavBtn").addEventListener("click", ()=>{
  playPopSound();
  setActiveTab("materials");
  setActiveFolder("__fav__");
});
let initialTab = "today";
try{ initialTab = new URLSearchParams(location.search).get("tab") || localStorage.getItem(TAB_KEY) || "home"; }catch(e){}
if(!document.getElementById("tab-"+initialTab)) initialTab = "home";

/* ---------- аутентификация и загрузка реальных данных кабинета ---------- */
const TOKEN_KEY = "serenityAccessToken";
const REFRESH_KEY = "serenityRefreshToken";
function getToken(){ try{ return localStorage.getItem(TOKEN_KEY); }catch(e){ return null; } }
function setToken(t){ try{ if(t) localStorage.setItem(TOKEN_KEY, t); else localStorage.removeItem(TOKEN_KEY); }catch(e){} }
function getRefreshToken(){ try{ return localStorage.getItem(REFRESH_KEY); }catch(e){ return null; } }
function setRefreshToken(t){ try{ if(t) localStorage.setItem(REFRESH_KEY, t); else localStorage.removeItem(REFRESH_KEY); }catch(e){} }

let refreshInFlight = null;
async function trySilentRefresh(){
  const rt = getRefreshToken();
  if(!rt) return false;
  if(!refreshInFlight){
    refreshInFlight = fetch("/api/auth/refresh", {
      method:"POST", headers:{"Content-Type":"application/json"}, body: JSON.stringify({refresh_token: rt})
    }).then(r=>r.json()).catch(()=>({ok:false})).finally(()=>{ refreshInFlight = null; });
  }
  const data = await refreshInFlight;
  if(data && data.ok && data.access_token){
    setToken(data.access_token);
    setRefreshToken(data.refresh_token);
    return true;
  }
  return false;
}

async function apiFetch(url, opts, _retried){
  opts = opts || {};
  const headers = Object.assign({}, opts.headers, {"Authorization": "Bearer " + (getToken()||"")});
  try{ const tz = Intl.DateTimeFormat().resolvedOptions().timeZone; if(tz) headers["X-TZ"] = tz; }catch(e){}
  let body = opts.body;
  if(body && typeof body !== "string" && !(body instanceof FormData)){ body = JSON.stringify(body); headers["Content-Type"] = "application/json"; }
  const resp = await fetch(url, Object.assign({}, opts, {headers, body}));
  if(resp.status === 401){
    if(!_retried && await trySilentRefresh()){
      return apiFetch(url, opts, true);
    }
    setToken(null);
    setRefreshToken(null);
    showAuthScreen("сессия истекла – войди снова");
    throw new Error("unauthorized");
  }
  return resp;
}

function showAuthScreen(err){
  document.getElementById("mainApp").hidden = true;
  document.getElementById("authLoading").hidden = true;
  document.getElementById("recoverScreen").hidden = true;
  document.getElementById("newPasswordScreen").hidden = true;
  document.getElementById("authScreen").hidden = false;
  const errEl = document.getElementById("authErr");
  if(err){ errEl.style.color = ""; errEl.textContent = err; errEl.hidden = false; } else { errEl.hidden = true; }
}

let STATE = {marathon_start:"2026-11-09", logsByDate:{}, mastermind:{}, authors:{}, materials:[], events:[]};
let MARATHON_START_ISO = "2026-11-09";
let TODAY_DATE_ISO = "2026-11-09";
let RU_MONTHS_SHORT = ["янв","фев","мар","апр","мая","июн","июл","авг","сен","окт","ноя","дек"];
let RU_MONTHS_FULL = ["Январь","Февраль","Март","Апрель","Май","Июнь","Июль","Август","Сентябрь","Октябрь","Ноябрь","Декабрь"];
if(window.SM_LANG==="en"){ RU_MONTHS_SHORT=["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"]; RU_MONTHS_FULL=["January","February","March","April","May","June","July","August","September","October","November","December"]; }
let calViewYear = null, calViewMonth = null;
const TG_CHANNEL_URL = "https://t.me/+CS6fkx9D7ns5Njk0";
const TG_CHAT_URL = "https://t.me/+b1UKYlrCL5o5YWY0";
// Telegram links: one source for all «Канал»/«Чат» buttons (Today + Progress) – change only TG_CHANNEL_URL / TG_CHAT_URL
document.querySelectorAll('[data-tg="channel"]').forEach(a=>a.href = TG_CHANNEL_URL);
document.querySelectorAll('[data-tg="chat"]').forEach(a=>a.href = TG_CHAT_URL);
const TG_IS_PHONE = /iPhone|iPad|iPod|Android/i.test(navigator.userAgent) || (navigator.platform==="MacIntel" && navigator.maxTouchPoints>1);
function openTgChat(){
  const inv = (TG_CHAT_URL.split("/+")[1]||"").split("?")[0];
  if(TG_IS_PHONE && inv){
    let left = false;
    const onHide = ()=>{ if(document.hidden) left = true; };
    document.addEventListener("visibilitychange", onHide);
    location.href = "tg://join?invite=" + inv;
    setTimeout(()=>{ document.removeEventListener("visibilitychange", onHide); if(!left && !document.hidden) location.href = TG_CHAT_URL; }, 1600);
    return;
  }
  const w = window.open(TG_CHAT_URL, "_blank"); if(!w) location.href = TG_CHAT_URL;
}
document.querySelectorAll('[data-tg="chat"]').forEach(a=>a.addEventListener("click", e=>{
  if(!TG_IS_PHONE) return;  // на компьютере – обычная ссылка
  e.preventDefault(); openTgChat();
}));
let TODAY = 1, TODAY_RAW = 1;
const MAR_DAYS = 28; // 21 день марафона + бонусная 4-я неделя
let HABITS = [];
let HABIT_IDS = [];
let habitConfig = {};
let liveChecked = [];
let dayClosed = false;
let AUTHORS = {}, MATERIALS = [], THEMES = [];
const COLOR_CSS = {
  lav: "var(--lav)", sage: "var(--sage)", sand: "var(--sand)",
  grad1: "linear-gradient(135deg,var(--sand),var(--lav))",
  grad2: "linear-gradient(135deg,var(--lav),var(--sage))"
};

function dateForDay(d){
  const [y,m,dd] = MARATHON_START_ISO.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m-1, dd));
  dt.setUTCDate(dt.getUTCDate() + (d-1));
  return dt.toISOString().slice(0,10);
}
function dayToDate(d){
  const [y,m,dd] = MARATHON_START_ISO.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m-1, dd));
  dt.setUTCDate(dt.getUTCDate() + (d-1));
  return dt;
}
function fmtDateRu(dt){ return dt.getUTCDate()+" "+RU_MONTHS_SHORT[dt.getUTCMonth()]; }
function logForDate(dateStr){ return STATE.logsByDate[dateStr] || {habits_done:{}, closed:false}; }
function habitScheduledOn(name, d){
  const cfg = habitConfig[name];
  if(!cfg || !cfg.days) return true;
  return cfg.days.includes((dayToDate(d).getUTCDay()+6)%7);
}
/* habits as they were on a given day – past days keep their own list, even after the habits are changed */
function dayHabits(d){
  const cur = ()=>HABITS.map((h,i)=>({id:HABIT_IDS[i], name:h, sched:habitScheduledOn(h,d)}));
  if(d === TODAY) return cur();
  const log = logForDate(dateForDay(d)), hd = log.habits_done || {}, meta = log.meta;
  if(meta && meta.names && Object.keys(meta.names).length){
    const sc = (meta.sched || Object.keys(meta.names)).map(String);
    return Object.keys(meta.names).map(k=>({id:k, name:meta.names[k], sched: sc.includes(String(k))}));
  }
  const keys = Object.keys(hd);
  if(!keys.length) return cur();
  const ids = HABIT_IDS.map(String), out = [];
  keys.forEach(k=>{
    const i = ids.indexOf(String(k));
    if(i >= 0) out.push({id:k, name:HABITS[i], sched:habitScheduledOn(HABITS[i], d)});
    else if(hd[k]) out.push({id:k, name:(window.T ? window.T("Прежняя привычка") : "Прежняя привычка"), sched:true});
  });
  return out;
}
function todayLogMeta(){
  const names = {}, sched = [];
  HABITS.forEach((h,i)=>{ names[HABIT_IDS[i]] = h; if(habitScheduledOn(h, TODAY)) sched.push(HABIT_IDS[i]); });
  return {names, sched};
}
function scheduledCountForDay(d){
  if(d === TODAY) return HABITS.filter(h=>habitScheduledOn(h,d)).length;
  return dayHabits(d).filter(x=>x.sched).length;
}
function doneCountForDay(d){
  if(d === TODAY) return HABITS.filter((h,i)=>liveChecked[i] && habitScheduledOn(h,TODAY)).length;
  const hd = logForDate(dateForDay(d)).habits_done || {};
  return dayHabits(d).filter(x=>x.sched && hd[x.id]).length;
}
function doneForHabitOnDay(id, d){
  if(d === TODAY){
    const i = HABIT_IDS.indexOf(id);
    return i>=0 ? !!liveChecked[i] : false;
  }
  const hd = logForDate(dateForDay(d)).habits_done || {};
  return !!hd[id];
}
function defaultHabitConfig(){ return {days:[0,1,2,3,4,5,6], qtyOn:false, target:8, unit:"", minutes:0}; }
function parseDurToMinutes(dur){
  if(!dur) return 5;
  const s = dur.toLowerCase();
  const nums = s.match(/\\d+([.,]\\d+)?/g);
  if(!nums) return 5;
  const vals = nums.map(n=>parseFloat(n.replace(",", ".")));
  const avg = vals.reduce((a,b)=>a+b, 0) / vals.length;
  const mins = s.includes("час") ? avg * 60 : avg;
  return Math.max(1, Math.round(mins));
}
function defaultHabitConfigFor(name){
  const cfg = defaultHabitConfig();
  const meta = findHabitMeta(name);
  cfg.minutes = (meta && meta.noTime) ? 0 : (meta ? metaMinutes(meta) : 5);
  return cfg;
}
const MIN_UNITS = ["мин","мин.","минут","минута","минуты","минуту","min","mins","minute","minutes"];
const HOUR_UNITS = ["час","часа","часов","ч","ч.","h","hr","hrs","hour","hours"];
function unitMinuteMultiplier(u){
  if(!u) return 0;
  const s = u.trim().toLowerCase();
  if(MIN_UNITS.some(t => s === t || s.startsWith(t))) return 1;
  if(HOUR_UNITS.some(t => s === t || s.startsWith(t))) return 60;
  return 0;
}
function habitMinutes(name){
  const meta = findHabitMeta(name);
  const own = habitConfig[name];
  if(own && own.minutesSet) return Math.max(0, Number(own.minutes) || 0);
  if(meta && meta.noTime) return 0;
  const cfg = habitConfig[name] || defaultHabitConfig();
  const mult = unitMinuteMultiplier(cfg.unit);
  // the minutes she types in "сколько минут занимает" always win
  if(Number(cfg.minutes) > 0) return Number(cfg.minutes);
  if(cfg.qtyOn && mult > 0) return (Number(cfg.target) || 0) * mult;
  return meta ? metaMinutes(meta) : 5;
}
function metaMinutes(meta){ return (meta && meta.min != null) ? Number(meta.min) : parseDurToMinutes(meta && meta.dur); }
function formatMinutesRu(mins){
  if(window.SM_LANG==="en"){ if(mins < 60) return mins+" min"; const _h=Math.floor(mins/60), _m=mins%60; return _m ? (_h+" h "+_m+" min") : (_h+" h"); }
  if(mins < 60) return `${mins} минут`;
  const h = Math.floor(mins/60), m = mins % 60;
  const hLabel = h===1 ? "час" : (h>=2 && h<=4) ? "часа" : "часов";
  return m===0 ? `${h} ${hLabel}` : `${h} ${hLabel} ${m} минут`;
}
function formatMinutesShort(mins){
  if(window.SM_LANG==="en"){ if(mins < 60) return mins+" min"; const _h=Math.floor(mins/60), _m=mins%60; return _m ? (_h+" h "+_m+" min") : (_h+" h"); }
  if(mins < 60) return `${mins} мин`;
  const h = Math.floor(mins/60), m = mins % 60;
  return m===0 ? `${h} ч` : `${h} ч ${m} мин`;
}
const ICON_CLOCK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/></svg>';
const ICON_MOON = '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M20 14.5A8.5 8.5 0 1 1 9.5 4a7 7 0 0 0 10.5 10.5Z"/></svg>';
function habitScheduledToday(name){
  const cfg = habitConfig[name];
  if(!cfg || !cfg.days) return true;
  const dow = (dayToDate(TODAY).getUTCDay()+6)%7;
  return cfg.days.includes(dow);
}
function habitBadgeHtml(name){
  if(!habitScheduledToday(name)) return `<span class="hab-badge off">не сегодня</span>`;
  const mins = habitMinutes(name);
  if(mins > 0) return `<span class="hab-badge">${ICON_CLOCK}${formatMinutesShort(mins)}</span>`;
  const meta = findHabitMeta(name);
  if(meta && meta.noTime) return `<span class="hab-badge sleep">${ICON_MOON}${meta.when||"вечером"}</span>`;
  return "";
}
function totalMinutes(names){
  return names.reduce((sum,n)=>sum+habitMinutes(n), 0);
}

function applyState(data){
  STATE = data;
  STATE.logsByDate = {};
  (data.logs||[]).forEach(l=>{ STATE.logsByDate[l.date] = {habits_done: l.habits_done||{}, closed: !!l.closed, meta: l.meta||null}; });
  STATE.mastermind = data.mastermind || {};
  MARATHON_START_ISO = data.marathon_start || MARATHON_START_ISO;
  TODAY_DATE_ISO = data.today_date || TODAY_DATE_ISO;
  TODAY = Math.min(MAR_DAYS, Math.max(1, data.today));
  TODAY_RAW = data.today;
  HABIT_IDS = (data.habits||[]).map(h=>h.id);
  HABITS = (data.habits||[]).map(h=>h.name);
  habitConfig = {};
  (data.habits||[]).forEach(h=>{
    habitConfig[h.name] = (h.config && Object.keys(h.config).length) ? h.config : defaultHabitConfig();
  });
  const todayLog = STATE.logsByDate[dateForDay(TODAY)];
  liveChecked = HABIT_IDS.map(id => todayLog ? !!(todayLog.habits_done||{})[id] : false);
  dayClosed = todayLog ? !!todayLog.closed : false;
}

function buildMaterialsState(){
  AUTHORS = Object.assign({}, STATE.authors||{});
  const _lang = window.SM_LANG || "ru";
  MATERIALS = (STATE.materials||[]).filter(m=>!m.lang || m.lang===_lang).map(m=>Object.assign({}, m, {tags: m.tags||[]}));
  THEMES = [...new Set(MATERIALS.flatMap(m=>m.tags||[]))];
  loadFavorites();
  activeTheme = "all"; activeFolder = "all"; activeType = "all"; query = "";
  renderThemeFilterOptions();
  document.getElementById("formatSelect").value = "all";
  updateFiltersToggleState();
  document.getElementById("folderChips").innerHTML =
    `<button class="chip folder active" data-f="all">все папки</button>` +
    `<button class="chip folder" data-f="__fav__">${BOOKMARK_SVG_FILLED} Избранное</button>` +
    Object.entries(AUTHORS).filter(([key])=>key!==STATE.intro_folder_id && MATERIALS.some(m=>m.author===key))
      .map(([key,a])=>`<button class="chip folder" data-f="${key}">${a.name}</button>`).join("");
}
function renderThemeFilterOptions(){
  const sel = document.getElementById("categorySelect");
  const opts = [{v:"all",label:"Любая"}, ...THEMES.map(t=>({v:t,label:t}))];
  sel.innerHTML = opts.map(o=>`<option value="${o.v}"${activeTheme===o.v?' selected':''}>${o.label}</option>`).join("");
}
function updateFiltersToggleState(){
  const active = activeTheme !== "all" || activeType !== "all";
  document.getElementById("filtersToggleBtn").classList.toggle("active", active);
  const label = document.getElementById("filtersToggleLabel");
  if(!active){ label.textContent = "Фильтры материалов"; return; }
  const typeLabels = {link:"Ссылки", video:"Видео", audio:"Аудио", pdf:"PDF"};
  const parts = [];
  if(activeType !== "all") parts.push(typeLabels[activeType] || activeType);
  if(activeTheme !== "all") parts.push(activeTheme);
  label.textContent = parts.join(", ");
}
function setActiveFolder(f){
  activeFolder = f;
  activeTheme = "all";
  matVisibleCount = MAT_PAGE_SIZE;
  renderThemeFilterOptions();
  updateFiltersToggleState();
  renderMaterials();
}

function renderMilaEvents(){
  const wrap = document.getElementById("profileMilaEvents");
  const events = STATE.mila_events || [];
  wrap.innerHTML = events.length ? events.map(e=>{
    const bg = e.photo ? `background-image:url('${e.photo}')` : `background:${COLOR_CSS[e.color] || COLOR_CSS.lav}`;
    const link = e.link ? `<a href="${e.link}" target="_blank" data-evlink="${e.link}">Узнать больше →</a>` : "";
    const desc = e.description ? `<p class="desc">${e.description}</p>` : "";
    const dateStr = e.date || e.date_place || "";
    const m = dateStr.match(/^(\\d{1,2})\\s*(.*)$/);
    const dateBadge = m
      ? `<div class="num">${m[1]}</div><div class="mon">${m[2]}</div>`
      : `<div class="mon">${dateStr}</div>`;
    const place = e.place ? `<div class="place"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="10.5" r="3"/><path d="M12 21s7-6.2 7-11.5A7 7 0 0 0 5 9.5C5 14.8 12 21 12 21Z"/></svg>${e.place}</div>` : "";
    return `<div class="evcard">
      <div class="ph" style="${bg}"></div>
      <div class="b">
        <div class="datebadge">${dateBadge}</div>
        <div class="info">
          <h4>${e.title}</h4>
          ${place}
          ${desc}
          ${link}
        </div>
      </div>
    </div>`;
  }).join("") : `<p class="note" style="margin:8px 0 16px">пока нет мероприятий</p>`;
}
// мероприятия Милы: открываем в новой вкладке (окном, которое потом можно закрыть кнопкой «Закрыть» на сайте)
document.addEventListener("click", e=>{
  const a = e.target.closest && e.target.closest("a[data-evlink]");
  if(!a) return;
  e.preventDefault();
  let u = a.dataset.evlink;
  try{ const x = new URL(u, location.href); x.searchParams.set("from","platform"); u = x.toString(); }catch(err){}
  const w = window.open(u, "_blank");
  if(!w) location.href = u;
});
function initCabinetUI(){
  buildMaterialsState();
  renderHeat(); renderChecklist(); renderMaterials(); renderProgress(); renderEvents(); renderProfileTile(); renderMilaEvents();
  setTimeout(checkEventReminders, 800);
  syncHabitsCount();
  setActiveTab(initialTab, {persist:false});
  if(HABITS.length === 0) startOnboarding();
  checkStarCelebration();
}

const STAR_SHOWN_KEY = "serenityStarShown";
const STAR_TEXT = {
  7: "Поздравляю, ты прошла неделю марафона – и за это получаешь звезду",
  14: "Поздравляю, ты прошла две недели марафона – и за это получаешь звезду",
  21: "Поздравляю, ты прошла марафон полностью – и за это получаешь звезду"
};
const STAR_EYEBROW = {7:"неделя 1 пройдена", 14:"неделя 2 пройдена", 21:"марафон завершён"};
function checkStarCelebration(){
  let shown = {};
  try{ shown = JSON.parse(localStorage.getItem(STAR_SHOWN_KEY) || "{}"); }catch(e){}
  const due = STAR_DAYS.find(d => TODAY >= d && !shown[d]);
  if(!due) return;
  document.getElementById("starEyebrow").textContent = STAR_EYEBROW[due];
  document.getElementById("starTitle").textContent = STAR_TEXT[due];
  document.getElementById("starProgress").innerHTML = STAR_DAYS.map(d =>
    `<span class="${TODAY>=d?'on':''}">⭐</span>`
  ).join("");
  document.getElementById("starOverlay").classList.add("open");
  shown[due] = true;
  try{ localStorage.setItem(STAR_SHOWN_KEY, JSON.stringify(shown)); }catch(e){}
}
document.getElementById("starClose").addEventListener("click", ()=>{
  document.getElementById("starOverlay").classList.remove("open");
  playPopSound();
});

/* new day while the cabinet stays open (phone app in background, tab left open overnight):
   reload today's data as soon as the calendar date changes */
let _dayRefreshing = false;
function _tzTodayIso(){
  try{ return new Intl.DateTimeFormat("en-CA",{timeZone:(STATE && STATE.tz) || "America/New_York",year:"numeric",month:"2-digit",day:"2-digit"}).format(new Date()); }
  catch(e){ return null; }
}
async function refreshIfNewDay(){
  if(_dayRefreshing || document.getElementById("mainApp").hidden) return;
  const d = _tzTodayIso();
  if(!d || d === TODAY_DATE_ISO) return;
  _dayRefreshing = true;
  try{
    const resp = await apiFetch("/api/cabinet/bootstrap");
    const data = resp.ok ? await resp.json() : null;
    if(data && data.ok){
      applyState(data);
      try{ noteSel = null; }catch(e){}
      renderHeat(); renderChecklist(); renderProgress(); renderEvents(); renderMaterials();
      try{ initNotes(); }catch(e){}
    }
  }catch(e){}
  _dayRefreshing = false;
}
document.addEventListener("visibilitychange", ()=>{ if(document.visibilityState === "visible") refreshIfNewDay(); });
window.addEventListener("focus", refreshIfNewDay);
window.addEventListener("pageshow", refreshIfNewDay);
setInterval(refreshIfNewDay, 60000);

async function bootCabinet(){
  document.getElementById("authScreen").hidden = true;
  document.getElementById("authLoading").hidden = false;
  try{
    const resp = await apiFetch("/api/cabinet/bootstrap");
    if(!resp.ok) throw new Error("bootstrap_failed");
    const data = await resp.json();
    if(!data.ok) throw new Error("bootstrap_failed");
    applyState(data);
    document.getElementById("authLoading").hidden = true;
    document.getElementById("mainApp").hidden = false;
    initCabinetUI();
    try{ initNotes(); }catch(e){ console.error(e); }
  }catch(e){
    if(e.message !== "unauthorized") showAuthScreen("не удалось загрузить кабинет, попробуй ещё раз");
  }
}

let authMode = "login";
function authErrText(code, mode){
  const map = {
    not_paid: "не нашли оплату на этот email – напиши организатору марафона",
    user_already_exists: "такой email уже зарегистрирован – попробуй войти",
    invalid_login_credentials: "неверный email или пароль",
    bad_request: "проверь email и пароль",
  };
  if(map[code]) return map[code];
  const low = String(code||"").toLowerCase();
  if(low.includes("confirm")) return "подтверди email по ссылке из письма, потом попробуй войти";
  if(low.includes("invalid login") || low.includes("invalid_login")) return "неверный email или пароль";
  if(low.includes("already") && low.includes("regist")) return "такой email уже зарегистрирован – попробуй войти";
  return mode==="login" ? "не получилось войти, попробуй ещё раз" : "не получилось зарегистрироваться, попробуй ещё раз";
}
document.getElementById("authSwitchMode").addEventListener("click", ()=>{
  authMode = authMode === "login" ? "register" : "login";
  document.getElementById("authTitle").textContent = authMode==="login" ? "Вход в кабинет" : "Регистрация";
  document.getElementById("authSubmit").textContent = authMode==="login" ? "Войти" : "Зарегистрироваться";
  document.getElementById("authSwitchHint").textContent = authMode==="login" ? "Первый раз?" : "Уже есть аккаунт?";
  document.getElementById("authSwitchMode").textContent = authMode==="login" ? "Зарегистрироваться" : "Войти";
  document.getElementById("authPassword2Field").hidden = authMode !== "register";
  document.getElementById("authForgotWrap").hidden = authMode !== "login";
  document.getElementById("authErr").hidden = true;
  document.getElementById("authPassword").autocomplete = authMode==="login" ? "current-password" : "new-password";
});
document.getElementById("authPwdEye").addEventListener("click", ()=>{
  const inp = document.getElementById("authPassword");
  inp.type = inp.type === "password" ? "text" : "password";
});
document.getElementById("authPwdEye2").addEventListener("click", ()=>{
  const inp = document.getElementById("authPassword2");
  inp.type = inp.type === "password" ? "text" : "password";
});

/* ---------- восстановление пароля ---------- */
document.getElementById("authForgotBtn").addEventListener("click", ()=>{
  document.getElementById("recoverEmail").value = document.getElementById("authEmail").value.trim();
  document.getElementById("recoverErr").hidden = true;
  document.getElementById("authScreen").hidden = true;
  document.getElementById("recoverScreen").hidden = false;
});
document.getElementById("recoverBack").addEventListener("click", ()=>{
  document.getElementById("recoverScreen").hidden = true;
  document.getElementById("authScreen").hidden = false;
});
document.getElementById("recoverForm").addEventListener("submit", async (e)=>{
  e.preventDefault();
  const email = document.getElementById("recoverEmail").value.trim();
  const errEl = document.getElementById("recoverErr");
  errEl.style.color = ""; errEl.hidden = true;
  if(!email){ errEl.textContent = "введи email"; errEl.hidden = false; return; }
  const btn = document.getElementById("recoverSubmit");
  btn.disabled = true;
  try{
    await fetch("/api/auth/recover", {method:"POST", headers:{"Content-Type":"application/json"}, body: JSON.stringify({email, redirect: location.origin + (window.SM_LANG==="en" ? "/eng" : "/")})});
    errEl.style.color = "var(--sage-ink)";
    errEl.textContent = "если такой email зарегистрирован – письмо со ссылкой уже в пути, проверь почту";
    errEl.hidden = false;
  }catch(e){
    errEl.textContent = "не получилось связаться с сервером, попробуй ещё раз"; errEl.hidden = false;
  }
  btn.disabled = false;
});
document.getElementById("newPwdEye1").addEventListener("click", ()=>{
  const inp = document.getElementById("newPassword1");
  inp.type = inp.type === "password" ? "text" : "password";
});
document.getElementById("newPwdEye2").addEventListener("click", ()=>{
  const inp = document.getElementById("newPassword2");
  inp.type = inp.type === "password" ? "text" : "password";
});
document.getElementById("newPasswordForm").addEventListener("submit", async (e)=>{
  e.preventDefault();
  const p1 = document.getElementById("newPassword1").value;
  const p2 = document.getElementById("newPassword2").value;
  const errEl = document.getElementById("newPasswordErr");
  errEl.style.color = ""; errEl.hidden = true;
  if(!p1 || p1.length < 6){ errEl.textContent = "пароль минимум 6 символов"; errEl.hidden = false; return; }
  if(p1 !== p2){ errEl.textContent = "пароли не совпадают"; errEl.hidden = false; return; }
  const btn = document.getElementById("newPasswordSubmit");
  btn.disabled = true;
  try{
    const resp = await apiFetch("/api/auth/set-password", {method:"PUT", body:{password:p1}});
    const data = await resp.json();
    if(!resp.ok || !data.ok){
      errEl.textContent = "не получилось сохранить пароль – ссылка могла устареть, запроси новую"; errEl.hidden = false; btn.disabled = false; return;
    }
    document.getElementById("newPasswordScreen").hidden = true;
    bootCabinet();
  }catch(e){
    btn.disabled = false;
  }
});

async function submitAuth(){
  const email = document.getElementById("authEmail").value.trim();
  const password = document.getElementById("authPassword").value;
  const password2 = document.getElementById("authPassword2").value;
  const errEl = document.getElementById("authErr");
  errEl.style.color = ""; errEl.hidden = true;
  if(!email || !password || password.length < 6){
    errEl.textContent = "заполни email и пароль (минимум 6 символов)"; errEl.hidden = false; return;
  }
  if(authMode === "register" && password !== password2){
    errEl.textContent = "пароли не совпадают"; errEl.hidden = false; return;
  }
  const btn = document.getElementById("authSubmit");
  btn.disabled = true;
  try{
    const url = authMode === "login" ? "/api/auth/login" : "/api/auth/register";
    const resp = await fetch(url, {method:"POST", headers:{"Content-Type":"application/json"}, body: JSON.stringify({email,password,redirect: location.origin + (window.SM_LANG==="en" ? "/eng" : "/")})});
    const data = await resp.json();
    if(!resp.ok || !data.ok){
      errEl.textContent = authErrText(data.error, authMode); errEl.hidden = false; btn.disabled = false; return;
    }
    if(authMode === "register" && data.needs_confirmation){
      errEl.style.color = "var(--sage-ink)";
      errEl.textContent = "готово! проверь почту, подтверди email и затем войди";
      errEl.hidden = false;
      authMode = "login";
      document.getElementById("authTitle").textContent = "Вход в кабинет";
      document.getElementById("authSubmit").textContent = "Войти";
      document.getElementById("authSwitchHint").textContent = "Первый раз?";
      document.getElementById("authSwitchMode").textContent = "Зарегистрироваться";
      document.getElementById("authPassword2Field").hidden = true;
      btn.disabled = false; return;
    }
    setToken(data.access_token);
    setRefreshToken(data.refresh_token);
    btn.disabled = false;
    bootCabinet();
  }catch(e){
    errEl.textContent = "не получилось связаться с сервером, попробуй ещё раз"; errEl.hidden = false; btn.disabled = false;
  }
}
document.getElementById("authForm").addEventListener("submit", e=>{ e.preventDefault(); submitAuth(); });

(function bootOnLoad(){
  let isRecovery = false;
  if(location.hash && location.hash.indexOf("access_token=") !== -1){
    const params = new URLSearchParams(location.hash.slice(1));
    const tok = params.get("access_token");
    isRecovery = params.get("type") === "recovery";
    if(tok){
      setToken(tok);
      setRefreshToken(params.get("refresh_token"));
      try{ history.replaceState(null, "", location.pathname + location.search); }catch(e){}
    }
  }
  if(isRecovery && getToken()){
    document.getElementById("authLoading").hidden = true;
    document.getElementById("newPasswordScreen").hidden = false;
    return;
  }
  if(getToken()){
    document.getElementById("authLoading").hidden = false;
    bootCabinet();
  } else {
    document.getElementById("authLoading").hidden = true;
    document.getElementById("authScreen").hidden = false;
  }
})();

/* ---------- главная ---------- */
function heatClass(pct){ return pct<=0 ? "d0" : pct<=30 ? "d30" : pct<=60 ? "d60" : "d100"; }
function dayPct(n, total){ return total>0 ? Math.min(100, Math.round(n/total*100)) : 0; }

function renderHeat(){
  ["heatgrid1","heatgrid2","heatgrid3","heatgrid4"].forEach(id=>document.getElementById(id).innerHTML = "");
  for(let d=1; d<=MAR_DAYS; d++){
    let cls;
    if(d > TODAY) cls = "future";
    else cls = heatClass(dayPct(doneCountForDay(d), scheduledCountForDay(d)));
    const isClosed = d===TODAY ? dayClosed : !!logForDate(dateForDay(d)).closed;
    const cell = document.createElement("div");
    cell.className = "hday "+cls+(d===TODAY?" istoday":"");
    const dt = dayToDate(d);
    cell.innerHTML = (d<=TODAY && isClosed)
      ? `<span class="hday-check"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3"><path d="M5 12.5 9.5 17 19 7"/></svg></span>`
      : `<span class="hday-main"><span class="hday-dd">${dt.getUTCDate()}</span><span class="hday-mm">${RU_MONTHS_SHORT[dt.getUTCMonth()]}</span></span>`;
    cell.title = "День "+d+" · "+fmtDateRu(dt)+(d===TODAY?" · сегодня":"");
    cell.addEventListener("click", ()=>openDay(d));
    const gridId = "heatgrid"+(Math.ceil(d/7));
    document.getElementById(gridId).appendChild(cell);
  }
  document.getElementById("bigDayTxt").textContent = Math.min(TODAY, 21); // верхняя полоса – только основные 21 день, бонусная неделя тут не считается
  const marathonPct = Math.round(Math.min(TODAY, 21)/21*100);
  document.getElementById("dayPct").textContent = marathonPct+"%";
  document.getElementById("dayPillFill").style.width = marathonPct+"%";
  document.getElementById("daySub").textContent =
    TODAY<=1 ? "Только начинаешь путь – вперёд, шаг за шагом" :
    marathonPct<33 ? "Ты в начале пути марафона – продолжай в своём темпе" :
    marathonPct<66 ? "Ты уже прошла треть пути марафона – продолжай в своём темпе" :
    marathonPct<100 ? "Ты уже прошла больше половины пути марафона – продолжай в своём темпе" :
    "Ты прошла весь марафон – поздравляю!";
}

function openDay(d){
  openOverlay("День "+d+(d===TODAY?" (сегодня)":""), "28-дневный марафон");
  if(d > TODAY){
    document.getElementById("overlayBody").innerHTML =
      `<p class="note" style="margin:0">Этот день ещё не наступил – загляни сюда, когда он начнётся.</p>`;
    return;
  }
  const LIST = dayHabits(d);
  if(LIST.length === 0){
    document.getElementById("overlayBody").innerHTML =
      `<p class="note" style="margin:0">В этот день привычки ещё не были выбраны.</p>`;
    return;
  }
  const dateStr = dateForDay(d);
  const log = logForDate(dateStr);
  let checks = d===TODAY ? liveChecked.slice() : LIST.map(x => !!(log.habits_done||{})[x.id]);
  let closed = d===TODAY ? dayClosed : !!log.closed;

  function persist(nowClosed){
    if(nowClosed !== undefined) closed = nowClosed;
    if(d===TODAY){
      liveChecked = checks.slice(); dayClosed = closed; renderChecklist();
      saveTodayLog(closed);
    } else {
      const habits_done = Object.assign({}, log.habits_done||{});
      LIST.forEach((x,i)=>{ habits_done[x.id] = !!checks[i]; });
      STATE.logsByDate[dateStr] = {habits_done, closed, meta: log.meta||null};
      log.habits_done = habits_done;
      apiFetch("/api/cabinet/logs", {method:"PUT", body:{date:dateStr, habits_done, closed}}).catch(()=>{});
    }
    renderHeat(); renderProgress();
  }

  function draw(){
    const _on = i=>LIST[i].sched;
    const _ord = LIST.map((h,i)=>i).filter(_on).concat(LIST.map((h,i)=>i).filter(i=>!_on(i)));
    const rows = _ord.map(i=>{
      const h = LIST[i].name, c = checks[i];
      if(!_on(i)) return `<div class="hab hab-off"><span class="markwrap"></span>
        <span class="hab-text">${h}</span><span class="hab-badge off">${d===TODAY?'не сегодня':'не в этот день'}</span></div>`;
      return `<label class="hab ${c?'done':''}" for="pd${i}">
        <span class="markwrap"><input type="checkbox" id="pd${i}" ${c?'checked':''} ${closed?'disabled':''}>
        <span class="markvisual">${ICONS_CHECK}</span></span>
        <span class="hab-text">${h}</span></label>`;
    }).join("");
    document.getElementById("overlayBody").innerHTML =
      `<div class="checklist${closed?' day-closed':''}" style="padding:4px 10px;box-shadow:none">${rows}</div>
       <button class="btn primary${closed?' is-closed':''}" id="pdCloseBtn" style="width:100%;margin-top:14px;display:flex;align-items:center;justify-content:center;gap:8px">
         <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M5 12.5 9.5 17 19 7"/></svg>
         ${closed?'День закрыт':'Закрыть день'}
       </button>
       <button class="btn ghost" id="pdShareBtn" type="button" style="width:100%;margin-top:10px;display:flex;align-items:center;justify-content:center;gap:8px">
         <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="18" cy="5" r="2.3"/><circle cx="6" cy="12" r="2.3"/><circle cx="18" cy="19" r="2.3"/><path d="M8 10.8 16 6.2M8 13.2l8 4.6"/></svg>
         Поделиться
       </button>`;
    document.getElementById("pdShareBtn").addEventListener("click", ()=>shareDayCard(d));
    LIST.forEach((_,i)=>{
      const _el = document.getElementById("pd"+i); if(!_el) return;
      _el.addEventListener("change", e=>{
        checks[i] = e.target.checked; playPopSound(); persist(); draw();
      });
    });
    document.getElementById("pdCloseBtn").addEventListener("click", ()=>{
      playPopSound(); persist(!closed); draw();
    });
  }
  draw();
}
document.getElementById("closePanel").onclick=()=>{ document.getElementById("overlay").classList.remove("open"); if(onboarding) onboarding = false; playPopSound(); };
document.getElementById("overlay").addEventListener("click",e=>{if(e.target.id==="overlay"){ if(onboarding) onboarding = false; e.currentTarget.classList.remove("open"); }});

/* ---------- сегодня ---------- */
function computeStreak(){
  let s=0;
  for(let d=TODAY-1; d>=1; d--){
    const tot = scheduledCountForDay(d);
    if(HABITS.length>0 && tot===0) continue;
    if(HABITS.length>0 && doneCountForDay(d)>=tot) s++;
    else break;
  }
  return s;
}
/* ---------- мои заметки ---------- */
let NOTES = {};
let notesPrevOpen = true;
const NOTE_PEN = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7"><path d="M4 20h4L19 9a2.1 2.1 0 0 0-3-3L5 17v3Z"/><path d="m14.5 7.5 3 3"/></svg>`;
function _T(x){ return window.T ? window.T(x) : x; }
function _esc(x){ return String(x).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;"); }
function noteDayNum(iso){
  const a = new Date(iso+"T00:00:00Z"), b = new Date(MARATHON_START_ISO+"T00:00:00Z");
  return Math.round((a-b)/86400000)+1;
}
function noteBadge(iso){
  const n = noteDayNum(iso);
  if(n>=1 && n<=MAR_DAYS) return {big:String(n), small:_T("день")};
  const d = new Date(iso+"T00:00:00Z");
  return {big:String(d.getUTCDate()), small:RU_MONTHS_SHORT[d.getUTCMonth()]};
}
function autoGrow(el){ el.style.height="auto"; el.style.height=(el.scrollHeight+2)+"px"; }
async function saveNote(iso, text){
  const r = await apiFetch("/api/cabinet/notes", {method:"PUT", body:{date:iso, text}});
  if(!r.ok) throw new Error("save");
  const t = (text||"").trim();
  if(t) NOTES[iso] = t; else delete NOTES[iso];
  try{
    renderNoteStrip();
    const ta = document.getElementById("noteToday");
    if(iso === noteSel && document.activeElement !== ta){ ta.value = NOTES[iso] || ""; autoGrow(ta); }
  }catch(e){}
}
function setNoteHint(cls, txt){ const h=document.getElementById("noteTodayHint"); h.className="nt-hint"+(cls?" "+cls:""); h.textContent=_T(txt); }
let noteSel = null;
function renderNoteStrip(){
  const strip = document.getElementById("noteStrip");
  if(TODAY_RAW < 1){ strip.innerHTML = ""; return; }
  let h = "";
  for(let d=1; d<=MAR_DAYS; d++){
    const iso = dateForDay(d), fut = d > TODAY_RAW;
    h += `<button type="button" class="nt-chip${NOTES[iso]?' has':''}${iso===noteSel?' on':''}${iso===TODAY_DATE_ISO?' today':''}" data-nday="${iso}" ${fut?'disabled':''}>${d}</button>`;
  }
  strip.innerHTML = h;
  strip.querySelectorAll("[data-nday]").forEach(b=>b.addEventListener("click", ()=>{
    if(b.disabled || b.dataset.nday===noteSel) return;
    noteSel = b.dataset.nday; playPopSound(); renderNotes();
  }));
  const on = strip.querySelector(".nt-chip.on");
  if(on) strip.scrollLeft = Math.max(0, on.offsetLeft - strip.clientWidth/2 + 17);
}
function renderNotes(){
  if(!noteSel) noteSel = TODAY_DATE_ISO;
  const iso = noteSel;
  const b = noteBadge(iso);
  document.getElementById("noteTodayLbl").textContent = b.small===_T("день") ? (b.small+" "+b.big) : (b.big+" "+b.small);
  const ta = document.getElementById("noteToday");
  ta.value = NOTES[iso] || "";
  autoGrow(ta);
  setNoteHint(NOTES[iso] ? "ok" : "", NOTES[iso] ? "сохранено ✓" : "Заметка дня – только для тебя");
  renderNoteStrip();
  renderPrevNotes();
}
function renderPrevNotes(){
  const prev = Object.keys(NOTES).filter(d=>d!==TODAY_DATE_ISO).sort().reverse();
  const box = document.getElementById("notesPrev");
  box.hidden = prev.length === 0;
  document.getElementById("notesPrevCount").textContent = prev.length;
  document.getElementById("notesPrevTgl").textContent = _T(notesPrevOpen ? "свернуть ▴" : "развернуть ▾");
  const list = document.getElementById("notesPrevList");
  list.hidden = !notesPrevOpen;
  list.innerHTML = prev.map(d=>{ const bb = noteBadge(d); return `<div class="nt-item" data-nd="${d}">
    <span class="nt-d"><b>${bb.big}</b>${bb.small}</span>
    <span class="nt-t notr">${_esc(NOTES[d])}</span>
    <button class="nt-ed" type="button" data-ned="${d}" title="${_T("изменить")}">${NOTE_PEN}</button></div>`; }).join("");
  list.querySelectorAll("[data-ned]").forEach(btn=>btn.addEventListener("click", ()=>openNoteEdit(btn.dataset.ned)));
}
function openNoteEdit(d){
  const item = document.querySelector(`.nt-item[data-nd="${d}"]`);
  if(!item) return;
  item.querySelector(".nt-t").outerHTML = `<div class="nt-edit"><textarea class="nt-area" maxlength="2000" rows="2"></textarea>
    <div class="nt-row"><span class="nt-hint">${_T("пустая заметка удалится")}</span><span style="display:flex;gap:6px"><button class="nt-save ghost" type="button" data-nc>${_T("Отмена")}</button><button class="nt-save" type="button" data-ns>${_T("Сохранить")}</button></span></div></div>`;
  item.querySelector(".nt-ed").remove();
  const ta = item.querySelector("textarea");
  ta.value = NOTES[d] || ""; autoGrow(ta); ta.focus();
  ta.addEventListener("input", ()=>autoGrow(ta));
  item.querySelector("[data-nc]").addEventListener("click", renderPrevNotes);
  item.querySelector("[data-ns]").addEventListener("click", async e=>{
    e.target.disabled = true;
    try{ await saveNote(d, ta.value); playPopSound(); renderPrevNotes(); }
    catch(_){ e.target.disabled = false; item.querySelector(".nt-hint").textContent = _T("не получилось сохранить – попробуй ещё раз"); }
  });
}
function initNotes(){
  NOTES = {};
  (STATE.notes||[]).forEach(n=>{ if(n && n.date) NOTES[n.date] = n.text||""; });
  const ta = document.getElementById("noteToday");
  if(!ta.dataset.bound){
    ta.dataset.bound = "1";
    ta.addEventListener("input", ()=>{ autoGrow(ta); const same = (ta.value.trim() === (NOTES[noteSel]||"")); setNoteHint(same ? (NOTES[noteSel]?"ok":"") : "warn", same ? (NOTES[noteSel]?"сохранено ✓":"Заметка дня – только для тебя") : "не сохранено"); });
    const doSave = async (silent)=>{
      const v = ta.value.trim(), iso = noteSel;
      if(v === (NOTES[iso]||"")) return;
      const btn = document.getElementById("noteTodaySave");
      btn.disabled = true; setNoteHint("", "сохраняю…");
      try{ await saveNote(iso, v); if(!silent) playPopSound(); renderPrevNotes(); if(iso===noteSel) setNoteHint(v?"ok":"", v?"сохранено ✓":"Заметка дня – только для тебя"); }
      catch(_){ setNoteHint("warn", "не получилось сохранить – попробуй ещё раз"); }
      btn.disabled = false;
    };
    document.getElementById("noteTodaySave").addEventListener("click", ()=>doSave(false));
    ta.addEventListener("blur", ()=>doSave(true));
    document.getElementById("notesPrevToggle").addEventListener("click", ()=>{ notesPrevOpen = !notesPrevOpen; renderPrevNotes(); });
  }
  renderNotes();
}
function saveTodayLog(closedOverride){
  if(TODAY_RAW < 1) return;  // марафон ещё не начался – не записываем пробные отметки в день 1
  const dateStr = dateForDay(TODAY);
  const habits_done = {};
  HABIT_IDS.forEach((id,i)=>{ habits_done[id] = !!liveChecked[i]; });
  const prevClosed = (STATE.logsByDate[dateStr] && STATE.logsByDate[dateStr].closed) || false;
  const closed = closedOverride !== undefined ? closedOverride : prevClosed;
  const meta = todayLogMeta();
  STATE.logsByDate[dateStr] = {habits_done, closed, meta};
  apiFetch("/api/cabinet/logs", {method:"PUT", body:{date:dateStr, habits_done, closed, meta}}).catch(()=>{});
}
function renderChecklist(){
  const streakNow = computeStreak();
  const yestMissed = TODAY > 1 && doneCountForDay(TODAY-1) === 0;
  let affirmPool = AFFIRMATIONS, affirmIdx = TODAY-1;
  if(yestMissed){ affirmPool = AFFIRM_SUPPORT; affirmIdx = TODAY; }
  else if(streakNow >= 3){ affirmPool = AFFIRM_CELEBRATE; affirmIdx = TODAY; }
  document.getElementById("affirmText").textContent = "«"+affirmPool[((affirmIdx%affirmPool.length)+affirmPool.length)%affirmPool.length]+"»";
  const affirmDt = dayToDate(TODAY);
  document.getElementById("affirmDateNum").textContent = affirmDt.getUTCDate();
  document.getElementById("affirmDateMon").textContent = RU_MONTHS_SHORT[affirmDt.getUTCMonth()];
  try{
    const _box = document.getElementById("affirmDateBox"), _dn = TODAY_RAW;
    const _in = _dn >= 1 && _dn <= MAR_DAYS;
    _box.classList.toggle("noring", !_in);
    if(_in){
      const _r = 31, _L = 2*Math.PI*_r, _f = _L*_dn/MAR_DAYS, _a = (_dn/MAR_DAYS)*2*Math.PI - Math.PI/2;
      document.getElementById("affirmArc").setAttribute("stroke-dasharray", _f.toFixed(2)+" "+_L.toFixed(2));
      document.getElementById("affirmDot").setAttribute("cx", (35+_r*Math.cos(_a)).toFixed(2));
      document.getElementById("affirmDot").setAttribute("cy", (35+_r*Math.sin(_a)).toFixed(2));
      document.getElementById("affirmDayCap").innerHTML = window.SM_LANG==="en" ? `DAY <b>${_dn}</b> OF ${MAR_DAYS}` : `ДЕНЬ <b>${_dn}</b> ИЗ ${MAR_DAYS}`;
    }
  }catch(e){}
  const openerText = SOCIAL_OPENERS[(TODAY-1)%SOCIAL_OPENERS.length].replace(/15/, String(todayCount()));
  document.getElementById("socialOpener").textContent = openerText;
  document.getElementById("socialCloser").textContent = SOCIAL_CLOSERS[(TODAY-1+2)%SOCIAL_CLOSERS.length];
  document.getElementById("eveningRem").hidden = new Date().getHours() < 18;
  const doneCount = doneCountForDay(TODAY);
  const totalToday = scheduledCountForDay(TODAY);
  const remaining = totalToday - doneCount;
  const todayDow = (dayToDate(TODAY).getUTCDay()+6)%7;
  const todayHabits = HABITS.filter(h=>{ const cfg=habitConfig[h]; return !cfg || !cfg.days || cfg.days.includes(todayDow); });
  const todayMins = totalMinutes(todayHabits);
  const hcSummary = document.getElementById("hcSummary");
  hcSummary.hidden = HABITS.length === 0;
  if(HABITS.length > 0){
    const pct = totalToday ? Math.round(doneCount / totalToday * 100) : 0;
    document.getElementById("hcDoneNum").textContent = doneCount;
    document.getElementById("hcTotalNum").textContent = totalToday;
    document.getElementById("hcBarFill").style.width = pct + "%";
    document.getElementById("hcBarPct").textContent = pct + "%";
    const timeRow = document.getElementById("hcTimeRow");
    timeRow.hidden = !(todayHabits.length && todayMins > 0);
    if(!timeRow.hidden){
      // closed day: missed (unticked) habits are not counted, badge turns gold
      const _missed = dayClosed ? todayHabits.filter(h=>!liveChecked[HABITS.indexOf(h)]) : [];
      const _mins = dayClosed ? totalMinutes(todayHabits.filter(h=>liveChecked[HABITS.indexOf(h)])) : todayMins;
      document.getElementById("hcTimeNum").parentElement.classList.toggle("missed", _missed.length > 0);
      const _h = Math.floor(_mins/60), _mm = _mins % 60;
      const _big = _mins < 60 ? String(_mins) : (_mm ? `${_h}:${String(_mm).padStart(2,"0")}` : String(_h));
      document.getElementById("hcTimeNum").textContent = _big;
      document.getElementById("hcTimeNum").classList.toggle("long", _big.length >= 3);
      document.getElementById("hcTimeUnit").textContent = _mins < 60 ? "всего мин" : "всего ч";
      const hasSleepHabit = todayHabits.some(h=>{ const meta = findHabitMeta(h); return meta && meta.noTime; });
      document.getElementById("hcTimeSub").hidden = !hasSleepHabit;
    }
  }
  const statusEl = document.getElementById("dayStatus");
  const pillEl = document.getElementById("dayStatusPill");
  if(HABITS.length === 0){
    pillEl.hidden = true;
    statusEl.textContent = "Пока не выбраны привычки – нажми «Изменить».";
  } else if(totalToday === 0){
    pillEl.hidden = true;
    statusEl.textContent = "Сегодня нет запланированных привычек – день отдыха 🌙";
  } else if(remaining === 0){
    pillEl.hidden = true;
    statusEl.textContent = "Все привычки на сегодня отмечены ✨";
  } else if(doneCount === 0){
    pillEl.hidden = false; pillEl.textContent = remaining;
    statusEl.textContent = "осталось сегодня – начни с одной, дальше будет легче";
  } else {
    pillEl.hidden = false; pillEl.textContent = remaining;
    statusEl.textContent = "осталось сегодня 💗";
  }
  const box = document.getElementById("checklist");
  box.classList.toggle("day-closed", !!dayClosed);
  const _order = HABITS.map((h,i)=>i).filter(i=>habitScheduledToday(HABITS[i])).concat(HABITS.map((h,i)=>i).filter(i=>!habitScheduledToday(HABITS[i])));
  box.innerHTML = _order.map(i=>{
    const h = HABITS[i];
    if(!habitScheduledToday(h)){
      return `<div class="hab hab-off"><span class="markwrap"></span>
    <span class="hab-text">${h}</span>
    ${habitBadgeHtml(h)}
    </div>`;
    }
    return `<label class="hab ${liveChecked[i]?'done':''}" for="hb${i}">
    <span class="markwrap"><input type="checkbox" id="hb${i}" ${liveChecked[i]?'checked':''} ${dayClosed?'disabled':''}>
    <span class="markvisual">${ICONS_CHECK}</span></span>
    <span class="hab-text">${h}</span>
    ${habitBadgeHtml(h)}
    </label>`;
  }).join("");
  HABITS.forEach((_,i)=>{ const _el=document.getElementById("hb"+i); if(_el) _el.addEventListener("change",e=>{
    liveChecked[i]=e.target.checked; playPopSound(); renderChecklist(); renderHeat(); renderProgress();
    saveTodayLog();
    // все привычки на сегодня отмечены – закрываем день автоматически
    const _tot = scheduledCountForDay(TODAY);
    if(e.target.checked && !dayClosed && TODAY_RAW >= 1 && _tot > 0 && doneCountForDay(TODAY) >= _tot){
      setTimeout(()=>{ if(!dayClosed) document.getElementById("closeDayBtn").click(); }, 600);
    }
  }); });
  const btn = document.getElementById("closeDayBtn");
  btn.disabled = HABITS.length === 0;
  btn.classList.toggle("is-closed", dayClosed);
  btn.innerHTML = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M5 12.5 9.5 17 19 7"/></svg> ${dayClosed?'День закрыт (нажми чтобы открыть)':'Закрыть день'}`;
}
document.getElementById("closeDayBtn").addEventListener("click", ()=>{
  if(HABITS.length === 0) return;
  playPopSound();
  if(dayClosed){
    dayClosed = false; renderChecklist(); renderHeat();
    saveTodayLog(false); renderProgress();
    return;
  }
  dayClosed = true; renderChecklist(); renderHeat();
  const done = doneCountForDay(TODAY), fdTot = scheduledCountForDay(TODAY);
  document.getElementById("fdDay").textContent = TODAY;
  document.getElementById("fdDone").textContent = done;
  document.getElementById("fdTotal").textContent = fdTot;
  document.getElementById("fdPraise").textContent = done>=fdTot?"Ты держишь ритм ✨":done===0?"Ура! Ты справилась! 💗":"Ты в процессе, и этого достаточно";
  document.getElementById("fdCloseText").textContent = done>=fdTot?"Ура! 🎉 Ты это сделала!":done===0?"Хорошо, до встречи":"Отлично, увидимся завтра";
  document.getElementById("fdOverlay").classList.add("open");
  saveTodayLog(true);
  renderProgress();
});
document.getElementById("fdClose").addEventListener("click",()=>{ document.getElementById("fdOverlay").classList.remove("open"); playPopSound(); });
document.getElementById("fdOverlay").addEventListener("click",e=>{if(e.target.id==="fdOverlay")e.currentTarget.classList.remove("open");});

/* ---------- выбор привычек ---------- */
let pickSelection = [];
let onboarding = false;
function openHabitPicker(){
  pickSelection = [...HABITS];
  openOverlay("Выбери привычки");
  renderPicker();
}
function startOnboarding(){
  onboarding = true;
  pickSelection = [];
  openOverlay("Выбери свои первые привычки", "Добро пожаловать в Serenity Moon 🌙");
  renderPicker();
}
function isOwnHabit(name){
  return !!(pickSelection.includes(name) && habitConfig[name] && habitConfig[name].custom);
}
function chipHtml(name){
  const on = pickSelection.includes(name);
  return `<div class="habchip ${on?'checked':''}" data-h="${name}">
    <span class="htxt">${name}</span>
    <button class="hinfo" data-h="${name}" type="button">?</button></div>`;
}
function showChipDetail(name){
  const meta = findHabitMeta(name);
  const body = document.getElementById("infoOverlayBody");
  if(!meta){
    body.innerHTML = `<p class="info-title">${name}</p>
      <p class="info-desc">Своя привычка – добавлено вручную, подробностей нет.</p>`;
  } else {
    body.innerHTML = `<p class="info-title">${meta.name}</p>
      <div class="info-meta">
        <div><div class="lbl">Когда</div><div class="val">${meta.when}</div></div>
        <div><div class="lbl">Сколько</div><div class="val">${meta.dur}</div></div>
      </div>
      <p class="info-desc">${meta.desc}</p>
      ${meta.why ? `<div class="info-why"><div class="info-why-lbl">Почему это работает</div><p class="info-why-txt">${meta.why}</p></div>` : ""}`;
  }
  document.getElementById("infoOverlay").classList.add("open");
}
document.getElementById("closeInfoPanel").addEventListener("click", ()=>{ document.getElementById("infoOverlay").classList.remove("open"); playPopSound(); });
document.getElementById("infoOverlay").addEventListener("click",e=>{if(e.target.id==="infoOverlay")e.currentTarget.classList.remove("open");});
function renderPickTotal(){
  const el = document.getElementById("pickTotal");
  if(!el) return;
  if(!pickSelection.length){ el.textContent = ""; return; }
  const mins = totalMinutes(pickSelection);
  el.textContent = mins > 0 ? `выбрано ${pickSelection.length} · ~${formatMinutesRu(mins)} в день` : `выбрано ${pickSelection.length}`;
}
function pickCountHtml(){ // «Выбрано 3 привычки из 5 · можно добавить ещё 2»
  const n = pickSelection.length, left = Math.max(0, MAX_HABITS - n), en = window.SM_LANG === "en";
  const ru = k => (k%10===1 && k%100!==11) ? "привычка" : ([2,3,4].includes(k%10) && ![12,13,14].includes(k%100)) ? "привычки" : "привычек";
  let t, sub;
  if(en){
    t = n ? `${n} ${n===1?"habit":"habits"} selected out of ${MAX_HABITS}` : "No habits selected yet";
    sub = !n ? `you can choose up to ${MAX_HABITS}` : left ? `you can add ${left} more` : "that’s the maximum 💚";
  } else {
    t = n ? `${n===1?"Выбрана":"Выбрано"} ${n} ${ru(n)} из ${MAX_HABITS}` : "Пока не выбрано ни одной привычки";
    sub = !n ? `можно выбрать до ${MAX_HABITS}` : left ? `можно добавить ещё ${left}` : "это максимум 💚";
  }
  let dots = ""; for(let i=0;i<MAX_HABITS;i++) dots += `<i${i<n?' class="on"':''}></i>`;
  return `<div class="pick-cnt"><div class="pick-cnt-n">${n}<small>/${MAX_HABITS}</small></div><div class="pick-cnt-t"><b>${t}</b>${sub}<div class="pick-cnt-dots">${dots}</div></div></div>`;
}
function renderPicker(){
  let html = `<div class="pickintro">
    <p>🌿 Выбери от 1 до ${MAX_HABITS} привычек, которые ты готова выполнять ежедневно в течение 21 дня.</p>
    <p>Перед тем как подтвердить свой выбор, ещё раз просмотри список. Убедись, что количество привычек и время на их выполнение реалистичны для тебя.</p>
    <p>Помни: лучше меньше, но регулярно! 💚</p>
    </div>` + pickCountHtml();
  const customOnes = pickSelection.filter(h=>!findHabitMeta(h) || isOwnHabit(h));
  html += `<div class="pickcat"><h4>Свои привычки</h4>
    <div class="chipgrid" id="customList">${customOnes.map(chipHtml).join("")}</div>
    <button class="addhabit-btn" id="customAddBtn" type="button">+ добавить свою привычку</button>
    </div>`;
  Object.entries(CATALOG).forEach(([cat,items])=>{
    html += `<div class="pickcat"><h4>${cat}</h4><div class="chipgrid">${items.filter(h=>!isOwnHabit(h.name)).map(h=>chipHtml(h.name)).join("")}</div></div>`;
  });
  html += `<p class="note" id="pickWarn" hidden style="margin:0 0 10px">Выбери хотя бы одну привычку, чтобы сохранить</p>
    <p class="pick-total" id="pickTotal"></p>
    <button class="savepick" id="savePick">${onboarding ? "Начать марафон 🌙" : "Сохранить"}</button>`;
  document.getElementById("overlayBody").innerHTML = html;
  renderPickTotal();
  document.getElementById("overlayBody").querySelectorAll(".habchip").forEach(chip=>{
    chip.addEventListener("click", (e)=>{
      if(e.target.closest(".hinfo")) return;
      openHabitModal({mode:"picker", name:chip.dataset.h});
    });
  });
  document.getElementById("overlayBody").querySelectorAll(".hinfo").forEach(btn=>{
    btn.addEventListener("click", (e)=>{
      e.stopPropagation();
      showChipDetail(btn.dataset.h);
    });
  });
  document.getElementById("customAddBtn").addEventListener("click", ()=>{
    playPopSound();
    openHabitModal({mode:"picker", name:""});
  });
  document.getElementById("savePick").addEventListener("click", async ()=>{
    if(!pickSelection.length){ document.getElementById("pickWarn").hidden = false; return; }
    playPopSound();
    const _prevIdx = name => HABITS.indexOf(name);
    const _prevChecked = {}; HABITS.forEach((n,i)=>{ _prevChecked[n] = !!liveChecked[i]; });
    const payload = pickSelection.map(name => ({id: _prevIdx(name)>=0 ? HABIT_IDS[_prevIdx(name)] : null, name, config: habitConfig[name] || defaultHabitConfigFor(name)}));
    let data;
    try{
      const resp = await apiFetch("/api/cabinet/habits", {method:"PUT", body:{habits: payload}});
      data = await resp.json();
      if(!resp.ok || !data.ok) return;
    }catch(e){ return; }
    HABIT_IDS = data.habits.map(h=>h.id);
    HABITS = data.habits.map(h=>h.name);
    data.habits.forEach(h=>{ habitConfig[h.name] = (h.config && Object.keys(h.config).length) ? h.config : defaultHabitConfig(); });
    liveChecked = HABITS.map(n => !!_prevChecked[n]);
    dayClosed = false;
    saveTodayLog(false);
    renderChecklist(); renderHeat(); renderProgress();
    syncHabitsCount();
    if(onboarding){
      onboarding = false;
      document.getElementById("closePanel").style.display = "";
    }
    document.getElementById("overlay").classList.remove("open");
  });
}
document.getElementById("editHabitsBtn").addEventListener("click", openHabitPicker);
document.getElementById("progressContinueBtn").addEventListener("click", ()=>{ playPopSound(); setActiveTab("today"); });

/* ---------- прогресс: статистика + "раньше тоже делала" ---------- */
let pastHabits = [];
function habitScheduleLabel(name){
  const cfg = habitConfig[name];
  if(!cfg || !cfg.days || cfg.days.length === 7) return "каждый день";
  if(!cfg.days.length) return "дни не заданы";
  const names = ["пн","вт","ср","чт","пт","сб","вс"];
  return cfg.days.slice().sort((a,b)=>a-b).map(d=>names[d]).join(", ");
}
function renderProgress(){
  let perfectDays = 0;
  if(HABITS.length){
    const lastDay = Math.min(MAR_DAYS, TODAY_RAW);
    for(let d=1; d<=lastDay; d++){ const _t = scheduledCountForDay(d); if(_t>0 && doneCountForDay(d) >= _t) perfectDays++; }
  }

  document.getElementById("diamondVal").textContent = perfectDays + mastermindBonus();
  document.getElementById("countdownVal").textContent = Math.max(0, MAR_DAYS - TODAY);
  renderStars();

  document.getElementById("byHabitList").innerHTML = HABITS.length ? HABITS.map((h,i)=>{
    const id = HABIT_IDS[i];
    // only days on which this habit was actually scheduled count (e.g. "пт" = Fridays only)
    let done = 0, total = 0;
    for(let d=1; d<=TODAY; d++){
      const it = dayHabits(d).find(x=>String(x.id)===String(id));
      if(!it || !it.sched) continue;
      total++;
      if(doneForHabitOnDay(id, d)) done++;
    }
    const pct = total ? Math.round(done/total*100) : 0;
    const circ = 75.4, off = (circ*(1-pct/100)).toFixed(1);
    return `<div class="byhab-row">
      <div class="byhab-ring"><svg viewBox="0 0 30 30"><circle cx="15" cy="15" r="12" fill="none" stroke="var(--line)" stroke-width="4"/><circle cx="15" cy="15" r="12" fill="none" stroke="var(--sage)" stroke-width="4" stroke-linecap="round" stroke-dasharray="${circ}" stroke-dashoffset="${off}"/></svg></div>
      <div class="byhab-body"><div class="byhab-name">${h}</div><div class="byhab-sub">${habitScheduleLabel(h)}</div></div>
      <div class="byhab-right"><div class="byhab-pct">${pct}%</div><div class="byhab-fr">${done} из ${total}</div></div></div>`;
  }).join("") : `<p class="note" style="margin:0">Пока нет активных привычек</p>`;

  const pastCard = document.getElementById("pastHabitsCard");
  pastCard.hidden = pastHabits.length === 0;
  document.getElementById("pastHabitsList").innerHTML = pastHabits.map(h=>
    `<div class="past-row"><span class="past-name">${h}</span><span class="past-sub">была в твоём списке ранее</span></div>`
  ).join("");
}

/* ---------- модалка: создать/редактировать привычку ---------- */
let hmState = null;

function renderHabitModalDays(){
  document.querySelectorAll("#habitDaysGrid .hm-day").forEach(btn=>{
    btn.classList.toggle("active", hmState.days.includes(Number(btn.dataset.d)));
  });
}
function renderHabitModalQty(){
  document.getElementById("habitQtyToggle").classList.toggle("on", hmState.qtyOn);
  document.getElementById("habitQtyExpand").classList.toggle("collapsed", !hmState.qtyOn);
  document.getElementById("habitTargetVal").value = hmState.target;
  document.getElementById("habitMinutesInput").value = (hmState.minutes === "" || hmState.minutes == null) ? "" : String(hmState.minutes);
}
function openHabitModal(opts){
  hmState = opts || {mode:"checklist"};
  let name = "";
  if(hmState.mode === "checklist" && typeof hmState.index === "number") name = HABITS[hmState.index];
  if(hmState.mode === "picker") name = hmState.name || "";
  const isEdit = !!name;
  hmState.name = name;
  document.getElementById("habitModalTitle").textContent = isEdit ? "редактировать привычку" : "новая привычка";
  document.getElementById("habitNameInput").value = (window.T ? T(name) : name);
  const cfg = (name && habitConfig[name]) ? habitConfig[name] : defaultHabitConfigFor(name);
  hmState.days = [...cfg.days]; hmState.qtyOn = cfg.qtyOn; hmState.target = cfg.target;
  hmState.minutes = name ? habitMinutes(name) : "";
  hmState.unit = cfg.unit || "";
  hmState.prevCustom = !!(name && habitConfig[name] && habitConfig[name].custom);
  renderHabitModalDays(); renderHabitModalQty();
  document.getElementById("habitDeleteBtn").style.display = isEdit ? "" : "none";
  document.getElementById("habitModalWarn").hidden = true;
  document.getElementById("habitModalBackdrop").classList.add("open");
  setTimeout(()=>document.getElementById("habitNameInput").focus(), 60);
}
function closeHabitModal(){
  document.getElementById("habitModalBackdrop").classList.remove("open");
}
function syncHabitsCount(){
  document.getElementById("profileHabitsCount").textContent = "Выбрано "+HABITS.length+(HABITS.length===1?" привычка":" привычек");
}
async function persistHabits(){
  const payload = HABITS.map((name,i) => ({id: HABIT_IDS[i], name, config: habitConfig[name] || defaultHabitConfigFor(name)}));
  try{
    const resp = await apiFetch("/api/cabinet/habits", {method:"PUT", body:{habits: payload}});
    const data = await resp.json();
    if(resp.ok && data.ok){ HABIT_IDS = data.habits.map(h=>h.id); saveTodayLog(); }
  }catch(e){}
}
document.getElementById("habitDaysGrid").addEventListener("click", e=>{
  const btn = e.target.closest(".hm-day"); if(!btn) return;
  const d = Number(btn.dataset.d);
  if(hmState.days.includes(d)) hmState.days = hmState.days.filter(x=>x!==d);
  else hmState.days.push(d);
  renderHabitModalDays(); playPopSound();
});
document.getElementById("habitQtyToggle").addEventListener("click", ()=>{
  hmState.qtyOn = !hmState.qtyOn; renderHabitModalQty(); playPopSound();
});
document.querySelectorAll(".hm-stepper button").forEach(btn=>{
  btn.addEventListener("click", ()=>{
    const d = Number(btn.dataset.step);
    hmState.target = Math.max(1, hmState.target + d);
    playPopSound();
    renderHabitModalQty();
  });
});
document.getElementById("habitTargetVal").addEventListener("input", e=>{
  const v = Math.max(1, parseInt(e.target.value, 10) || 1);
  hmState.target = v;
});
document.getElementById("habitTargetVal").addEventListener("blur", renderHabitModalQty);
document.getElementById("habitMinutesInput").addEventListener("input", e=>{
  hmState.minutes = e.target.value.trim() === "" ? "" : Math.max(0, parseInt(e.target.value, 10) || 0);
});
document.getElementById("addHabitBtn").addEventListener("click", openHabitPicker);
document.getElementById("habitModalClose").addEventListener("click", ()=>{ closeHabitModal(); playPopSound(); });
document.getElementById("habitModalBackdrop").addEventListener("click", e=>{
  if(e.target.id === "habitModalBackdrop") closeHabitModal();
});
document.getElementById("habitSaveBtn").addEventListener("click", ()=>{
  let name = document.getElementById("habitNameInput").value.trim();
  // English mode shows the translated name – keep the original (library) name when it wasn't changed
  if(hmState.name && window.T && name === T(hmState.name)) name = hmState.name;
  if(!name) return;
  playPopSound();
  const unit = hmState.unit || "";
  const newCfg = {days:[...hmState.days], qtyOn:hmState.qtyOn, target:hmState.target, unit, minutes:(hmState.minutes === "" ? 0 : (Number(hmState.minutes) || 0)), minutesSet:true};
  if(hmState.name && hmState.name !== name) delete habitConfig[hmState.name];
  habitConfig[name] = newCfg;
  if(findHabitMeta(name)){
    const def = defaultHabitConfigFor(name);
    const sig = c => JSON.stringify([[...(c.days||[])].sort(), !!c.qtyOn, c.qtyOn ? Number(c.target)||0 : 0, Number(c.minutes)||0]);
    if((hmState.prevCustom && hmState.name === name) || sig(newCfg) !== sig(def)) newCfg.custom = true;
  }
  if(hmState.mode === "checklist"){
    if(typeof hmState.index === "number"){
      HABITS[hmState.index] = name;
    } else {
      if(HABITS.length >= MAX_HABITS){ document.getElementById("habitModalWarn").hidden = false; return; }
      HABITS.push(name); liveChecked.push(false);
    }
    renderChecklist(); renderHeat(); renderProgress();
    persistHabits();
  } else if(hmState.mode === "picker"){
    if(hmState.name && hmState.name !== name && pickSelection.includes(hmState.name)){
      pickSelection = pickSelection.map(x => x === hmState.name ? name : x);
    } else if(!pickSelection.includes(name)){
      if(pickSelection.length >= MAX_HABITS){ document.getElementById("habitModalWarn").hidden = false; return; }
      pickSelection.push(name);
    }
    renderPicker();
  }
  syncHabitsCount();
  closeHabitModal();
});
document.getElementById("habitDeleteBtn").addEventListener("click", ()=>{
  playPopSound();
  let name = null, everDone = false;
  if(hmState.mode === "checklist" && typeof hmState.index === "number"){
    name = HABITS[hmState.index];
    everDone = true;
    HABITS.splice(hmState.index,1); liveChecked.splice(hmState.index,1);
    renderChecklist(); renderHeat();
    persistHabits();
  } else if(hmState.mode === "picker" && hmState.name){
    name = hmState.name;
    pickSelection = pickSelection.filter(x=>x!==name);
    renderPicker();
  }
  if(name && everDone && !pastHabits.includes(name)) pastHabits.push(name);
  if(name && hmState.mode === "picker" && habitConfig[name]) delete habitConfig[name];
  renderProgress();
  syncHabitsCount();
  closeHabitModal();
});

const CG_LNUM_LATIN_B64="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";
const CG_LNUM_CYR_B64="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";
async function drawHeroStat(ctx, text, x, baselineY, fontSize, maxW){
  try{
    const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${maxW}" height="${Math.round(fontSize*1.5)}">`
      + `<style>@font-face{font-family:'CGLnum';src:url(data:font/woff2;base64,${CG_LNUM_LATIN_B64}) format('woff2');unicode-range:U+0000-00FF,U+2000-206F;}`
      + `@font-face{font-family:'CGLnum';src:url(data:font/woff2;base64,${CG_LNUM_CYR_B64}) format('woff2');unicode-range:U+0400-045F;}`
      + `text{font-family:'CGLnum',serif;font-weight:600;font-feature-settings:'lnum' 1,'onum' 0;font-variant-numeric:lining-nums;}</style>`
      + `<text x="0" y="${Math.round(fontSize*0.92)}" font-size="${fontSize}" fill="#ffffff">${text}</text></svg>`;
    const blob = new Blob([svg], {type:"image/svg+xml;charset=utf-8"});
    const url = URL.createObjectURL(blob);
    const img = new Image();
    await new Promise((resolve,reject)=>{ img.onload=resolve; img.onerror=reject; img.src=url; });
    ctx.drawImage(img, x, baselineY-Math.round(fontSize*0.92), maxW, Math.round(fontSize*1.5));
    URL.revokeObjectURL(url);
    return true;
  }catch(e){ return false; }
}
/* карточка «поделиться» для любого дня: сегодня – из живого трекера, прошлые дни – из журнала */
function shareDayData(d){
  if(d === TODAY){
    const idx = HABITS.map((h,i)=>i).filter(i=>habitScheduledOn(HABITS[i], TODAY));
    return {names: idx.map(i=>HABITS[i]), checked: idx.map(i=>!!liveChecked[i]), closed: dayClosed};
  }
  const log = logForDate(dateForDay(d)), hd = log.habits_done || {};
  const list = dayHabits(d).filter(x=>x.sched);
  return {names: list.map(x=>x.name), checked: list.map(x=>!!hd[x.id]), closed: !!log.closed};
}
document.getElementById("shareBtn").addEventListener("click", ()=>shareDayCard(TODAY));
async function shareDayCard(SD_DAY){
  const SD = shareDayData(SD_DAY);
  playPopSound();
  const HEAD='"Cormorant Garamond"', SYS='"Montserrat"';
  try{
    await Promise.all([
      document.fonts.load('600 112px '+HEAD), document.fonts.load('600 34px '+HEAD),
      document.fonts.load('600 64px '+HEAD), document.fonts.load('italic 600 24px '+HEAD),
      document.fonts.load('600 18px '+SYS), document.fonts.load('600 19px '+SYS),
      document.fonts.load('600 22px '+SYS), document.fonts.load('500 20px '+SYS),
      document.fonts.load('600 12px '+SYS)
    ]);
  }catch(e){}
  const W=640;
  const measure=document.createElement("canvas").getContext("2d");
  const wrapLines=(ctx,text,maxWidth)=>{
    const words=text.split(" "); const lines=[]; let line="";
    words.forEach(w=>{
      const test=line?line+" "+w:w;
      if(measure.measureText(test).width>maxWidth && line){ lines.push(line); line=w; } else line=test;
    });
    if(line) lines.push(line);
    return lines;
  };

  const cardLeft=28, cardTop=28, cardRight=W-28, cardWidth=cardRight-cardLeft;
  const cardRadius=32;
  const contentX=cardLeft+40;

  const panelPadX=26, iconSize=38, iconGap=18, rowGap=22;
  measure.font="500 20px "+SYS+", sans-serif";
  const habitWrapW = cardWidth-28 - panelPadX*2 - iconSize - iconGap;
  const SHARE_IDX=SD.names.map((h,i)=>i);
  const habitLines=SD.names.map(n=>wrapLines(measure,n,habitWrapW));

  const quoteLines=["Маленькие шаги каждый день —","путь к большим переменам"];

  const ribbonTop=cardTop+40, ribbonH=38;
  const eyebrowY=ribbonTop+ribbonH+34;
  const heroBaseline=eyebrowY+100;
  const subtitleBaseline=heroBaseline+34;
  const gradientCardBottom=subtitleBaseline+60;
  const panelOverlap=46;
  const panelLeft=cardLeft+14, panelRight=cardRight-14, panelWidth=panelRight-panelLeft;
  const panelRadius=28;
  const panelPadTop=32, panelPadBottom=26;
  const panelTop=gradientCardBottom-panelOverlap;
  let rowY=panelTop+panelPadTop+16;
  habitLines.forEach(lines=>{ rowY += Math.max(iconSize, lines.length*26) + rowGap; });
  const panelBottom=rowY - rowGap + panelPadBottom - 16;

  const quoteMarkBaseline=panelBottom+74;
  const quoteTextTop=quoteMarkBaseline+30;
  const quoteLineH=32;
  const quoteBottom=quoteTextTop+(quoteLines.length-1)*quoteLineH;
  const H=quoteBottom+48;

  const c=document.createElement("canvas"); c.width=W; c.height=H;
  const ctx=c.getContext("2d");

  ctx.fillStyle="#fff";
  ctx.beginPath(); ctx.roundRect(0,0,W,H,40); ctx.fill();

  ctx.save();
  ctx.beginPath(); ctx.roundRect(cardLeft,cardTop,cardWidth,gradientCardBottom-cardTop,cardRadius); ctx.clip();
  const base=ctx.createLinearGradient(cardLeft,cardTop,cardRight,gradientCardBottom);
  base.addColorStop(0,"#AA9DB8"); base.addColorStop(0.48,"#8E93A8"); base.addColorStop(1,"#6A9993");
  ctx.fillStyle=base;
  ctx.fillRect(cardLeft,cardTop,cardWidth,gradientCardBottom-cardTop);
  const glow1=ctx.createRadialGradient(cardLeft+cardWidth*0.8,cardTop+40,0,cardLeft+cardWidth*0.8,cardTop+40,220);
  glow1.addColorStop(0,"rgba(217,189,138,.38)"); glow1.addColorStop(1,"rgba(217,189,138,0)");
  ctx.fillStyle=glow1; ctx.fillRect(cardLeft,cardTop,cardWidth,gradientCardBottom-cardTop);
  const glow2=ctx.createRadialGradient(cardLeft+cardWidth*0.1,cardTop+(gradientCardBottom-cardTop)*0.6,0,cardLeft+cardWidth*0.1,cardTop+(gradientCardBottom-cardTop)*0.6,240);
  glow2.addColorStop(0,"rgba(255,255,255,.10)"); glow2.addColorStop(1,"rgba(255,255,255,0)");
  ctx.fillStyle=glow2; ctx.fillRect(cardLeft,cardTop,cardWidth,gradientCardBottom-cardTop);
  ctx.restore();

  const dateText=fmtDateRu(dayToDate(SD_DAY));
  measure.font="600 19px "+SYS+", sans-serif";
  const dateTextW=measure.measureText(dateText).width;
  const ribbonPadX=18, ribbonW=dateTextW+ribbonPadX*2;
  ctx.save();
  ctx.translate(contentX+ribbonW/2, ribbonTop+ribbonH/2);
  ctx.fillStyle="rgba(255,255,255,.16)";
  ctx.strokeStyle="rgba(255,255,255,.3)"; ctx.lineWidth=1;
  ctx.beginPath(); ctx.roundRect(-ribbonW/2,-ribbonH/2,ribbonW,ribbonH,13); ctx.fill(); ctx.stroke();
  ctx.fillStyle="#fff"; ctx.textAlign="center"; ctx.textBaseline="middle";
  ctx.font="600 19px "+SYS+", sans-serif";
  ctx.fillText(dateText,0,1);
  ctx.restore();
  ctx.textBaseline="alphabetic";

  ctx.textAlign="left"; ctx.fillStyle="rgba(255,255,255,.72)";
  ctx.font="600 18px "+SYS+", sans-serif";
  ctx.fillText("МАРАФОН «НАЧНИ СЕГОДНЯ!»", contentX, eyebrowY);

  const done=SD.checked.filter(Boolean).length;
  const heroText=done+(window.SM_LANG==="en"?" of ":" из ")+SD.names.length;
  ctx.fillStyle="#fff";
  ctx.font="600 112px "+HEAD+", Georgia, serif";
  const heroOk = await drawHeroStat(ctx, heroText, contentX, heroBaseline, 112, cardWidth-80);
  if(!heroOk) ctx.fillText(heroText, contentX, heroBaseline);

  ctx.fillStyle="rgba(255,255,255,.78)";
  ctx.font="600 22px "+SYS+", sans-serif";
  ctx.fillText(SD_DAY===TODAY ? "привычек сегодня" : (window.SM_LANG==="en" ? "habits that day" : "привычек в этот день"), contentX, subtitleBaseline);

  const badgeR=52, badgeCx=cardRight-16-badgeR, badgeCy=cardTop+16+badgeR;
  ctx.save();
  ctx.shadowColor="rgba(0,0,0,.35)"; ctx.shadowBlur=26; ctx.shadowOffsetY=12;
  ctx.fillStyle="#fff";
  ctx.beginPath(); ctx.arc(badgeCx,badgeCy,badgeR,0,Math.PI*2); ctx.fill();
  ctx.restore();
  ctx.strokeStyle="rgba(255,255,255,.5)"; ctx.lineWidth=1.5;
  ctx.beginPath(); ctx.arc(badgeCx,badgeCy,badgeR+2,0,Math.PI*2); ctx.stroke();
  ctx.strokeStyle="rgba(255,255,255,.12)"; ctx.lineWidth=7;
  ctx.beginPath(); ctx.arc(badgeCx,badgeCy,badgeR+6,0,Math.PI*2); ctx.stroke();

  ctx.save();
  ctx.fillStyle="#D9BD8A";
  const starCx=contentX+ribbonW+22, starCy=ribbonTop+ribbonH/2+1, starR=13;
  ctx.beginPath();
  for(let i=0;i<5;i++){
    const a=-Math.PI/2+i*(Math.PI*2/5), a2=a+Math.PI/5;
    const x1=starCx+Math.cos(a)*starR, y1=starCy+Math.sin(a)*starR;
    const x2=starCx+Math.cos(a2)*starR*0.42, y2=starCy+Math.sin(a2)*starR*0.42;
    i===0?ctx.moveTo(x1,y1):ctx.lineTo(x1,y1); ctx.lineTo(x2,y2);
  }
  ctx.closePath(); ctx.fill();
  ctx.restore();

  ctx.fillStyle="#3F6660"; ctx.textAlign="center";
  ctx.font="600 58px "+HEAD+", Georgia, serif";
  ctx.fillText(String(SD_DAY), badgeCx, badgeCy+19);

  ctx.save();
  ctx.shadowColor="rgba(51,46,61,.32)"; ctx.shadowBlur=40; ctx.shadowOffsetY=18;
  ctx.fillStyle="#fff";
  ctx.beginPath(); ctx.roundRect(panelLeft,panelTop,panelWidth,panelBottom-panelTop,panelRadius); ctx.fill();
  ctx.restore();

  let y=panelTop+panelPadTop;
  ctx.textAlign="left";
  SHARE_IDX.forEach((hi,i)=>{
    const chipX=panelLeft+panelPadX, chipY=y;
    const cx=chipX+iconSize/2, cy=chipY+iconSize/2;
    if(SD.checked[hi]){
      ctx.fillStyle="rgba(106,153,147,.12)";
      ctx.strokeStyle="rgba(106,153,147,.22)"; ctx.lineWidth=1.5;
      ctx.beginPath(); ctx.roundRect(chipX,chipY,iconSize,iconSize,11); ctx.fill(); ctx.stroke();
      ctx.save();
      ctx.strokeStyle="#3F6660"; ctx.lineWidth=3; ctx.lineCap="round"; ctx.lineJoin="round";
      ctx.beginPath(); ctx.moveTo(cx-8,cy+1); ctx.lineTo(cx-2,cy+7); ctx.lineTo(cx+9,cy-8); ctx.stroke();
      ctx.restore();
    } else if(SD.closed){
      ctx.save();
      ctx.fillStyle="rgba(224,82,95,.12)";
      ctx.strokeStyle="rgba(224,82,95,.25)"; ctx.lineWidth=1.5;
      ctx.beginPath(); ctx.roundRect(chipX,chipY,iconSize,iconSize,11); ctx.fill(); ctx.stroke();
      ctx.strokeStyle="#E0525F"; ctx.lineWidth=3.2; ctx.lineCap="round";
      ctx.beginPath(); ctx.moveTo(cx-7,cy-7); ctx.lineTo(cx+7,cy+7); ctx.moveTo(cx+7,cy-7); ctx.lineTo(cx-7,cy+7); ctx.stroke();
      ctx.restore();
    } else {
      ctx.save();
      ctx.fillStyle="#fff"; ctx.strokeStyle="rgba(107,100,117,.55)"; ctx.lineWidth=2;
      ctx.beginPath(); ctx.arc(cx,cy,iconSize/2-3,0,Math.PI*2); ctx.fill(); ctx.stroke();
      ctx.restore();
    }
    ctx.fillStyle="#332E3D"; ctx.font="500 20px "+SYS+", sans-serif";
    habitLines[i].forEach((ln,li)=>{ ctx.fillText(ln, chipX+iconSize+iconGap, chipY+18+li*26); });
    y += Math.max(iconSize, habitLines[i].length*26) + rowGap;
  });

  ctx.textAlign="center"; ctx.fillStyle="rgba(63,102,96,.25)";
  ctx.font="600 64px "+HEAD+", Georgia, serif";
  ctx.fillText("“", W/2, quoteMarkBaseline);

  ctx.fillStyle="#3F6660"; ctx.font="italic 600 24px "+HEAD+", Georgia, serif";
  quoteLines.forEach((ln,li)=>{ ctx.fillText(ln, W/2, quoteTextTop+li*quoteLineH); });

  const body=document.getElementById("shareOverlayBody");
  body.innerHTML = `<div class="share-out">
      <img src="${c.toDataURL('image/png')}" alt="карточка дня">
      <div class="share-acts"><button class="btn primary" id="shareToChatBtn" type="button">Поделиться в чат</button><button class="btn ghost" id="saveCardBtn" type="button">Сохранить в фото</button></div>
      <p class="share-hint" id="saveCardHint" hidden>На iPhone выбери «Сохранить изображение» – карточка попадёт в Фото</p>
    </div>`;
  document.getElementById("shareOverlay").classList.add("open");

  // делимся сразу в наш Telegram-чат: картинка копируется в буфер, чат открывается – остаётся вставить
  const blobP = new Promise(res=>c.toBlob(bl=>res(bl), "image/png"));
  const openChat = ()=>openTgChat();
  const isIOS = /iPhone|iPad|iPod/.test(navigator.userAgent) || (navigator.platform==="MacIntel" && navigator.maxTouchPoints>1);
  document.getElementById("saveCardHint").hidden = !isIOS;
  document.getElementById("saveCardBtn").addEventListener("click", async ()=>{
    playPopSound();
    const saveBtn = document.getElementById("saveCardBtn");
    const blob = await blobP; if(!blob) return;
    const file = new File([blob], "serenity-moon-day-"+SD_DAY+".png", {type:"image/png"});
    if(navigator.canShare && navigator.canShare({files:[file]})){
      try{ await navigator.share({files:[file]}); return; }
      catch(e){ if(e && e.name==="AbortError") return; }
    }
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob); a.download = file.name;
    document.body.appendChild(a); a.click(); a.remove();
    saveBtn.textContent = T("Карточка сохранена");
    setTimeout(()=>{ saveBtn.textContent = T("Сохранить в фото"); }, 3000);
  });
  document.getElementById("shareToChatBtn").addEventListener("click", async ()=>{
    playPopSound();
    const chatBtn = document.getElementById("shareToChatBtn");
    let copied = false;
    try{
      if(navigator.clipboard && window.ClipboardItem){
        await navigator.clipboard.write([new ClipboardItem({"image/png": blobP})]);
        copied = true;
      }
    }catch(e){ copied = false; }
    if(!copied){
      const blob = await blobP; if(!blob) return;
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob); a.download = "day-"+SD_DAY+".png";
      document.body.appendChild(a); a.click(); a.remove();
    }
    chatBtn.textContent = copied ? T("Картинка скопирована – вставь её в чат") : T("Картинка сохранена – прикрепи её в чате");
    openChat();
    setTimeout(()=>{ chatBtn.textContent = T("Поделиться в чат"); }, 4000);
  });
}
document.getElementById("closeShareOverlay").addEventListener("click", ()=>{ document.getElementById("shareOverlay").classList.remove("open"); playPopSound(); });
document.getElementById("shareOverlay").addEventListener("click",e=>{if(e.target.id==="shareOverlay")e.currentTarget.classList.remove("open");});

/* ---------- материалы ---------- */
let activeTheme="all", activeFolder="all", activeType="all", query="";
const MAT_PAGE_SIZE = 6;
let matVisibleCount = MAT_PAGE_SIZE;
const TYPE_LABEL = {video:"Видео", audio:"Аудио", pdf:"PDF", link:"Материал"};
const PHOTOS = {
  mila: "https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/mila.jpg",
  maria: "https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/maria.jpg",
  anna: "https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/anna.jpg"
};

function matchesQuery(m){ if(!query) return true; return (m.title+" "+(m.tags||[]).join(" ")).toLowerCase().includes(query); }

function matThumbHtml(m){
  const grad = (m.type==="video"||m.type==="link"||!m.type) ? "linear-gradient(135deg,var(--sage),#9FC9BE)"
    : m.type==="audio" ? "linear-gradient(135deg,var(--lav),#CBB3DE)"
    : "linear-gradient(135deg,var(--sand),#E3D2BC)";
  const inner = (m.type==="video"||m.type==="audio")
    ? `<span class="mitem-play">${ICONS.play}</span>`
    : `<span class="mitem-doc">${ICONS[m.type]||ICONS.pdf}</span>`;
  return `<div class="mitem-thumb" style="background:${grad}">${inner}</div>`;
}
const FAV_KEY = "serenityFavMaterials";
let FAVORITES = {};
function loadFavorites(){ try{ FAVORITES = JSON.parse(localStorage.getItem(FAV_KEY)||"{}"); }catch(e){ FAVORITES = {}; } }
function saveFavorites(){ try{ localStorage.setItem(FAV_KEY, JSON.stringify(FAVORITES)); }catch(e){} }
function isFavorite(id){ return !!FAVORITES[String(id)]; }
function toggleFavorite(id){ id=String(id); if(FAVORITES[id]) delete FAVORITES[id]; else FAVORITES[id]=true; saveFavorites(); }
const BOOKMARK_SVG_OUTLINE = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M12 20.5s-7.5-4.6-9.8-9.3C.7 7.8 2.4 4.5 5.7 4c2-.3 3.8.7 4.8 2.3C11.5 4.7 13.3 3.7 15.3 4c3.3.5 5 3.8 3.5 7.2C16.5 15.9 12 20.5 12 20.5Z"/></svg>`;
const BOOKMARK_SVG_FILLED = `<svg viewBox="0 0 24 24" fill="currentColor" stroke="none"><path d="M12 20.5s-7.5-4.6-9.8-9.3C.7 7.8 2.4 4.5 5.7 4c2-.3 3.8.7 4.8 2.3C11.5 4.7 13.3 3.7 15.3 4c3.3.5 5 3.8 3.5 7.2C16.5 15.9 12 20.5 12 20.5Z"/></svg>`;
const MAT_NEW_MS = 72*3600*1000;
function matIsNew(m){
  if(m.type==="audio") return false;
  if(matClosed(m) || !(m.day===null || m.day<=TODAY)) return false;
  let since = m.created ? m.created*1000 : 0;
  if(m.day!==null && m.day!==undefined) since = Math.max(since, dayToDate(m.day).getTime());
  if(!since) return m.day===TODAY;
  const age = Date.now() - since;
  return age >= 0 && age < MAT_NEW_MS;
}
function matClosed(m){ return m.close_day!=null && m.close_day < TODAY_RAW; }
function mItemHtml(m,i){
  const closed = matClosed(m);
  const unlocked = !closed && (m.day===null||m.day<=TODAY);
  const newBadge = matIsNew(m) ? `<span class="mat-new">Новое</span>` : "";
  const typeLbl = TYPE_LABEL[m.type]||TYPE_LABEL.link;
  const metaHtml = unlocked
    ? `${ICONS[m.type]||ICONS.pdf}<span>${typeLbl}${m.type==="pdf"?" · скачать":""}</span>`
    : closed ? `${ICONS.lock}<span>${typeLbl}</span>`
    : `${ICONS.lock}<span>с ${fmtDateRu(dayToDate(m.day))}</span>`;
  const fav = isFavorite(m.id);
  const favBtn = unlocked ? `<button class="mitem-fav${fav?' on':''}" data-favid="${m.id}" type="button" aria-label="в избранное">${fav?BOOKMARK_SVG_FILLED:BOOKMARK_SVG_OUTLINE}</button>`
    : `<button class="mitem-lock" type="button" aria-label="закрыто">${ICONS.lock}</button>`;
  const lockNote = unlocked ? "" : closed
    ? `<div class="mlock-note" hidden>🔒 Доступ закрыт после ${fmtDateRu(dayToDate(m.close_day))}</div>`
    : `<div class="mlock-note" hidden>🔒 Откроется ${fmtDateRu(dayToDate(m.day))}</div>`;
  return `<div class="mitem ${unlocked?'':'is-locked'}" ${unlocked?`data-i="${i}" style="cursor:pointer"`:""}>
    ${favBtn}
    ${matThumbHtml(m)}
    <div class="mitem-body">
      <div class="mitem-title">${m.title}${newBadge}</div>${lockNote}
      <div class="mitem-author">${(AUTHORS[m.author]||{}).name||''}</div>
      <div class="mitem-meta">${metaHtml}</div>
    </div>
  </div>`;
}

function evtDateParts(iso){
  const [y,m,dd] = iso.split("-").map(Number);
  return {dom: dd, mon: RU_MONTHS_SHORT[m-1]};
}
/* время эфиров вводится в админке по Нью-Йорку – показываем его в часовом поясе того, кто открыл кабинет */
function nyWallToUtc(y,mo,d,h,mi){
  const want = Date.UTC(y,mo-1,d,h,mi); let t = want;
  const fmt = new Intl.DateTimeFormat("en-US",{timeZone:"America/New_York",hourCycle:"h23",year:"numeric",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit"});
  for(let k=0;k<3;k++){
    const p = fmt.formatToParts(new Date(t)), g = n=>Number((p.find(x=>x.type===n)||{}).value);
    t += want - Date.UTC(g("year"), g("month")-1, g("day"), g("hour")%24, g("minute"));
  }
  return new Date(t);
}
function evtLocalTime(raw, dateIso){
  if(!raw || !dateIso) return raw || "";
  const m = raw.match(/(\\d{1,2})[:.](\\d{2})(?:\\s*[-–—]\\s*(\\d{1,2})[:.](\\d{2}))?/);
  if(!m) return raw;
  const [y,mo,d] = dateIso.split("-").map(Number);
  const loc = (window.SM_LANG === "en") ? "en-US" : "ru-RU";
  const hm = dt => dt.toLocaleTimeString(loc,{hour:"2-digit",minute:"2-digit",hour12:false});
  const a = nyWallToUtc(y,mo,d,Number(m[1]),Number(m[2]));
  let out = hm(a);
  if(m[3] !== undefined) out += "–" + hm(nyWallToUtc(y,mo,d,Number(m[3]),Number(m[4])));
  let tz = "";
  try{ tz = (new Intl.DateTimeFormat(loc,{timeZoneName:"short"}).formatToParts(a).find(x=>x.type==="timeZoneName")||{}).value || ""; }catch(e){}
  const localIso = a.getFullYear()+"-"+String(a.getMonth()+1).padStart(2,"0")+"-"+String(a.getDate()).padStart(2,"0");
  const dayNote = localIso !== dateIso ? ", " + a.toLocaleDateString(loc,{day:"numeric",month:"short"}) : "";
  return out + (tz ? " (" + tz + dayNote + ")" : (dayNote ? " (" + dayNote.slice(2) + ")" : ""));
}
function evtColor(i){ return "e"+(i%7); }
function renderCalendar(){
  const events = STATE.events || [];
  if(calViewYear===null){
    const base = events.length ? events[0].date : TODAY_DATE_ISO;
    const [y,m] = base.split("-").map(Number);
    calViewYear = y; calViewMonth = m-1;
  }
  document.getElementById("calMonthLabel").textContent = RU_MONTHS_FULL[calViewMonth] + " " + calViewYear;
  const evByDate = {};
  events.forEach((e,i)=>{ evByDate[e.date] = evtColor(i); });
  const first = new Date(Date.UTC(calViewYear, calViewMonth, 1));
  const daysInMonth = new Date(Date.UTC(calViewYear, calViewMonth+1, 0)).getUTCDate();
  const leading = (first.getUTCDay()+6)%7;
  let html = "";
  for(let i=0;i<leading;i++) html += `<div class="cal-day"></div>`;
  for(let d=1; d<=daysInMonth; d++){
    const iso = calViewYear+"-"+String(calViewMonth+1).padStart(2,"0")+"-"+String(d).padStart(2,"0");
    const col = evByDate[iso];
    html += `<div class="cal-day${col?' ev c-'+col:''}"><span>${d}</span></div>`;
  }
  document.getElementById("calGrid").innerHTML = html;
  const usedColors = [...new Set(events.map((e,i)=>evtColor(i)))];
  document.getElementById("calLegend").innerHTML = usedColors.length
    ? usedColors.map(c=>`<span class="cal-dot c-${c}"></span>`).join("")+" Дни встреч"
    : "";
}
document.getElementById("calPrevBtn").addEventListener("click", ()=>{
  calViewMonth--; if(calViewMonth<0){ calViewMonth=11; calViewYear--; }
  renderCalendar();
});
document.getElementById("calNextBtn").addEventListener("click", ()=>{
  calViewMonth++; if(calViewMonth>11){ calViewMonth=0; calViewYear++; }
  renderCalendar();
});
const EVT_BELL_SVG = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15Z"/><path d="M10 20.5a2 2 0 0 0 4 0"/></svg>';
const EVT_SOON_MIN = 30;
function evtKey(e){ return (e.date||"")+"|"+(e.time||"")+"|"+(e.title||""); }
function evtRange(e){ // [начало, конец] в мс; время в админке – по Нью-Йорку; без конца считаем 1,5 часа
  if(!e || !e.date || !e.time) return null;
  const m = String(e.time).match(/(\\d{1,2})[:.](\\d{2})(?:\\s*[-–—]\\s*(\\d{1,2})[:.](\\d{2}))?/);
  if(!m) return null;
  const [y,mo,d] = e.date.split("-").map(Number);
  const a = nyWallToUtc(y,mo,d,Number(m[1]),Number(m[2])).getTime();
  let b = m[3] !== undefined ? nyWallToUtc(y,mo,d,Number(m[3]),Number(m[4])).getTime() : a + 90*60000;
  if(b <= a) b = a + 90*60000;
  return [a, b];
}
function evtFinished(e){ // эфир закончился: по времени окончания (или +1,5 ч), а без времени – на следующий день
  const r = evtRange(e);
  return r ? Date.now() >= r[1] : (e.date < TODAY_DATE_ISO);
}
function evtStatus(e){ // {soon:минуты до начала} | {live:true} | null
  const r = evtRange(e); if(!r) return null;
  const now = Date.now();
  if(now >= r[0] && now < r[1]) return {live:true};
  const mins = Math.ceil((r[0]-now)/60000);
  if(r[0] > now && mins <= EVT_SOON_MIN) return {soon:mins};
  return null;
}
function evtRowStatus(e){ // в расписании: подсветка весь день события, до конца эфира
  const st = evtStatus(e); if(st) return st;
  const r = evtRange(e); if(!r || e.date !== TODAY_DATE_ISO) return null;
  return r[0] > Date.now() ? {soon:Math.ceil((r[0]-Date.now())/60000)} : null;
}
function evtLeftText(mins){ // «2 ч 15 мин» / "2 h 15 min"
  const en = window.SM_LANG === "en", h = Math.floor(mins/60), m = mins%60, H = en ? " h" : " ч", M = en ? " min" : " мин";
  return h ? h + H + (m ? " " + m + M : "") : m + M;
}
function evtSoonText(st){
  const en = window.SM_LANG === "en";
  if(st.live) return en ? "🔴 live now" : "🔴 идёт сейчас";
  if(st.soon <= 1) return en ? "starts in a minute" : "начинается через минуту";
  return (en ? "starts in " : "начинается через ") + evtLeftText(st.soon);
}
function playEventChime(){ // мягкий колокольчик: два тихих тона
  try{
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if(!AudioCtx) return false;
    if(!_popCtx) _popCtx = new AudioCtx();
    if(_popCtx.state === "suspended") _popCtx.resume();
    if(_popCtx.state !== "running") return false;
    const t0 = _popCtx.currentTime + 0.02;
    [[880,0],[1318.5,0.32]].forEach(([f,dt])=>{
      const o = _popCtx.createOscillator(), g = _popCtx.createGain();
      o.type = "sine"; o.frequency.setValueAtTime(f, t0+dt);
      g.gain.setValueAtTime(0.0001, t0+dt);
      g.gain.exponentialRampToValueAtTime(0.12, t0+dt+0.03);
      g.gain.exponentialRampToValueAtTime(0.0001, t0+dt+1.4);
      o.connect(g); g.connect(_popCtx.destination);
      o.start(t0+dt); o.stop(t0+dt+1.5);
    });
    return true;
  }catch(err){ return false; }
}
function _evtSeen(k){ try{ return localStorage.getItem("smEvtChime:"+k) === "1"; }catch(err){ return false; } }
function _evtMarkSeen(k){ try{ localStorage.setItem("smEvtChime:"+k, "1"); }catch(err){} }
let _evtToastKey = null, _chimePending = false;
function showEventToast(e, st){
  let t = document.getElementById("evtToast");
  if(!t){ t = document.createElement("div"); t.id = "evtToast"; t.className = "evt-toast"; t.setAttribute("role","alert"); document.body.appendChild(t); }
  t.innerHTML = `<div class="evt-bell">${EVT_BELL_SVG}</div>
    <div class="evt-toast-body"><b>${window.SM_LANG === "en" ? (st.live ? "Live session has started" : "Live session soon!") : (st.live ? "Эфир уже идёт" : "Скоро эфир!")}</b>${e.title} – ${evtSoonText(st)}</div>
    ${e.link ? `<a class="evt-toast-go" href="${e.link}" target="_blank" rel="noopener">Открыть Zoom</a>` : ""}
    <button class="evt-toast-x" type="button" aria-label="закрыть">✕</button>`;
  t.querySelector(".evt-toast-x").addEventListener("click", ()=>{ t.classList.remove("show"); });
  requestAnimationFrame(()=>t.classList.add("show"));
  _evtToastKey = evtKey(e);
}
function checkEventReminders(){
  if(!STATE || !document.getElementById("mainApp") || document.getElementById("mainApp").hidden) return;
  updateTodayAlert();
  const events = STATE.events || [];
  let hit = null;
  for(const e of events){ const st = evtStatus(e); if(st && st.soon !== undefined){ hit = [e, st]; break; } }
  if(!hit){ for(const e of events){ const st = evtStatus(e); if(st){ hit = [e, st]; break; } } }
  // обновляем отметки «через N мин» в списке
  let needRender = false;
  document.querySelectorAll("#eventsList [data-evkey]").forEach(row=>{
    const e = events.find(x=>evtKey(x)===row.dataset.evkey); if(!e) return;
    const st = evtRowStatus(e), has = row.classList.contains("is-soon");
    if(!!st !== has || evtFinished(e) !== row.classList.contains("past")){ needRender = true; return; }
    const txt = row.querySelector(".evt-soon-txt"); if(st && txt) txt.textContent = evtSoonText(st);
  });
  if(needRender) renderEvents();
  const t = document.getElementById("evtToast");
  if(!hit){ if(t) t.classList.remove("show"); _evtToastKey = null; return; }
  const [e, st] = hit, k = evtKey(e);
  if(_evtToastKey !== k || (t && t.classList.contains("show"))) showEventToast(e, st);
  if(!_evtSeen(k)){
    if(playEventChime()) _evtMarkSeen(k);
    else _chimePending = true; // браузер не даёт звук до первого касания – сыграем при нём
  }
}
["pointerdown","keydown"].forEach(ev=>document.addEventListener(ev, ()=>{
  if(!_chimePending) return;
  _chimePending = false;
  const events = (STATE && STATE.events) || [];
  const e = events.find(x=>{ const st = evtStatus(x); return st && !_evtSeen(evtKey(x)); });
  if(e && playEventChime()) _evtMarkSeen(evtKey(e));
}, true));
setInterval(checkEventReminders, 30000);
document.addEventListener("visibilitychange", ()=>{ if(!document.hidden) checkEventReminders(); });

function fallbackCopy(txt){
  try{ const ta = document.createElement("textarea"); ta.value = txt; ta.setAttribute("readonly",""); ta.style.position = "fixed"; ta.style.opacity = "0";
    document.body.appendChild(ta); ta.select(); ta.setSelectionRange(0, txt.length); document.execCommand("copy"); ta.remove(); }catch(err){}
}
function renderEvents(){
  const events = STATE.events || [];
  renderCalendar();
  document.getElementById("eventsList").innerHTML = events.map((e,i)=>{
    const isPast = evtFinished(e);
    const dp = evtDateParts(e.date);
    const rec = isPast && e.record_link;
    const clickable = isPast ? !!rec : !!e.link;
    const tag = clickable ? "a" : "div";
    const attrs = clickable ? ` href="${isPast ? e.record_link : e.link}" target="_blank" rel="noopener"` : (isPast ? ` data-norec="1" style="cursor:pointer"` : "");
    const col = evtColor(i);
    const st = evtRowStatus(e);
    return `<${tag} class="evt-row ${isPast?'past':''} ${st?'is-soon':''}${rec && e.record_pass?' has-pass':''}"${attrs} data-evkey="${evtKey(e)}">
      <div class="evt-date c-${col}" style="position:relative"><div class="d">${dp.dom}</div><div class="l">${dp.mon}</div>${st?`<div class="evt-bell evt-bell-badge" aria-hidden="true">${EVT_BELL_SVG}</div>`:''}</div>
      <div class="evt-body"><span class="evt-tag"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3" y="6" width="13" height="12" rx="2.5"/><path d="m16 10 5-3v10l-5-3"/></svg><span>${e.type || "Zoom-встреча"}</span></span><div class="evt-ttl">${e.title}</div><div class="evt-meta">${isPast?(rec?'эфир прошёл · запись готова':'эфир прошёл · запись скоро'):evtLocalTime(e.time||'', e.date)}</div>${st?`<span class="evt-soon-txt">${evtSoonText(st)}</span>`:''}</div>
      ${isPast?`<span class="evt-go evt-rec">Смотреть запись</span>`:(clickable?`<span class="evt-go">Открыть Zoom</span>`:'')}
      ${rec && e.record_pass ? `<span class="evt-pass" data-pass="${String(e.record_pass).replace(/&/g,"&amp;").replace(/"/g,"&quot;").replace(/</g,"&lt;")}"><span class="evt-pass-t">🔑 ${window.SM_LANG==="en"?"Password":"Пароль"}: <b>${String(e.record_pass).replace(/&/g,"&amp;").replace(/</g,"&lt;")}</b></span><button class="evt-copy" type="button">${window.SM_LANG==="en"?"Copy":"Копировать"}</button></span>` : ''}
    </${tag}>`;
  }).join("");

  /* пароль к записи: кнопка «Копировать», а при нажатии на запись пароль копируется сам */
  document.querySelectorAll('#eventsList .evt-pass').forEach(p=>{
    const row = p.closest(".evt-row"), pass = p.dataset.pass, btn = p.querySelector(".evt-copy");
    const en = window.SM_LANG === "en";
    const copy = ()=>{
      const done = ()=>{ btn.textContent = en ? "Copied ✓" : "Скопировано ✓"; btn.classList.add("ok");
        setTimeout(()=>{ btn.textContent = en ? "Copy" : "Копировать"; btn.classList.remove("ok"); }, 2500); };
      try{
        if(navigator.clipboard && navigator.clipboard.writeText){ navigator.clipboard.writeText(pass).then(done, ()=>{ fallbackCopy(pass); done(); }); }
        else { fallbackCopy(pass); done(); }
      }catch(err){ fallbackCopy(pass); done(); }
    };
    p.addEventListener("click", ev=>{ ev.preventDefault(); ev.stopPropagation(); playPopSound(); copy(); });
    if(row) row.addEventListener("click", copy);
  });
  document.querySelectorAll('#eventsList [data-norec]').forEach(row=>row.addEventListener("click", ()=>{
    playPopSound();
    showInfoSimple("Скоро будет…", "Запись этого эфира появится здесь совсем скоро – загляни чуть позже 💛");
  }));
  updateTodayAlert();
}
/* плашка «Сегодня эфир» – весь день события, с обратным отсчётом, пока эфир не закончится */
function updateTodayAlert(){
  const el = document.getElementById("todayEventAlert"); if(!el) return;
  const ev = ((STATE && STATE.events) || []).find(e=>e.date === TODAY_DATE_ISO && !evtFinished(e));
  el.hidden = !ev;
  if(!ev) return;
  const r = evtRange(ev), now = Date.now();
  const live = !!(r && now >= r[0] && now < r[1]);
  const en = window.SM_LANG === "en";
  let left = "";
  if(r && !live) left = (en ? "in " : "через ") + evtLeftText(Math.max(1, Math.ceil((r[0]-now)/60000)));
  el.classList.toggle("is-live", live);
  el.classList.toggle("is-soon", !!(r && !live && (r[0]-now) <= EVT_SOON_MIN*60000));
  document.getElementById("todayEventIc").innerHTML = EVT_BELL_SVG;
  document.getElementById("todayEventK").textContent = en ? (live ? "🔴 Live now" : "Live session today") : (live ? "🔴 Эфир идёт сейчас" : "Сегодня эфир");
  document.getElementById("todayEventTtl").textContent = ev.title || "";
  const time = ev.time ? evtLocalTime(ev.time, ev.date) : "";
  document.getElementById("todayEventW").textContent = [time, left].filter(Boolean).join(" · ");
  const go = document.getElementById("todayEventGo");
  if(ev.link){ el.href = ev.link; go.hidden = false; } else { el.removeAttribute("href"); go.hidden = true; }
}

function renderMaterials(){
  const flat = document.getElementById("mflat");
  document.querySelectorAll("#folderChips .chip").forEach(c=>c.classList.toggle("active", c.dataset.f===activeFolder));

  const items = MATERIALS.filter(m=>
    (activeFolder!=="all"||m.author!==STATE.intro_folder_id) &&
    (activeTheme==="all"||(m.tags||[]).includes(activeTheme)) &&
    (activeFolder==="all"||activeFolder==="__fav__"||m.author===activeFolder) &&
    (activeFolder!=="__fav__"||isFavorite(m.id)) &&
    (activeType==="all"||m.type===activeType) &&
    matchesQuery(m)
  );
  let headerHtml = "";
  if(activeFolder === "__fav__"){
    headerHtml = `<div class="folder-back" id="folderBackBtn">&#8592; все папки</div>
    <div class="mlist-title"><span>Избранное</span></div>`;
  } else if(activeFolder !== "all" && AUTHORS[activeFolder]){
    const a = AUTHORS[activeFolder];
    const photo = a.photo || PHOTOS[activeFolder] || "";
    const dotInner = photo ? `<img src="${photo}" alt="${a.name}">` : "";
    const dotCss = COLOR_CSS[a.color] || "";
    const dotStyleAttr = (!photo && dotCss) ? ` style="background:${dotCss}"` : "";
    headerHtml = `<div class="folder-back" id="folderBackBtn">&#8592; все папки</div>
    <div class="mcard ${activeFolder}" style="cursor:default;margin:0 0 10px;background:none;border:none;box-shadow:none;padding:4px 2px">
      <div class="dot"${dotStyleAttr}>${dotInner}</div>
      <div class="body"><h3>${a.name}</h3><div class="topics">${a.topics||''}</div>
      <div class="foot"><span>${a.desc||''}</span></div></div>
    </div>`;
  } else {
    headerHtml = `<div class="mlist-title"><span>Практики и материалы</span></div>`;
  }
  const visibleItems = items.slice(0, matVisibleCount);
  const moreHtml = items.length > matVisibleCount
    ? `<button class="mat-more-btn" id="matMoreBtn" type="button">Показать ещё · осталось ${items.length - matVisibleCount}</button>`
    : "";
  flat.innerHTML = headerHtml + (items.length ? visibleItems.map(mItemHtml).join("") + moreHtml :
    `<p class="note" style="margin:12px 0">Ничего не нашлось</p>`);
  const backBtn = flat.querySelector("#folderBackBtn");
  if(backBtn) backBtn.addEventListener("click", ()=>setActiveFolder("all"));
  const moreBtn = document.getElementById("matMoreBtn");
  if(moreBtn) moreBtn.addEventListener("click", ()=>{ matVisibleCount += MAT_PAGE_SIZE; renderMaterials(); });
  flat.querySelectorAll(".mitem.is-locked").forEach(row=>{
    row.addEventListener("click", ()=>{ const n = row.querySelector(".mlock-note"); if(n){ n.hidden = !n.hidden; playPopSound(); } });
  });
  flat.querySelectorAll(".mitem[data-i]").forEach(row=>{
    const m = items[Number(row.dataset.i)];
    row.addEventListener("click", ()=>openMaterialDetailFor(m, (AUTHORS[m.author]||{}).name||"", "← назад", ()=>{
      document.getElementById("overlay").classList.remove("open");
    }));
  });
  flat.querySelectorAll(".mitem-fav").forEach(btn=>{
    btn.addEventListener("click", async e=>{
      e.stopPropagation();
      if(isFavorite(btn.dataset.favid) && !(await askConfirm("Убрать материал из избранного?", "Убрать"))) return;
      playPopSound();
      toggleFavorite(btn.dataset.favid);
      renderMaterials();
    });
  });
}
function openMaterial(key){
  const a = AUTHORS[key];
  openOverlay(a.name, a.topics);
  const items = MATERIALS.filter(m=>m.author===key);
  const rows = items.map((m,i)=>{
    const closed = matClosed(m);
    const unlocked = !closed && (m.day===null||m.day<=TODAY);
    const status = closed ? `<span class="mat-status locked">${ICONS.lock} закрыто</span>`
      : m.day===null ? `<span class="mat-status open">Открыто</span>`
      : unlocked ? `<span class="mat-status open">Открыто ${fmtDateRu(dayToDate(m.day))}</span>` : `<span class="mat-status locked">${ICONS.lock} с ${fmtDateRu(dayToDate(m.day))}</span>`;
    const newBadge = matIsNew(m) ? `<span class="mat-new">Новое</span>` : "";
    return `<div class="mat ${unlocked?'':'is-locked'}" ${unlocked?`data-i="${i}" style="cursor:pointer"`:""}><div class="mat-icon">${ICONS[m.type]||ICONS.pdf}</div>
      <div class="mat-body"><div class="mat-title">${m.title}${newBadge}</div><div class="mat-tags">#${(m.tags||[]).join(' #')}</div></div>${status}</div>`;
  }).join("");
  const anyLocked = items.some(m=>!matClosed(m) && !(m.day===null||m.day<=TODAY));
  document.getElementById("overlayBody").innerHTML =
    `${rows}${anyLocked?'<p class="note">Доступ к файлу открывается в день разблокировки.</p>':''}`;
  document.getElementById("overlayBody").querySelectorAll(".mat[data-i]").forEach(row=>{
    row.addEventListener("click", ()=>openMaterialDetail(key, Number(row.dataset.i)));
  });
}
function openMaterialDetail(key, idx){
  const items = MATERIALS.filter(m=>m.author===key);
  openMaterialDetailFor(items[idx], (AUTHORS[key]||{}).name||"", "← к материалам "+((AUTHORS[key]||{}).name||""), ()=>openMaterial(key));
}
function openMaterialDetailFor(m, eyebrow, backLabel, onBack){
  openOverlay(m.title);
  const backBtn = document.getElementById("overlayBackBtn");
  backBtn.hidden = false;
  document.querySelector(".panel-head2").classList.add("has-back");
  backBtn.onclick = ()=>{ playPopSound(); onBack(); };
  const codeBox = m.mmId ? mmCodeBoxHtml(m.mmId) : "";
  const hasLink = m.url && m.url !== "#";
  const needsSign = hasLink && m.url.indexOf("storage:") === 0;
  const openLink = !hasLink ? "" : needsSign
    ? `<button id="matOpenBtn" class="btn primary" style="margin:4px 0 10px">Открыть материал →</button>`
    : `<a id="matOpenBtn" href="${m.url}" target="_blank" rel="noopener" class="btn primary" style="margin:4px 0 10px;display:inline-block;text-decoration:none">Открыть материал →</a>`;
  document.getElementById("overlayBody").innerHTML =
    `<div class="mat" style="margin-bottom:10px"><div class="mat-icon">${ICONS[m.type]||ICONS.pdf}</div>
      <div class="mat-body"><div class="mat-tags">#${(m.tags||[]).join(' #')}</div></div></div>
     ${openLink}
     <div class="mat-embed" id="matEmbed" hidden></div>
     ${codeBox}`;
  if(m.mmId) wireMmCodeBox(m.mmId);
  if(needsSign){
    document.getElementById("matOpenBtn").addEventListener("click", async ()=>{
      playPopSound();
      const btn = document.getElementById("matOpenBtn");
      btn.textContent = "Загружаю…"; btn.disabled = true;
      try{
        const resp = await apiFetch("/api/cabinet/materials/"+m.id+"/link");
        const data = await resp.json();
        if(resp.ok && data.ok && /^https?:\\/\\//.test(data.url)){
          renderMaterialEmbed(m.type, data.url, m);
          btn.hidden = true;
        } else {
          alert("Не получилось открыть файл. Попробуй ещё раз через минуту – если не поможет, напиши нам.");
          btn.textContent = "Открыть материал →"; btn.disabled = false;
        }
      }catch(e){
        alert("Не получилось открыть файл. Попробуй ещё раз через минуту – если не поможет, напиши нам.");
        btn.textContent = "Открыть материал →"; btn.disabled = false;
      }
    });
  }
}
function renderMaterialEmbed(type, url, mat){
  const box = document.getElementById("matEmbed");
  const body = document.getElementById("overlayBody");
  let inner, isFrame = false, loadEvt = "load", tag = "iframe";
  if(type === "video"){
    inner = `<video controls playsinline style="width:100%;border-radius:12px;display:block" src="${url}"></video>`;
    loadEvt = "loadeddata"; tag = "video";
  } else if(type === "audio"){
    inner = `<audio controls style="width:100%;display:block" src="${url}"></audio>`;
    loadEvt = "loadeddata"; tag = "audio";
  } else {
    isFrame = true;
    inner = `<iframe src="${url}" title="материал"></iframe>`;
  }
  box.innerHTML = `<div class="mat-embed-loading" id="matEmbedLoading"><span class="mat-spinner"></span></div>`
    + inner + `<a href="${url}" target="_blank" rel="noopener" class="mat-embed-fallback">открыть в отдельной вкладке</a>`;
  if(type === "audio" && mat) box.insertAdjacentHTML("beforeend", audioActionsHtml());
  box.hidden = false;
  box.classList.toggle("is-frame", isFrame);
  if(type === "audio" && mat) wireAudioActions(mat);
  body.classList.toggle("no-scroll", isFrame);
  document.querySelector(".panel").classList.toggle("force-tall", isFrame);
  const loadingEl = document.getElementById("matEmbedLoading");
  const hideLoading = ()=>{ if(loadingEl) loadingEl.classList.add("hide"); };
  const mediaEl = box.querySelector(tag);
  if(mediaEl) mediaEl.addEventListener(loadEvt, hideLoading, {once:true});
  setTimeout(hideLoading, 8000);
}
/* ---------- music: download to the device / share the file ---------- */
const ICON_DL = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M12 4v11"/><path d="m7 10 5 5 5-5"/><path d="M5 19h14"/></svg>';
const ICON_SHARE = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><circle cx="18" cy="5" r="2.3"/><circle cx="6" cy="12" r="2.3"/><circle cx="18" cy="19" r="2.3"/><path d="M8 10.8 16 6.2M8 13.2l8 4.6"/></svg>';
function audioActionsHtml(){
  return `<div class="aud-acts"><button type="button" class="aud-btn" id="audDl">${ICON_DL}<span>Скачать</span></button><button type="button" class="aud-btn" id="audShare">${ICON_SHARE}<span>Поделиться</span></button></div><div class="aud-msg" id="audMsg" hidden></div>`;
}
const RU_LAT = {"а":"a","б":"b","в":"v","г":"g","д":"d","е":"e","ё":"yo","ж":"zh","з":"z","и":"i","й":"y","к":"k","л":"l","м":"m","н":"n","о":"o","п":"p","р":"r","с":"s","т":"t","у":"u","ф":"f","х":"kh","ц":"ts","ч":"ch","ш":"sh","щ":"shch","ъ":"","ы":"y","ь":"","э":"e","ю":"yu","я":"ya"};
function toLatin(t){
  return String(t||"").split("").map(ch=>{
    const lo = ch.toLowerCase(), r = RU_LAT[lo];
    if(r === undefined) return ch;
    return ch === lo ? r : (r.charAt(0).toUpperCase() + r.slice(1));
  }).join("");
}
function audioFileName(mat, url){
  const ext = ((url.split("?")[0].match(/\\.([a-z0-9]{2,4})$/i)||[])[1] || "mp3").toLowerCase();
  const base = toLatin(mat.title||"music").replace(/[\\/:*?"<>|]+/g, " ").replace(/\\s+/g, " ").trim().slice(0, 80) || "music";
  return base + "." + ext;
}
async function freshMaterialUrl(mat){
  const resp = await apiFetch("/api/cabinet/materials/"+mat.id+"/link");
  const data = await resp.json();
  if(!(resp.ok && data.ok && /^https?:/.test(data.url))) throw new Error("link");
  return data.url;
}
function audioMsg(t){ const el = document.getElementById("audMsg"); if(!el) return; el.textContent = (window.T ? window.T(t) : t); el.hidden = !t; }
function wireAudioActions(mat){
  const dl = document.getElementById("audDl"), sh = document.getElementById("audShare");
  dl.addEventListener("click", async ()=>{
    playPopSound(); audioMsg("");
    try{
      const url = await freshMaterialUrl(mat);
      const name = audioFileName(mat, url);
      const a = document.createElement("a");
      a.href = url + (url.indexOf("?") >= 0 ? "&" : "?") + "download=" + encodeURIComponent(name);
      a.rel = "noopener"; document.body.appendChild(a); a.click(); a.remove();
    }catch(e){ audioMsg("Не получилось скачать – попробуй ещё раз"); }
  });
  sh.addEventListener("click", async ()=>{
    playPopSound(); audioMsg("");
    sh.disabled = true;
    try{
      const url = await freshMaterialUrl(mat);
      const name = audioFileName(mat, url);
      const blob = await (await fetch(url)).blob();
      const file = new File([blob], name, {type: blob.type || "audio/mpeg"});
      if(navigator.canShare && navigator.canShare({files:[file]})){
        await navigator.share({files:[file], title: name.replace(/\\.[a-z0-9]+$/i, "")});
      } else {
        const a = document.createElement("a");
        a.href = URL.createObjectURL(file); a.download = name;
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(()=>URL.revokeObjectURL(a.href), 4000);
        audioMsg("На этом устройстве поделиться файлом нельзя – мы его скачали, отправь его из загрузок");
      }
    }catch(e){
      if(!(e && e.name === "AbortError")) audioMsg("Не получилось поделиться – попробуй ещё раз");
    }
    sh.disabled = false;
  });
}
document.getElementById("filtersToggleBtn").addEventListener("click", ()=>{
  playPopSound();
  const panel = document.getElementById("filtersPanel");
  panel.hidden = !panel.hidden;
  document.getElementById("filtersToggleBtn").classList.toggle("open", !panel.hidden);
});
document.getElementById("formatSelect").addEventListener("change", e=>{
  activeType = e.target.value;
  matVisibleCount = MAT_PAGE_SIZE;
  updateFiltersToggleState();
  renderMaterials();
});
document.getElementById("categorySelect").addEventListener("change", e=>{
  activeTheme = e.target.value;
  matVisibleCount = MAT_PAGE_SIZE;
  updateFiltersToggleState();
  renderMaterials();
});
document.getElementById("filtersResetBtn").addEventListener("click", ()=>{
  playPopSound();
  activeType = "all"; activeTheme = "all";
  document.getElementById("formatSelect").value = "all";
  renderThemeFilterOptions();
  updateFiltersToggleState();
  matVisibleCount = MAT_PAGE_SIZE;
  renderMaterials();
});
document.getElementById("filtersApplyBtn").addEventListener("click", ()=>{
  playPopSound();
  document.getElementById("filtersPanel").hidden = true;
  document.getElementById("filtersToggleBtn").classList.remove("open");
});
document.getElementById("folderChips").addEventListener("click", e=>{
  const b = e.target.closest(".chip"); if(!b) return;
  setActiveFolder(b.dataset.f);
});
document.getElementById("matFeatureBtn").addEventListener("click", ()=>{
  playPopSound();
  const key = STATE.intro_folder_id;
  if(key && AUTHORS[key]){ openMaterial(key); return; }
  openOverlay("До начала марафона");
  document.getElementById("overlayBody").innerHTML = `<p class="note" style="margin:0">Текст скоро добавим.</p>`;
});
const searchBox=document.getElementById("searchBox"), searchDrop=document.getElementById("searchDrop");
searchBox.addEventListener("input",()=>{
  query = searchBox.value.trim().toLowerCase();
  matVisibleCount = MAT_PAGE_SIZE;
  if(!query){ searchDrop.hidden=true; renderMaterials(); return; }
  const results = MATERIALS.filter(m=>m.author!==STATE.intro_folder_id && matchesQuery(m)).slice(0,6);
  searchDrop.innerHTML = results.length ? results.map(m=>
    `<div class="sr-item" data-a="${m.author}"><div class="mat-icon">${ICONS[m.type]||ICONS.pdf}</div><div>${m.title}<div class="mat-tags">${(AUTHORS[m.author]||{}).name||''}</div></div></div>`
  ).join("") : `<div class="sr-item">Ничего не нашлось</div>`;
  searchDrop.hidden = false; renderMaterials();
});
searchDrop.addEventListener("click",e=>{ const it=e.target.closest(".sr-item"); if(it&&it.dataset.a) openMaterial(it.dataset.a); searchDrop.hidden=true; });
document.addEventListener("click",e=>{ if(!e.target.closest(".search-wrap")) searchDrop.hidden=true; });

/* ---------- профиль: отображение + редактирование ---------- */
function renderProfileTile(){
  const p = STATE.profile || {};
  const name = p.name || "Добавь своё имя";
  const bits = [];
  if(p.age) bits.push(p.age);
  if(p.city) bits.push(p.city);
  bits.push("редактировать");
  document.querySelector("#v3tile .v3-txt").innerHTML = name + "<small>" + bits.join(" · ") + "</small>";
  document.querySelectorAll(".avatar img").forEach(img=>img.remove());
  document.querySelectorAll(".avatar .remove").forEach(btn=>btn.hidden = !p.photo_url);
  if(p.photo_url){
    document.querySelectorAll(".avatar").forEach(av=>{
      const img = document.createElement("img");
      img.src = p.photo_url;
      av.insertBefore(img, av.firstChild);
    });
  }
}
document.getElementById("avatarFileInput").addEventListener("change", async (e)=>{
  const file = e.target.files[0];
  e.target.value = "";
  if(!file) return;
  const fd = new FormData();
  fd.append("file", file);
  try{
    const resp = await apiFetch("/api/cabinet/avatar", {method:"POST", body: fd});
    const data = await resp.json();
    if(resp.ok && data.ok){
      STATE.profile = Object.assign({}, STATE.profile, {photo_url: data.photo_url});
      renderProfileTile();
      playPopSound();
    }
  }catch(err){}
});
async function removePhoto(){
  if(!(await askConfirm("Удалить фото профиля?", "Удалить"))) return;
  const p = STATE.profile || {};
  try{
    await apiFetch("/api/cabinet/profile", {method:"PUT", body:{
      name:p.name||"", age:p.age||null, city:p.city||"", bio:p.bio||"", photo_url:null
    }});
  }catch(e){}
  STATE.profile = Object.assign({}, p, {photo_url:null});
  renderProfileTile();
  playPopSound();
}
function wireCameraButtons(){
  document.querySelectorAll(".camera").forEach(btn=>{
    btn.onclick = (e)=>{ e.stopPropagation(); document.getElementById("avatarFileInput").click(); };
  });
  document.querySelectorAll(".avatar .remove").forEach(btn=>{
    btn.onclick = (e)=>{ e.stopPropagation(); removePhoto(); };
  });
}
wireCameraButtons();
function openProfileEdit(){
  openOverlay("Редактировать профиль");
  const p = STATE.profile || {};
  const esc = s => String(s==null?"":s).replace(/"/g,"&quot;").replace(/</g,"&lt;");
  document.getElementById("overlayBody").innerHTML = `
    <div class="avatar-row" style="margin-top:0">
      <div class="avatar">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8.5" r="3.5"/><path d="M4.5 20c1.5-4 4.5-6 7.5-6s6 2 7.5 6"/></svg>
        <div class="remove" hidden><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M6 6l12 12M18 6 6 18"/></svg></div>
        <div class="camera"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="7" width="18" height="13" rx="2.5"/><circle cx="12" cy="13.5" r="3.5"/><path d="M8 7l1.5-2.5h5L16 7"/></svg></div>
      </div>
    </div>
    <div class="editform">
      <div class="field"><label>имя и фамилия</label><input type="text" id="profName" value="${esc(p.name)}"></div>
      <div class="field"><label>возраст</label><input type="text" id="profAge" value="${esc(p.age)}"></div>
      <div class="field"><label>город</label><input type="text" id="profCity" value="${esc(p.city)}"></div>
      <div class="field"><label>о себе</label><textarea id="profBio">${esc(p.bio)}</textarea></div>
      <button class="savebtn" id="overlaySave">Сохранить</button>
    </div>`;
  renderProfileTile();
  wireCameraButtons();
  document.getElementById("overlaySave").addEventListener("click", async ()=>{
    const name = document.getElementById("profName").value.trim();
    const ageRaw = document.getElementById("profAge").value.trim();
    const age = ageRaw ? parseInt(ageRaw,10) : null;
    const city = document.getElementById("profCity").value.trim();
    const bio = document.getElementById("profBio").value.trim();
    try{
      const photo_url = (STATE.profile||{}).photo_url || null;
      await apiFetch("/api/cabinet/profile", {method:"PUT", body:{name, age, city, bio, photo_url}});
      STATE.profile = Object.assign({}, STATE.profile, {name, age, city, bio});
      renderProfileTile();
    }catch(e){}
    playPopSound();
    document.getElementById("overlay").classList.remove("open");
  });
}
document.getElementById("v3tile").addEventListener("click", openProfileEdit);
document.getElementById("logoutBtn").addEventListener("click", ()=>{
  setToken(null);
  setRefreshToken(null);
  location.reload();
});

</script>

<div id="askConfirmBox" style="display:none;position:fixed;inset:0;z-index:9999;background:rgba(40,34,48,.45);align-items:center;justify-content:center;padding:20px">
  <div style="background:#fff;border-radius:18px;max-width:340px;width:100%;padding:22px 20px 18px;box-shadow:0 24px 60px -20px rgba(0,0,0,.45);text-align:center">
    <div id="askConfirmMsg" style="font-size:15px;line-height:1.45;color:#3D3646;margin-bottom:18px"></div>
    <div style="display:flex;gap:10px;justify-content:center">
      <button type="button" id="askConfirmNo" style="flex:1;padding:11px 14px;border-radius:999px;border:1px solid #E6DED6;background:#fff;color:#3D3646;font:inherit;font-weight:600;cursor:pointer">Отмена</button>
      <button type="button" id="askConfirmYes" style="flex:1;padding:11px 14px;border-radius:999px;border:none;background:#B3415A;color:#fff;font:inherit;font-weight:600;cursor:pointer">Удалить</button>
    </div>
  </div>
</div>
<script>
function askConfirm(msg, yesLabel){
  return new Promise(resolve=>{
    const box=document.getElementById("askConfirmBox");
    document.getElementById("askConfirmMsg").textContent=msg;
    const yes=document.getElementById("askConfirmYes"), no=document.getElementById("askConfirmNo");
    yes.textContent=yesLabel||"Удалить";
    box.style.display="flex";
    const done=v=>{box.style.display="none";yes.onclick=no.onclick=box.onclick=null;resolve(v);};
    yes.onclick=()=>done(true); no.onclick=()=>done(false);
    box.onclick=e=>{ if(e.target===box) done(false); };
  });
}
</script>
<style>.lang-card{display:flex;align-items:center;justify-content:space-between;gap:12px;background:var(--surface);border:1px solid var(--line);border-radius:16px;box-shadow:var(--shadow);padding:12px 14px;margin:10px 0 0}.lang-lbl{font-family:var(--sys);font-size:13.5px;font-weight:600;color:var(--ink)}.lang-sw{display:flex;background:var(--surface-2);border-radius:999px;padding:3px;gap:2px}.lang-sw button{border:none;background:transparent;font-family:var(--sys);font-size:12.5px;font-weight:600;color:var(--ink-soft);padding:7px 14px;border-radius:999px;cursor:pointer}.lang-sw button.on{background:linear-gradient(135deg,var(--lav),var(--sage));color:#fff}</style><script>(function(){var sw=document.getElementById("langSwitch"); if(!sw) return;var cur=window.SM_LANG||"ru"; sw.querySelectorAll("button").forEach(function(b){ b.classList.toggle("on", b.dataset.lang===cur); b.addEventListener("click",function(){ if(b.dataset.lang===cur) return; try{localStorage.setItem("sm_lang",b.dataset.lang);}catch(e){} location.href=(b.dataset.lang==="en"?"/eng":"/")+location.search; }); });})();</script>
</body></html>"""


ADMIN_APP_HTML = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no">
<meta name="robots" content="noindex, nofollow">
<title>Serenity Moon – админка</title>
<link rel="icon" type="image/jpeg" href="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/app-icon.jpg">
<link rel="apple-touch-icon" href="https://zmwvcprkhudqqgmrduxn.supabase.co/storage/v1/object/public/avatars/brand/app-icon.jpg">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Cormorant+Garamond:ital,wght@0,500;0,600;1,500;1,600&family=Montserrat:wght@400;500;600&display=swap">
<style>
:root{
  --lav:#AA9DB8; --lav-ink:#6B5A7C; --sage:#6A9993; --sage-ink:#3F6660;
  --sand:#CBBAA8; --sand-ink:#8A6F55; --ink:#332E3D; --ink-soft:#6B6475;
  --bg:#FAF6F1; --surface:#FFFFFF; --surface-2:#F4F5F6; --line:#E6E8E9;
  --ok:#5C8A5C; --ok-bg:#E7F1E4; --warn:#B98A3E; --warn-bg:#FBF0DE;
  --shadow:0 10px 30px -14px rgba(51,46,61,.22);
  --sys:"Montserrat",-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,system-ui,"Helvetica Neue",Arial,sans-serif;
  --font-head:"Cormorant Garamond",Georgia,"Times New Roman",serif;
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font-family:var(--sys);touch-action:pan-x pan-y}
h1,h2,h3{margin:0;font-family:var(--font-head);font-weight:600;letter-spacing:-.01em}

.shell{max-width:1180px;margin:0 auto;padding:28px 20px 70px}
.top{display:flex;align-items:center;gap:10px;margin-bottom:4px}
.top .mark{width:28px;height:28px;border-radius:8px;background:var(--lav);color:#fff;flex-shrink:0;
  display:flex;align-items:center;justify-content:center;font-size:11px;font-weight:700}
.top .name{font-family:var(--font-head);font-weight:600;font-size:17px}
.top .logout{margin-left:auto;font-size:12px;color:var(--ink-soft);text-decoration:none}

.tabs{display:flex;gap:6px;background:var(--surface-2);padding:4px;border-radius:14px;margin-bottom:22px}
.tab{flex:1;text-align:center;padding:9px 10px;border-radius:11px;font-size:13px;font-weight:600;color:var(--ink-soft);cursor:pointer;user-select:none}
.tab.active{background:var(--lav);color:#fff;font-weight:700;box-shadow:var(--shadow)}

.card{background:var(--surface);border:1px solid var(--line);border-radius:18px;padding:22px;box-shadow:var(--shadow);margin-bottom:16px}
.card h2{font-size:15.5px;margin-bottom:3px}
.card .hint{font-size:12px;color:var(--ink-soft);margin-bottom:18px}
.field{margin-bottom:16px}
.field:last-of-type{margin-bottom:0}
.field label{display:block;font-size:11.5px;font-weight:600;color:var(--ink-soft);text-transform:uppercase;letter-spacing:.04em;margin-bottom:7px}
.field label .req{color:#c0564f;margin-left:3px}
.field input[type=text],.field input[type=number],.field select,.field textarea{
  width:100%;font-family:var(--sys);font-size:14px;color:var(--ink);background:var(--surface);
  border:1.3px solid var(--sage);border-radius:12px;padding:11px 13px}
.field textarea{resize:vertical;min-height:60px}
.chipgrid{display:flex;flex-wrap:wrap;gap:8px}
.tchip{font-size:12.5px;font-weight:500;color:var(--ink);background:var(--surface-2);border:1.5px solid var(--line);
  border-radius:999px;padding:7px 13px;cursor:pointer;user-select:none}
.tchip.on{background:var(--sage);border-color:var(--sage);color:#fff}
.tchip.lchk{display:inline-flex;align-items:center;gap:7px}
.tchip.lchk .lbox{width:15px;height:15px;border-radius:4px;border:1.5px solid var(--ink-soft);background:#fff;display:inline-flex;align-items:center;justify-content:center;flex-shrink:0}
.tchip.lchk.on .lbox{border-color:#fff}
.tchip.lchk.on .lbox::after{content:"";width:4px;height:8px;border:solid var(--sage);border-width:0 2px 2px 0;transform:rotate(45deg) translate(-1px,-1px)}
#langErr{display:none}
.dclear{font-size:11px;font-weight:500;color:var(--ink-soft);text-transform:none;letter-spacing:0;margin-left:8px;text-decoration:none}
.tchip.tmanage{display:inline-flex;align-items:center;gap:6px;cursor:default;padding:5px 6px 5px 13px}
.tchip .tact{border:none;background:#fff;border-radius:50%;width:22px;height:22px;font-size:11px;line-height:1;cursor:pointer;color:var(--ink-soft);display:inline-flex;align-items:center;justify-content:center}
.tchip .tact:hover{color:#B3415A}
.tchip.tmanage-toggle{background:transparent;border-style:dashed;color:var(--ink-soft)}
.toggle-row{display:flex;align-items:center;justify-content:space-between;background:var(--surface-2);border-radius:12px;padding:11px 13px}
.toggle-row .l{font-size:13px}
.sw{position:relative;width:40px;height:23px;border-radius:999px;background:var(--line);border:none;cursor:pointer;flex-shrink:0}
.sw::after{content:"";position:absolute;top:2px;left:2px;width:19px;height:19px;border-radius:50%;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.25);transition:.18s}
.sw.on{background:var(--sage)}
.sw.on::after{transform:translateX(17px)}
.filebox{border:1.5px dashed var(--line);border-radius:12px;padding:18px;text-align:center;font-size:12.5px;color:var(--ink-soft);cursor:pointer}
.filebox b{color:var(--lav-ink)}
.filebox.busy{cursor:default;border-style:solid;border-color:var(--lav)}
.filebox.ok{border-style:solid;border-color:var(--sage);color:var(--ink)}
.filebox.err{border-style:solid;border-color:#D9A3AE;color:#B3415A}
.filebox.err b{color:#B3415A}
.up-name{font-weight:600;color:var(--ink);word-break:break-all;margin-bottom:8px}
.up-bar{height:8px;border-radius:999px;background:var(--line);overflow:hidden;margin:0 auto 7px;max-width:360px}
.up-bar i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--sage),var(--lav));border-radius:999px;transition:width .25s ease}
.up-meta{font-size:12px;color:var(--ink-soft)}
.save{width:100%;border:none;background:var(--lav);color:#fff;border-radius:999px;padding:13px;font-weight:600;
  font-size:13.5px;cursor:pointer;margin-top:18px;transition:transform .1s}
.save:active{transform:scale(.98)}
.editlink{display:block;width:100%;text-align:center;background:none;border:none;color:var(--ink-soft);font-size:12.5px;font-weight:600;cursor:pointer;font-family:var(--sys)}
.err{font-size:12px;color:#c0564f;margin-top:6px;display:none}
.toast{position:fixed;left:50%;bottom:26px;transform:translateX(-50%) translateY(20px);background:var(--ink);color:#fff;
  font-size:13px;font-weight:500;padding:11px 20px;border-radius:999px;box-shadow:0 14px 30px -10px rgba(0,0,0,.4);
  opacity:0;pointer-events:none;transition:.25s}
.toast.show{opacity:1;transform:translateX(-50%) translateY(0)}
.note{font-size:11.5px;color:var(--ink-soft);background:var(--surface-2);border-radius:10px;padding:10px 13px;line-height:1.5;margin-top:4px}

.evlist{display:flex;flex-direction:column;gap:8px;margin-top:4px}
.em-h{font-size:13px;font-weight:700;color:var(--sage-ink);text-transform:uppercase;letter-spacing:.05em;margin:18px 0 10px}
#emCancel[hidden],.em-warn[hidden],#emFreeBox[hidden]{display:none}
.em-warn{font-size:12px;color:#B3415A;background:rgba(224,82,95,.08);border-radius:10px;padding:9px 12px;margin-bottom:10px}
.em-sys{border:1px solid var(--line);border-radius:14px;padding:14px;margin-bottom:10px;background:var(--surface-2)}
.em-sys-head{display:flex;align-items:center;justify-content:space-between;gap:10px;cursor:pointer}
.em-sys-ttl{font-size:14px;font-weight:700}
.em-sys-when{font-size:12px;color:var(--ink-soft);margin-top:3px;line-height:1.4}
.em-sys-tgl{font-size:12px;font-weight:600;color:var(--sage-ink);white-space:nowrap}
.em-sys-body{margin-top:12px}
.em-sys-body input,.em-sys-body textarea{width:100%;box-sizing:border-box;font-family:var(--sys);font-size:13.5px;color:var(--ink);background:var(--surface);border:1.3px solid var(--sage);border-radius:12px;padding:10px 12px;margin-bottom:8px}
.em-sys-body textarea{min-height:220px;resize:vertical;line-height:1.45}
.em-ph{font-size:11.5px;color:var(--ink-soft);margin-bottom:10px}
.em-btns{display:flex;gap:8px;flex-wrap:wrap}
.em-btns button,.em-test button{border:none;border-radius:999px;padding:9px 16px;font-family:var(--sys);font-size:12.5px;font-weight:600;cursor:pointer;background:var(--sage);color:#fff}
.em-btns button.ghost,.em-test button{background:var(--surface);color:var(--sage-ink);border:1.3px solid var(--sage)}
.em-dt{display:flex;gap:8px}
.em-dt input,.em-test input{flex:1;min-width:0;font-family:var(--sys);font-size:14px;color:var(--ink);background:var(--surface);border:1.3px solid var(--sage);border-radius:12px;padding:10px 12px;box-sizing:border-box}
.em-test{display:flex;gap:8px}
.em-test button{flex-shrink:0}
.evrow .em-st{font-size:10px;font-weight:700;padding:3px 8px;border-radius:999px;white-space:nowrap;flex-shrink:0}
.em-st.scheduled{background:rgba(170,157,184,.25);color:#6E4FA0}
.em-st.sent{background:rgba(106,153,147,.18);color:var(--sage-ink)}
.em-st.sending{background:rgba(212,169,76,.2);color:#8A6F55}
.em-st.failed{background:rgba(224,82,95,.12);color:#B3415A}
.em-now{border:1px solid var(--sage);background:var(--surface);color:var(--sage-ink);border-radius:999px;padding:4px 10px;font-size:11px;font-weight:600;cursor:pointer;flex-shrink:0}
.evrow{display:flex;align-items:center;gap:12px;background:var(--surface-2);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
.evrow.past{background:var(--ok-bg);border-color:var(--ok)}
.evrow.past .evday{background:var(--ok);border-color:var(--ok);color:#fff}
.evrow.past .evtag{background:var(--ok);color:#fff}
.evrow .evday{width:40px;height:44px;border-radius:10px;background:var(--surface);border:1px solid var(--line);
  display:flex;flex-direction:column;align-items:center;justify-content:center;line-height:1.3;font-size:13px;font-weight:700;color:var(--lav-ink);flex-shrink:0}
.evrow .evbody{flex:1;min-width:0}
.evrow .evttl{font-size:13px;font-weight:600}
.evrow .evmeta{font-size:11.5px;color:var(--ink-soft);margin-top:1px}
.evrow .evtag{font-size:10px;font-weight:600;padding:3px 8px;border-radius:999px;background:var(--surface);color:var(--sage-ink);white-space:nowrap;flex-shrink:0}
.evrow .evbtn{border:none;background:none;color:var(--ink-soft);font-size:15px;cursor:pointer;padding:4px 6px;flex-shrink:0}
.evrow .evbtn:hover{color:var(--ink)}
.hintdot{display:inline-flex;align-items:center;justify-content:center;width:15px;height:15px;border-radius:50%;
  background:var(--surface-2);color:var(--ink-soft);font-size:10px;font-weight:700;cursor:pointer;margin-right:6px;flex-shrink:0}
.hintdot.on{background:var(--lav);color:#fff}
.hintnote{display:none;margin-top:8px}
.hintnote.show{display:block}

.crm-wrap{color:var(--ink)}
.crm-top{display:flex;justify-content:space-between;align-items:center;margin-bottom:16px;gap:10px;flex-wrap:wrap}
.crm-top h1{font-size:19px;margin:0;font-weight:600}
.crm-stats{display:flex;gap:10px;margin-bottom:16px;flex-wrap:wrap}
.ga-empty{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:22px;color:var(--ink-soft);line-height:1.6}
.ga-live{display:inline-flex;align-items:center;gap:8px;font-size:13px;color:rgba(255,255,255,.88);margin:0 0 14px}
.ga-live b{color:#fff}
.ga-foot{font-size:12px;color:rgba(255,255,255,.8);margin-top:4px}
.ga-dot{width:9px;height:9px;border-radius:50%;background:#3FA36B;box-shadow:0 0 0 0 rgba(63,163,107,.6);animation:gaPulse 1.8s infinite}
@keyframes gaPulse{70%{box-shadow:0 0 0 8px rgba(63,163,107,0)}100%{box-shadow:0 0 0 0 rgba(63,163,107,0)}}
.ga-card{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:16px 18px;box-shadow:var(--shadow);margin-bottom:14px}
.ga-card h3{margin:0 0 12px;font-size:14px;font-weight:600}
.ga-chart{display:flex;align-items:flex-end;gap:2px;height:150px;padding-top:6px}
.ga-chart .b{flex:1;min-width:2px;background:linear-gradient(180deg,var(--lav),#C9BEDD);border-radius:4px 4px 0 0;position:relative}
.ga-chart .b:hover{filter:brightness(.9)}
.ga-axis{display:flex;justify-content:space-between;font-size:11px;color:var(--ink-soft);margin-top:6px}
.ga-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
@media(max-width:760px){.ga-grid{grid-template-columns:1fr}}
.ga-row{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:4px 10px;align-items:center;margin:0 0 9px;font-size:13px}
.ga-row .n{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.ga-row .c{font-weight:600}
.ga-row .bar{grid-column:1 / -1;height:6px;border-radius:6px;background:#EEE9F5;overflow:hidden}
.ga-row .bar i{display:block;height:100%;border-radius:6px;background:linear-gradient(90deg,#8E82A3,#D79F42)}
.ga-note{font-size:12px;color:var(--ink-soft);margin-top:4px}
.crm-stat{background:var(--surface);border:1px solid var(--line);border-radius:12px;padding:12px 18px;min-width:90px;box-shadow:var(--shadow)}
.crm-stat .l{font-size:11.5px;color:var(--ink-soft)}
.crm-stat .v{font-size:20px;font-weight:600;margin-top:2px}
.crm-stat .v.paid{color:var(--ok)}
.crm-stat .v.wait{color:var(--warn)}
.crm-toolbar{display:flex;gap:10px;align-items:center;margin-bottom:14px;flex-wrap:wrap}
.crm-search{flex:1;min-width:200px;position:relative}
.crm-search input{width:100%;font:inherit;font-size:13px;padding:9px 12px 9px 32px;border-radius:10px;border:1.3px solid var(--line);
  background:var(--surface);color:var(--ink)}
.crm-search::before{content:"";position:absolute;left:11px;top:50%;width:12px;height:12px;margin-top:-7px;border-radius:50%;
  border:1.6px solid var(--ink-soft);box-shadow:5px 5px 0 -3px var(--ink-soft);pointer-events:none}
.crm-chips{display:flex;gap:6px;flex-wrap:wrap}
.crm-chip{font-size:11.5px;font-weight:600;padding:7px 12px;border-radius:999px;border:1.3px solid var(--line);
  background:var(--surface);color:var(--ink-soft);cursor:pointer;white-space:nowrap;user-select:none}
.crm-chip.on{background:var(--lav);border-color:var(--lav);color:#fff}
.crm-add-btn{width:34px;height:34px;border-radius:50%;border:1.3px solid var(--lav);background:var(--surface);color:var(--lav-ink);
  font-size:19px;line-height:1;cursor:pointer;display:flex;align-items:center;justify-content:center;flex-shrink:0;box-shadow:var(--shadow)}
.crm-add-btn:hover{background:var(--lav);color:#fff}
.crm-modal-overlay{display:none;position:fixed;inset:0;background:rgba(51,46,61,.45);z-index:50;align-items:center;justify-content:center;padding:20px}
.crm-modal-overlay.open{display:flex}
.crm-modal{background:var(--surface);border-radius:16px;padding:18px;max-width:440px;width:100%;box-shadow:var(--shadow);max-height:90vh;overflow:auto}
.crm-modal-head{display:flex;justify-content:space-between;align-items:center;margin-bottom:12px}
.crm-modal-head h3{font-size:15px;margin:0;font-weight:650}
.crm-modal-x{border:none;background:none;color:var(--ink-soft);font-size:15px;cursor:pointer;padding:4px}
.crm-addbody{display:flex;flex-wrap:wrap;gap:10px;align-items:end}
.em-to-wrap{margin:-4px 0 10px 54px}
.em-text-box{margin-top:6px;border:1px solid var(--line);border-radius:10px;background:var(--surface);padding:12px 14px;font-size:13px;line-height:1.55;color:var(--ink)}
.em-text-subj{font-weight:600;margin-bottom:8px}
.em-text-body{white-space:pre-wrap;color:var(--ink-soft)}
.em-to-btn{border:none;background:none;color:var(--sage-ink);font-size:12px;font-weight:600;cursor:pointer;padding:2px 0;font-family:inherit}
.em-to-list{margin-top:6px;border:1px solid var(--line);border-radius:10px;background:var(--surface-2);max-height:260px;overflow:auto}
.em-to-row{display:grid;grid-template-columns:26px minmax(0,1fr) minmax(0,1.4fr) 64px;gap:8px;align-items:center;padding:6px 10px;font-size:12px;border-top:1px solid var(--line)}
.em-to-row:first-child{border-top:none}
.em-to-row .n{color:var(--ink-soft)}
.em-to-row .nm{font-weight:600;color:var(--ink);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.em-to-row .em{color:var(--ink-soft);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.em-to-row.fail .x{color:#B3415A;font-weight:600}
.club-up-btn{border:1.3px solid var(--lav);background:var(--surface);color:var(--lav-ink);border-radius:999px;padding:8px 14px;font-size:12.5px;font-weight:600;cursor:pointer;font-family:inherit}
.club-up-btn:hover{background:var(--lav);color:#fff}
.club-drop{border:1.5px dashed var(--line);border-radius:12px;padding:20px;text-align:center;font-size:12.5px;color:var(--ink-soft);cursor:pointer}
.club-drop b{color:var(--lav-ink)}
.club-map{display:grid;grid-template-columns:auto 1fr;gap:8px 10px;align-items:center;font-size:12.5px;margin:14px 0}
.club-map select{border:1.3px solid var(--sage);border-radius:8px;padding:6px 8px;font-size:12.5px;font-family:inherit}
.club-prev{font-size:11.5px;border-collapse:collapse;width:100%;margin-bottom:12px}
.club-prev td,.club-prev th{border-top:1px solid var(--line);padding:5px 6px;text-align:left;color:var(--ink-soft)}
.club-go{background:var(--lav);color:#fff;border:none;border-radius:8px;padding:9px 16px;font-size:13px;cursor:pointer;font-family:inherit}
.crm-addbody label{display:flex;flex-direction:column;gap:4px;font-size:11.5px;color:var(--ink-soft)}
.crm-addbody input,.crm-addbody select{border:1.3px solid var(--sage);background:var(--surface);border-radius:8px;padding:7px 9px;font-size:13px;font-family:inherit}
.crm-addbody button{background:var(--lav);color:#fff;border:none;border-radius:8px;padding:8px 15px;font-size:13px;cursor:pointer}
.crm-bottom-actions{display:flex;justify-content:flex-end;margin-top:16px}
.crm-bottom-actions a{font-size:12.5px;font-weight:600;text-decoration:none;color:var(--lav-ink);cursor:pointer}
/* фон админки – фирменный зелёный; всё, что лежит прямо на фоне, – белым */
body{background:linear-gradient(165deg,#7AA6A0 0%,#6A9993 45%,#5E8C86 100%) fixed;min-height:100vh}
.top .name,.top .logout{color:#fff}
.top .mark{background:#fff;color:var(--sage-ink)}
.tabs{background:rgba(255,255,255,.22)}
.tab{color:#fff}
.tab.active{background:#fff;color:var(--sage-ink)}
@media(max-width:1000px){.tabs{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:4px}.tab{padding:9px 4px;font-size:12.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}}
@media(max-width:420px){.tab{font-size:11.5px;padding:8px 2px;letter-spacing:-.01em}}
.crm-top h1{color:#fff}
.crm-bottom-actions a{color:#fff;text-decoration:underline;text-underline-offset:3px}
.crm-table{width:100%;border-collapse:collapse;background:var(--surface);border:1px solid var(--line);border-radius:14px;overflow:hidden;font-size:12.8px;box-shadow:var(--shadow)}
.crm-table th{text-align:left;padding:10px 12px;background:var(--surface-2);font-size:11.5px;font-weight:650;color:var(--ink-soft)}
.crm-table td{padding:10px 12px;border-top:1px solid var(--line);color:var(--ink-soft);vertical-align:middle}
.crm-table td.nm{color:var(--ink);font-weight:600}
.crm-table td.nm .em{display:block;font-weight:400;font-size:11.5px;color:var(--ink-soft);margin-top:1px}
.crm-badge{padding:3px 9px;border-radius:999px;font-size:11.5px;font-weight:600;white-space:nowrap}
.crm-badge.paid{background:var(--ok-bg);color:var(--ok)}
.crm-badge.wait{background:var(--warn-bg);color:var(--warn)}
.crm-free{width:17px;height:17px;accent-color:var(--sage);cursor:pointer}
.crm-news{width:17px;height:17px;accent-color:var(--lav);cursor:pointer}
.news-th{display:inline-flex;align-items:center;gap:6px;cursor:pointer}
.news-th input{width:15px;height:15px;accent-color:var(--lav);cursor:pointer;margin:0}
.em-free{margin-top:10px;border:1px solid var(--line);border-radius:12px;background:var(--surface-2);padding:10px 12px;max-height:260px;overflow:auto}
.em-free-head{display:flex;justify-content:space-between;align-items:center;font-size:12px;color:var(--ink-soft);margin-bottom:6px}
.em-free-head button{border:none;background:none;color:var(--sage-ink);font-weight:600;font-size:12px;cursor:pointer;padding:0}
.em-free label{display:flex;align-items:center;gap:9px;padding:6px 0;font-size:13px;cursor:pointer;border-bottom:1px dashed var(--line)}
.em-free label:last-child{border-bottom:none}
.em-free input{width:16px;height:16px;accent-color:var(--sage);flex-shrink:0}
.em-free .em-fe{color:var(--ink-soft);font-size:12px}
.crm-note,.crm-amt{border:1.3px solid var(--sage);background:var(--surface);border-radius:8px;padding:5px 7px;font-size:12px;font-family:inherit;width:100%;min-width:90px}
.crm-amt{min-width:60px;font-variant-numeric:tabular-nums}
.crm-confirm{background:var(--lav);color:#fff;border:none;border-radius:8px;padding:6px 10px;font-size:11.5px;cursor:pointer;white-space:nowrap}
.crm-del{background:none;color:#c0564f;border:1px solid var(--line);border-radius:8px;padding:6px 9px;font-size:11.5px;cursor:pointer}
.crm-mobile-wrap{overflow-x:auto;border-radius:14px}

.mevrow{display:flex;align-items:center;gap:12px;background:var(--surface-2);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
.mevrow .ph{width:40px;height:40px;border-radius:10px;flex-shrink:0}
.mevrow .b{flex:1;min-width:0}
.mevrow .b h4{font-size:13px;font-weight:600;margin:0}
.mevrow .b .dt{font-size:11.5px;color:var(--ink-soft);margin-top:1px}
.mevrow .evbtn{border:none;background:none;color:var(--ink-soft);font-size:15px;cursor:pointer;padding:4px 6px;flex-shrink:0}
.foldercard{background:var(--surface);border:1px solid var(--line);border-radius:18px;padding:16px 18px;margin-bottom:14px}
.foldercard .fhead{display:flex;align-items:center;gap:12px}
.foldercard .dot{width:42px;height:42px;border-radius:50%;flex-shrink:0;overflow:hidden;display:flex;align-items:center;justify-content:center;background:var(--surface-2)}
.foldercard .dot img{width:100%;height:100%;object-fit:cover}
.foldercard .fbody{flex:1;min-width:0}
.foldercard .fbody h3{font-size:16px;font-weight:600;margin:0}
.foldercard .fbody .topics{font-size:12px;color:var(--ink-soft);margin-top:2px}
.foldercard .fchev{width:16px;height:16px;flex-shrink:0;color:var(--ink-soft);transition:transform .15s}
.foldercard .fchev.open{transform:rotate(90deg)}
.foldercard .factions{display:flex;gap:2px;flex-shrink:0}
.foldercard .factions .evbtn{border:none;background:none;color:var(--ink-soft);font-size:15px;cursor:pointer;padding:4px 6px}
.foldercard .mlist{margin-top:12px;display:flex;flex-direction:column;gap:6px}

.mstep{border:1px solid var(--line);border-radius:14px;margin-bottom:10px;background:var(--surface)}
.mstep-head{display:flex;align-items:center;gap:10px;padding:13px 16px;cursor:pointer}
.mstep.open .mstep-head{background:var(--surface-2)}
.mstep-num{width:22px;height:22px;border-radius:50%;background:var(--sage);color:#fff;font-size:11px;font-weight:700;
  display:flex;align-items:center;justify-content:center;flex-shrink:0}
.mstep.done .mstep-num{background:var(--lav)}
.mstep-title{font-size:13.5px;font-weight:600;flex:1;min-width:0}
.mstep-val{font-size:11.5px;color:var(--ink-soft);max-width:38%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.mstep-chev{width:16px;height:16px;flex-shrink:0;color:var(--ink-soft);transition:transform .15s}
.mstep.open .mstep-chev{transform:rotate(90deg)}
.mstep-body{display:none;padding:4px 16px 16px}
.mstep.open .mstep-body{display:block}

.cchip{display:inline-flex;align-items:center;gap:7px;font-size:12.5px;font-weight:500;color:var(--ink);background:var(--surface-2);
  border:1.5px solid var(--line);border-radius:999px;padding:6px 13px 6px 8px;cursor:pointer;user-select:none}
.cchip.on{border-color:var(--ink)}
.cchip .cswatch{width:16px;height:16px;border-radius:50%;flex-shrink:0;border:1px solid rgba(0,0,0,.08)}

.nf-form{display:flex;flex-direction:column;gap:12px;margin-top:14px;padding:14px;background:var(--surface-2);border-radius:12px}
.nf-photo-row{display:flex;flex-direction:column;gap:5px;font-size:12px;color:var(--ink-soft)}
.nf-photo-row input[type=file]{font-size:12px;color:var(--ink-soft)}
.nf-color-acc{font-size:12.5px}
.nf-color-acc summary{cursor:pointer;color:var(--lav-ink);font-weight:600;padding:4px 0;list-style:none}
.nf-color-acc summary::-webkit-details-marker{display:none}
.nf-color-acc summary::before{content:"▸";display:inline-block;margin-right:5px;transition:transform .15s}
.nf-color-acc[open] summary::before{transform:rotate(90deg)}
.nf-swatches{display:flex;gap:10px;padding-top:8px;flex-wrap:wrap}
.nf-swatch{width:30px;height:30px;border-radius:50%;border:2px solid transparent;cursor:pointer;display:flex;align-items:center;justify-content:center;flex-shrink:0}
.nf-swatch.on{border-color:var(--ink)}
.nf-swatch.on::after{content:"✓";color:#fff;font-size:13px;font-weight:700;text-shadow:0 0 2px rgba(0,0,0,.5)}
.nf-create-btn{align-self:flex-start;border:none;background:var(--sage);color:#fff;border-radius:10px;padding:9px 18px;font-weight:600;font-size:13px;cursor:pointer}
.nf-form .addtheme{margin-top:0}
.addtheme{display:flex;gap:8px;margin-top:14px}
.addtheme input{flex:1;font-family:inherit;font-size:13.5px;color:var(--ink);background:var(--surface);
  border:1.3px solid var(--sage);border-radius:10px;padding:9px 12px}
.addtheme button{border:none;background:var(--sage);color:#fff;border-radius:10px;padding:0 16px;font-weight:600;font-size:13px;cursor:pointer}

.dpicker{position:relative}
.dpicker-btn{width:100%;text-align:left;font-family:inherit;font-size:14px;color:var(--ink-soft);
  background:var(--surface);border:1.3px solid var(--sage);border-radius:12px;padding:11px 13px;cursor:pointer}
.dpicker-btn.has-val{color:var(--ink);font-weight:500}
.dpicker-btn::after{content:"";display:inline-block;float:right;width:7px;height:7px;border-right:1.5px solid var(--ink-soft);
  border-bottom:1.5px solid var(--ink-soft);transform:rotate(45deg) translateY(-2px)}
.dpicker-pop{position:absolute;z-index:20;top:calc(100% + 6px);left:0;width:260px;background:var(--surface);
  border:1px solid var(--line);border-radius:14px;box-shadow:var(--shadow);padding:14px}
.dpicker-head{display:flex;align-items:center;justify-content:space-between;margin-bottom:10px}
.dpicker-label{font-size:13px;font-weight:600;text-transform:capitalize}
.dpicker-nav{border:none;background:var(--surface-2);color:var(--ink);width:26px;height:26px;border-radius:8px;
  font-size:14px;cursor:pointer;line-height:1}
.dpicker-wk{display:grid;grid-template-columns:repeat(7,1fr);gap:2px;margin-bottom:4px}
.dpicker-wk span{font-size:9.5px;text-align:center;color:var(--ink-soft);text-transform:uppercase}
.dpicker-grid{display:grid;grid-template-columns:repeat(7,1fr);gap:3px}
.dp-day{display:flex;align-items:center;justify-content:center;aspect-ratio:1;border-radius:8px;font-size:12.5px;
  cursor:pointer;color:var(--ink)}
.dp-day:empty{cursor:default}
.dp-day:not(:empty):hover{background:var(--surface-2)}
.dp-day.on{background:var(--lav);color:#fff;font-weight:600}
</style></head><body>

<div class="shell" id="shell">
  <div class="top">
    <div class="mark">SM</div>
    <div class="name">Serenity Moon · админка</div>
    <a href="/admin/logout" class="logout">выйти</a>
  </div>
  <div class="tabs">
    <div class="tab" data-tab="t-progress">Участницы</div>
    <div class="tab active" data-tab="t-content">Материалы</div>
    <div class="tab" data-tab="t-calendar">Календарь</div>
    <div class="tab" data-tab="t-events">Мероприятия</div>
    <div class="tab" data-tab="t-participants">CRM</div>
    <div class="tab" data-tab="t-club">CRM main</div>
    <div class="tab" data-tab="t-fullmoon">Full moon</div>
    <div class="tab" data-tab="t-analytics">Аналитика</div>
  </div>

  <div id="t-progress" style="display:none">
    <div class="crm-wrap">
      <div class="crm-toolbar">
        <div class="crm-chips" id="progFilterChips">
          <div class="crm-chip on" data-f="all">все</div>
          <div class="crm-chip" data-f="quiet">молчат 3+ дня</div>
        </div>
      </div>
      <div class="crm-mobile-wrap">
        <table class="crm-table">
          <thead><tr><th>#</th><th>Имя</th><th>Email</th><th>Телеграм</th><th>Привычек</th><th>% выполнения</th><th>💎</th><th>Мастермайнды</th><th>Была в кабинете</th><th style="text-align:center"><label class="news-th" title="отметить / снять всех в списке">News<input type="checkbox" id="newsAll"></label></th><th></th></tr></thead>
          <tbody id="progBody"></tbody>
        </table>
      </div>
      <div class="crm-bottom-actions">
        <a href="/admin/export-progress.csv" class="primary" target="_blank">скачать CSV</a>
      </div>
    </div>
  </div>

  <div id="t-content">
    <div class="card">
      <h2>Материалы</h2>
      <div id="materialsList"></div>
    </div>
    <div class="card">
      <div style="display:flex;align-items:center;justify-content:space-between;gap:10px">
        <h2 style="margin:0">Новый материал</h2>
        <button class="editlink" id="toggleMaterialForm" type="button" style="width:auto;white-space:nowrap">+ добавить</button>
      </div>
      <div id="materialFormBody" style="display:none;margin-top:14px">
      <div class="hint">видео, аудио или pdf – папку и тему можно выбрать из уже существующих или создать прямо здесь</div>

      <div class="mstep" data-mstep="folder" id="mstepFolder">
        <div class="mstep-head" data-mstephead="folder">
          <span class="mstep-num">1</span>
          <span class="mstep-title">Куда положить</span>
          <span class="mstep-val" id="mstepValFolder"></span>
          <svg class="mstep-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </div>
        <div class="mstep-body">
          <div class="field">
            <label>Папка <span class="req">*</span></label>
            <div class="chipgrid" id="folderPicker"></div>
            <div class="nf-form" id="newFolderForm" style="display:none">
              <div class="addtheme">
                <input type="text" id="nfName" placeholder="Название папки">
                <input type="text" id="nfDesc" placeholder="Описание (необязательно)">
              </div>
              <div class="nf-photo-row">
                <span>Фото папки (необязательно)</span>
                <input type="file" id="nfPhoto" accept="image/*">
              </div>
              <details class="nf-color-acc">
                <summary>цвет / градиент, если без фото</summary>
                <div class="nf-swatches" id="nfColorPicker"></div>
              </details>
              <button id="nfCreate" class="nf-create-btn">Создать</button>
            </div>
          </div>
        </div>
      </div>

      <div class="mstep" data-mstep="what" id="mstepWhat">
        <div class="mstep-head" data-mstephead="what">
          <span class="mstep-num">2</span>
          <span class="mstep-title">Что загружаешь</span>
          <span class="mstep-val" id="mstepValWhat"></span>
          <svg class="mstep-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </div>
        <div class="mstep-body">
          <div class="field">
            <label>Название <span class="req">*</span></label>
            <input type="text" id="mTitle" placeholder="Например: Видео-практика дыхания">
          </div>
          <div class="field">
            <label>Формат <span class="req">*</span></label>
            <div class="chipgrid" id="mFormatPicker"></div>
          </div>
          <div class="field">
            <label>Файл или ссылка</label>
            <input type="file" id="mFile" hidden>
            <div class="filebox" id="mFileBox">перетащи файл сюда или <b>выбери на компьютере</b><br>либо вставь ссылку ниже</div>
            <input type="text" id="mLink" placeholder="https://..." style="margin-top:8px">
          </div>
        </div>
      </div>

      <div class="mstep" data-mstep="when" id="mstepWhen">
        <div class="mstep-head" data-mstephead="when">
          <span class="mstep-num">3</span>
          <span class="mstep-title">Когда и как</span>
          <span class="mstep-val" id="mstepValWhen"></span>
          <svg class="mstep-chev" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        </div>
        <div class="mstep-body">
          <div class="field">
            <label>Дата открытия <a href="#" class="dclear" data-clear="mDay">× убрать</a></label>
            <div class="dpicker" id="mDayWrap"></div>
          </div>
          <div class="field">
            <label>Дата закрытия <a href="#" class="dclear" data-clear="mClose">× убрать</a></label>
            <div class="dpicker" id="mCloseWrap"></div>
            <div class="hint" style="margin:6px 0 0">без дат материал доступен всегда; после даты закрытия он остаётся в кабинете под замком</div>
          </div>
          <div class="field">
            <label>Язык материала <span class="req">*</span></label>
            <div class="chipgrid" id="mLangChips"><div class="tchip lchk" data-lang="en"><span class="lbox"></span>English</div><div class="tchip lchk" data-lang="ru"><span class="lbox"></span>Русский</div></div>
            <div class="hint" style="margin:6px 0 0">материал появится в кабинете на выбранном языке; можно отметить оба</div>
            <div class="err" id="langErr">отметь хотя бы один язык – English или Русский</div>
          </div>
          <div class="field">
            <label>Тема <span class="req">*</span></label>
            <div class="chipgrid" id="mThemes"></div>
            <div class="addtheme" id="newThemeForm" style="display:none">
              <input type="text" id="newThemeInput" placeholder="Новая тема, например: йога">
              <button id="addThemeBtn">Добавить</button>
            </div>
            <div class="err" id="themeErr">выбери хотя бы одну тему – без неё материал не найти по фильтру</div>
          </div>
          <div class="field" id="evtLinkField">
            <div class="toggle-row">
              <span class="l"><span class="hintdot" id="evtHintDot">?</span>Привязать к эфиру календаря</span>
              <button class="sw" id="evtLinkToggle"></button>
            </div>
            <div class="note hintnote" id="evtHintNote">Включай, если это запись прошедшего онлайн-эфира (Zoom), а не изначально записанное видео/аудио</div>
            <div id="evtPickWrap" style="display:none;margin-top:10px">
              <select id="evtPick">
                <option>День 3 – Мастермайнд #1</option>
                <option>День 10 – Онлайн-практика дыхания</option>
                <option>День 15 – Мастермайнд #2</option>
              </select>
              <div class="note" style="margin-top:8px">после сохранения статус этого эфира в календаре сам сменится на «запись доступна»</div>
            </div>
          </div>
        </div>
      </div>

      <button class="save" id="saveMaterial">Сохранить материал</button>
      <button class="editlink" id="cancelEditMaterial" type="button" hidden style="margin-top:8px">Отменить редактирование</button>
      </div>
    </div>
  </div>

  <div id="t-calendar" style="display:none">
    <div class="card">
      <h2>Дата начала марафона</h2>
      <div class="hint">день 1 отсчитывается от этой даты; меняй только до запуска или по согласованию</div>
      <div class="field">
        <label>Дата начала</label>
        <input type="date" id="marathonStartInput">
      </div>
      <button id="marathonStartSave">Сохранить дату</button>
      <div class="hint" id="marathonStartStatus"></div>
    </div>
    <div class="card">
      <h2>Текущие эфиры марафона</h2>
      <div class="evlist" id="evList"></div>
    </div>
    <div class="card">
      <h2>Добавить эфир</h2>
      <div class="hint">появится в списке выше и напоминанием в день эфира</div>
      <div class="field">
        <label>Дата <span class="req">*</span></label>
        <div class="dpicker" id="eDayWrap"></div>
      </div>
      <div class="field">
        <label>Название <span class="req">*</span></label>
        <input type="text" id="eTitle" placeholder="Например: Мастермайнд #3">
      </div>
      <div class="field">
        <label>Тип</label>
        <div class="chipgrid" id="typePicker"></div>
        <div class="addtheme" id="newTypeForm" style="display:none">
          <input type="text" id="ntName" placeholder="Новый тип, например: Прямой эфир">
          <button id="ntCreate">Добавить</button>
        </div>
      </div>
      <div class="field">
        <label>Время</label>
        <input type="text" id="eTime" placeholder="19:00 (Нью-Йорк)">
      </div>
      <div class="field">
        <label>Ссылка на Zoom</label>
        <input type="text" id="eLink" placeholder="https://zoom.us/...">
      </div>
      <div class="field">
        <label>Ссылка на запись</label>
        <input type="text" id="eRecord" placeholder="добавь после эфира – https://...">
      </div>
      <div class="field">
        <label>Пароль к записи</label>
        <input type="text" id="eRecordPass" placeholder="если запись с паролем – участницы смогут его скопировать" autocomplete="off">
      </div>
      <button class="save" id="saveEvent">Добавить в календарь</button>
      <button class="editlink" id="cancelEditEvent" type="button" hidden style="margin-top:8px">Отменить редактирование</button>
    </div>

    <div id="emWrap">
    <div class="card" id="emailsCard">
      <h2>Письма участницам</h2>
      <div class="hint" id="emHint">письма уходят участницам из CRM с почты платформы; время – по Нью-Йорку</div>
      <div class="em-warn" id="emMailWarn" hidden>почта платформы не настроена (нет RESEND_API_KEY / MAIL_FROM) – письма не будут отправляться</div>
      <h3 class="em-h" id="emSysH">Автоматические письма</h3>
      <div id="emSystem"></div>
      <h3 class="em-h">Запланированные письма</h3>
      <div class="evlist" id="emSchedList"></div>
    </div>

    <div class="card">
      <h2 id="emFormTitle">Новое письмо</h2>
      <div class="hint">в тексте можно писать {имя} – подставится имя участницы, {ссылка} – ссылка на Telegram-канал</div>
      <div class="field">
        <label>Кому</label>
        <div class="chipgrid" id="emAudChips"></div>
        <div class="em-free" id="emFreeBox" hidden></div>
      </div>
      <div class="field">
        <label>Дата и время отправки <span class="req">*</span></label>
        <div class="em-dt"><input type="date" id="emDate"><input type="time" id="emTime" value="09:00"></div>
      </div>
      <div class="field">
        <label>Тема <span class="req">*</span></label>
        <input type="text" id="emSubject" placeholder="Например: Serenity Moon – доступ к платформе открыт">
      </div>
      <div class="field">
        <label>Текст письма <span class="req">*</span></label>
        <textarea id="emBody" rows="10" placeholder="Привет, {имя}!"></textarea>
      </div>
      <div class="field">
        <label>Тест на почту</label>
        <div class="em-test"><input type="text" id="emTestTo" placeholder="email для теста"><button type="button" id="emTestBtn">Отправить тест</button></div>
      </div>
      <button class="save" id="emSave">Запланировать письмо</button>
      <button class="editlink" id="emCancel" type="button" hidden style="margin-top:8px">Отменить редактирование</button>
    </div>
    </div>
  </div>

  <div id="t-events" style="display:none">
    <div class="card">
      <h2>Мероприятия Милы</h2>
      <div class="evlist" id="mevList"></div>
    </div>
    <div class="card">
      <h2>Добавить мероприятие</h2>
      <div class="field">
        <label>Название <span class="req">*</span></label>
        <input type="text" id="mevTitle" placeholder="Например: Ретрит выходного дня">
      </div>
      <div class="field">
        <label>Фото мероприятия</label>
        <input type="file" id="mevPhoto" accept="image/*">
      </div>
      <div class="field">
        <label>Дата <span class="req">*</span></label>
        <input type="text" id="mevDate" placeholder="25 октября">
      </div>
      <div class="field">
        <label>Место</label>
        <input type="text" id="mevPlace" placeholder="Дома у Милы (или «онлайн»)">
      </div>
      <div class="field">
        <label>Описание</label>
        <textarea id="mevDesc" rows="3" placeholder="Коротко, о чём мероприятие"></textarea>
      </div>
      <div class="field">
        <label>Ссылка «узнать больше»</label>
        <input type="text" id="mevLink" placeholder="https://...">
      </div>
      <div class="field">
        <label>Цвет плашки</label>
        <div class="chipgrid" id="mevColorPicker"></div>
      </div>
      <button class="save" id="saveEventMila">Добавить мероприятие</button>
      <button class="editlink" id="cancelEditMev" type="button" hidden style="margin-top:8px">Отменить редактирование</button>
    </div>
  </div>

  <div id="t-participants" style="display:none">
    <div class="crm-wrap">
      <div class="crm-top">
        <h1>Заявки марафона</h1>
        <button class="crm-add-btn" id="crmAddOpen" title="добавить вручную">+</button>
      </div>
      <div class="crm-stats">
        <div class="crm-stat"><div class="l">всего</div><div class="v" id="crmTotal">0</div></div>
        <div class="crm-stat"><div class="l">оплачено</div><div class="v paid" id="crmPaid">0</div></div>
        <div class="crm-stat"><div class="l">ждут</div><div class="v wait" id="crmWait">0</div></div>
      </div>
      <div class="crm-toolbar">
        <div class="crm-search"><input type="text" id="crmSearch" placeholder="имя, почта, телефон, телеграм…"></div>
        <div class="crm-chips" id="crmStatusChips">
          <div class="crm-chip on" data-status="all">все</div>
          <div class="crm-chip" data-status="оплачено">оплачено</div>
          <div class="crm-chip" data-status="ждёт">ждут</div>
        </div>
        <div class="crm-chips" id="crmMethodChips">
          <div class="crm-chip on" data-method="all">все способы</div>
          <div class="crm-chip" data-method="venmo">venmo</div>
          <div class="crm-chip" data-method="zelle">zelle</div>
          <div class="crm-chip" data-method="stripe">stripe</div>
        </div>
      </div>
      <div class="crm-mobile-wrap">
        <table class="crm-table">
          <thead><tr><th>#</th><th>Имя</th><th>Телефон</th><th>Телеграм</th><th>Способ</th><th>Сумма</th><th>Статус</th><th>Free</th><th style="text-align:center"><label class="news-th" title="отметить / снять всех в списке">Emails<input type="checkbox" id="crmEmailsAll"></label></th><th>Дата</th><th>Заметка</th><th></th></tr></thead>
          <tbody id="crmBody"></tbody>
        </table>
      </div>
      <div class="crm-bottom-actions">
        <a href="/admin/export.csv" class="primary" target="_blank">скачать CSV</a>
      </div>
    </div>
  </div>

  <div id="t-club" style="display:none">
    <div class="crm-wrap">
      <div class="crm-top"><h1>Заявки с сайта клуба</h1>
        <div style="display:flex;gap:8px;align-items:center">
          <button class="club-up-btn" id="clubImportOpen" type="button">⬆ загрузить таблицу</button>
          <button class="crm-add-btn" id="clubAddOpen" title="добавить человека">+</button>
        </div>
      </div>
      <div class="crm-stats">
        <div class="crm-stat"><div class="l">всего</div><div class="v" id="clubTotal">0</div></div>
        <div class="crm-stat"><div class="l">новые</div><div class="v wait" id="clubNew">0</div></div>
        <div class="crm-stat"><div class="l">news1</div><div class="v paid" id="clubDone">0</div></div>
      </div>
      <div class="crm-toolbar">
        <div class="crm-search"><input type="text" id="clubSearch" placeholder="имя, почта, телефон…"></div>
        <div class="crm-chips" id="clubProgChips"></div>
      </div>
      <div class="crm-mobile-wrap">
        <table class="crm-table">
          <thead><tr><th>#</th><th>Имя</th><th>Телефон</th><th>Программа</th><th>Вопрос</th><th>Дата</th><th>Заметка</th><th style="text-align:center">news1</th><th></th></tr></thead>
          <tbody id="clubBody"></tbody>
        </table>
      </div>
      <div class="crm-bottom-actions">
        <a href="/admin/export-club.csv" class="primary" target="_blank">скачать CSV</a>
      </div>
    </div>
  </div>

  <div id="t-fullmoon" style="display:none">
    <div class="crm-wrap">
      <div class="crm-top"><h1>Full moon</h1></div>
      <div class="crm-stats">
        <div class="crm-stat"><div class="l">всего</div><div class="v" id="fmTotal">0</div></div>
        <div class="crm-stat"><div class="l">картой</div><div class="v" id="fmCard">0</div></div>
        <div class="crm-stat"><div class="l">Venmo / Zelle</div><div class="v wait" id="fmVZ">0</div></div>
      </div>
      <div class="crm-toolbar">
        <div class="crm-search"><input type="text" id="fmSearch" placeholder="имя, почта, телефон…"></div>
        <div class="crm-chips" id="fmProgChips"></div>
      </div>
      <div class="crm-mobile-wrap">
        <table class="crm-table">
          <thead><tr><th>#</th><th>Имя</th><th>Телефон</th><th>Оплата</th><th>Telegram</th><th>Вопрос</th><th style="text-align:center">FMnews</th><th>Дата</th><th>Заметка</th><th></th></tr></thead>
          <tbody id="fmBody"></tbody>
        </table>
      </div>
      <div class="crm-bottom-actions">
        <a href="/admin/export-fullmoon.csv" class="primary" target="_blank">скачать CSV</a>
      </div>
    </div>
    <div id="fmEmailsSlot" style="margin-top:22px"></div>
  </div>

  <div id="t-analytics" style="display:none">
    <div class="crm-wrap">
      <div class="crm-top" style="display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap">
        <h1>Аналитика</h1>
        <div class="crm-chips" id="gaDays">
          <div class="crm-chip" data-gd="7">7 дней</div><div class="crm-chip on" data-gd="30">30 дней</div><div class="crm-chip" data-gd="90">90 дней</div>
        </div>
      </div>
      <div id="gaBody"><div class="ga-empty">загрузка…</div></div>
    </div>
  </div>
</div>

<div class="crm-modal-overlay" id="crmAddOverlay">
  <div class="crm-modal">
    <div class="crm-modal-head"><h3>Добавить вручную</h3><button class="crm-modal-x" id="crmAddClose" type="button">✕</button></div>
    <div class="crm-addbody">
      <label>Имя<input type="text" id="caName"></label>
      <label>Email <span style="color:#B3415A">*</span><input type="text" id="caEmail"></label>
      <label>Телефон<input type="text" id="caPhone"></label>
      <label>Телеграм<input type="text" id="caTg" placeholder="@username"></label>
      <label>Способ<select id="caMethod"><option value="venmo">venmo</option><option value="zelle">zelle</option><option value="stripe">stripe</option></select></label>
      <label>Статус<select id="caStatus"><option value="ждёт">ждёт</option><option value="оплачено">оплачено</option></select></label>
      <label>Сумма<input type="text" id="caAmount" placeholder="33" style="width:70px"></label>
      <label>Заметка<input type="text" id="caNote"></label>
      <button id="caAdd">Добавить</button>
    </div>
  </div>
</div>

<div class="crm-modal-overlay" id="clubAddOverlay">
  <div class="crm-modal">
    <div class="crm-modal-head"><h3>Добавить человека в CRM main</h3><button class="crm-modal-x" data-close="clubAddOverlay" type="button">✕</button></div>
    <div class="crm-addbody">
      <label>Имя<input type="text" id="clName"></label>
      <label>Email<input type="text" id="clEmail"></label>
      <label>Телефон<input type="text" id="clPhone"></label>
      <label>Программа<input type="text" id="clProgram" list="clProgList"></label>
      <datalist id="clProgList"></datalist>
      <label style="flex-basis:100%">Вопрос / комментарий<input type="text" id="clMsg"></label>
      <label style="flex-basis:100%">Заметка<input type="text" id="clNote"></label>
      <button id="clAdd" type="button">Добавить</button>
    </div>
  </div>
</div>

<div class="crm-modal-overlay" id="clubImportOverlay">
  <div class="crm-modal" style="max-width:640px">
    <div class="crm-modal-head"><h3>Загрузить таблицу в CRM main</h3><button class="crm-modal-x" data-close="clubImportOverlay" type="button">✕</button></div>
    <input type="file" id="clubFile" accept=".xlsx,.xls,.csv,.numbers" hidden>
    <div class="club-drop" id="clubDrop">перетащи файл сюда или <b>выбери на компьютере</b><br>Excel (.xlsx, .xls) или CSV · первая строка – названия колонок</div>
    <div id="clubImportStep" hidden>
      <div class="club-map" id="clubMap"></div>
      <div style="overflow:auto"><table class="club-prev" id="clubPrev"></table></div>
      <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap">
        <span id="clubImportInfo" style="font-size:12.5px;color:var(--ink-soft)"></span>
        <button class="club-go" id="clubImportGo" type="button">Загрузить</button>
      </div>
    </div>
  </div>
</div>

<div class="toast" id="toast">Сохранено ✓</div>

<script>
/* ---------- блокировка зума на десктопе (моб. зум убран через viewport) ---------- */
document.addEventListener("wheel", e=>{ if(e.ctrlKey) e.preventDefault(); }, {passive:false});
document.addEventListener("keydown", e=>{
  if((e.ctrlKey||e.metaKey) && ["+","-","=","0"].includes(e.key)) e.preventDefault();
});

/* ---------- письма участницам ---------- */
let EMAILS = {system:[], scheduled:[], counts:{}, audiences:{}, test_to:""};
const EM_PICK = {
  news1: "в CRM main пока никто не отмечен галочкой news1 – поставь её в колонке news1",  // аудитории, где можно выбрать конкретных получательниц
  free: "в CRM пока никто не отмечен как Free – поставь галочку в колонке Free",
  news: "в «Участницах» пока никто не отмечен галочкой News – поставь её в колонке News",
  emails: "в CRM пока никто не отмечен галочкой Emails – поставь её в колонке Emails",
  fm_news: "в Full moon пока никто не отмечен галочкой FMnews – поставь её в колонке FMnews",
  fm_all: "пока нет заявок на круг в полнолуние",
  fm_crm: "в CRM main пока никто не отмечен галочкой news1 – поставь её в колонке news1",
  fm_emails: "в CRM пока никто не отмечен галочкой Emails – поставь её в колонке Emails"
};
/* блок писем один – показываем его в «Календаре» (письма марафона) или в «Full moon» (письма круга) */
const FM_AUD = ["fm_news","fm_all","fm_crm","fm_emails"];
let EM_MODE = "main";
function emAudOk(k){ return (EM_MODE==="fm") === FM_AUD.includes(k); }
function emMount(mode){
  const wrap = document.getElementById("emWrap");
  const slot = mode==="fm" ? document.getElementById("fmEmailsSlot") : document.getElementById("t-calendar");
  if(wrap.parentNode !== slot) slot.appendChild(wrap);
  if(EM_MODE !== mode){ EM_MODE = mode; emEditingId = null; emResetForm(); }
  document.getElementById("emSysH").hidden = mode==="fm";
  document.getElementById("emSystem").hidden = mode==="fm";
  document.getElementById("emHint").textContent = mode==="fm"
    ? "письма участницам круга в полнолуние с почты платформы; время – по Нью-Йорку"
    : "письма уходят участницам из CRM с почты платформы; время – по Нью-Йорку";
}
let emAudience = "paid", emEditingId = null, emRecipients = null;
const EM_MON = ["янв","фев","мар","апр","мая","июн","июл","авг","сен","окт","ноя","дек"];
function emEsc(x){ return String(x==null?"":x).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;"); }
async function loadEmails(){
  try{ EMAILS = await apiFetch("/api/admin/emails"); }catch(e){ return; }
  // новое письмо – берём галочки такими, какие они сейчас в CRM / «Участницах»
  if(!emEditingId && EM_PICK[emAudience]) emRecipients = emPickList().map(x=>x.email);
  document.getElementById("emMailWarn").hidden = !!EMAILS.mail_ready;
  const tt = document.getElementById("emTestTo");
  if(!tt.value) tt.value = EMAILS.test_to || "";
  renderEmails();
}
function renderEmAud(){
  if(!emAudOk(emAudience)) emAudience = EM_MODE==="fm" ? "fm_news" : "paid";
  document.getElementById("emAudChips").innerHTML = Object.entries(EMAILS.audiences||{}).filter(([k])=>emAudOk(k)).map(([k,l])=>
    `<div class="tchip${k===emAudience?' on':''}" data-aud="${k}">${l} · ${(EMAILS.counts||{})[k]||0}</div>`).join("");
  document.querySelectorAll("#emAudChips [data-aud]").forEach(c=>c.addEventListener("click", ()=>{
    if(emAudience !== c.dataset.aud){
      emAudience = c.dataset.aud;
      emRecipients = EM_PICK[emAudience] ? emPickList().map(x=>x.email) : null;
    }
    renderEmAud();
  }));
  renderEmFree();
}
function emPickList(){
  const list = (((EMAILS.pick_lists||{})[emAudience]) || (emAudience==="free" ? (EMAILS.free_list||[]) : [])).slice();
  // при правке уже запланированного письма показываем и тех, у кого галочку потом сняли
  if(emEditingId && emRecipients){
    const have = new Set(list.map(x=>x.email.toLowerCase()));
    emRecipients.forEach(e=>{ if(!have.has(e.toLowerCase())) list.push({name:"", email:e}); });
  }
  return list;
}
function renderEmFree(){
  const box = document.getElementById("emFreeBox");
  box.hidden = !EM_PICK[emAudience];
  if(box.hidden) return;
  const list = emPickList();
  if(emRecipients === null) emRecipients = list.map(x=>x.email);
  if(!list.length){ box.innerHTML = `<div class="em-fe">${EM_PICK[emAudience]}</div>`; return; }
  const sel = new Set((emRecipients||[]).map(e=>e.toLowerCase()));
  box.innerHTML = `<div class="em-free-head"><span>выбрано ${list.filter(x=>sel.has(x.email.toLowerCase())).length} из ${list.length}</span><span><button type="button" id="emFreeAll">выбрать всех</button> · <button type="button" id="emFreeNone">снять всех</button></span></div>`
    + list.map(x=>`<label><input type="checkbox" data-fe="${emEsc(x.email)}" ${sel.has(x.email.toLowerCase())?'checked':''}><span>${emEsc(x.name||"–")} <span class="em-fe">${emEsc(x.email)}</span></span></label>`).join("");
  box.querySelectorAll("[data-fe]").forEach(cb=>cb.addEventListener("change", ()=>{
    emRecipients = [...box.querySelectorAll("[data-fe]")].filter(c=>c.checked).map(c=>c.dataset.fe); renderEmFree();
  }));
  document.getElementById("emFreeAll").addEventListener("click", ()=>{ emRecipients = list.map(x=>x.email); renderEmFree(); });
  document.getElementById("emFreeNone").addEventListener("click", ()=>{ emRecipients = []; renderEmFree(); });
}
function renderEmails(){
  const sys = document.getElementById("emSystem");
  sys.innerHTML = (EMAILS.system||[]).map(e=>`<div class="em-sys" data-key="${e.key}">
      <div class="em-sys-head"><div><div class="em-sys-ttl">${emEsc(e.title)}</div><div class="em-sys-when">Когда: ${emEsc(e.when)}</div></div><span class="em-sys-tgl">изменить ▾</span></div>
      <div class="em-sys-body" hidden>
        <input type="text" class="em-sys-subj">
        <textarea class="em-sys-text"></textarea>
        <div class="em-ph">можно использовать: ${emEsc(e.placeholders)}</div>
        <div class="em-btns"><button type="button" class="em-sys-save">Сохранить</button><button type="button" class="ghost em-sys-test">Отправить тест</button></div>
      </div></div>`).join("");
  sys.querySelectorAll(".em-sys").forEach(box=>{
    const e = EMAILS.system.find(x=>x.key===box.dataset.key);
    box.querySelector(".em-sys-subj").value = e.subject;
    box.querySelector(".em-sys-text").value = e.body;
    box.querySelector(".em-sys-head").addEventListener("click", ()=>{
      const b = box.querySelector(".em-sys-body"); b.hidden = !b.hidden;
      box.querySelector(".em-sys-tgl").textContent = b.hidden ? "изменить ▾" : "свернуть ▴";
    });
    box.querySelector(".em-sys-save").addEventListener("click", async ()=>{
      const subject = box.querySelector(".em-sys-subj").value.trim(), body = box.querySelector(".em-sys-text").value.trim();
      if(!subject || !body){ showToast("тема и текст не могут быть пустыми"); return; }
      try{ await apiFetch("/api/admin/emails/system/"+e.key, {method:"PUT", body: JSON.stringify({subject, body})}); e.subject=subject; e.body=body; showToast("Письмо сохранено ✓"); }catch(_){}
    });
    box.querySelector(".em-sys-test").addEventListener("click", ()=>emSendTest(box.querySelector(".em-sys-subj").value, box.querySelector(".em-sys-text").value));
  });
  const list = document.getElementById("emSchedList");
  const rows = (EMAILS.scheduled||[]).filter(m=>emAudOk(m.audience));
  list.innerHTML = rows.length ? rows.map(m=>{
    const [d,t] = m.send_local.split("T"); const [y,mo,dd] = d.split("-").map(Number);
    const st = m.status==="sent" ? `отправлено ${m.sent_count} из ${m.total_count}` : m.status==="sending" ? "отправляется…" : m.status==="failed" ? "ошибка" : "запланировано";
    const aud = ((EMAILS.audiences||{})[m.audience] || m.audience) + (EM_PICK[m.audience] && m.recipients ? ` (${m.recipients.length})` : "");
    return `<div class="evrow${m.status==='sent'?' past':''}">
      <div class="evday">${dd}<span style="font-size:9.5px;font-weight:600">${EM_MON[mo-1]}</span></div>
      <div class="evbody"><div class="evttl">${emEsc(m.subject)}</div><div class="evmeta">${t} · ${emEsc(aud)}${m.failed_count?` · не ушло: ${m.failed_count}`:''}</div></div>
      <span class="em-st ${m.status}">${st}</span>
      ${m.status==='scheduled'?`<button class="em-now" data-emnow="${m.id}" type="button">отправить сейчас</button><button class="evbtn" data-emedit="${m.id}" title="изменить">✎</button>`:''}
      ${m.status!=='sending'?`<button class="evbtn" data-emdel="${m.id}" title="удалить">✕</button>`:''}
    </div>${(m.status==='sent' || m.status==='failed' || (m.sent_to && m.sent_to.length)) ? `<div class="em-to-wrap">
      <button class="em-to-btn" data-emtext="${m.id}" type="button">текст письма ▾</button>
      ${(m.sent_to && m.sent_to.length) ? `<button class="em-to-btn" data-emto="${m.id}" type="button" style="margin-left:16px">кому отправлено (${m.sent_to.length}) ▾</button>` : ''}
      <div class="em-text-box" id="emText${m.id}" hidden><div class="em-text-subj">Тема: ${emEsc(m.subject)}</div><div class="em-text-body">${emEsc(m.body||"")}</div></div>
      ${(m.sent_to && m.sent_to.length) ? `<div class="em-to-list" id="emTo${m.id}" hidden>${m.sent_to.map((p,i)=>`<div class="em-to-row${p.ok?'':' fail'}"><span class="n">${i+1}</span><span class="nm">${emEsc(p.name||"–")}</span><span class="em">${emEsc(p.email)}</span>${p.ok?'':'<span class="x">не ушло</span>'}</div>`).join("")}</div>` : ''}
    </div>` : ''}`; }).join("") : `<div class="note">пока нет запланированных писем – добавь первое ниже</div>`;
  list.querySelectorAll("[data-emedit]").forEach(b=>b.addEventListener("click", ()=>emStartEdit(+b.dataset.emedit)));
  list.querySelectorAll("[data-emtext]").forEach(b=>b.addEventListener("click", ()=>{
    const box = document.getElementById("emText"+b.dataset.emtext); box.hidden = !box.hidden;
    b.textContent = b.textContent.replace(/[▾▴]/, box.hidden ? "▾" : "▴");
  }));
  list.querySelectorAll("[data-emto]").forEach(b=>b.addEventListener("click", ()=>{
    const box = document.getElementById("emTo"+b.dataset.emto); box.hidden = !box.hidden;
    b.textContent = b.textContent.replace(/[▾▴]/, box.hidden ? "▾" : "▴");
  }));
  list.querySelectorAll("[data-emdel]").forEach(b=>b.addEventListener("click", async ()=>{
    if(!(await askConfirm("Удалить это письмо?"))) return;
    try{ await apiFetch("/api/admin/emails/scheduled/"+b.dataset.emdel, {method:"DELETE"}); if(emEditingId===+b.dataset.emdel) emResetForm(); await loadEmails(); showToast("Письмо удалено"); }catch(_){}
  }));
  list.querySelectorAll("[data-emnow]").forEach(b=>b.addEventListener("click", async ()=>{
    const m = rows.find(x=>x.id===+b.dataset.emnow);
    const n = EM_PICK[m.audience] && m.recipients ? m.recipients.length : ((EMAILS.counts||{})[m.audience]||0);
    if(!(await askConfirm(`Отправить письмо «${m.subject}» сейчас? Получательниц: ${n}`))) return;
    try{ await apiFetch("/api/admin/emails/scheduled/"+m.id+"/send", {method:"POST"}); showToast("Отправка началась"); setTimeout(loadEmails, 2500); }catch(_){}
  }));
  renderEmAud();
}
async function emSendTest(subject, body){
  const to = document.getElementById("emTestTo").value.trim();
  if(!to || to.indexOf("@")<0){ showToast("укажи email для теста в форме «Новое письмо»"); document.getElementById("emTestTo").focus(); return; }
  if(!subject.trim() || !body.trim()){ showToast("нужны тема и текст"); return; }
  try{
    const r = await apiFetch("/api/admin/emails/test", {method:"POST", body: JSON.stringify({to, subject, body})});
    showToast(r.ok ? "Тест отправлен на "+to : "не отправилось: "+(r.error||""));
  }catch(_){}
}
function emResetForm(){
  emEditingId = null; emAudience = EM_MODE==="fm" ? "fm_news" : "paid"; emRecipients = null;
  document.getElementById("emSubject").value = ""; document.getElementById("emBody").value = "";
  document.getElementById("emDate").value = ""; document.getElementById("emTime").value = "09:00";
  document.getElementById("emFormTitle").textContent = "Новое письмо";
  document.getElementById("emSave").textContent = "Запланировать письмо";
  document.getElementById("emCancel").hidden = true;
  renderEmAud();
}
function emStartEdit(id){
  const m = (EMAILS.scheduled||[]).find(x=>x.id===id); if(!m) return;
  emEditingId = id; emAudience = m.audience; emRecipients = m.recipients ? m.recipients.slice() : null;
  const [d,t] = m.send_local.split("T");
  document.getElementById("emSubject").value = m.subject; document.getElementById("emBody").value = m.body;
  document.getElementById("emDate").value = d; document.getElementById("emTime").value = t;
  document.getElementById("emFormTitle").textContent = "Изменить письмо";
  document.getElementById("emSave").textContent = "Сохранить изменения";
  document.getElementById("emCancel").hidden = false;
  renderEmAud();
  document.getElementById("emFormTitle").scrollIntoView({block:"start", behavior:"smooth"});
}
document.getElementById("emCancel").addEventListener("click", emResetForm);
document.getElementById("emTestBtn").addEventListener("click", ()=>emSendTest(document.getElementById("emSubject").value, document.getElementById("emBody").value));
document.getElementById("emSave").addEventListener("click", async ()=>{
  const subject = document.getElementById("emSubject").value.trim(), body = document.getElementById("emBody").value.trim();
  const d = document.getElementById("emDate").value, t = document.getElementById("emTime").value || "09:00";
  if(!d){ showToast("выбери дату отправки"); return; }
  if(!subject){ showToast("напиши тему письма"); return; }
  if(!body){ showToast("напиши текст письма"); return; }
  if(EM_PICK[emAudience] && !(emRecipients||[]).length){ showToast("отметь, кому отправить письмо"); return; }
  const payload = JSON.stringify({subject, body, audience: emAudience, send_local: d+"T"+t, recipients: EM_PICK[emAudience] ? emRecipients : null});
  try{
    if(emEditingId) await apiFetch("/api/admin/emails/scheduled/"+emEditingId, {method:"PUT", body: payload});
    else await apiFetch("/api/admin/emails/scheduled", {method:"POST", body: payload});
    showToast(emEditingId ? "Письмо обновлено ✓" : "Письмо запланировано ✓");
    emResetForm(); await loadEmails();
  }catch(_){}
});

const TABS = ["t-progress","t-content","t-calendar","t-events","t-participants","t-club","t-fullmoon","t-analytics"];
document.querySelectorAll(".tab").forEach(t=>{
  t.addEventListener("click", ()=>{
    document.querySelectorAll(".tab").forEach(x=>x.classList.remove("active"));
    t.classList.add("active");
    TABS.forEach(id=>{ document.getElementById(id).style.display = (id===t.dataset.tab) ? "" : "none"; });
    document.getElementById("shell").classList.toggle("wide", t.dataset.tab==="t-participants" || t.dataset.tab==="t-progress" || t.dataset.tab==="t-club" || t.dataset.tab==="t-fullmoon" || t.dataset.tab==="t-analytics");
    if(t.dataset.tab==="t-participants") loadParticipants();
    if(t.dataset.tab==="t-club") loadClub();
    if(t.dataset.tab==="t-fullmoon"){ loadFullmoon(); emMount("fm"); loadEmails(); }
    if(t.dataset.tab==="t-analytics") loadAnalytics();
    if(t.dataset.tab==="t-progress") loadProgress();
    if(t.dataset.tab==="t-calendar"){ emMount("main"); loadEmails(); }
  });
});

let PARTICIPANT_PROGRESS = [];
let progressLoaded = false;
let progressFilter = "all";
function fmtLastActive(iso){
  if(!iso) return "ни разу";
  const days = Math.floor((Date.now() - new Date(iso+"T00:00:00Z").getTime()) / 86400000);
  if(days <= 0) return "сегодня";
  if(days === 1) return "вчера";
  return days+" дн. назад";
}
function isQuiet(iso, seen){
  if(seen) return (Date.now() - seen*1000) >= 3*86400000;
  if(!iso) return true;
  const days = Math.floor((Date.now() - new Date(iso+"T00:00:00Z").getTime()) / 86400000);
  return days >= 3;
}
function fmtLastSeen(p){
  if(!p.last_seen) return fmtLastActive(p.last_active);
  const d = new Date(p.last_seen*1000), now = new Date();
  const hm = d.toLocaleTimeString("ru-RU",{hour:"2-digit",minute:"2-digit"});
  const diffMin = Math.floor((now - d)/60000);
  if(diffMin < 5) return "сейчас в кабинете";
  if(diffMin < 60) return diffMin+" мин назад";
  const startToday = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
  if(d.getTime() >= startToday) return "сегодня в "+hm;
  if(d.getTime() >= startToday - 86400000) return "вчера в "+hm;
  return d.toLocaleDateString("ru-RU",{day:"numeric",month:"short"})+", "+hm;
}
function renderProgress(){
  const quiet = PARTICIPANT_PROGRESS.filter(p=>isQuiet(p.last_active, p.last_seen));
  const rows = progressFilter === "quiet" ? quiet : PARTICIPANT_PROGRESS;
  document.getElementById("progBody").innerHTML = rows.length ? rows.map((p,i)=>`<tr>
    <td>${i+1}</td>
    <td>${p.name || "–"}</td>
    <td>${p.email || "–"}</td>
    <td>${p.telegram || "–"}</td>
    <td>${p.habit_count}</td>
    <td>${p.avg_pct}%</td>
    <td>${p.perfect_days + p.mastermind_count*3}</td>
    <td>${p.mastermind_count}/2</td>
    <td${isQuiet(p.last_active, p.last_seen)?' style="color:#B3415A;font-weight:600"':(p.last_seen && Date.now()-p.last_seen*1000 < 300000 ? ' style="color:#4F7A75;font-weight:600"' : '')}>${fmtLastSeen(p)}</td>
    <td style="text-align:center"><input type="checkbox" class="crm-news" data-news="${p.id}" ${p.news?'checked':''} title="получать письма-новости"></td>
    <td><button class="crm-del" data-pdel="${p.id}" title="удалить участницу">✕</button></td>
  </tr>`).join("") : `<tr><td colspan="11" style="text-align:center;color:#999">пока никто не зарегистрировался в кабинете</td></tr>`;
  const allBox = document.getElementById("newsAll");
  allBox.checked = rows.length > 0 && rows.every(p=>p.news);
  allBox.indeterminate = rows.some(p=>p.news) && !allBox.checked;
  allBox.onchange = async ()=>{
    const on = allBox.checked, ids = rows.map(p=>p.id);
    if(!ids.length) return;
    try{
      await apiFetch("/api/admin/participants/all/news", {method:"PUT", body: JSON.stringify({ids, news:on})});
      rows.forEach(p=>p.news = on);
      showToast(on ? "News: отмечены все в списке ("+ids.length+")" : "News: галочки сняты");
    }catch(e){}
    renderProgress();
  };
  document.querySelectorAll("[data-news]").forEach(cb=>{
    cb.addEventListener("change", async ()=>{
      cb.disabled = true;
      try{
        await apiFetch("/api/admin/participants/"+cb.dataset.news+"/news", {method:"PUT", body: JSON.stringify({news: cb.checked})});
        const p = PARTICIPANT_PROGRESS.find(p=>p.id===cb.dataset.news);
        if(p) p.news = cb.checked;
        showToast(cb.checked ? "добавлена в рассылку News ✓" : "убрана из рассылки News");
      }catch(e){ cb.checked = !cb.checked; }
      cb.disabled = false;
      renderProgress();
    });
  });
  document.querySelectorAll("[data-pdel]").forEach(btn=>{
    btn.addEventListener("click", async ()=>{
      if(!(await askConfirm("Удалить эту участницу из кабинета? Это сотрёт её привычки и отметки, вернуть будет нельзя."))) return;
      btn.disabled = true;
      try{
        await apiFetch("/api/admin/participants/"+btn.dataset.pdel, {method:"DELETE"});
        PARTICIPANT_PROGRESS = PARTICIPANT_PROGRESS.filter(p=>p.id !== btn.dataset.pdel);
        renderProgress();
        showToast("Участница удалена");
      }catch(e){ btn.disabled = false; }
    });
  });
}
async function loadProgress(){
  try{ PARTICIPANT_PROGRESS = await apiFetch("/api/admin/participants"); }catch(e){ PARTICIPANT_PROGRESS = []; }
  progressLoaded = true;
  renderProgress();
}
document.getElementById("progFilterChips").addEventListener("click", e=>{
  const chip = e.target.closest(".crm-chip"); if(!chip) return;
  document.querySelectorAll("#progFilterChips .crm-chip").forEach(c=>c.classList.remove("on"));
  chip.classList.add("on");
  progressFilter = chip.dataset.f;
  renderProgress();
});

function showToast(msg){
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.classList.add("show");
  setTimeout(()=>t.classList.remove("show"), 2200);
}

let THEMES = []; // [{id,label}] – грузится с сервера, см. loadThemes()
let themeManage = false;
function renderMaterialThemes(){
  const wrap = document.getElementById("mThemes");
  const selected = new Set([...wrap.querySelectorAll(".tchip.on[data-t]")].map(c=>c.dataset.t));
  wrap.innerHTML = THEMES.map(t=>themeManage
      ? `<div class="tchip tmanage" data-t="${t.id}"><span>${t.label}</span><button type="button" class="tact" data-ted="${t.id}" title="переименовать">✎</button><button type="button" class="tact" data-tdel="${t.id}" title="удалить">✕</button></div>`
      : `<div class="tchip${selected.has(t.id)?" on":""}" data-t="${t.id}">${t.label}</div>`).join("")
    + (themeManage ? "" : `<div class="tchip" id="themePlusChip">+ своя тема</div>`)
    + `<div class="tchip tmanage-toggle" id="themeManageChip">${themeManage ? "✓ готово" : "✎ изменить темы"}</div>`;
  if(!themeManage){
    wrap.querySelectorAll(".tchip[data-t]").forEach(c=>{
      c.addEventListener("click", ()=>{ c.classList.toggle("on"); document.getElementById("themeErr").style.display="none"; updateMStepSummaries(); });
    });
  }
  wrap.querySelectorAll("[data-ted]").forEach(b=>b.addEventListener("click", async e=>{
    e.stopPropagation();
    const t = THEMES.find(x=>x.id===b.dataset.ted); if(!t) return;
    const v = ((await askText("Новое название темы", t.label))||"").trim().toLowerCase();
    if(!v || v===t.id) return;
    try{
      const nt = await apiFetch(`/api/admin/themes/${encodeURIComponent(t.id)}`, {method:"PUT", body: JSON.stringify({label: v})});
      THEMES = THEMES.filter(x=>x.id!==t.id && x.id!==nt.id).concat([nt]).sort((a,b)=>a.label.localeCompare(b.label));
      if(typeof loadMaterials==="function") loadMaterials();
      renderMaterialThemes(); showToast("Тема переименована: «"+v+"» ✓");
    }catch(err){}
  }));
  wrap.querySelectorAll("[data-tdel]").forEach(b=>b.addEventListener("click", async e=>{
    e.stopPropagation();
    const t = THEMES.find(x=>x.id===b.dataset.tdel); if(!t) return;
    if(!(await askConfirm("Удалить тему «"+t.label+"»? Она уберётся и из всех материалов."))) return;
    try{
      await apiFetch(`/api/admin/themes/${encodeURIComponent(t.id)}`, {method:"DELETE"});
      THEMES = THEMES.filter(x=>x.id!==t.id);
      if(typeof loadMaterials==="function") loadMaterials();
      renderMaterialThemes(); showToast("Тема удалена");
    }catch(err){}
  }));
  document.getElementById("themeManageChip").addEventListener("click", ()=>{ themeManage = !themeManage; renderMaterialThemes(); });
  if(themeManage) return;
  document.getElementById("themePlusChip").addEventListener("click", ()=>{
    const f = document.getElementById("newThemeForm");
    f.style.display = (f.style.display==="none") ? "flex" : "none";
    if(f.style.display==="flex") document.getElementById("newThemeInput").focus();
  });
}
async function loadThemes(){
  try{ THEMES = await apiFetch("/api/admin/themes"); }catch(e){ THEMES = []; }
  renderMaterialThemes();
}
document.getElementById("addThemeBtn").addEventListener("click", async ()=>{
  const inp = document.getElementById("newThemeInput");
  const v = inp.value.trim().toLowerCase();
  if(!v || THEMES.some(t=>t.id===v)){ inp.focus(); return; }
  try{
    const t = await apiFetch("/api/admin/themes", {method:"POST", body: JSON.stringify({label: v})});
    THEMES.push(t);
    inp.value = "";
    document.getElementById("newThemeForm").style.display = "none";
    renderMaterialThemes();
    document.querySelector(`#mThemes .tchip[data-t="${t.id}"]`).classList.add("on");
    document.getElementById("themeErr").style.display="none";
    updateMStepSummaries();
    showToast("Тема «"+v+"» добавлена ✓");
  }catch(e){}
});
loadThemes();

function buildDatePicker(baseId, startMonth, onChange){
  const wrap = document.getElementById(baseId+"Wrap");
  wrap.innerHTML = `<button type="button" class="dpicker-btn" id="${baseId}Btn">Выбрать дату</button>
    <div class="dpicker-pop" id="${baseId}Pop" style="display:none">
      <div class="dpicker-head">
        <button type="button" class="dpicker-nav" data-dir="-1">‹</button>
        <span class="dpicker-label" id="${baseId}Label"></span>
        <button type="button" class="dpicker-nav" data-dir="1">›</button>
      </div>
      <div class="dpicker-wk"><span>пн</span><span>вт</span><span>ср</span><span>чт</span><span>пт</span><span>сб</span><span>вс</span></div>
      <div class="dpicker-grid" id="${baseId}Grid"></div>
    </div>
    <input type="hidden" id="${baseId}">`;
  let view = new Date(startMonth+"T00:00:00");
  let selected = null;
  const btn = document.getElementById(baseId+"Btn");
  const pop = document.getElementById(baseId+"Pop");
  const label = document.getElementById(baseId+"Label");
  const grid = document.getElementById(baseId+"Grid");
  const hidden = document.getElementById(baseId);
  function render(){
    label.textContent = view.toLocaleDateString("ru-RU",{month:"long",year:"numeric"});
    const y = view.getFullYear(), m = view.getMonth();
    let startOffset = (new Date(y,m,1).getDay()+6)%7;
    const daysInMonth = new Date(y,m+1,0).getDate();
    let html = "";
    for(let i=0;i<startOffset;i++) html += `<span class="dp-day"></span>`;
    for(let d=1; d<=daysInMonth; d++){
      const iso = `${y}-${String(m+1).padStart(2,"0")}-${String(d).padStart(2,"0")}`;
      html += `<span class="dp-day${iso===selected?" on":""}" data-iso="${iso}">${d}</span>`;
    }
    grid.innerHTML = html;
    grid.querySelectorAll(".dp-day[data-iso]").forEach(el=>{
      el.addEventListener("click", ()=>{
        selected = el.dataset.iso;
        hidden.value = selected;
        const dt = new Date(selected+"T00:00:00");
        btn.textContent = dt.toLocaleDateString("ru-RU",{day:"numeric",month:"short",year:"numeric"});
        btn.classList.add("has-val");
        pop.style.display = "none";
        render();
        if(onChange) onChange();
      });
    });
  }
  btn.addEventListener("click", (e)=>{
    e.stopPropagation();
    document.querySelectorAll(".dpicker-pop").forEach(p=>{ if(p!==pop) p.style.display="none"; });
    pop.style.display = (pop.style.display==="none") ? "block" : "none";
  });
  pop.querySelectorAll(".dpicker-nav").forEach(b=>{
    b.addEventListener("click", (e)=>{
      e.stopPropagation();
      view.setMonth(view.getMonth() + (+b.dataset.dir));
      render();
    });
  });
  pop.addEventListener("click", (e)=>e.stopPropagation());
  render();
  return {
    reset(){ selected=null; hidden.value=""; btn.textContent="Выбрать дату"; btn.classList.remove("has-val"); render(); },
    setValue(iso){
      selected = iso; hidden.value = iso;
      const dt = new Date(iso+"T00:00:00");
      view = new Date(iso+"T00:00:00");
      btn.textContent = dt.toLocaleDateString("ru-RU",{day:"numeric",month:"short",year:"numeric"});
      btn.classList.add("has-val");
      render();
    }
  };
}
document.addEventListener("click", ()=>{ document.querySelectorAll(".dpicker-pop").forEach(p=>p.style.display="none"); });
const mDayPicker = buildDatePicker("mDay", "2026-11-01", ()=>updateMStepSummaries());
const mClosePicker = buildDatePicker("mClose", "2026-11-01", ()=>updateMStepSummaries());
let selectedMatLang = "";
function matLangsOn(){ return [...document.querySelectorAll("#mLangChips .tchip.on")].map(c=>c.dataset.lang); }
function syncMatLang(){ const on = matLangsOn(); selectedMatLang = on.length===1 ? on[0] : ""; }
function setMatLang(v, isNew){ document.querySelectorAll("#mLangChips .tchip").forEach(c=>c.classList.toggle("on", isNew ? false : (!v || c.dataset.lang===v))); syncMatLang(); const e=document.getElementById("langErr"); if(e) e.style.display="none"; }
document.querySelectorAll("#mLangChips .tchip").forEach(c=>c.addEventListener("click", ()=>{ c.classList.toggle("on"); syncMatLang(); if(matLangsOn().length) document.getElementById("langErr").style.display="none"; updateMStepSummaries(); }));
document.querySelectorAll(".dclear").forEach(a=>a.addEventListener("click", e=>{
  e.preventDefault(); (a.dataset.clear==="mClose" ? mClosePicker : mDayPicker).reset(); updateMStepSummaries();
}));
const eDayPicker = buildDatePicker("eDay", "2026-11-01");

const FORMATS = [{v:"video",l:"Видео"},{v:"audio",l:"Аудио"},{v:"pdf",l:"PDF"},{v:"link",l:"Ссылка"},{v:"photo",l:"Фото"}];
let selectedFormat = FORMATS[0].v;
function renderFormatPicker(){
  const wrap = document.getElementById("mFormatPicker");
  wrap.innerHTML = FORMATS.map(f=>`<div class="tchip${f.v===selectedFormat?" on":""}" data-f="${f.v}">${f.l}</div>`).join("");
  wrap.querySelectorAll(".tchip").forEach(c=>{
    c.addEventListener("click", ()=>{ selectedFormat = c.dataset.f; renderFormatPicker(); updateMStepSummaries(); });
  });
}
renderFormatPicker();

let FOLDERS = []; // [{id,name,description,topics,photo,color}] – грузится с сервера
let selectedFolder = null;
const NF_COLORS = [
  {v:"lav", l:"Лавандовый", css:"var(--lav)"},
  {v:"sage", l:"Шалфейный", css:"var(--sage)"},
  {v:"sand", l:"Песочный", css:"var(--sand)"},
  {v:"grad1", l:"Градиент 1", css:"linear-gradient(135deg,var(--sand),var(--lav))"},
  {v:"grad2", l:"Градиент 2", css:"linear-gradient(135deg,var(--lav),var(--sage))"}
];
let selectedNfColor = NF_COLORS[0].v;
function renderNfColorPicker(){
  const wrap = document.getElementById("nfColorPicker");
  wrap.innerHTML = NF_COLORS.map(c=>`<div class="nf-swatch${c.v===selectedNfColor?" on":""}" data-c="${c.v}" title="${c.l}" style="background:${c.css}"></div>`).join("");
  wrap.querySelectorAll(".nf-swatch").forEach(el=>{
    el.addEventListener("click", ()=>{ selectedNfColor = el.dataset.c; renderNfColorPicker(); });
  });
}
renderNfColorPicker();
function readFileAsDataUrl(file){
  // photos are shrunk to max 1200px and saved as JPEG so they stay small
  // (big phone photos used to fail with error 413 – request too large)
  return new Promise((resolve,reject)=>{
    const r = new FileReader();
    r.onerror = reject;
    r.onload = ()=>{
      const src = r.result;
      if(!/^image\\//.test(file.type) || /svg|gif/.test(file.type)){ resolve(src); return; }
      const img = new Image();
      img.onload = ()=>{
        const MAX = 1200, k = Math.min(1, MAX/Math.max(img.width, img.height));
        const c = document.createElement("canvas");
        c.width = Math.round(img.width*k); c.height = Math.round(img.height*k);
        const ctx = c.getContext("2d");
        ctx.fillStyle = "#fff"; ctx.fillRect(0,0,c.width,c.height);
        ctx.drawImage(img, 0, 0, c.width, c.height);
        resolve(c.toDataURL("image/jpeg", 0.82));
      };
      img.onerror = ()=>resolve(src);
      img.src = src;
    };
    r.readAsDataURL(file);
  });
}
function renderFolderPicker(){
  const wrap = document.getElementById("folderPicker");
  const addingNew = document.getElementById("newFolderForm") && document.getElementById("newFolderForm").style.display==="flex";
  wrap.innerHTML = FOLDERS.map(f=>`<div class="tchip${(!addingNew && f.id===selectedFolder)?" on":""}" data-f="${f.id}">${f.name}</div>`).join("")
    + `<div class="tchip${addingNew?" on":""}" id="folderPlusChip">+ новая папка</div>`;
  wrap.querySelectorAll(".tchip[data-f]").forEach(c=>{
    c.addEventListener("click", ()=>{
      selectedFolder = c.dataset.f;
      document.getElementById("newFolderForm").style.display = "none";
      renderFolderPicker();
      updateMStepSummaries();
    });
  });
  document.getElementById("folderPlusChip").addEventListener("click", ()=>{
    const f = document.getElementById("newFolderForm");
    f.style.display = (f.style.display==="none") ? "flex" : "none";
    renderFolderPicker();
    if(f.style.display==="flex") document.getElementById("nfName").focus();
  });
}
async function loadFolders(){
  try{ FOLDERS = await apiFetch("/api/admin/folders"); }catch(e){ FOLDERS = []; }
  renderFolderPicker();
}
document.getElementById("nfCreate").addEventListener("click", async ()=>{
  const name = document.getElementById("nfName").value.trim();
  const dup = FOLDERS.some(f=>f.name===name && f.id!==editingFolderId);
  if(!name || dup){ document.getElementById("nfName").focus(); return; }
  const photoFile = document.getElementById("nfPhoto").files[0];
  const photo = photoFile ? await readFileAsDataUrl(photoFile) : null;
  const wasEditing = editingFolderId;
  try{
    const body = {
      name, description: document.getElementById("nfDesc").value.trim(),
      photo, color: photo ? "" : selectedNfColor
    };
    if(wasEditing) body.id = wasEditing;
    const f = await apiFetch("/api/admin/folders", {method:"POST", body: JSON.stringify(body)});
    if(wasEditing){
      FOLDERS = FOLDERS.map(x=>x.id===f.id?f:x);
      showToast("Папка «"+name+"» обновлена ✓");
    } else {
      FOLDERS.push(f);
      showToast("Папка «"+name+"» создана ✓");
    }
    selectedFolder = f.id;
    editingFolderId = null;
    document.getElementById("nfName").value = "";
    document.getElementById("nfDesc").value = "";
    document.getElementById("nfPhoto").value = "";
    selectedNfColor = NF_COLORS[0].v;
    renderNfColorPicker();
    document.getElementById("nfCreate").textContent = "Создать";
    document.getElementById("newFolderForm").style.display = "none";
    renderFolderPicker();
    renderMaterialsList();
    updateMStepSummaries();
  }catch(e){}
});
let editingFolderId = null;
function startEditFolder(f){
  editingFolderId = f.id;
  openMaterialForm(true);
  document.getElementById("newFolderForm").style.display = "flex";
  renderFolderPicker();
  document.getElementById("nfName").value = f.name || "";
  document.getElementById("nfDesc").value = f.description || "";
  selectedNfColor = f.color || NF_COLORS[0].v;
  renderNfColorPicker();
  document.getElementById("nfCreate").textContent = "Сохранить изменения";
  document.getElementById("newFolderForm").scrollIntoView({block:"center", behavior:"smooth"});
}
function cancelEditFolder(){
  editingFolderId = null;
  document.getElementById("nfName").value = "";
  document.getElementById("nfDesc").value = "";
  document.getElementById("nfPhoto").value = "";
  selectedNfColor = NF_COLORS[0].v;
  renderNfColorPicker();
  document.getElementById("nfCreate").textContent = "Создать";
  document.getElementById("newFolderForm").style.display = "none";
  renderFolderPicker();
}

let MATERIALS = []; // [{id,folder_id,title,format,tags,day,url,calendar_event_id}] – грузится с сервера
let openFolderIds = new Set();
function renderMaterialsList(){
  const wrap = document.getElementById("materialsList");
  if(!FOLDERS.length){ wrap.innerHTML = `<div class="hint" style="margin:0">пока нет папок – создай первую через «+ добавить»</div>`; return; }
  wrap.innerHTML = FOLDERS.map(f=>{
    const mats = MATERIALS.filter(m=>m.folder_id===f.id);
    const colorCss = (NF_COLORS.find(c=>c.v===f.color)||{}).css || "var(--surface-2)";
    const dotInner = f.photo ? `<img src="${f.photo}" alt="${f.name}">` : "";
    const dotStyle = f.photo ? "" : ` style="background:${colorCss}"`;
    const matsHtml = mats.length ? mats.map(m=>{
      const fmt = FORMATS.find(x=>x.v===m.format);
      return `<div class="evrow">
        <div class="evbody"><div class="evttl">${m.title}</div><div class="evmeta">${fmt?fmt.l:(m.format||"")}${m.day?` · день ${m.day}`:''}${m.close_day?` · до дня ${m.close_day}`:''}${m.lang==="en"?" · EN":m.lang==="ru"?" · RU":" · EN + RU"}</div></div>
        <button class="evbtn" data-matedit="${m.id}" aria-label="редактировать">✎</button>
        <button class="evbtn" data-matdel="${m.id}">✕</button>
      </div>`;
    }).join("") : `<div class="hint" style="margin:0">материалов нет</div>`;
    const isOpen = openFolderIds.has(f.id);
    return `<div class="foldercard">
      <div class="fhead" data-foldertoggle="${f.id}" style="cursor:pointer">
        <div class="dot"${dotStyle}>${dotInner}</div>
        <div class="fbody"><h3>${f.name}</h3>${f.description?`<div class="topics">${f.description}</div>`:''}</div>
        <svg class="fchev ${isOpen?'open':''}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 6 6 6-6 6"/></svg>
        <div class="factions">
          <button class="evbtn" data-folderedit="${f.id}" aria-label="редактировать папку">✎</button>
          <button class="evbtn" data-folderdel="${f.id}">✕</button>
        </div>
      </div>
      <div class="mlist" ${isOpen?'':'hidden'}>${matsHtml}</div>
    </div>`;
  }).join("");
  wrap.querySelectorAll("[data-foldertoggle]").forEach(head=>{
    head.addEventListener("click", e=>{
      if(e.target.closest(".factions")) return;
      const id = head.dataset.foldertoggle;
      if(openFolderIds.has(id)) openFolderIds.delete(id); else openFolderIds.add(id);
      renderMaterialsList();
    });
  });
  wrap.querySelectorAll("[data-matdel]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      if(!(await askConfirm("Удалить материал?"))) return;
      try{
        await apiFetch(`/api/admin/materials/${b.dataset.matdel}`, {method:"DELETE"});
        MATERIALS = MATERIALS.filter(m=>String(m.id)!==b.dataset.matdel);
        renderMaterialsList();
        showToast("Материал удалён");
        if(String(editingMaterialId)===b.dataset.matdel) cancelEditMaterial();
      }catch(e){}
    });
  });
  wrap.querySelectorAll("[data-matedit]").forEach(b=>{
    b.addEventListener("click", ()=>{
      const m = MATERIALS.find(x=>String(x.id)===b.dataset.matedit);
      if(m) startEditMaterial(m);
    });
  });
  wrap.querySelectorAll("[data-folderdel]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      if(MATERIALS.some(m=>m.folder_id===b.dataset.folderdel)){
        showToast("В этой папке есть материалы – сначала удали или перенеси их");
        return;
      }
      if(!(await askConfirm("Удалить папку?"))) return;
      try{
        await apiFetch(`/api/admin/folders/${b.dataset.folderdel}`, {method:"DELETE"});
        FOLDERS = FOLDERS.filter(f=>f.id!==b.dataset.folderdel);
        renderMaterialsList();
        renderFolderPicker();
        showToast("Папка удалена");
      }catch(e){}
    });
  });
  wrap.querySelectorAll("[data-folderedit]").forEach(b=>{
    b.addEventListener("click", ()=>{
      const f = FOLDERS.find(x=>x.id===b.dataset.folderedit);
      if(f) startEditFolder(f);
    });
  });
}
async function loadMaterials(){
  try{ MATERIALS = await apiFetch("/api/admin/materials"); }catch(e){ MATERIALS = []; }
  renderMaterialsList();
}
let openMStep = "folder";
function setMStepOpen(key){
  openMStep = key;
  document.querySelectorAll(".mstep").forEach(el=>{
    el.classList.toggle("open", el.dataset.mstep===key);
  });
}
document.querySelectorAll("[data-mstephead]").forEach(h=>{
  h.addEventListener("click", ()=>{
    const key = h.dataset.mstephead;
    if(openMStep !== key) setMStepOpen(key);
  });
});
function updateMStepSummaries(){
  const f = FOLDERS.find(x=>x.id===selectedFolder);
  document.getElementById("mstepValFolder").textContent = f ? f.name : "";
  document.getElementById("mstepFolder").classList.toggle("done", !!selectedFolder);

  const title = document.getElementById("mTitle").value.trim();
  const fmt = FORMATS.find(x=>x.v===selectedFormat);
  const whatParts = [];
  if(title) whatParts.push(title);
  if(fmt) whatParts.push(fmt.l);
  document.getElementById("mstepValWhat").textContent = whatParts.join(" · ");
  document.getElementById("mstepWhat").classList.toggle("done", !!title);

  const themeCount = document.querySelectorAll("#mThemes .tchip.on").length;
  const dayVal = document.getElementById("mDay") ? document.getElementById("mDay").value : "";
  const whenParts = [];
  if(dayVal){
    const dt = new Date(dayVal+"T00:00:00");
    whenParts.push(dt.toLocaleDateString("ru-RU",{day:"numeric",month:"short"}));
  }
  const closeVal = document.getElementById("mClose") ? document.getElementById("mClose").value : "";
  if(closeVal){
    const dt2 = new Date(closeVal+"T00:00:00");
    whenParts.push("до "+dt2.toLocaleDateString("ru-RU",{day:"numeric",month:"short"}));
  }
  { const _l = matLangsOn(); if(_l.length) whenParts.push(_l.length===2 ? "EN + RU" : _l[0].toUpperCase()); }
  if(themeCount) whenParts.push(themeCount+(themeCount===1?" тема":" темы"));
  document.getElementById("mstepValWhen").textContent = whenParts.join(" · ");
  document.getElementById("mstepWhen").classList.toggle("done", themeCount>0 && matLangsOn().length>0);
}
function openMaterialForm(show){
  document.getElementById("materialFormBody").style.display = show ? "" : "none";
  document.getElementById("toggleMaterialForm").textContent = show ? "свернуть" : "+ добавить";
  if(show){ setMStepOpen("folder"); updateMStepSummaries(); }
}
document.getElementById("toggleMaterialForm").addEventListener("click", ()=>{
  const open = document.getElementById("materialFormBody").style.display !== "none";
  if(open && editingMaterialId) cancelEditMaterial();
  if(open && editingFolderId) cancelEditFolder();
  openMaterialForm(!open);
});
loadFolders().then(loadMaterials);

document.getElementById("evtHintDot").addEventListener("click", ()=>{
  document.getElementById("evtHintDot").classList.toggle("on");
  document.getElementById("evtHintNote").classList.toggle("show");
});
const evtToggle = document.getElementById("evtLinkToggle");
evtToggle.addEventListener("click", ()=>{
  evtToggle.classList.toggle("on");
  document.getElementById("evtPickWrap").style.display = evtToggle.classList.contains("on") ? "" : "none";
});

let MARATHON_START_ISO = "2026-11-09"; // подтягивается с сервера, см. loadMarathonStart()
function isoDateToMarathonDay(iso){
  if(!iso) return null;
  const a = new Date(MARATHON_START_ISO+"T00:00:00"), b = new Date(iso+"T00:00:00");
  return Math.round((b-a)/86400000) + 1;
}
function dayToIso(day){
  if(!day) return "";
  const [y,mn,dd] = MARATHON_START_ISO.split("-").map(Number);
  const dt = new Date(Date.UTC(y, mn-1, dd));
  dt.setUTCDate(dt.getUTCDate() + (day-1));
  return dt.toISOString().slice(0,10);
}
async function loadMarathonStart(){
  const r = await fetch("/api/admin/settings/marathon-start");
  const data = await r.json();
  if(data.marathon_start){
    MARATHON_START_ISO = data.marathon_start;
    document.getElementById("marathonStartInput").value = data.marathon_start;
  }
}
document.getElementById("marathonStartSave").addEventListener("click", async ()=>{
  const val = document.getElementById("marathonStartInput").value;
  const statusEl = document.getElementById("marathonStartStatus");
  if(!val){ statusEl.textContent = "выбери дату"; return; }
  statusEl.textContent = "сохраняю…";
  const r = await fetch("/api/admin/settings/marathon-start", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({marathon_start: val})
  });
  const data = await r.json();
  if(r.ok && data.marathon_start){
    MARATHON_START_ISO = data.marathon_start;
    statusEl.textContent = "сохранено: " + data.marathon_start;
  } else {
    statusEl.textContent = "ошибка сохранения";
  }
});
loadMarathonStart();

const FILEBOX_IDLE = "перетащи файл сюда или <b>выбери на компьютере</b><br>либо вставь ссылку ниже";
let mUploading = null;  // текущая загрузка (xhr) – пока идёт, сохранять материал нельзя
function fmtMB(b){ const mb=b/1048576; return (mb>=10?mb.toFixed(0):mb.toFixed(1)).replace(".",",")+" МБ"; }
function escHtml(t){ return String(t).replace(/[&<>"]/g, c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c])); }
function setFileBox(state, html){
  const box = document.getElementById("mFileBox");
  box.classList.remove("busy","ok","err");
  if(state) box.classList.add(state);
  box.innerHTML = html;
}
function resetFileBox(){ if(mUploading){ try{mUploading.abort();}catch(e){} mUploading=null; } setFileBox("", FILEBOX_IDLE); }
function xhrUpload(method, url, body, onProgress){
  return new Promise((resolve, reject)=>{
    const x = new XMLHttpRequest();
    mUploading = x;
    x.open(method, url);
    x.withCredentials = url.startsWith("/");
    x.upload.onprogress = e=>{ if(e.lengthComputable) onProgress(e.loaded, e.total); };
    x.onload = ()=>{ let j={}; try{ j=JSON.parse(x.responseText||"{}"); }catch(e){} resolve({status:x.status, json:j, text:x.responseText||""}); };
    x.onerror = ()=>reject(new Error("network"));
    x.onabort = ()=>reject(new Error("abort"));
    x.send(body);
  });
}
async function uploadMaterialFile(file){
  if(mUploading){ showToast("подожди – предыдущий файл ещё загружается"); return; }
  const name = escHtml(file.name), total = file.size;
  const tooBig = maxMb => setFileBox("err", `✗ <b>${name}</b> – ${fmtMB(total)}, а лимит хранилища ${maxMb} МБ на файл.<br>Сожми видео (напр. 720p) или вставь ссылку (YouTube/Vimeo/Google Drive) ниже.<br><b>Выбрать другой файл</b>`);
  const started = Date.now();
  const progress = (loaded, tot)=>{
    const pct = tot ? Math.min(100, Math.round(loaded/tot*100)) : 0;
    const secs = (Date.now()-started)/1000, speed = secs>1 ? loaded/secs : 0;
    const left = speed && loaded<tot ? Math.round((tot-loaded)/speed) : 0;
    const eta = left>59 ? ` · осталось ~${Math.ceil(left/60)} мин` : (left>0 ? ` · осталось ~${left} сек` : "");
    document.getElementById("upBar").style.width = pct+"%";
    document.getElementById("upMeta").textContent = pct<100
      ? `${pct}% · ${fmtMB(loaded)} из ${fmtMB(tot)}${eta}`
      : "100% · сохраняю файл в хранилище…";
  };
  setFileBox("busy", `<div class="up-name">${name}</div><div class="up-bar"><i id="upBar"></i></div><div class="up-meta" id="upMeta">готовлю загрузку… (${fmtMB(total)})</div>`);
  try{
    // 1) прямая загрузка в хранилище по подписанной ссылке
    let r = await fetch("/api/admin/materials/upload-url", {method:"POST", credentials:"same-origin",
      headers:{"Content-Type":"application/json"}, body: JSON.stringify({filename:file.name, size:total, type:file.type})});
    let sign = {}; try{ sign = await r.json(); }catch(e){}
    let storageUrl = null;
    if(r.status === 413){ mUploading=null; tooBig(sign.max_mb||50); showToast("файл слишком большой"); return; }
    if(r.ok && sign.upload_url){
      const fd = new FormData(); fd.append("cacheControl", "3600"); fd.append("", file, file.name);
      const res = await xhrUpload("PUT", sign.upload_url, fd, progress);
      if(res.status === 413 || /exceeded the maximum/i.test(res.text)){ mUploading=null; tooBig(sign.max_mb||50); showToast("файл слишком большой"); return; }
      if(res.status >= 200 && res.status < 300) storageUrl = sign.url;
    }
    // 2) запасной путь – через сервер (если прямая загрузка не сработала)
    if(!storageUrl){
      const fd = new FormData(); fd.append("file", file, file.name);
      document.getElementById("upBar").style.width = "0%";
      const res = await xhrUpload("POST", "/api/admin/materials/upload", fd, progress);
      if(res.status === 413){ mUploading=null; tooBig(res.json.max_mb||50); showToast("файл слишком большой"); return; }
      if(res.status < 200 || res.status >= 300 || !res.json.url) throw new Error("http "+res.status);
      storageUrl = res.json.url;
    }
    mUploading = null;
    document.getElementById("mLink").value = storageUrl;
    const btn = document.getElementById("saveMaterial").textContent;
    setFileBox("ok", `✓ Файл загружен: <b>${name}</b> (${fmtMB(total)})<br>теперь нажми «${escHtml(btn)}» · <b>заменить файл</b>`);
    showToast("Файл «"+file.name+"» загружен ✓");
  }catch(e){
    mUploading = null;
    if(e.message === "abort") return;
    setFileBox("err", `✗ Не получилось загрузить <b>${name}</b>`+(e.message==="network" ? " – прервалось соединение, проверь интернет." : ".")+`<br><b>Попробовать ещё раз</b> или вставь ссылку ниже`);
    showToast("ошибка загрузки файла");
  }
}
window.addEventListener("beforeunload", e=>{ if(mUploading){ e.preventDefault(); e.returnValue=""; } });
document.getElementById("mTitle").addEventListener("input", updateMStepSummaries);
document.getElementById("mFileBox").addEventListener("click", ()=>{ if(!mUploading) document.getElementById("mFile").click(); });
document.getElementById("mFile").addEventListener("change", e=>{
  if(e.target.files[0]) uploadMaterialFile(e.target.files[0]);
  e.target.value = "";
});
document.getElementById("mFileBox").addEventListener("dragover", e=>{ e.preventDefault(); });
document.getElementById("mFileBox").addEventListener("drop", e=>{
  e.preventDefault();
  if(e.dataTransfer.files[0]) uploadMaterialFile(e.dataTransfer.files[0]);
});
let editingMaterialId = null;
function startEditMaterial(m){
  editingMaterialId = m.id;
  openMaterialForm(true);
  selectedFolder = m.folder_id; renderFolderPicker();
  document.getElementById("mTitle").value = m.title || "";
  selectedFormat = m.format || FORMATS[0].v; renderFormatPicker();
  if(m.day) mDayPicker.setValue(dayToIso(m.day)); else mDayPicker.reset();
  if(m.close_day) mClosePicker.setValue(dayToIso(m.close_day)); else mClosePicker.reset();
  setMatLang(m.lang||"");
  renderMaterialThemes();
  (m.tags||[]).forEach(t=>{
    const chip = document.querySelector(`#mThemes .tchip[data-t="${t}"]`);
    if(chip) chip.classList.add("on");
  });
  document.getElementById("mLink").value = (m.url && m.url!=="#") ? m.url : "";
  resetFileBox();
  const hasEvent = !!m.calendar_event_id;
  evtToggle.classList.toggle("on", hasEvent);
  document.getElementById("evtPickWrap").style.display = hasEvent ? "" : "none";
  if(hasEvent) document.getElementById("evtPick").value = m.calendar_event_id;
  document.getElementById("saveMaterial").textContent = "Сохранить изменения";
  document.getElementById("cancelEditMaterial").hidden = false;
  updateMStepSummaries();
  document.getElementById("materialFormBody").scrollIntoView({block:"center", behavior:"smooth"});
}
function cancelEditMaterial(){
  editingMaterialId = null;
  document.getElementById("mTitle").value = "";
  document.getElementById("mLink").value = "";
  document.getElementById("mFile").value = "";
  resetFileBox();
  mDayPicker.reset(); mClosePicker.reset(); setMatLang("", true);
  document.querySelectorAll("#mThemes .tchip.on").forEach(c=>c.classList.remove("on"));
  evtToggle.classList.remove("on");
  document.getElementById("evtPickWrap").style.display = "none";
  document.getElementById("saveMaterial").textContent = "Сохранить материал";
  document.getElementById("cancelEditMaterial").hidden = true;
  setMStepOpen("folder");
  updateMStepSummaries();
}
document.getElementById("cancelEditMaterial").addEventListener("click", cancelEditMaterial);
document.getElementById("saveMaterial").addEventListener("click", async ()=>{
  if(mUploading){ showToast("подожди – файл ещё загружается"); document.getElementById("mFileBox").scrollIntoView({block:"center", behavior:"smooth"}); return; }
  const title = document.getElementById("mTitle").value.trim();
  const themeIds = [...document.querySelectorAll("#mThemes .tchip.on")].map(c=>c.dataset.t);
  if(!selectedFolder){ setMStepOpen("folder"); document.getElementById("folderPicker").scrollIntoView({block:"center"}); return; }
  if(!title){ setMStepOpen("what"); document.getElementById("mTitle").focus(); return; }
  if(!matLangsOn().length){ setMStepOpen("when"); document.getElementById("langErr").style.display = "block"; document.getElementById("langErr").scrollIntoView({block:"center"}); return; }
  syncMatLang();
  if(!themeIds.length){ setMStepOpen("when"); document.getElementById("themeErr").style.display = "block"; document.getElementById("themeErr").scrollIntoView({block:"center"}); return; }
  const evOn = evtToggle.classList.contains("on");
  const body = JSON.stringify({
    folder_id: selectedFolder, title, format: selectedFormat,
    day: isoDateToMarathonDay(document.getElementById("mDay").value),
    close_day: isoDateToMarathonDay(document.getElementById("mClose").value),
    lang: selectedMatLang,
    tags: themeIds, url: document.getElementById("mLink").value.trim() || "#",
    calendar_event_id: evOn ? (document.getElementById("evtPick").value || null) : null,
  });
  try{
    if(editingMaterialId){
      await apiFetch(`/api/admin/materials/${editingMaterialId}`, {method:"PUT", body});
      showToast("Материал «"+title+"» обновлён ✓");
      cancelEditMaterial();
    } else {
      await apiFetch("/api/admin/materials", {method:"POST", body});
      showToast("Материал «"+title+"» сохранён ✓");
      document.getElementById("mTitle").value = "";
      document.getElementById("mLink").value = "";
      document.getElementById("mFile").value = "";
      resetFileBox();
      mDayPicker.reset();
      document.querySelectorAll("#mThemes .tchip.on").forEach(c=>c.classList.remove("on"));
      setMStepOpen("folder");
      updateMStepSummaries();
    }
    await loadMaterials();
  }catch(e){}
});

let EVENT_TYPES = ["Мастермайнд","Онлайн-практика","Эфир с гостем"];
let selectedType = EVENT_TYPES[0];
function renderTypePicker(){
  const wrap = document.getElementById("typePicker");
  wrap.innerHTML = EVENT_TYPES.map(t=>`<div class="tchip${t===selectedType?" on":""}" data-ty="${t}">${t}</div>`).join("")
    + `<div class="tchip" id="typePlusChip">+ новый тип</div>`;
  wrap.querySelectorAll(".tchip[data-ty]").forEach(c=>{
    c.addEventListener("click", ()=>{
      selectedType = c.dataset.ty;
      document.getElementById("newTypeForm").style.display = "none";
      renderTypePicker();
    });
  });
  document.getElementById("typePlusChip").addEventListener("click", ()=>{
    const f = document.getElementById("newTypeForm");
    f.style.display = (f.style.display==="none") ? "flex" : "none";
    if(f.style.display==="flex") document.getElementById("ntName").focus();
  });
}
renderTypePicker();
document.getElementById("ntCreate").addEventListener("click", ()=>{
  const name = document.getElementById("ntName").value.trim();
  if(!name || EVENT_TYPES.includes(name)){ document.getElementById("ntName").focus(); return; }
  EVENT_TYPES.push(name);
  selectedType = name;
  document.getElementById("ntName").value = "";
  document.getElementById("newTypeForm").style.display = "none";
  renderTypePicker();
  showToast("Тип «"+name+"» добавлен ✓");
});

const MONTHS_SHORT = ["янв","фев","мар","апр","май","июн","июл","авг","сен","окт","ноя","дек"];
let EVENTS = []; // [{id,date,title,type,time,link}] – грузится с сервера
function fmtDate(iso){
  const d = new Date(iso+"T00:00:00");
  return {num:d.getDate(), lbl:MONTHS_SHORT[d.getMonth()]};
}
function renderEvents(){
  const list = document.getElementById("evList");
  const todayStr = new Date().toISOString().slice(0,10);
  list.innerHTML = EVENTS.length ? EVENTS.slice().sort((a,b)=>a.date.localeCompare(b.date)).map((e)=>{
    const d = fmtDate(e.date);
    const past = e.date < todayStr;
    return `
    <div class="evrow${past?' past':''}">
      <div class="evday">${d.num}<br><span style="font-size:8px;font-weight:600;text-transform:uppercase">${d.lbl}</span></div>
      <div class="evbody"><div class="evttl">${e.title}</div><div class="evmeta">${e.time||""}${past?' · прошёл':''}${e.record_link?' · запись ✓':(past?' · без записи':'')}</div></div>
      <div class="evtag">${e.type||""}</div>
      <button class="evbtn" data-edit="${e.id}" aria-label="редактировать">✎</button>
      <button class="evbtn" data-del="${e.id}">✕</button>
    </div>`;
  }).join("") : `<div class="hint" style="margin:0">пока нет эфиров</div>`;
  list.querySelectorAll("[data-del]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      try{
        await apiFetch(`/api/admin/calendar-events/${b.dataset.del}`, {method:"DELETE"});
        EVENTS = EVENTS.filter(e=>String(e.id)!==b.dataset.del);
        renderEvents();
        renderEvtPick();
        showToast("Эфир удалён");
        if(String(editingEventId)===b.dataset.del) cancelEditEvent();
      }catch(e){}
    });
  });
  list.querySelectorAll("[data-edit]").forEach(b=>{
    b.addEventListener("click", ()=>{
      const ev = EVENTS.find(e=>String(e.id)===b.dataset.edit);
      if(ev) startEditEvent(ev);
    });
  });
}
let editingEventId = null;
function startEditEvent(ev){
  editingEventId = ev.id;
  eDayPicker.setValue(ev.date);
  document.getElementById("eTitle").value = ev.title || "";
  document.getElementById("eTime").value = ev.time || "";
  document.getElementById("eLink").value = ev.link || "";
  document.getElementById("eRecord").value = ev.record_link || "";
  document.getElementById("eRecordPass").value = ev.record_pass || "";
  if(ev.type && !EVENT_TYPES.includes(ev.type)) EVENT_TYPES.push(ev.type);
  selectedType = ev.type || EVENT_TYPES[0];
  renderTypePicker();
  const btn = document.getElementById("saveEvent");
  btn.textContent = "Сохранить изменения";
  document.getElementById("cancelEditEvent").hidden = false;
  document.getElementById("eTitle").closest("section, div")?.scrollIntoView({block:"center", behavior:"smooth"});
}
function cancelEditEvent(){
  editingEventId = null;
  eDayPicker.reset();
  document.getElementById("eTitle").value = "";
  document.getElementById("eTime").value = "";
  document.getElementById("eLink").value = "";
  document.getElementById("eRecord").value = "";
  document.getElementById("eRecordPass").value = "";
  selectedType = EVENT_TYPES[0];
  renderTypePicker();
  document.getElementById("saveEvent").textContent = "Добавить в календарь";
  document.getElementById("cancelEditEvent").hidden = true;
}
function renderEvtPick(){
  const sel = document.getElementById("evtPick");
  sel.innerHTML = EVENTS.length
    ? EVENTS.slice().sort((a,b)=>a.date.localeCompare(b.date)).map(e=>{
        const d = fmtDate(e.date);
        return `<option value="${e.id}">${d.num} ${d.lbl} – ${e.title}</option>`;
      }).join("")
    : `<option value="">пока нет эфиров – сначала добавь в "Календарь"</option>`;
}
async function loadCalendarEvents(){
  try{ EVENTS = await apiFetch("/api/admin/calendar-events"); }catch(e){ EVENTS = []; }
  renderEvents();
  renderEvtPick();
}
loadCalendarEvents();
document.getElementById("saveEvent").addEventListener("click", async ()=>{
  const eventDate = document.getElementById("eDay").value;
  const title = document.getElementById("eTitle").value.trim();
  if(!eventDate){ document.getElementById("eDayWrap").scrollIntoView({block:"center"}); return; }
  if(!title){ document.getElementById("eTitle").focus(); return; }
  const body = JSON.stringify({
    date: eventDate, title, type: selectedType,
    time: document.getElementById("eTime").value.trim() || "19:00 (Нью-Йорк)",
    link: document.getElementById("eLink").value.trim(),
    record_link: document.getElementById("eRecord").value.trim(),
    record_pass: document.getElementById("eRecordPass").value.trim(),
  });
  try{
    if(editingEventId){
      await apiFetch(`/api/admin/calendar-events/${editingEventId}`, {method:"PUT", body});
      showToast("Эфир «"+title+"» обновлён ✓");
      cancelEditEvent();
    } else {
      await apiFetch("/api/admin/calendar-events", {method:"POST", body});
      showToast("Эфир «"+title+"» добавлен в календарь ✓");
      eDayPicker.reset();
      document.getElementById("eTitle").value = "";
      document.getElementById("eLink").value = "";
      document.getElementById("eRecord").value = "";
    }
    await loadCalendarEvents();
  }catch(e){}
});
document.getElementById("cancelEditEvent").addEventListener("click", cancelEditEvent);

const MEV_COLORS = [
  {v:"lav", l:"Лавандовый", css:"var(--lav)"},
  {v:"sage", l:"Шалфейный", css:"var(--sage)"},
  {v:"sand", l:"Песочный", css:"var(--sand)"},
  {v:"grad1", l:"Градиент 1", css:"linear-gradient(135deg,var(--sand),var(--lav))"},
  {v:"grad2", l:"Градиент 2", css:"linear-gradient(135deg,var(--lav),var(--sage))"}
];
let selectedMevColor = MEV_COLORS[0].v;
function renderMevColorPicker(){
  const wrap = document.getElementById("mevColorPicker");
  wrap.innerHTML = MEV_COLORS.map(c=>`<div class="cchip${c.v===selectedMevColor?" on":""}" data-c="${c.v}">
    <span class="cswatch" style="background:${c.css}"></span>${c.l}</div>`).join("");
  wrap.querySelectorAll(".cchip").forEach(el=>{
    el.addEventListener("click", ()=>{ selectedMevColor = el.dataset.c; renderMevColorPicker(); });
  });
}
renderMevColorPicker();

let MILA_EVENTS = []; // [{id,title,date_place,link,color}] – грузится с сервера
function renderMevList(){
  const wrap = document.getElementById("mevList");
  wrap.innerHTML = MILA_EVENTS.length ? MILA_EVENTS.map((e)=>{
    const c = MEV_COLORS.find(x=>x.v===e.color) || MEV_COLORS[0];
    return `<div class="mevrow">
      <div class="ph" style="background:${c.css}"></div>
      <div class="b"><h4>${e.title}</h4><div class="dt">${e.date_place}</div></div>
      <button class="evbtn" data-medit="${e.id}" aria-label="редактировать">✎</button>
      <button class="evbtn" data-del="${e.id}">✕</button>
    </div>`;
  }).join("") : `<div class="hint" style="margin:0">пока нет мероприятий</div>`;
  wrap.querySelectorAll("[data-del]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      try{
        await apiFetch(`/api/admin/mila-events/${b.dataset.del}`, {method:"DELETE"});
        MILA_EVENTS = MILA_EVENTS.filter(e=>String(e.id)!==b.dataset.del);
        renderMevList();
        showToast("Мероприятие удалено");
        if(String(editingMevId)===b.dataset.del) cancelEditMev();
      }catch(e){}
    });
  });
  wrap.querySelectorAll("[data-medit]").forEach(b=>{
    b.addEventListener("click", ()=>{
      const ev = MILA_EVENTS.find(e=>String(e.id)===b.dataset.medit);
      if(ev) startEditMev(ev);
    });
  });
}
let editingMevId = null;
function startEditMev(ev){
  editingMevId = ev.id;
  document.getElementById("mevTitle").value = ev.title || "";
  document.getElementById("mevDate").value = ev.date || "";
  document.getElementById("mevPlace").value = ev.place || "";
  document.getElementById("mevDesc").value = ev.description || "";
  document.getElementById("mevLink").value = (ev.link && ev.link!=="#") ? ev.link : "";
  document.getElementById("mevPhoto").value = "";
  selectedMevColor = ev.color || MEV_COLORS[0].v;
  renderMevColorPicker();
  document.getElementById("saveEventMila").textContent = "Сохранить изменения";
  document.getElementById("cancelEditMev").hidden = false;
  document.getElementById("mevTitle").scrollIntoView({block:"center", behavior:"smooth"});
}
function cancelEditMev(){
  editingMevId = null;
  document.getElementById("mevTitle").value = "";
  document.getElementById("mevDate").value = "";
  document.getElementById("mevPlace").value = "";
  document.getElementById("mevDesc").value = "";
  document.getElementById("mevLink").value = "";
  document.getElementById("mevPhoto").value = "";
  selectedMevColor = MEV_COLORS[0].v;
  renderMevColorPicker();
  document.getElementById("saveEventMila").textContent = "Добавить мероприятие";
  document.getElementById("cancelEditMev").hidden = true;
}
async function loadMilaEvents(){
  try{ MILA_EVENTS = await apiFetch("/api/admin/mila-events"); }catch(e){ MILA_EVENTS = []; }
  renderMevList();
}
loadMilaEvents();
document.getElementById("saveEventMila").addEventListener("click", async ()=>{
  const title = document.getElementById("mevTitle").value.trim();
  const dateVal = document.getElementById("mevDate").value.trim();
  if(!title){ document.getElementById("mevTitle").focus(); return; }
  if(!dateVal){ document.getElementById("mevDate").focus(); return; }
  const photoFile = document.getElementById("mevPhoto").files[0];
  const photo = photoFile ? await readFileAsDataUrl(photoFile) : null;
  const body = JSON.stringify({
    title, date: dateVal, place: document.getElementById("mevPlace").value.trim(),
    description: document.getElementById("mevDesc").value.trim(), photo,
    link: document.getElementById("mevLink").value.trim() || "#", color: selectedMevColor,
  });
  try{
    if(editingMevId){
      await apiFetch(`/api/admin/mila-events/${editingMevId}`, {method:"PUT", body});
      showToast("Мероприятие «"+title+"» обновлено ✓");
      cancelEditMev();
    } else {
      await apiFetch("/api/admin/mila-events", {method:"POST", body});
      showToast("Мероприятие «"+title+"» добавлено ✓");
      document.getElementById("mevTitle").value = "";
      document.getElementById("mevDate").value = "";
      document.getElementById("mevPlace").value = "";
      document.getElementById("mevDesc").value = "";
      document.getElementById("mevLink").value = "";
      document.getElementById("mevPhoto").value = "";
    }
    await loadMilaEvents();
  }catch(e){}
});
document.getElementById("cancelEditMev").addEventListener("click", cancelEditMev);

/* ---- CRM: реальные данные с /api/admin/* на этом же сервере – та же cookie-сессия,
   что открыла эту страницу, никаких токенов/паролей в js не нужно ---- */
let PARTICIPANTS = [];
let crmLoaded = false;

async function apiFetch(path, opts){
  opts = opts || {};
  const res = await fetch(path, Object.assign({}, opts, {
    headers: Object.assign({"Content-Type":"application/json"}, opts.headers || {})
  }));
  if(res.status === 401){
    window.location.href = "/admin/login";
    throw new Error("unauthorized");
  }
  if(!res.ok){
    showToast("ошибка сервера: " + res.status);
    throw new Error("http " + res.status);
  }
  return res.status === 204 ? null : res.json();
}

let CLUB = [], clubProg = "all";
function clubEsc(t){ return String(t==null?"":t).replace(/[&<>"]/g, c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c])); }
async function loadClub(){
  const body = document.getElementById("clubBody");
  body.innerHTML = `<tr><td colspan="9" style="padding:24px;text-align:center;color:var(--ink-soft)">загрузка…</td></tr>`;
  try{ CLUB = await apiFetch("/api/admin/club-signups"); }catch(e){ CLUB = []; }
  CLUB = CLUB.filter(r=>!isFullMoon(r));
  renderClub();
}
/* ---- папка Full moon: заявки на круги в полнолуние (программа содержит «полнолуни» / full moon) ---- */
function isFullMoon(r){ return /полнолуни|full\\s*moon/i.test(r.program||""); }
let FM = [], fmProg = "all";
function fmField(msg, key){ const m = String(msg||"").match(new RegExp("^"+key+":\\\\s*(.+)$","mi")); return m ? m[1].trim() : ""; }
function fmRest(msg){ return String(msg||"").split("\\n").filter(l=>!/^(Оплата|Telegram):/i.test(l.trim())).join("\\n").trim(); }
async function loadFullmoon(){
  const body = document.getElementById("fmBody");
  body.innerHTML = `<tr><td colspan="10" style="padding:24px;text-align:center;color:var(--ink-soft)">загрузка…</td></tr>`;
  try{ FM = (await apiFetch("/api/admin/club-signups")).filter(isFullMoon); }catch(e){ FM = []; }
  renderFullmoon();
}
function renderFullmoon(){
  const progs = [...new Set(FM.map(r=>r.program||"–"))];
  if(fmProg!=="all" && !progs.includes(fmProg)) fmProg = "all";
  const chips = document.getElementById("fmProgChips");
  chips.innerHTML = progs.length > 1 ? (`<div class="crm-chip${fmProg==="all"?" on":""}" data-fp="all">все круги</div>` +
    progs.map(p=>`<div class="crm-chip${fmProg===p?" on":""}" data-fp="${clubEsc(p)}">${clubEsc(p)}</div>`).join("")) : "";
  chips.querySelectorAll("[data-fp]").forEach(c=>c.addEventListener("click", ()=>{ fmProg = c.dataset.fp; renderFullmoon(); }));
  const inProg = FM.filter(r=>fmProg==="all" || (r.program||"–")===fmProg);
  document.getElementById("fmTotal").textContent = inProg.length;
  document.getElementById("fmCard").textContent = inProg.filter(r=>/карта|stripe/i.test(fmField(r.message,"Оплата"))).length;
  document.getElementById("fmVZ").textContent = inProg.filter(r=>/venmo|zelle/i.test(fmField(r.message,"Оплата"))).length;
  const q = document.getElementById("fmSearch").value.trim().toLowerCase();
  const shown = inProg.filter(r=>!q || [r.name,r.email,r.phone].some(v=>(v||"").toLowerCase().includes(q)));
  const body = document.getElementById("fmBody");
  body.innerHTML = shown.length ? shown.map((r,i)=>`<tr>
      <td>${i+1}</td>
      <td class="nm">${clubEsc(r.name||"–")}<span class="em">${clubEsc(r.email||"")}</span></td>
      <td>${clubEsc(r.phone||"–")}</td>
      <td>${clubEsc(fmField(r.message,"Оплата")||"–")}</td>
      <td>${clubEsc(fmField(r.message,"Telegram")||"–")}</td>
      <td style="max-width:240px;white-space:pre-wrap">${clubEsc(fmRest(r.message)||"–")}</td>
      <td style="text-align:center"><input type="checkbox" class="crm-free" data-fnews="${r.id}" ${r.fm_news?"checked":""} title="FMnews – письмо отправлено"></td>
      <td>${fmtDT(r.created)}</td>
      <td><input class="crm-note" data-fnote="${r.id}" value="${clubEsc(r.note||"")}" placeholder="заметка…"></td>
      <td style="text-align:right"><button class="crm-del" data-fdel="${r.id}">удалить</button></td>
    </tr>`).join("") : `<tr><td colspan="10" style="padding:24px;text-align:center;color:var(--ink-soft)">${FM.length ? "ничего не нашлось" : "пока нет заявок на круг в полнолуние"}</td></tr>`;
  body.querySelectorAll("[data-fnews]").forEach(cb=>cb.addEventListener("change", async ()=>{
    try{ await apiFetch("/api/admin/club-signups/"+cb.dataset.fnews, {method:"PUT", body: JSON.stringify({fm_news: cb.checked})});
      const r = FM.find(x=>String(x.id)===cb.dataset.fnews); if(r) r.fm_news = cb.checked; showToast(cb.checked ? "FMnews ✓" : "FMnews снято"); if(EM_MODE==="fm") loadEmails(); }catch(e){ cb.checked = !cb.checked; }
  }));
  body.querySelectorAll("[data-fnote]").forEach(inp=>inp.addEventListener("change", async ()=>{
    try{ await apiFetch("/api/admin/club-signups/"+inp.dataset.fnote, {method:"PUT", body: JSON.stringify({note: inp.value})});
      const r = FM.find(x=>String(x.id)===inp.dataset.fnote); if(r) r.note = inp.value; showToast("Заметка сохранена ✓"); }catch(e){}
  }));
  body.querySelectorAll("[data-fdel]").forEach(b=>b.addEventListener("click", async ()=>{
    if(!(await askConfirm("Удалить эту заявку?"))) return;
    try{ await apiFetch("/api/admin/club-signups/"+b.dataset.fdel, {method:"DELETE"});
      FM = FM.filter(x=>String(x.id)!==b.dataset.fdel); renderFullmoon(); }catch(e){}
  }));
}
document.getElementById("fmSearch").addEventListener("input", renderFullmoon);
/* ---- Аналитика: данные Google Analytics (G-NJ15PTQFGJ) ---- */
let gaDays = 30;
const GA_SRC = {"(direct)":"прямые заходы / ссылки", "google":"Google", "instagram.com":"Instagram", "l.instagram.com":"Instagram", "t.me":"Telegram", "telegram":"Telegram", "facebook.com":"Facebook", "m.facebook.com":"Facebook", "l.facebook.com":"Facebook", "youtube.com":"YouTube"};
const GA_DEV = {"mobile":"телефон", "desktop":"компьютер", "tablet":"планшет"};
function gaList(arr, map){
  if(!arr || !arr.length) return '<div class="ga-note">пока нет данных</div>';
  const mx = Math.max.apply(null, arr.map(x=>x.v)) || 1;
  return arr.map(x=>`<div class="ga-row"><span class="n">${clubEsc((map && map[x.k]) || x.k)}</span><span class="c">${x.v}</span><span class="bar"><i style="width:${Math.max(3, Math.round(x.v/mx*100))}%"></i></span></div>`).join("");
}
async function loadAnalytics(){
  const body = document.getElementById("gaBody");
  body.innerHTML = '<div class="ga-empty">загрузка…</div>';
  let d;
  try{ d = await apiFetch("/api/admin/analytics?days=" + gaDays); }catch(e){ body.innerHTML = '<div class="ga-empty">не удалось загрузить</div>'; return; }
  if(!d.configured){
    body.innerHTML = '<div class="ga-empty"><b>Google Analytics ещё не подключён к админке.</b><br>Добавь на Render переменные <code>GA_PROPERTY_ID</code> и <code>GA_SA_JSON</code> (ключ сервисного аккаунта с доступом Viewer) – и здесь появится статистика сайтов.</div>';
    return;
  }
  if(d.error){
    body.innerHTML = '<div class="ga-empty"><b>Google ответил ошибкой:</b><br>' + clubEsc(d.error) + '<br><br>Проверь, что сервисному аккаунту дан доступ Viewer в Analytics и включён Google Analytics Data API.</div>';
    return;
  }
  const s = d.series || [], mx = Math.max.apply(null, s.map(x=>x.u).concat([1]));
  const fmt = iso => { const p = iso.split("-"); return p[2] + "." + p[1]; };
  const t = d.totals;
  body.innerHTML = `
    <div class="ga-live"><span class="ga-dot"></span>сейчас на сайтах: <b>${d.live}</b></div>
    <div class="crm-stats">
      <div class="crm-stat"><div class="l">посетители</div><div class="v">${t.users}</div></div>
      <div class="crm-stat"><div class="l">новые</div><div class="v">${t.new}</div></div>
      <div class="crm-stat"><div class="l">визиты</div><div class="v">${t.sessions}</div></div>
      <div class="crm-stat"><div class="l">просмотры страниц</div><div class="v">${t.views}</div></div>
    </div>
    <div class="ga-card"><h3>Посетители по дням</h3>
      <div class="ga-chart">${s.map(x=>`<div class="b" style="height:${Math.max(2, Math.round(x.u/mx*100))}%" title="${fmt(x.d)}: ${x.u} посет., ${x.v} просм."></div>`).join("")}</div>
      <div class="ga-axis"><span>${s.length ? fmt(s[0].d) : ""}</span><span>${s.length ? fmt(s[Math.floor(s.length/2)].d) : ""}</span><span>${s.length ? fmt(s[s.length-1].d) : ""}</span></div>
    </div>
    <div class="ga-grid">
      <div class="ga-card"><h3>Сайты · просмотры</h3>${gaList(d.sites)}</div>
      <div class="ga-card"><h3>Откуда приходят · визиты</h3>${gaList(d.sources, GA_SRC)}</div>
      <div class="ga-card"><h3>Устройства · посетители</h3>${gaList(d.devices, GA_DEV)}</div>
      <div class="ga-card"><h3>Страны · посетители</h3>${gaList(d.countries)}</div>
      <div class="ga-card"><h3>Города · посетители</h3>${gaList(d.cities)}</div>
      <div class="ga-card"><h3>Популярные страницы</h3>${gaList((d.pages||[]).map(p=>({k: p.site + " · " + p.path, v: p.v})))}</div>
    </div>
    <div class="ga-foot">данные Google Analytics, обновляются раз в 10 минут · подробнее – analytics.google.com</div>`;
}
document.querySelectorAll("#gaDays [data-gd]").forEach(c=>c.addEventListener("click", ()=>{
  gaDays = Number(c.dataset.gd);
  document.querySelectorAll("#gaDays [data-gd]").forEach(x=>x.classList.toggle("on", x===c));
  loadAnalytics();
}));
function renderClub(){
  document.getElementById("clubTotal").textContent = CLUB.length;
  document.getElementById("clubNew").textContent = CLUB.filter(r=>!r.done).length;
  document.getElementById("clubDone").textContent = CLUB.filter(r=>r.done).length;
  const progs = [...new Set(CLUB.map(r=>r.program||"–"))];
  if(clubProg!=="all" && !progs.includes(clubProg)) clubProg = "all";
  const chips = document.getElementById("clubProgChips");
  chips.innerHTML = `<div class="crm-chip${clubProg==="all"?" on":""}" data-cp="all">все программы</div>` +
    progs.map(p=>`<div class="crm-chip${clubProg===p?" on":""}" data-cp="${clubEsc(p)}">${clubEsc(p)}</div>`).join("");
  chips.querySelectorAll("[data-cp]").forEach(c=>c.addEventListener("click", ()=>{ clubProg = c.dataset.cp; renderClub(); }));
  const q = document.getElementById("clubSearch").value.trim().toLowerCase();
  const shown = CLUB.filter(r=>(clubProg==="all" || (r.program||"–")===clubProg) &&
    (!q || [r.name,r.email,r.phone].some(v=>(v||"").toLowerCase().includes(q))));
  const body = document.getElementById("clubBody");
  body.innerHTML = shown.length ? shown.map((r,i)=>`<tr>
      <td>${i+1}</td>
      <td class="nm">${clubEsc(r.name||"–")}<span class="em">${clubEsc(r.email||"")}</span></td>
      <td>${clubEsc(r.phone||"–")}</td>
      <td>${clubEsc(r.program||"–")}</td>
      <td style="max-width:240px;white-space:pre-wrap">${clubEsc(r.message||"–")}</td>
      <td>${fmtDT(r.created)}</td>
      <td><input class="crm-note" data-cnote="${r.id}" value="${clubEsc(r.note||"")}" placeholder="заметка…"></td>
      <td style="text-align:center"><input type="checkbox" class="crm-free" data-cdone="${r.id}" ${r.done?"checked":""} title="news1"></td>
      <td style="text-align:right"><button class="crm-del" data-cdel="${r.id}">удалить</button></td>
    </tr>`).join("") : `<tr><td colspan="9" style="padding:24px;text-align:center;color:var(--ink-soft)">${CLUB.length ? "ничего не нашлось" : "пока нет заявок с сайта клуба"}</td></tr>`;
  body.querySelectorAll("[data-cnote]").forEach(inp=>inp.addEventListener("change", async ()=>{
    try{ await apiFetch("/api/admin/club-signups/"+inp.dataset.cnote, {method:"PUT", body: JSON.stringify({note: inp.value})});
      const r = CLUB.find(x=>String(x.id)===inp.dataset.cnote); if(r) r.note = inp.value; showToast("Заметка сохранена ✓"); }catch(e){}
  }));
  body.querySelectorAll("[data-cdone]").forEach(cb=>cb.addEventListener("change", async ()=>{
    try{ await apiFetch("/api/admin/club-signups/"+cb.dataset.cdone, {method:"PUT", body: JSON.stringify({done: cb.checked})});
      const r = CLUB.find(x=>String(x.id)===cb.dataset.cdone); if(r) r.done = cb.checked; renderClub(); }catch(e){ cb.checked = !cb.checked; }
  }));
  body.querySelectorAll("[data-cdel]").forEach(b=>b.addEventListener("click", async ()=>{
    if(!(await askConfirm("Удалить эту заявку?"))) return;
    try{ await apiFetch("/api/admin/club-signups/"+b.dataset.cdel, {method:"DELETE"});
      CLUB = CLUB.filter(x=>String(x.id)!==b.dataset.cdel); renderClub(); }catch(e){}
  }));
}
document.getElementById("clubSearch").addEventListener("input", renderClub);
document.querySelectorAll("[data-close]").forEach(b=>b.addEventListener("click", ()=>document.getElementById(b.dataset.close).classList.remove("open")));
["clubAddOverlay","clubImportOverlay"].forEach(id=>document.getElementById(id).addEventListener("click", e=>{ if(e.target.id===id) e.currentTarget.classList.remove("open"); }));
const CLUB_PROGRAMS = ["Кундалини-йога и Звуковая ванна (среда, 7:30 pm)","Программа наставничества «Я ЕСТЬ»","Сессия с поющими чашами","Марафон «Начни сегодня!»"];
document.getElementById("clubAddOpen").addEventListener("click", ()=>{
  const progs = [...new Set(CLUB_PROGRAMS.concat(CLUB.map(r=>r.program).filter(Boolean)))];
  document.getElementById("clProgList").innerHTML = progs.map(p=>`<option value="${clubEsc(p)}">`).join("");
  ["clName","clEmail","clPhone","clProgram","clMsg","clNote"].forEach(id=>document.getElementById(id).value="");
  document.getElementById("clubAddOverlay").classList.add("open");
  setTimeout(()=>document.getElementById("clName").focus(), 50);
});
document.getElementById("clAdd").addEventListener("click", async ()=>{
  const v = id=>document.getElementById(id).value.trim();
  const body = {name:v("clName"), email:v("clEmail"), phone:v("clPhone"), program:v("clProgram"), message:v("clMsg"), note:v("clNote")};
  if(!body.name && !body.email && !body.phone){ showToast("впиши хотя бы имя, email или телефон"); return; }
  try{
    const row = await apiFetch("/api/admin/club-signups", {method:"POST", body: JSON.stringify(body)});
    CLUB.unshift(row); renderClub();
    document.getElementById("clubAddOverlay").classList.remove("open");
    showToast("Добавлено в CRM main ✓");
  }catch(e){}
});

/* ---- загрузка таблицы (Excel / CSV) ---- */
const CLUB_FIELDS = [["name","Имя"],["email","Email"],["phone","Телефон"],["program","Программа"],["message","Вопрос / комментарий"],["note","Заметка"]];
const CLUB_GUESS = {name:/(^|\\s)(имя|фио|name|full ?name|участниц)/i, email:/(e-?mail|почта|мейл)/i, phone:/(тел|phone|номер|whats)/i,
  program:/(программ|мероприят|event|program|курс)/i, message:/(вопрос|коммент|message|сообщен)/i, note:/(заметк|note|примеч)/i};
let clubSheet = null;  // {head:[], rows:[[]]}
function loadXLSX(){
  return new Promise((ok, bad)=>{
    if(window.XLSX) return ok();
    const sc = document.createElement("script");
    sc.src = "https://cdnjs.cloudflare.com/ajax/libs/xlsx/0.18.5/xlsx.full.min.js";
    sc.onload = ()=>ok(); sc.onerror = ()=>bad(new Error("xlsx"));
    document.head.appendChild(sc);
  });
}
document.getElementById("clubImportOpen").addEventListener("click", ()=>{
  clubSheet = null; document.getElementById("clubImportStep").hidden = true;
  document.getElementById("clubDrop").innerHTML = "перетащи файл сюда или <b>выбери на компьютере</b><br>Excel (.xlsx, .xls) или CSV · первая строка – названия колонок";
  document.getElementById("clubImportOverlay").classList.add("open");
});
const clubDrop = document.getElementById("clubDrop");
clubDrop.addEventListener("click", ()=>document.getElementById("clubFile").click());
clubDrop.addEventListener("dragover", e=>e.preventDefault());
clubDrop.addEventListener("drop", e=>{ e.preventDefault(); if(e.dataTransfer.files[0]) readClubFile(e.dataTransfer.files[0]); });
document.getElementById("clubFile").addEventListener("change", e=>{ if(e.target.files[0]) readClubFile(e.target.files[0]); e.target.value=""; });
async function readClubFile(file){
  clubDrop.textContent = "читаю «"+file.name+"»…";
  try{
    await loadXLSX();
    const wb = XLSX.read(await file.arrayBuffer(), {type:"array"});
    const ws = wb.Sheets[wb.SheetNames[0]];
    const aoa = XLSX.utils.sheet_to_json(ws, {header:1, defval:"", raw:false}).filter(r=>r.some(c=>String(c).trim()));
    if(aoa.length < 2){ clubDrop.innerHTML = "в файле не нашлось строк с людьми – <b>выбрать другой файл</b>"; return; }
    clubSheet = {head: aoa[0].map(h=>String(h).trim()), rows: aoa.slice(1)};
    clubDrop.innerHTML = "файл: <b>"+clubEsc(file.name)+"</b> · "+clubSheet.rows.length+" строк (заменить – выбери другой)";
    renderClubMap();
  }catch(e){
    clubDrop.innerHTML = "не получилось прочитать файл – сохрани его как .xlsx или .csv и <b>попробуй ещё раз</b>";
  }
}
function renderClubMap(){
  const head = clubSheet.head, used = new Set();
  const opts = sel=>`<option value="">— не загружать —</option>`+head.map((h,i)=>`<option value="${i}"${sel===i?" selected":""}>${clubEsc(h||("колонка "+(i+1)))}</option>`).join("");
  document.getElementById("clubMap").innerHTML = CLUB_FIELDS.map(([k,l])=>{
    let g = head.findIndex((h,i)=>!used.has(i) && CLUB_GUESS[k].test(h));
    if(g>=0) used.add(g);
    return `<span>${l}</span><select data-map="${k}">${opts(g)}</select>`;
  }).join("");
  document.querySelectorAll("[data-map]").forEach(s=>s.addEventListener("change", renderClubPrev));
  document.getElementById("clubImportStep").hidden = false;
  renderClubPrev();
}
function clubMapped(){
  const m = {}; document.querySelectorAll("[data-map]").forEach(s=>{ if(s.value!=="") m[s.dataset.map] = +s.value; });
  return clubSheet.rows.map(r=>{ const o = {}; Object.entries(m).forEach(([k,i])=>o[k] = String(r[i]==null?"":r[i]).trim()); return o; })
    .filter(o=>o.name || o.email || o.phone);
}
function renderClubPrev(){
  const rows = clubMapped(), cols = CLUB_FIELDS.filter(([k])=>document.querySelector(`[data-map="${k}"]`).value!=="");
  document.getElementById("clubPrev").innerHTML = `<tr>${cols.map(([,l])=>`<th>${l}</th>`).join("")}</tr>` +
    rows.slice(0,5).map(o=>`<tr>${cols.map(([k])=>`<td>${clubEsc(o[k]||"–")}</td>`).join("")}</tr>`).join("");
  document.getElementById("clubImportInfo").textContent = rows.length ? `будет загружено до ${rows.length} человек (первые 5 – выше); у кого email уже есть в CRM main – пропустим` : "выбери, в какой колонке имя, email или телефон";
  document.getElementById("clubImportGo").disabled = !rows.length;
}
document.getElementById("clubImportGo").addEventListener("click", async ()=>{
  const rows = clubMapped(); if(!rows.length) return;
  const btn = document.getElementById("clubImportGo"); btn.disabled = true; btn.textContent = "загружаю…";
  try{
    const r = await apiFetch("/api/admin/club-signups/import", {method:"POST", body: JSON.stringify({rows})});
    document.getElementById("clubImportOverlay").classList.remove("open");
    showToast("Загружено: "+r.added+(r.skipped ? " · пропущено (уже есть / пустые): "+r.skipped : ""));
    await loadClub();
  }catch(e){}
  btn.disabled = false; btn.textContent = "Загрузить";
});

function fmtDT(ts){
  if(!ts) return "–";
  const d = new Date(ts * 1000);
  return d.toLocaleDateString("ru-RU",{day:"2-digit",month:"2-digit"}) + " " + d.toLocaleTimeString("ru-RU",{hour:"2-digit",minute:"2-digit"});
}

async function loadParticipants(){
  const body = document.getElementById("crmBody");
  body.innerHTML = `<tr><td colspan="9" style="padding:24px;text-align:center;color:var(--ink-soft)">загрузка…</td></tr>`;
  try{
    PARTICIPANTS = await apiFetch("/api/admin/signups");
    crmLoaded = true;
    renderParticipants();
  }catch(e){
    if(crmLoaded === false) body.innerHTML = `<tr><td colspan="9" style="padding:24px;text-align:center;color:var(--ink-soft)">не удалось загрузить</td></tr>`;
  }
}

let crmStatus = "all";
let crmMethod = "all";

function renderParticipants(){
  document.getElementById("crmTotal").textContent = PARTICIPANTS.length;
  document.getElementById("crmPaid").textContent = PARTICIPANTS.filter(p=>p.status==="оплачено").length;
  document.getElementById("crmWait").textContent = PARTICIPANTS.filter(p=>p.status!=="оплачено").length;
  const q = document.getElementById("crmSearch").value.trim().toLowerCase();
  const shown = PARTICIPANTS.filter(p=>{
    if(crmStatus!=="all" && p.status!==crmStatus) return false;
    if(crmMethod!=="all" && p.method!==crmMethod) return false;
    if(!q) return true;
    return [p.name,p.email,p.phone,p.instagram].some(v=>(v||"").toLowerCase().includes(q));
  });
  const body = document.getElementById("crmBody");
  body.innerHTML = shown.length ? shown.map((p,i)=>{
    const paid = p.status === "оплачено";
    const badge = paid ? `<span class="crm-badge paid">оплачено</span>` : `<span class="crm-badge wait">ждёт</span>`;
    const confirmBtn = (paid || p.method==="stripe") ? "" : `<button class="crm-confirm" data-pay="${p.id}">Отметить оплаченным</button>`;
    return `<tr>
      <td>${i+1}</td>
      <td class="nm">${p.name||"–"}<span class="em">${p.email||""}</span></td>
      <td>${p.phone||"–"}</td>
      <td>${p.instagram||"–"}</td>
      <td>${p.method||"–"}</td>
      <td><input class="crm-amt" data-amount="${p.id}" value="${p.amount!=null?p.amount:""}" placeholder="–" inputmode="decimal"></td>
      <td>${badge}</td>
      <td style="text-align:center"><input type="checkbox" class="crm-free" data-free="${p.id}" ${p.free?'checked':''} title="Free"></td>
      <td style="text-align:center"><input type="checkbox" class="crm-news" data-crmem="${p.id}" ${p.emails?'checked':''} title="получать письма (аудитория Emails)"></td>
      <td>${fmtDT(p.confirmed || p.created)}</td>
      <td><input class="crm-note" data-note="${p.id}" value="${(p.note||"").replace(/"/g,"&quot;")}" placeholder="заметка…"></td>
      <td style="text-align:right;white-space:nowrap">${confirmBtn} <button class="crm-del" data-del="${p.id}">удалить</button></td>
    </tr>`;
  }).join("") : `<tr><td colspan="12" style="padding:24px;text-align:center;color:var(--ink-soft)">ничего не нашлось</td></tr>`;
  const emAll = document.getElementById("crmEmailsAll");
  emAll.checked = shown.length > 0 && shown.every(p=>p.emails);
  emAll.indeterminate = shown.some(p=>p.emails) && !emAll.checked;
  emAll.onchange = async ()=>{
    const on = emAll.checked, ids = shown.map(p=>p.id);
    if(!ids.length) return;
    try{
      await apiFetch("/api/admin/signups-emails", {method:"PUT", body: JSON.stringify({ids, emails:on})});
      shown.forEach(p=>p.emails = on);
      showToast(on ? "Emails: отмечены все в списке ("+ids.length+")" : "Emails: галочки сняты");
    }catch(e){}
    renderParticipants();
  };
  body.querySelectorAll("[data-crmem]").forEach(cb=>{
    cb.addEventListener("change", async ()=>{
      cb.disabled = true;
      try{
        await apiFetch(`/api/admin/signups/${cb.dataset.crmem}/note`, {method:"POST", body: JSON.stringify({emails: cb.checked})});
        const p = PARTICIPANTS.find(p=>String(p.id)===cb.dataset.crmem);
        if(p) p.emails = cb.checked;
        showToast(cb.checked ? "добавлена в рассылку Emails ✓" : "убрана из рассылки Emails");
      }catch(e){ cb.checked = !cb.checked; }
      cb.disabled = false;
      renderParticipants();
    });
  });

  body.querySelectorAll("[data-pay]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      b.disabled = true;
      try{
        const row = await apiFetch(`/api/admin/signups/${b.dataset.pay}/confirm`, {method:"POST"});
        const i = PARTICIPANTS.findIndex(p=>p.id===row.id);
        if(i>-1) PARTICIPANTS[i] = row;
        renderParticipants();
        showToast((row.name||row.email)+" отмечена оплаченной – приглашение в канал отправлено");
      }catch(e){ b.disabled = false; }
    });
  });
  body.querySelectorAll("[data-del]").forEach(b=>{
    b.addEventListener("click", async ()=>{
      if(!(await askConfirm("Удалить эту заявку?"))) return;
      try{
        await apiFetch(`/api/admin/signups/${b.dataset.del}`, {method:"DELETE"});
        PARTICIPANTS = PARTICIPANTS.filter(p=>String(p.id)!==b.dataset.del);
        renderParticipants();
      }catch(e){}
    });
  });
  body.querySelectorAll("[data-free]").forEach(cb=>{
    cb.addEventListener("change", async ()=>{
      try{
        await apiFetch(`/api/admin/signups/${cb.dataset.free}/note`, {method:"POST", body: JSON.stringify({free: cb.checked})});
        const p = PARTICIPANTS.find(p=>String(p.id)===cb.dataset.free);
        if(p) p.free = cb.checked;
        showToast(cb.checked ? "Отмечено как Free" : "Отметка Free снята");
      }catch(e){ cb.checked = !cb.checked; }
    });
  });
  body.querySelectorAll("[data-note]").forEach(inp=>{
    inp.addEventListener("change", async ()=>{
      try{ await apiFetch(`/api/admin/signups/${inp.dataset.note}/note`, {method:"POST", body: JSON.stringify({note: inp.value})}); }
      catch(e){}
    });
  });
  body.querySelectorAll("[data-amount]").forEach(inp=>{
    inp.addEventListener("change", async ()=>{
      const v = inp.value.trim().replace(",",".");
      try{
        await apiFetch(`/api/admin/signups/${inp.dataset.amount}/note`, {method:"POST", body: JSON.stringify({amount: v === "" ? null : v})});
        const p = PARTICIPANTS.find(p=>String(p.id)===inp.dataset.amount);
        if(p) p.amount = v === "" ? null : parseFloat(v);
      }catch(e){}
    });
  });
}
document.getElementById("crmSearch").addEventListener("input", renderParticipants);
document.querySelectorAll("#crmStatusChips .crm-chip").forEach(c=>{
  c.addEventListener("click", ()=>{
    document.querySelectorAll("#crmStatusChips .crm-chip").forEach(x=>x.classList.remove("on"));
    c.classList.add("on");
    crmStatus = c.dataset.status;
    renderParticipants();
  });
});
document.querySelectorAll("#crmMethodChips .crm-chip").forEach(c=>{
  c.addEventListener("click", ()=>{
    document.querySelectorAll("#crmMethodChips .crm-chip").forEach(x=>x.classList.remove("on"));
    c.classList.add("on");
    crmMethod = c.dataset.method;
    renderParticipants();
  });
});

document.getElementById("caAdd").addEventListener("click", async ()=>{
  const email = document.getElementById("caEmail").value.trim();
  if(!email){ document.getElementById("caEmail").focus(); return; }
  try{
    const row = await apiFetch("/api/admin/signups", {method:"POST", body: JSON.stringify({
      name: document.getElementById("caName").value.trim(),
      email,
      phone: document.getElementById("caPhone").value.trim(),
      instagram: document.getElementById("caTg").value.trim(),
      method: document.getElementById("caMethod").value,
      status: document.getElementById("caStatus").value,
      amount: document.getElementById("caAmount").value.trim() || null,
      note: document.getElementById("caNote").value.trim()
    })});
    PARTICIPANTS.unshift(row);
    renderParticipants();
    document.getElementById("caName").value = "";
    document.getElementById("caEmail").value = "";
    document.getElementById("caPhone").value = "";
    document.getElementById("caTg").value = "";
    document.getElementById("caAmount").value = "";
    document.getElementById("caNote").value = "";
    document.getElementById("crmAddOverlay").classList.remove("open");
    showToast("Заявка добавлена ✓");
  }catch(e){}
});

document.getElementById("crmAddOpen").addEventListener("click", ()=>{ document.getElementById("crmAddOverlay").classList.add("open"); });
document.getElementById("crmAddClose").addEventListener("click", ()=>{ document.getElementById("crmAddOverlay").classList.remove("open"); });
document.getElementById("crmAddOverlay").addEventListener("click", e=>{ if(e.target.id==="crmAddOverlay") e.currentTarget.classList.remove("open"); });
</script>
<div id="askConfirmBox" style="display:none;position:fixed;inset:0;z-index:9999;background:rgba(40,34,48,.45);align-items:center;justify-content:center;padding:20px">
  <div style="background:#fff;border-radius:18px;max-width:340px;width:100%;padding:22px 20px 18px;box-shadow:0 24px 60px -20px rgba(0,0,0,.45);font-family:inherit;text-align:center">
    <div id="askConfirmMsg" style="font-size:15px;line-height:1.45;color:#3D3646;margin-bottom:18px"></div>
    <div style="display:flex;gap:10px;justify-content:center">
      <button type="button" id="askConfirmNo" style="flex:1;padding:11px 14px;border-radius:999px;border:1px solid #E6DED6;background:#fff;color:#3D3646;font:inherit;font-weight:600;cursor:pointer">Отмена</button>
      <button type="button" id="askConfirmYes" style="flex:1;padding:11px 14px;border-radius:999px;border:none;background:#B3415A;color:#fff;font:inherit;font-weight:600;cursor:pointer">Удалить</button>
    </div>
  </div>
</div>
<script>
function askConfirm(msg){
  return new Promise(resolve=>{
    const box=document.getElementById("askConfirmBox");
    document.getElementById("askConfirmMsg").textContent=msg;
    box.style.display="flex";
    const yes=document.getElementById("askConfirmYes"), no=document.getElementById("askConfirmNo");
    const done=v=>{box.style.display="none";yes.onclick=no.onclick=box.onclick=null;resolve(v);};
    yes.onclick=()=>done(true); no.onclick=()=>done(false);
    box.onclick=e=>{ if(e.target===box) done(false); };
  });
}
</script>
<div id="askTextBox" style="display:none;position:fixed;inset:0;z-index:9999;background:rgba(40,34,48,.45);align-items:center;justify-content:center;padding:20px">
  <div style="background:#fff;border-radius:18px;max-width:360px;width:100%;padding:20px;box-shadow:0 24px 60px -20px rgba(0,0,0,.45)">
    <div id="askTextMsg" style="font-size:15px;font-weight:600;color:#3D3646;margin-bottom:12px"></div>
    <input id="askTextInput" type="text" style="width:100%;box-sizing:border-box;border:1.3px solid #6A9993;border-radius:12px;padding:11px 13px;font:inherit;font-size:15px;margin-bottom:16px">
    <div style="display:flex;gap:10px">
      <button type="button" id="askTextNo" style="flex:1;padding:11px;border-radius:999px;border:1px solid #E6DED6;background:#fff;font:inherit;font-weight:600;cursor:pointer">Отмена</button>
      <button type="button" id="askTextYes" style="flex:1;padding:11px;border-radius:999px;border:none;background:#6A9993;color:#fff;font:inherit;font-weight:600;cursor:pointer">Сохранить</button>
    </div>
  </div>
</div>
<script>
function askText(msg, value){
  return new Promise(resolve=>{
    const box=document.getElementById("askTextBox"), inp=document.getElementById("askTextInput");
    document.getElementById("askTextMsg").textContent=msg; inp.value=value||""; box.style.display="flex";
    setTimeout(()=>{inp.focus();inp.select();},30);
    const done=v=>{box.style.display="none";yes.onclick=no.onclick=inp.onkeydown=box.onclick=null;resolve(v);};
    const yes=document.getElementById("askTextYes"), no=document.getElementById("askTextNo");
    yes.onclick=()=>done(inp.value); no.onclick=()=>done(null);
    inp.onkeydown=e=>{ if(e.key==="Enter") done(inp.value); if(e.key==="Escape") done(null); };
    box.onclick=e=>{ if(e.target===box) done(null); };
  });
}
</script>
</body></html>"""


# ---------- обработчики ----------
async def register(request):
    """Форма Venmo/Zelle с лендинга: name, email, phone, ig, pay, msg (реальные поля сайта)."""
    data = await request.post()
    name = str(data.get("name", "")).strip()
    email = str(data.get("email", "")).strip()
    phone = str(data.get("phone", "")).strip()
    instagram = str(data.get("ig", "")).strip()
    comment = str(data.get("msg", "")).strip()
    method = str(data.get("pay", "")).strip().lower()
    if method not in ("venmo", "zelle") or not email:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    await DB_POOL.execute(
        "INSERT INTO signups (name, email, email_norm, instagram, phone, comment, method, status, created) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        name, email, normalize_email(email), instagram, phone, comment, method, "ждёт", time.time(),
    )
    try:
        await send_payment_qr_email(email, name, method)
    except Exception as e:
        print(f"[ПРЕДУПРЕЖДЕНИЕ] не удалось отправить дубль qr на почту: {e}")
    return web.json_response({"ok": True})


async def club_register(request):
    """Форма записи с сайта клуба (serenitymoonevents.com): name, email, phone, program, msg."""
    try:
        data = await request.post()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    if str(data.get("website", "")).strip():  # скрытое поле-ловушка для ботов
        return web.json_response({"ok": True})
    name = str(data.get("name", "")).strip()[:200]
    email = str(data.get("email", "")).strip()[:200]
    phone = str(data.get("phone", "")).strip()[:60]
    program = str(data.get("program", "")).strip()[:200]
    msg = str(data.get("msg", "")).strip()[:3000]
    if not email or "@" not in email or not program:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    await DB_POOL.execute(
        "INSERT INTO club_signups (name, email, email_norm, phone, program, message, created) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7)",
        name, email, normalize_email(email), phone, program, msg, time.time(),
    )
    return web.json_response({"ok": True})


# ---------- auth кабинета участниц (supabase auth, 2026-10-19) ----------
# регистрация разрешена только тем, чья почта уже есть в signups со статусом "оплачено" —
# так в кабинет не попадёт никто, кто не оплатил марафон.
async def api_auth_register(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    email = str(data.get("email", "")).strip()
    password = str(data.get("password", ""))
    if not email or not password or len(password) < 6:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    email_norm = normalize_email(email)

    paid = await DB_POOL.fetchval(
        "SELECT 1 FROM signups WHERE email_norm=$1 AND status='оплачено' LIMIT 1", email_norm
    )
    if not paid:
        return web.json_response({"ok": False, "error": "not_paid"}, status=403)

    already = await DB_POOL.fetchval("SELECT 1 FROM profiles WHERE email_norm=$1 LIMIT 1", email_norm)
    if already:
        return web.json_response({"ok": False, "error": "user_already_exists"}, status=409)

    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"ok": False, "error": "auth_not_configured"}, status=500)

    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/auth/v1/signup",
            params=_auth_redirect_params(data),
            json={"email": email, "password": password},
            headers={"apikey": SUPABASE_ANON_KEY, "Content-Type": "application/json"},
        ) as resp:
            result = await resp.json()
            if resp.status >= 400:
                msg = result.get("msg") or result.get("error_description") or "signup_failed"
                return web.json_response({"ok": False, "error": msg}, status=resp.status)

    user = result.get("user") or result
    user_id = user.get("id")
    if not user_id:
        return web.json_response({"ok": False, "error": "no_user_id"}, status=500)

    await DB_POOL.execute(
        "INSERT INTO profiles (id, email, email_norm, created) VALUES ($1,$2,$3,$4) "
        "ON CONFLICT (id) DO NOTHING",
        user_id, email, email_norm, time.time(),
    )

    return web.json_response({
        "ok": True,
        "access_token": result.get("access_token"),
        "refresh_token": result.get("refresh_token"),
        "user_id": user_id,
        "needs_confirmation": result.get("access_token") is None,
    })


async def api_auth_login(request):
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    email = str(data.get("email", "")).strip()
    password = str(data.get("password", ""))
    if not email or not password:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"ok": False, "error": "auth_not_configured"}, status=500)

    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/auth/v1/token?grant_type=password",
            json={"email": email, "password": password},
            headers={"apikey": SUPABASE_ANON_KEY, "Content-Type": "application/json"},
        ) as resp:
            result = await resp.json()
            if resp.status >= 400:
                msg = result.get("msg") or result.get("error_description") or "login_failed"
                return web.json_response({"ok": False, "error": msg}, status=resp.status)

    return web.json_response({
        "ok": True,
        "access_token": result.get("access_token"),
        "refresh_token": result.get("refresh_token"),
    })


async def api_auth_refresh(request):
    """Обменивает refresh_token на новую пару access/refresh – так участница не вылетает
    из кабинета каждый час (время жизни access_token в Supabase по умолчанию – 1 час)."""
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    refresh_token = str(data.get("refresh_token", "")).strip()
    if not refresh_token:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"ok": False, "error": "auth_not_configured"}, status=500)

    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/auth/v1/token?grant_type=refresh_token",
            json={"refresh_token": refresh_token},
            headers={"apikey": SUPABASE_ANON_KEY, "Content-Type": "application/json"},
        ) as resp:
            result = await resp.json()
            if resp.status >= 400:
                msg = result.get("msg") or result.get("error_description") or "refresh_failed"
                return web.json_response({"ok": False, "error": msg}, status=resp.status)

    return web.json_response({
        "ok": True,
        "access_token": result.get("access_token"),
        "refresh_token": result.get("refresh_token"),
    })


def _auth_redirect_params(data):
    """Куда вернуть участницу из письма подтверждения/сброса пароля: русская или английская версия."""
    r = str((data or {}).get("redirect", "") or "")
    if re.match(r"^https://platform\.serenitymoonevents\.com/(eng)?$", r):
        return {"redirect_to": r}
    return {}


async def api_auth_recover(request):
    """Запрос письма восстановления пароля. Supabase всегда отвечает 200, даже если
    такого email нет – так мы не палим, кто зарегистрирован, кто нет."""
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    email = str(data.get("email", "")).strip()
    if not email:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"ok": False, "error": "auth_not_configured"}, status=500)
    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/auth/v1/recover",
            params=_auth_redirect_params(data),
            json={"email": email},
            headers={"apikey": SUPABASE_ANON_KEY, "Content-Type": "application/json"},
        ):
            pass
    return web.json_response({"ok": True})


async def api_auth_set_password(request):
    """Установка нового пароля – вызывается после перехода по ссылке восстановления,
    токен в Authorization это временный recovery-токен от supabase."""
    auth_header = request.headers.get("Authorization", "")
    token = auth_header[7:] if auth_header.startswith("Bearer ") else ""
    if not token:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    password = str(data.get("password", ""))
    if len(password) < 6:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    async with ClientSession() as session:
        async with session.put(
            f"{SUPABASE_URL}/auth/v1/user",
            json={"password": password},
            headers={"apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        ) as resp:
            result = await resp.json()
            if resp.status >= 400:
                msg = result.get("msg") or result.get("error_description") or "set_password_failed"
                return web.json_response({"ok": False, "error": msg}, status=resp.status)
    return web.json_response({"ok": True})


async def _supabase_user_from_token(token: str):
    if not token or not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return None
    async with ClientSession() as session:
        async with session.get(
            f"{SUPABASE_URL}/auth/v1/user",
            headers={"apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {token}"},
        ) as resp:
            if resp.status != 200:
                return None
            return await resp.json()


def user_tz(request) -> str:
    """Часовой пояс участницы из заголовка X-TZ (его шлёт кабинет); если нет или неверный – MARATHON_TZ.
    День 1 начинается в полночь 9 ноября по её местному времени, где бы она ни была."""
    tz = (request.headers.get("X-TZ") or "").strip()
    if tz and len(tz) < 64:
        try:
            ZoneInfo(tz)
            return tz
        except Exception:
            pass
    return MARATHON_TZ


async def require_cabinet_user(request):
    """Возвращает supabase-пользователя (dict с id/email) по Bearer-токену, либо None."""
    auth_header = request.headers.get("Authorization", "")
    token = auth_header[7:] if auth_header.startswith("Bearer ") else ""
    user = await _supabase_user_from_token(token)
    if user and user.get("id"):
        # отметка «была в кабинете» – при каждом обращении кабинета (не чаще раза в минуту)
        try:
            now_ts = time.time()
            await DB_POOL.execute(
                "UPDATE profiles SET last_seen=$1 WHERE id=$2 AND (last_seen IS NULL OR last_seen < $1 - 60)",
                now_ts, user["id"],
            )
        except Exception:
            pass
    return user


async def _ensure_profile_row(user):
    """Подстраховка: у подтверждённого supabase-пользователя обязана быть строка в
    profiles (создаётся при регистрации), но если её почему-то нет – создаём на лету,
    а не роняем вход ошибкой no_profile."""
    row = await DB_POOL.fetchrow("SELECT * FROM profiles WHERE id=$1", user["id"])
    if row:
        return row
    await DB_POOL.execute(
        "INSERT INTO profiles (id, email, email_norm, created) VALUES ($1,$2,$3,$4) ON CONFLICT (id) DO NOTHING",
        user["id"], user.get("email", ""), normalize_email(user.get("email", "")), time.time(),
    )
    return await DB_POOL.fetchrow("SELECT * FROM profiles WHERE id=$1", user["id"])


async def api_auth_me(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    row = await _ensure_profile_row(user)
    d = dict(row)
    d["id"] = str(d["id"])
    return web.json_response({"ok": True, "profile": d})


# ---------- кабинет участниц: профиль / привычки / ежедневные отметки (2026-10-19) ----------
async def api_cabinet_profile_update(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    name = str(data.get("name", ""))[:200]
    age = data.get("age")
    city = str(data.get("city", ""))[:200]
    bio = str(data.get("bio", ""))[:2000]
    photo_url = data.get("photo_url")
    await DB_POOL.execute(
        "UPDATE profiles SET name=$2, age=$3, city=$4, bio=$5, photo_url=$6 WHERE id=$1",
        user["id"], name, age, city, bio, photo_url,
    )
    return web.json_response({"ok": True})


async def api_cabinet_habits_list(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch(
        "SELECT id, name, config, sort FROM habit_selections WHERE user_id=$1 ORDER BY sort, id", user["id"]
    )
    habits = [{"id": r["id"], "name": r["name"], "config": _jsonb(r["config"]), "sort": r["sort"]} for r in rows]
    return web.json_response({"ok": True, "habits": habits})


async def api_cabinet_habits_replace(request):
    """Полностью заменяет набор привычек участницы – так же, как работает пикер в кабинете."""
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    habits = data.get("habits")
    if not isinstance(habits, list) or not (1 <= len(habits) <= 5):
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            existing = await conn.fetch("SELECT id, name FROM habit_selections WHERE user_id=$1", user["id"])
            by_id = {r["id"]: r["name"] for r in existing}
            by_name = {r["name"]: r["id"] for r in existing}
            kept = set()
            for i, h in enumerate(habits):
                name = str(h.get("name") if isinstance(h, dict) else h)[:200]
                config = json.dumps(h.get("config", {})) if isinstance(h, dict) else "{}"
                hid = None
                if isinstance(h, dict):
                    try:
                        hid = int(h.get("id")) if h.get("id") is not None else None
                    except (TypeError, ValueError):
                        hid = None
                if hid not in by_id or hid in kept:
                    hid = by_name.get(name)
                    if hid in kept:
                        hid = None
                if hid is not None:
                    await conn.execute("UPDATE habit_selections SET name=$2, config=$3, sort=$4 WHERE id=$1", hid, name, config, i)
                else:
                    hid = await conn.fetchval(
                        "INSERT INTO habit_selections (user_id, name, config, sort, created) VALUES ($1,$2,$3,$4,$5) RETURNING id",
                        user["id"], name, config, i, time.time(),
                    )
                kept.add(hid)
            removed = [x for x in by_id if x not in kept]
            if removed:
                await conn.execute("DELETE FROM habit_selections WHERE user_id=$1 AND id = ANY($2::int[])", user["id"], removed)
    rows = await DB_POOL.fetch(
        "SELECT id, name, config, sort FROM habit_selections WHERE user_id=$1 ORDER BY sort, id", user["id"]
    )
    new_habits = [{"id": r["id"], "name": r["name"], "config": _jsonb(r["config"]), "sort": r["sort"]} for r in rows]
    return web.json_response({"ok": True, "habits": new_habits})


async def api_cabinet_logs_list(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch(
        "SELECT log_date, habits_done, closed, closed_at FROM daily_logs WHERE user_id=$1 ORDER BY log_date",
        user["id"],
    )
    logs = [{
        "date": r["log_date"].isoformat(), "habits_done": _jsonb(r["habits_done"]),
        "closed": r["closed"], "closed_at": r["closed_at"],
    } for r in rows]
    return web.json_response({"ok": True, "logs": logs})


async def api_cabinet_note_upsert(request):
    """Заметка дня: {date:'2026-11-09', text:'...'}; пустой текст – удаляет заметку."""
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    note_date = str(data.get("date", ""))
    text = str(data.get("text", "") or "").strip()[:2000]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", note_date):
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    d = datetime.strptime(note_date, "%Y-%m-%d").date()
    if d > datetime.now(ZoneInfo(user_tz(request))).date():
        return web.json_response({"ok": False, "error": "future_date"}, status=400)
    await _ensure_profile_row(user)
    if not text:
        await DB_POOL.execute("DELETE FROM day_notes WHERE user_id=$1 AND note_date=$2", user["id"], d)
    else:
        await DB_POOL.execute(
            """INSERT INTO day_notes (user_id, note_date, text, updated) VALUES ($1,$2,$3,$4)
               ON CONFLICT (user_id, note_date) DO UPDATE SET text=EXCLUDED.text, updated=EXCLUDED.updated""",
            user["id"], d, text, time.time(),
        )
    return web.json_response({"ok": True, "date": note_date, "text": text})


async def api_cabinet_log_upsert(request):
    """Сохраняет отметки за один день: {date:'2026-11-09', habits_done:{habitId: true/false}, closed:bool}"""
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    log_date = str(data.get("date", ""))
    habits_done = data.get("habits_done", {})
    closed = bool(data.get("closed", False))
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", log_date) or not isinstance(habits_done, dict):
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    try:
        d_log = datetime.strptime(log_date, "%Y-%m-%d").date()
    except ValueError:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    m_start = date.fromisoformat(await get_marathon_start())
    if d_log < m_start or d_log > m_start + timedelta(days=27):
        return web.json_response({"ok": False, "error": "outside_marathon"}, status=400)
    if d_log > datetime.now(ZoneInfo(user_tz(request))).date():
        return web.json_response({"ok": False, "error": "future_date"}, status=400)
    closed_at = time.time() if closed else None
    meta = data.get("meta")
    meta_json = json.dumps(meta) if isinstance(meta, dict) else None
    await DB_POOL.execute(
        "INSERT INTO daily_logs (user_id, log_date, habits_done, closed, closed_at, habits_meta) VALUES ($1,$2,$3,$4,$5,$6::jsonb) "
        "ON CONFLICT (user_id, log_date) DO UPDATE SET habits_done=$3, closed=$4, "
        "closed_at=COALESCE(daily_logs.closed_at, $5), habits_meta=COALESCE($6::jsonb, daily_logs.habits_meta)",
        user["id"], datetime.strptime(log_date, "%Y-%m-%d").date(), json.dumps(habits_done), closed, closed_at, meta_json,
    )
    return web.json_response({"ok": True})


MASTERMIND_CODES = {"1": "звезда", "2": "луна"}


async def api_cabinet_mastermind_redeem(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    mm_id = str(data.get("mm_id", ""))
    code = str(data.get("code", "")).strip().lower()
    if mm_id not in MASTERMIND_CODES or code != MASTERMIND_CODES[mm_id]:
        return web.json_response({"ok": False, "error": "bad_code"}, status=400)
    row = await DB_POOL.fetchrow("SELECT mastermind FROM profiles WHERE id=$1", user["id"])
    redeemed = _jsonb(row["mastermind"]) if row and row["mastermind"] else {}
    if not isinstance(redeemed, dict):
        redeemed = {}
    redeemed[mm_id] = True
    await DB_POOL.execute("UPDATE profiles SET mastermind=$2 WHERE id=$1", user["id"], json.dumps(redeemed))
    return web.json_response({"ok": True, "mastermind": redeemed})


async def api_cabinet_bootstrap(request):
    """Один вызов на загрузку кабинета: профиль + привычки + отметки + день марафона + материалы + эфиры."""
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    profile_row = await _ensure_profile_row(user)
    profile = dict(profile_row)
    profile["id"] = str(profile["id"])
    mastermind = _jsonb(profile.pop("mastermind", None)) or {}
    if not isinstance(mastermind, dict):
        mastermind = {}

    habit_rows = await DB_POOL.fetch(
        "SELECT id, name, config, sort FROM habit_selections WHERE user_id=$1 ORDER BY sort, id", user["id"]
    )
    habits = [{"id": r["id"], "name": r["name"], "config": _jsonb(r["config"]), "sort": r["sort"]} for r in habit_rows]

    log_rows = await DB_POOL.fetch(
        "SELECT log_date, habits_done, closed, habits_meta FROM daily_logs WHERE user_id=$1 ORDER BY log_date", user["id"]
    )
    logs = [{"date": r["log_date"].isoformat(), "habits_done": _jsonb(r["habits_done"]) or {}, "closed": r["closed"], "meta": _jsonb(r["habits_meta"])}
            for r in log_rows]

    note_rows = await DB_POOL.fetch(
        "SELECT note_date, text FROM day_notes WHERE user_id=$1 ORDER BY note_date DESC", user["id"]
    )
    notes = [{"date": r["note_date"].isoformat(), "text": r["text"]} for r in note_rows]

    marathon_start = await get_marathon_start()
    utz = user_tz(request)
    today = marathon_day_today(marathon_start, utz)
    materials_data = await load_materials_from_db()

    cal_rows = await DB_POOL.fetch("SELECT * FROM calendar_events ORDER BY date")
    start = date.fromisoformat(marathon_start)
    events = [{
        "day": (r["date"] - start).days + 1, "date": r["date"].isoformat(), "title": r["title"],
        "time": r["time"] or "", "type": r["type"] or "", "link": r["link"] or "",
        "record_link": (r["record_link"] or "") if "record_link" in r.keys() else "",
        "record_pass": (r["record_pass"] or "") if "record_pass" in r.keys() else "",
    } for r in cal_rows]

    mila_event_rows = await DB_POOL.fetch("SELECT * FROM mila_events ORDER BY id DESC")
    mila_events = [_mila_event_json(r) for r in mila_event_rows]

    return web.json_response({
        "ok": True, "profile": profile, "habits": habits, "logs": logs, "today": today,
        "today_date": datetime.now(ZoneInfo(utz)).date().isoformat(), "tz": utz,
        "marathon_start": marathon_start, "mastermind": mastermind,
        "authors": materials_data["authors"], "materials": materials_data["materials"], "events": events,
        "mila_events": mila_events, "notes": notes,
        "intro_folder_id": INTRO_FOLDER_ID,
    })


def verify_stripe_signature(payload: str, sig_header: str) -> bool:
    """Проверка, что вебхук реально от Stripe (см. Stripe Webhook signing)."""
    if not STRIPE_WEBHOOK_SECRET:
        return False  # секрет не задан – отклоняем всё, а не пропускаем (fail-closed)
    try:
        parts = dict(p.split("=", 1) for p in sig_header.split(","))
        timestamp, v1 = parts["t"], parts["v1"]
        if abs(time.time() - int(timestamp)) > 300:  # защита от повторной отправки старого запроса
            return False
        signed = f"{timestamp}.{payload}"
        expected = hmac.new(STRIPE_WEBHOOK_SECRET.encode(), signed.encode(), hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected, v1)
    except Exception:
        return False


async def stripe_webhook(request):
    payload = await request.text()
    if not verify_stripe_signature(payload, request.headers.get("Stripe-Signature", "")):
        return web.Response(text="bad signature", status=400)
    event = json.loads(payload)
    if event.get("type") != "checkout.session.completed":
        return web.Response(text="ignored")

    session = event["data"]["object"]
    email = normalize_email(session.get("customer_details", {}).get("email", ""))
    name = session.get("customer_details", {}).get("name", "")
    amount = (session.get("amount_total") or 0) / 100

    row = await DB_POOL.fetchrow("SELECT id, status FROM signups WHERE email_norm=$1 AND method='stripe'", email)
    if row:
        await DB_POOL.execute("UPDATE signups SET status='оплачено', confirmed=$1 WHERE id=$2",
                               time.time(), row["id"])
    else:
        await DB_POOL.execute(
            "INSERT INTO signups (name, email, email_norm, method, amount, status, created, confirmed) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            name, email, email, "stripe", amount, "оплачено", time.time(), time.time(),
        )
    await send_access_email(email, name)
    return web.Response(text="ok")


async def admin_login_page(request):
    if authed(request):
        raise web.HTTPFound("/admin")
    return html_response(login_page())


async def admin_login_post(request):
    ip = request.remote or "?"
    if too_many(ip):
        return html_response(login_page("Слишком много попыток, подождите немного."), 429)
    data = await request.post()
    password = str(data.get("password", ""))
    ok = ADMIN_PASSWORD and hmac.compare_digest(password, ADMIN_PASSWORD)
    if not ok:
        FAILS.setdefault(ip, []).append(time.time())
        return html_response(login_page("Неверный пароль."), 401)
    resp = web.HTTPFound("/admin")
    resp.set_cookie(COOKIE, sign(f"admin:{time.time()}"), max_age=SESSION_DAYS * 86400,
                     httponly=True, samesite="Lax", secure=COOKIE_SECURE, path="/")
    raise resp


async def admin(request):
    if not authed(request):
        raise web.HTTPFound("/admin/login")
    return html_response(ADMIN_APP_HTML)


async def admin_export(request):
    if not authed(request):
        raise web.HTTPFound("/admin/login")
    rows = await DB_POOL.fetch("SELECT * FROM signups ORDER BY created DESC")
    cols = ["id", "name", "email", "phone", "instagram", "method", "amount", "status", "note", "created", "confirmed"]
    headers = ["#", "name", "email", "phone", "телеграм", "method", "amount", "status", "note", "created", "confirmed"]
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)
    for i, r in enumerate(rows, start=1):
        row = []
        for c in cols:
            if c == "id":
                row.append(i)
                continue
            v = r[c]
            if c in ("created", "confirmed") and v:
                v = time.strftime("%Y-%m-%d %H:%M", time.localtime(v))
            row.append(v if v is not None else "")
        writer.writerow(row)
    resp = web.Response(text="﻿" + buf.getvalue(), content_type="text/csv", charset="utf-8")
    resp.headers["Content-Disposition"] = 'attachment; filename="serenity-signups.csv"'
    return resp


def _cabinet_progress(habit_rows, logs, m_start, today_raw):
    """Бриллианты и % выполнения – ровно как в кабинете участницы (renderProgress):
    «идеальный» день – когда выполнены все привычки, запланированные именно на этот день
    (с учётом дней недели и списка привычек, который был в тот день)."""
    cur = [(str(r["id"]), r["name"], _jsonb(r["config"]) or {}) for r in habit_rows]
    cur_ids = [c[0] for c in cur]

    def sched_on(cfg, day_date):
        days = cfg.get("days") if isinstance(cfg, dict) else None
        return True if not days else day_date.weekday() in days

    by_date = {l["log_date"]: l for l in logs}
    last_day = min(28, today_raw)
    today_day = min(28, max(1, today_raw))
    perfect, pct_sum, pct_n, last_date = 0, 0.0, 0, None
    for d in range(1, last_day + 1):
        day_date = m_start + timedelta(days=d - 1)
        l = by_date.get(day_date)
        hd = (_jsonb(l["habits_done"]) or {}) if l else {}
        hd = {str(k): v for k, v in hd.items()} if isinstance(hd, dict) else {}
        meta = (_jsonb(l["habits_meta"]) if l else None) or {}
        names = meta.get("names") if isinstance(meta, dict) else None
        if d != today_day and isinstance(names, dict) and names:
            sc = [str(x) for x in (meta.get("sched") or list(names.keys()))]
            items = [(str(k), str(k) in sc) for k in names.keys()]
        elif d != today_day and hd:
            items = []
            for k in hd.keys():
                if k in cur_ids:
                    items.append((k, sched_on(cur[cur_ids.index(k)][2], day_date)))
                elif hd[k]:
                    items.append((k, True))
        else:
            items = [(c[0], sched_on(c[2], day_date)) for c in cur]
        sched = [k for k, on in items if on]
        done = sum(1 for k in sched if hd.get(k))
        if sched and done >= len(sched):
            perfect += 1
        if l is not None:
            last_date = day_date
            if sched:
                pct_sum += min(1.0, done / len(sched))
                pct_n += 1
    avg_pct = round(pct_sum / pct_n * 100) if pct_n else 0
    return perfect, avg_pct, last_date


async def admin_export_progress(request):
    if not authed(request):
        raise web.HTTPFound("/admin/login")
    profiles = await DB_POOL.fetch("SELECT id, name, email, mastermind, last_seen FROM profiles ORDER BY created DESC")
    m_start_iso = await get_marathon_start()
    m_start = date.fromisoformat(m_start_iso)
    today_raw = marathon_day_today(m_start_iso, MARATHON_TZ)
    signup_rows = await DB_POOL.fetch("SELECT email_norm, instagram FROM signups WHERE instagram IS NOT NULL AND instagram <> ''")
    telegram_by_email = {r["email_norm"]: r["instagram"] for r in signup_rows}
    headers = ["#", "имя", "email", "телеграм", "привычек", "% выполнения", "бриллиантов", "мастермайндов", "была в кабинете"]
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)
    for i, p in enumerate(profiles, start=1):
        uid = p["id"]
        habit_rows = await DB_POOL.fetch(
            "SELECT id, name, config FROM habit_selections WHERE user_id=$1 ORDER BY sort, id", uid
        )
        habit_count = len(habit_rows)
        logs = await DB_POOL.fetch(
            "SELECT log_date, habits_done, habits_meta FROM daily_logs WHERE user_id=$1 AND log_date BETWEEN $2 AND $3 ORDER BY log_date",
            uid, m_start, m_start + timedelta(days=27)
        )
        perfect_days, avg_pct, last_date = _cabinet_progress(habit_rows, logs, m_start, today_raw)
        mm = _jsonb(p["mastermind"]) or {}
        mm_count = sum(1 for v in mm.values() if v) if isinstance(mm, dict) else 0
        telegram = telegram_by_email.get(normalize_email(p["email"] or ""), "")
        diamonds = perfect_days + mm_count * 3
        if p["last_seen"]:
            last_active = datetime.fromtimestamp(p["last_seen"], ZoneInfo(MARATHON_TZ)).strftime("%Y-%m-%d %H:%M")
        else:
            last_active = last_date.isoformat() if last_date else "ни разу"
        writer.writerow([i, p["name"] or "", p["email"] or "", telegram, habit_count,
                          f"{avg_pct}%", diamonds, f"{mm_count}/2", last_active])
    resp = web.Response(text="﻿" + buf.getvalue(), content_type="text/csv", charset="utf-8")
    resp.headers["Content-Disposition"] = 'attachment; filename="serenity-progress.csv"'
    return resp


async def admin_logout(request):
    resp = web.HTTPFound("/admin/login")
    resp.del_cookie(COOKIE, path="/")
    raise resp


def admin_token_ok(request) -> bool:
    """Доступ к JSON-api админки: cookie-сессия /admin."""
    return authed(request)


def _signup_json(row) -> dict:
    d = dict(row)
    return d


async def api_signups_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM signups ORDER BY created DESC")
    return web.json_response([_signup_json(r) for r in rows])


def _local_to_ts(local: str):
    dt = datetime.strptime(local, "%Y-%m-%dT%H:%M").replace(tzinfo=ZoneInfo(MARATHON_TZ))
    return dt.timestamp()


def _ts_to_local(ts):
    return datetime.fromtimestamp(ts, ZoneInfo(MARATHON_TZ)).strftime("%Y-%m-%dT%H:%M")


def _sched_json(r):
    return {
        "id": r["id"], "subject": r["subject"], "body": r["body"], "audience": r["audience"],
        "send_local": _ts_to_local(r["send_at"]), "status": r["status"],
        "sent_count": r["sent_count"] or 0, "failed_count": r["failed_count"] or 0, "total_count": r["total_count"] or 0,
        "sent_local": _ts_to_local(r["sent_at"]) if r["sent_at"] else None, "error": r["error"] or "",
        "recipients": json.loads(r["recipients"]) if r["recipients"] else None,
        "sent_to": json.loads(r["sent_to"]) if ("sent_to" in r.keys() and r["sent_to"]) else None,
    }


async def api_emails_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    system = []
    for key, d in SYSTEM_EMAILS.items():
        subject, body = await get_email_template(key)
        system.append({"key": key, "title": d["title"], "when": d["when"], "placeholders": d["placeholders"],
                       "subject": subject, "body": body})
    rows = await DB_POOL.fetch("SELECT * FROM scheduled_emails ORDER BY send_at")
    counts = {}
    for a in EMAIL_AUDIENCES:
        counts[a] = len(await _email_audience_rows(a))
    free_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("free")]
    news_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("news")]
    emails_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("emails")]
    news1_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("news1")]
    fm_news_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("fm_news")]
    fm_all_list = [{"name": r["name"] or "", "email": r["email"]} for r in await _email_audience_rows("fm_all")]
    return web.json_response({
        "system": system, "scheduled": [_sched_json(r) for r in rows], "counts": counts, "free_list": free_list,
        "pick_lists": {"free": free_list, "news": news_list, "news1": news1_list, "emails": emails_list,
                       "fm_news": fm_news_list, "fm_all": fm_all_list, "fm_crm": news1_list, "fm_emails": emails_list},
        "audiences": EMAIL_AUDIENCES, "test_to": MAIL_REPLY_TO or "", "tz": MARATHON_TZ,
        "mail_ready": bool(RESEND_API_KEY and MAIL_FROM),
    })


async def api_emails_system_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    key = request.match_info["key"]
    if key not in SYSTEM_EMAILS:
        return web.json_response({"error": "not found"}, status=404)
    data = await request.json()
    subject = str(data.get("subject", "")).strip()
    body = str(data.get("body", "")).strip()
    if not subject or not body:
        return web.json_response({"error": "subject and body required"}, status=400)
    await DB_POOL.execute(
        "INSERT INTO email_templates (key, subject, body, updated) VALUES ($1,$2,$3,$4) "
        "ON CONFLICT (key) DO UPDATE SET subject=EXCLUDED.subject, body=EXCLUDED.body, updated=EXCLUDED.updated",
        key, subject, body, time.time(),
    )
    return web.json_response({"ok": True})


def _sched_payload(data):
    subject = str(data.get("subject", "")).strip()
    body = str(data.get("body", "")).strip()
    audience = str(data.get("audience", "paid"))
    if audience not in EMAIL_AUDIENCES:
        audience = "paid"
    try:
        send_at = _local_to_ts(str(data.get("send_local", "")))
    except Exception:
        send_at = None
    recipients = None
    if audience in EMAIL_PICK_AUDIENCES:
        recipients = [str(e).strip() for e in (data.get("recipients") or []) if str(e).strip()]
        if not recipients:
            send_at = None
    return subject, body, audience, send_at, recipients


async def api_emails_sched_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    subject, body, audience, send_at, recipients = _sched_payload(await request.json())
    if not subject or not body or send_at is None:
        return web.json_response({"error": "subject, body, date and recipients required"}, status=400)
    row = await DB_POOL.fetchrow(
        "INSERT INTO scheduled_emails (subject, body, send_at, audience, created, recipients) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *",
        subject, body, send_at, audience, time.time(), json.dumps(recipients) if recipients is not None else None,
    )
    return web.json_response(_sched_json(row), status=201)


async def api_emails_sched_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    sid = int(request.match_info["id"])
    subject, body, audience, send_at, recipients = _sched_payload(await request.json())
    if not subject or not body or send_at is None:
        return web.json_response({"error": "subject, body, date and recipients required"}, status=400)
    row = await DB_POOL.fetchrow(
        "UPDATE scheduled_emails SET subject=$2, body=$3, send_at=$4, audience=$5, recipients=$6 WHERE id=$1 AND status='scheduled' RETURNING *",
        sid, subject, body, send_at, audience, json.dumps(recipients) if recipients is not None else None,
    )
    if not row:
        return web.json_response({"error": "already sent"}, status=409)
    return web.json_response(_sched_json(row))


async def api_emails_sched_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM scheduled_emails WHERE id=$1 AND status<>'sending'", int(request.match_info["id"]))
    return web.json_response({"ok": True})


async def api_emails_sched_send_now(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    sid = int(request.match_info["id"])
    await DB_POOL.execute("UPDATE scheduled_emails SET send_at=$2 WHERE id=$1 AND status='scheduled'", sid, time.time())
    asyncio.create_task(process_due_emails())
    return web.json_response({"ok": True})


async def api_emails_test(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    to = str(data.get("to", "")).strip()
    subject = str(data.get("subject", "")).strip()
    body = str(data.get("body", "")).strip()
    if not to or "@" not in to or not subject or not body:
        return web.json_response({"error": "to, subject and body required"}, status=400)
    values = {"имя": "Мила", "способ": "Venmo", "ссылка": CHANNEL_INVITE_LINK or "https://t.me/..."}
    ok, err = await resend_send(to, "[ТЕСТ] " + fill_email(subject, values), fill_email(body, values))
    return web.json_response({"ok": ok, "error": err})


async def api_admin_participants(request):
    """Личный прогресс каждой зарегистрированной в кабинете участницы – для вкладки
    «Участницы» в админке (кто отстаёт/пропал, кому написать лично)."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    profiles = await DB_POOL.fetch("SELECT id, name, email, mastermind, last_seen, news FROM profiles ORDER BY created DESC")
    m_start_iso = await get_marathon_start()
    m_start = date.fromisoformat(m_start_iso)
    today_raw = marathon_day_today(m_start_iso, MARATHON_TZ)
    signup_rows = await DB_POOL.fetch("SELECT email_norm, instagram FROM signups WHERE instagram IS NOT NULL AND instagram <> ''")
    telegram_by_email = {r["email_norm"]: r["instagram"] for r in signup_rows}
    result = []
    for p in profiles:
        uid = p["id"]
        habit_rows = await DB_POOL.fetch(
            "SELECT id, name, config FROM habit_selections WHERE user_id=$1 ORDER BY sort, id", uid
        )
        habit_count = len(habit_rows)
        logs = await DB_POOL.fetch(
            "SELECT log_date, habits_done, habits_meta FROM daily_logs WHERE user_id=$1 AND log_date BETWEEN $2 AND $3 ORDER BY log_date",
            uid, m_start, m_start + timedelta(days=27)
        )
        perfect_days, avg_pct, last_date = _cabinet_progress(habit_rows, logs, m_start, today_raw)
        mm = _jsonb(p["mastermind"]) or {}
        mm_count = sum(1 for v in mm.values() if v) if isinstance(mm, dict) else 0
        telegram = telegram_by_email.get(normalize_email(p["email"] or ""), "")
        result.append({
            "id": str(uid), "name": p["name"] or "", "email": p["email"] or "", "telegram": telegram,
            "habit_count": habit_count, "avg_pct": avg_pct, "perfect_days": perfect_days,
            "mastermind_count": mm_count, "last_active": last_date.isoformat() if last_date else None,
            "last_seen": p["last_seen"], "news": bool(p["news"]),
        })
    return web.json_response(result)


async def api_admin_participant_news(request):
    """Ставит/снимает галочку «News» у участницы (аудитория рассылки «News»)."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    ids = data.get("ids") or [request.match_info["id"]]
    await DB_POOL.execute("UPDATE profiles SET news=$2 WHERE id::text = ANY($1::text[])",
                          [str(i) for i in ids], bool(data.get("news")))
    return web.json_response({"ok": True})


async def api_admin_participant_delete(request):
    """Удаляет профиль участницы из кабинета (вместе с её привычками/отметками –
    ON DELETE CASCADE). Сам логин в supabase auth не трогает – только данные в нашей базе."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM profiles WHERE id=$1", request.match_info["id"])
    return web.json_response({"ok": True})


async def api_signup_confirm(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    row_id = int(request.match_info["id"])
    row = await DB_POOL.fetchrow("SELECT * FROM signups WHERE id=$1", row_id)
    if not row:
        return web.json_response({"error": "not found"}, status=404)
    if row["status"] != "оплачено":
        await DB_POOL.execute("UPDATE signups SET status='оплачено', confirmed=$1 WHERE id=$2",
                               time.time(), row_id)
        await send_access_email(row["email"], row["name"])
    row = await DB_POOL.fetchrow("SELECT * FROM signups WHERE id=$1", row_id)
    return web.json_response(_signup_json(row))


async def api_club_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM club_signups ORDER BY created DESC")
    return web.json_response([dict(r) for r in rows])


# ===== Google Analytics в админке =====
# env: GA_PROPERTY_ID (число), GA_SA_JSON (ключ сервисного аккаунта целиком, роль Viewer в GA)
_GA_TOKEN = {"t": None, "exp": 0}
_GA_CACHE = {}


def _b64u(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


async def _ga_access_token(sess):
    if _GA_TOKEN["t"] and time.time() < _GA_TOKEN["exp"] - 120:
        return _GA_TOKEN["t"]
    from cryptography.hazmat.primitives import serialization, hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    sa = json.loads(os.environ.get("GA_SA_JSON", ""))
    now = int(time.time())
    head = _b64u(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
    claims = _b64u(json.dumps({
        "iss": sa["client_email"], "scope": "https://www.googleapis.com/auth/analytics.readonly",
        "aud": "https://oauth2.googleapis.com/token", "iat": now, "exp": now + 3600}).encode())
    key = serialization.load_pem_private_key(sa["private_key"].encode(), password=None)
    sig = key.sign((head + "." + claims).encode(), padding.PKCS1v15(), hashes.SHA256())
    jwt = head + "." + claims + "." + _b64u(sig)
    async with sess.post("https://oauth2.googleapis.com/token", data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": jwt}) as r:
        d = await r.json()
    if "access_token" not in d:
        raise RuntimeError("token: " + str(d.get("error_description") or d.get("error") or d)[:200])
    _GA_TOKEN["t"], _GA_TOKEN["exp"] = d["access_token"], now + int(d.get("expires_in", 3600))
    return _GA_TOKEN["t"]


def _ga_site(host: str, path: str) -> str:
    host = (host or "").lower()
    path = (path or "/").lower()
    if host.startswith("marathon."):
        return "Марафон ENG" if path.startswith("/eng") else "Марафон"
    if host.startswith("platform.") or "onrender.com" in host:
        return "Платформа"
    if path.startswith("/fullmoon"):
        return "Full moon"
    if "serenitymoonevents.com" in host:
        return "SM Events"
    return host or "другое"


async def api_admin_analytics(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    pid = os.environ.get("GA_PROPERTY_ID", "").strip()
    if not pid or not os.environ.get("GA_SA_JSON", "").strip():
        return web.json_response({"configured": False})
    try:
        days = int(request.query.get("days", "30"))
    except ValueError:
        days = 30
    days = days if days in (7, 30, 90) else 30
    hit = _GA_CACHE.get(days)
    if hit and time.time() - hit[0] < 600:
        return web.json_response(hit[1])
    rng = [{"startDate": f"{days - 1}daysAgo", "endDate": "today"}]

    def rep(dims, mets, limit=None, order=None):
        d = {"dateRanges": rng, "dimensions": [{"name": x} for x in dims], "metrics": [{"name": x} for x in mets]}
        if limit:
            d["limit"] = limit
        if order:
            d["orderBys"] = [order]
        return d

    def rows(r):
        return [([v.get("value", "") for v in x.get("dimensionValues", [])],
                 [float(v.get("value") or 0) for v in x.get("metricValues", [])]) for x in r.get("rows", [])]

    try:
        async with ClientSession() as sess:
            tok = await _ga_access_token(sess)
            hdr = {"Authorization": "Bearer " + tok}
            base = f"https://analyticsdata.googleapis.com/v1beta/properties/{pid}"
            body = {"requests": [
                rep([], ["activeUsers", "sessions", "screenPageViews", "newUsers"]),
                rep(["date"], ["activeUsers", "sessions", "screenPageViews"]),
                rep(["hostName", "pagePath"], ["screenPageViews", "activeUsers"], 250,
                    {"metric": {"metricName": "screenPageViews"}, "desc": True}),
                rep(["sessionSource"], ["sessions"], 10, {"metric": {"metricName": "sessions"}, "desc": True}),
                rep(["deviceCategory"], ["activeUsers"]),
            ]}
            async with sess.post(base + ":batchRunReports", json=body, headers=hdr) as r:
                b1 = await r.json()
            if "reports" not in b1:
                raise RuntimeError(str((b1.get("error") or {}).get("message") or b1)[:300])
            body2 = {"requests": [
                rep(["country"], ["activeUsers"], 10, {"metric": {"metricName": "activeUsers"}, "desc": True}),
                rep(["city"], ["activeUsers"], 10, {"metric": {"metricName": "activeUsers"}, "desc": True}),
            ]}
            async with sess.post(base + ":batchRunReports", json=body2, headers=hdr) as r:
                b2 = await r.json()
            live = 0
            try:
                async with sess.post(base + ":runRealtimeReport", json={"metrics": [{"name": "activeUsers"}]}, headers=hdr) as r:
                    rt = await r.json()
                live = int(float(rt["rows"][0]["metricValues"][0]["value"])) if rt.get("rows") else 0
            except Exception:
                live = 0
    except Exception as e:
        return web.json_response({"configured": True, "error": str(e)[:300]})

    R0, R1, R2, R3, R4 = b1["reports"]
    tot = rows(R0)
    t = tot[0][1] if tot else [0, 0, 0, 0]
    daily = {d[0]: m for d, m in rows(R1)}
    start = datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=days - 1)
    series = []
    for i in range(days):
        k = (start + timedelta(days=i)).strftime("%Y%m%d")
        m = daily.get(k, [0, 0, 0])
        series.append({"d": (start + timedelta(days=i)).isoformat(), "u": int(m[0]), "s": int(m[1]), "v": int(m[2])})
    sites, pages = {}, []
    for (host, path), (views, users) in rows(R2):
        name = _ga_site(host, path)
        sites[name] = sites.get(name, 0) + int(views)
        if len(pages) < 12:
            pages.append({"site": name, "path": path, "v": int(views)})
    out = {
        "configured": True, "days": days, "live": live,
        "totals": {"users": int(t[0]), "sessions": int(t[1]), "views": int(t[2]), "new": int(t[3])},
        "series": series,
        "sites": sorted([{"k": k, "v": v} for k, v in sites.items()], key=lambda x: -x["v"]),
        "pages": pages,
        "sources": [{"k": d[0] or "(direct)", "v": int(m[0])} for d, m in rows(R3)],
        "devices": [{"k": d[0], "v": int(m[0])} for d, m in rows(R4)],
        "countries": [{"k": d[0], "v": int(m[0])} for d, m in rows(b2.get("reports", [{}, {}])[0])],
        "cities": [{"k": d[0], "v": int(m[0])} for d, m in rows(b2.get("reports", [{}, {}])[1])],
    }
    _GA_CACHE[days] = (time.time(), out)
    return web.json_response(out)


def _club_row(d):
    g = lambda k, n: str(d.get(k) or "").strip()[:n]
    return (g("name", 200), g("email", 200), g("phone", 60), g("program", 200), g("message", 3000), g("note", 1000))


async def api_club_add(request):
    """Добавить одну заявку вручную (вкладка «CRM main»)."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    name, email, phone, program, msg, note = _club_row(await request.json())
    if not (name or email or phone):
        return web.json_response({"error": "name, email or phone required"}, status=400)
    row = await DB_POOL.fetchrow(
        "INSERT INTO club_signups (name, email, email_norm, phone, program, message, note, created) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *",
        name, email, normalize_email(email), phone, program, msg, note, time.time())
    return web.json_response(dict(row), status=201)


async def api_club_import(request):
    """Загрузка таблицы людей в «CRM main». Повторы (тот же email, уже есть в CRM main) пропускаются."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    rows = data.get("rows") or []
    existing = {r["email_norm"] for r in await DB_POOL.fetch(
        "SELECT email_norm FROM club_signups WHERE COALESCE(email_norm,'') <> ''")}
    added = skipped = 0
    now = time.time()
    for i, d in enumerate(rows[:5000]):
        name, email, phone, program, msg, note = _club_row(d)
        en = normalize_email(email)
        if not (name or email or phone) or (en and en in existing):
            skipped += 1
            continue
        await DB_POOL.execute(
            "INSERT INTO club_signups (name, email, email_norm, phone, program, message, note, created) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            name, email, en, phone, program, msg, note, now - i * 0.001)
        if en:
            existing.add(en)
        added += 1
    return web.json_response({"ok": True, "added": added, "skipped": skipped})


async def api_club_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rid = int(request.match_info["id"])
    data = await request.json()
    if "note" in data:
        await DB_POOL.execute("UPDATE club_signups SET note=$2 WHERE id=$1", rid, str(data.get("note") or "").strip())
    if "done" in data:
        await DB_POOL.execute("UPDATE club_signups SET done=$2 WHERE id=$1", rid, bool(data.get("done")))
    if "fm_news" in data:
        await DB_POOL.execute("UPDATE club_signups SET fm_news=$2 WHERE id=$1", rid, bool(data.get("fm_news")))
    return web.json_response({"ok": True})


async def api_club_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM club_signups WHERE id=$1", int(request.match_info["id"]))
    return web.json_response({"ok": True})


async def admin_export_club(request):
    if not authed(request):
        raise web.HTTPFound("/admin/login")
    rows = await DB_POOL.fetch("SELECT * FROM club_signups ORDER BY created DESC")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["#", "имя", "email", "телефон", "программа", "вопрос", "заметка", "news1", "дата"])
    for i, r in enumerate(rows, start=1):
        w.writerow([i, r["name"] or "", r["email"] or "", r["phone"] or "", r["program"] or "", r["message"] or "",
                    r["note"] or "", "да" if r["done"] else "",
                    time.strftime("%Y-%m-%d %H:%M", time.localtime(r["created"])) if r["created"] else ""])
    return web.Response(body=("\ufeff" + buf.getvalue()).encode("utf-8"), content_type="text/csv",
                        headers={"Content-Disposition": "attachment; filename=crm-main.csv"})


async def admin_export_fullmoon(request):
    """CSV папки Full moon: заявки на круги в полнолуние."""
    if not authed(request):
        raise web.HTTPFound("/admin/login")
    rows = await DB_POOL.fetch("SELECT * FROM club_signups ORDER BY created DESC")
    rows = [r for r in rows if re.search(r"полнолуни|full\s*moon", r["program"] or "", re.I)]

    def field(msg, key):
        m = re.search(r"^" + key + r":\s*(.+)$", msg or "", re.M | re.I)
        return m.group(1).strip() if m else ""

    def rest(msg):
        return "\n".join(l for l in (msg or "").split("\n")
                         if not re.match(r"^(Оплата|Telegram):", l.strip(), re.I)).strip()

    ny = ZoneInfo("America/New_York")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["#", "имя", "email", "телефон", "программа", "оплата", "telegram", "вопрос", "FMnews", "заметка", "дата"])
    for i, r in enumerate(rows, start=1):
        fm_news = r["fm_news"] if "fm_news" in r.keys() else False
        w.writerow([i, r["name"] or "", r["email"] or "", r["phone"] or "", r["program"] or "",
                    field(r["message"], "Оплата"), field(r["message"], "Telegram"), rest(r["message"]),
                    "да" if fm_news else "", r["note"] or "",
                    datetime.fromtimestamp(r["created"], ny).strftime("%Y-%m-%d %H:%M") if r["created"] else ""])
    return web.Response(body=("\ufeff" + buf.getvalue()).encode("utf-8"), content_type="text/csv",
                        headers={"Content-Disposition": "attachment; filename=full-moon.csv"})


async def api_signups_emails_bulk(request):
    """Ставит/снимает галочку «Emails» сразу у нескольких заявок CRM."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    ids = [int(i) for i in (data.get("ids") or [])]
    await DB_POOL.execute("UPDATE signups SET emails=$2 WHERE id = ANY($1::int[])", ids, bool(data.get("emails")))
    return web.json_response({"ok": True})


async def api_signup_note(request):
    """Правка заметки и/или суммы (venmo/zelle не передают сумму сами –
    миля вписывает её вручную в CRM при подтверждении оплаты)."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    row_id = int(request.match_info["id"])
    data = await request.json()
    sets, vals = [], []
    if "note" in data:
        sets.append(f"note=${len(vals) + 1}")
        vals.append(str(data.get("note", "")).strip())
    if "amount" in data:
        raw = data.get("amount")
        try:
            amount = float(raw) if raw not in (None, "") else None
        except (TypeError, ValueError):
            return web.json_response({"error": "bad amount"}, status=400)
        sets.append(f"amount=${len(vals) + 1}")
        vals.append(amount)
    if "free" in data:
        sets.append(f"free=${len(vals) + 1}")
        vals.append(bool(data.get("free")))
    if "emails" in data:
        sets.append(f"emails=${len(vals) + 1}")
        vals.append(bool(data.get("emails")))
    if not sets:
        return web.json_response({"ok": True})
    vals.append(row_id)
    await DB_POOL.execute(f"UPDATE signups SET {', '.join(sets)} WHERE id=${len(vals)}", *vals)
    return web.json_response({"ok": True})


async def api_signup_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    row_id = int(request.match_info["id"])
    await DB_POOL.execute("DELETE FROM signups WHERE id=$1", row_id)
    return web.json_response({"ok": True})


async def api_signup_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    email = str(data.get("email", "")).strip()
    if not email:
        return web.json_response({"error": "email required"}, status=400)
    status = str(data.get("status", "ждёт")).strip()
    raw_amount = data.get("amount")
    try:
        amount = float(raw_amount) if raw_amount not in (None, "") else None
    except (TypeError, ValueError):
        amount = None
    await DB_POOL.execute(
        "INSERT INTO signups (name, email, email_norm, phone, instagram, method, status, note, amount, created, confirmed) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
        str(data.get("name", "")).strip(), email, normalize_email(email),
        str(data.get("phone", "")).strip(),
        str(data.get("instagram", "")).strip(),
        str(data.get("method", "venmo")).strip(), status, str(data.get("note", "")).strip(), amount,
        time.time(), time.time() if status == "оплачено" else None,
    )
    row = await DB_POOL.fetchrow("SELECT * FROM signups WHERE email_norm=$1 ORDER BY id DESC LIMIT 1",
                                  normalize_email(email))
    return web.json_response(_signup_json(row), status=201)


# ---------- материалы-админка: папки / темы / материалы / календарь / мероприятия Милы ----------
def _folder_json(r) -> dict:
    return {"id": r["id"], "name": r["name"], "description": r["description"] or "",
            "topics": r["topics"] or "", "photo": r["photo_url"], "color": r["dot_color"] or ""}


def _material_json(r) -> dict:
    return {"id": r["id"], "folder_id": r["folder_id"], "title": r["title"], "format": r["format"],
            "tags": _jsonb(r["tags"]) or [], "day": r["day"], "url": r["url"],
            "close_day": r["close_day"] if "close_day" in r.keys() else None,
            "lang": (r["lang"] or "") if "lang" in r.keys() else "",
            "calendar_event_id": r["calendar_event_id"]}


def _calendar_json(r) -> dict:
    return {"id": r["id"], "date": r["date"].isoformat() if r["date"] else None, "title": r["title"],
            "type": r["type"], "time": r["time"], "link": r["link"],
            "record_link": (r["record_link"] or "") if "record_link" in r.keys() else "",
            "record_pass": (r["record_pass"] or "") if "record_pass" in r.keys() else ""}


def _mila_event_json(r) -> dict:
    return {"id": r["id"], "title": r["title"], "date_place": r["date_place"],
            "date": r["date_label"] or "", "place": r["place_label"] or "", "photo": r["photo_url"],
            "link": r["link"], "color": r["color"], "description": r["description"] or ""}


async def api_folders_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM folders ORDER BY sort, name")
    return web.json_response([_folder_json(r) for r in rows])


async def api_folders_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    name = str(data.get("name", "")).strip()
    if not name:
        return web.json_response({"error": "name required"}, status=400)
    fid = str(data.get("id") or uuid.uuid4().hex[:10])
    next_sort = await DB_POOL.fetchval("SELECT COALESCE(MAX(sort), 0) + 1 FROM folders")
    await DB_POOL.execute(
        "INSERT INTO folders (id, name, description, topics, photo_url, dot_color, created, sort) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) "
        "ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name, description=EXCLUDED.description, "
        "topics=EXCLUDED.topics, photo_url=COALESCE(EXCLUDED.photo_url, folders.photo_url), "
        "dot_color=EXCLUDED.dot_color",
        fid, name, str(data.get("description", "")).strip(), str(data.get("topics", "")).strip(),
        data.get("photo") or None, str(data.get("color", "")).strip(), time.time(), next_sort,
    )
    row = await DB_POOL.fetchrow("SELECT * FROM folders WHERE id=$1", fid)
    return web.json_response(_folder_json(row), status=201)


async def api_folders_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    fid = request.match_info["id"]
    await DB_POOL.execute("DELETE FROM folders WHERE id=$1", fid)
    return web.json_response({"ok": True})


async def api_themes_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM themes ORDER BY label")
    return web.json_response([{"id": r["id"], "label": r["label"]} for r in rows])


async def api_themes_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    label = str(data.get("label", "")).strip()
    if not label:
        return web.json_response({"error": "label required"}, status=400)
    tid = label.lower()
    await DB_POOL.execute(
        "INSERT INTO themes (id, label, created) VALUES ($1,$2,$3) ON CONFLICT (id) DO NOTHING",
        tid, label, time.time(),
    )
    return web.json_response({"id": tid, "label": label}, status=201)


async def api_themes_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    tid = request.match_info["id"]
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE materials SET tags = COALESCE((SELECT jsonb_agg(x) FROM jsonb_array_elements_text(tags) x WHERE x <> $1), '[]'::jsonb) "
                "WHERE tags ? $1", tid)
            await conn.execute("DELETE FROM themes WHERE id=$1", tid)
    return web.json_response({"ok": True})


async def api_themes_update(request):
    """Переименовать тему: меняет и саму тему, и тег во всех материалах, где она стоит."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    old_id = request.match_info["id"]
    data = await request.json()
    label = str(data.get("label", "")).strip()
    if not label:
        return web.json_response({"error": "label required"}, status=400)
    new_id = label.lower()
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO themes (id, label, created) VALUES ($1,$2,$3) ON CONFLICT (id) DO UPDATE SET label=EXCLUDED.label",
                new_id, label, time.time())
            if new_id != old_id:
                await conn.execute(
                    "UPDATE materials SET tags = (SELECT COALESCE(jsonb_agg(DISTINCT CASE WHEN x = $1 THEN $2 ELSE x END), '[]'::jsonb) "
                    "FROM jsonb_array_elements_text(tags) x) WHERE tags ? $1", old_id, new_id)
                await conn.execute("DELETE FROM themes WHERE id=$1", old_id)
    return web.json_response({"id": new_id, "label": label})


async def api_materials_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM materials ORDER BY day NULLS FIRST, id")
    return web.json_response([_material_json(r) for r in rows])


async def api_materials_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    title = str(data.get("title", "")).strip()
    folder_id = str(data.get("folder_id", "")).strip()
    if not title or not folder_id:
        return web.json_response({"error": "title and folder_id required"}, status=400)
    day_raw = data.get("day")
    try:
        day = int(day_raw) if day_raw not in (None, "") else None
    except (TypeError, ValueError):
        day = None
    close_raw = data.get("close_day")
    try:
        close_day = int(close_raw) if close_raw not in (None, "") else None
    except (TypeError, ValueError):
        close_day = None
    lang = str(data.get("lang") or "").strip().lower()
    if lang not in ("", "ru", "en"):
        lang = ""
    row_id = await DB_POOL.fetchval(
        "INSERT INTO materials (folder_id, title, format, tags, day, url, calendar_event_id, created, close_day, lang) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id",
        folder_id, title, str(data.get("format", "link")).strip(),
        json.dumps(data.get("tags", []), ensure_ascii=False), day,
        str(data.get("url", "")).strip() or "#", data.get("calendar_event_id"), time.time(), close_day, lang,
    )
    row = await DB_POOL.fetchrow("SELECT * FROM materials WHERE id=$1", row_id)
    return web.json_response(_material_json(row), status=201)


async def api_materials_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    mat_id = int(request.match_info["id"])
    data = await request.json()
    title = str(data.get("title", "")).strip()
    folder_id = str(data.get("folder_id", "")).strip()
    if not title or not folder_id:
        return web.json_response({"error": "title and folder_id required"}, status=400)
    day_raw = data.get("day")
    try:
        day = int(day_raw) if day_raw not in (None, "") else None
    except (TypeError, ValueError):
        day = None
    close_raw = data.get("close_day")
    try:
        close_day = int(close_raw) if close_raw not in (None, "") else None
    except (TypeError, ValueError):
        close_day = None
    lang = str(data.get("lang") or "").strip().lower()
    if lang not in ("", "ru", "en"):
        lang = ""
    await DB_POOL.execute(
        "UPDATE materials SET folder_id=$2, title=$3, format=$4, tags=$5, day=$6, url=$7, calendar_event_id=$8, close_day=$9, lang=$10 WHERE id=$1",
        mat_id, folder_id, title, str(data.get("format", "link")).strip(),
        json.dumps(data.get("tags", []), ensure_ascii=False), day,
        str(data.get("url", "")).strip() or "#", data.get("calendar_event_id"), close_day, lang,
    )
    row = await DB_POOL.fetchrow("SELECT * FROM materials WHERE id=$1", mat_id)
    if row is None:
        return web.json_response({"error": "not_found"}, status=404)
    return web.json_response(_material_json(row))


async def api_materials_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM materials WHERE id=$1", int(request.match_info["id"]))
    return web.json_response({"ok": True})


# лимит размера одного файла = глобальный лимит supabase storage (Storage → Settings).
# Сейчас 50 МБ (при включённом spend cap больше нельзя); если лимит в supabase поднимут —
# задать переменную MATERIALS_MAX_MB на render.
MATERIALS_MAX_MB = int(os.environ.get("MATERIALS_MAX_MB", "50") or 50)
MATERIALS_UPLOAD_MAX_BYTES = MATERIALS_MAX_MB * 1024 * 1024


async def api_materials_upload_url(request):
    """Подписанная ссылка для загрузки файла материала напрямую из браузера в supabase
    storage (минуя сервер) – так большие видео не упираются в память/таймауты render,
    а браузер видит реальный прогресс загрузки."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"error": "storage_not_configured"}, status=500)
    data = await request.json()
    filename = str(data.get("filename") or "file")
    size = int(data.get("size") or 0)
    if size > MATERIALS_UPLOAD_MAX_BYTES:
        return web.json_response({"error": "file_too_large", "max_mb": MATERIALS_MAX_MB}, status=413)
    ext = re.sub(r"[^A-Za-z0-9.]", "", Path(filename).suffix or "")[:10]
    storage_path = f"{uuid.uuid4().hex}{ext}"
    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/storage/v1/object/upload/sign/materials/{storage_path}",
            json={},
            headers={"apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {SUPABASE_ANON_KEY}"},
        ) as resp:
            body = await resp.text()
            if resp.status >= 400:
                return web.json_response({"error": "sign_failed", "detail": body[:300]}, status=502)
            signed = json.loads(body).get("url", "")
    if not signed:
        return web.json_response({"error": "sign_failed"}, status=502)
    return web.json_response({"ok": True, "upload_url": f"{SUPABASE_URL}/storage/v1{signed}",
                              "url": f"storage:materials/{storage_path}", "max_mb": MATERIALS_MAX_MB})


async def api_materials_upload(request):
    """Загружает файл материала в приватный supabase storage bucket 'materials'.
    Возвращает storage-путь (storage:materials/<path>), который кладётся в поле url
    существующего материала через обычный api_materials_add – участницам файл отдаётся
    только подписанной ссылкой с ограниченным сроком, см. api_cabinet_material_link."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"error": "storage_not_configured"}, status=500)
    reader = await request.multipart()
    field = await reader.next()
    if field is None or field.name != "file":
        return web.json_response({"error": "file field required"}, status=400)
    filename = field.filename or "file"
    ext = Path(filename).suffix or ""
    content_type = field.headers.get("Content-Type", "application/octet-stream")
    storage_path = f"{uuid.uuid4().hex}{ext}"
    chunks = []
    total = 0
    while True:
        chunk = await field.read_chunk(1024 * 256)
        if not chunk:
            break
        total += len(chunk)
        if total > MATERIALS_UPLOAD_MAX_BYTES:
            return web.json_response({"error": "file_too_large", "max_mb": MATERIALS_MAX_MB}, status=413)
        chunks.append(chunk)
    body = b"".join(chunks)
    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/storage/v1/object/materials/{storage_path}",
            data=body,
            headers={
                "apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {SUPABASE_ANON_KEY}",
                "Content-Type": content_type,
            },
        ) as resp:
            if resp.status >= 400:
                err = await resp.text()
                if resp.status == 413 or "exceeded the maximum" in err:
                    return web.json_response({"error": "file_too_large", "max_mb": MATERIALS_MAX_MB}, status=413)
                return web.json_response({"error": "upload_failed", "detail": err[:300]}, status=502)
    return web.json_response({"ok": True, "url": f"storage:materials/{storage_path}", "filename": filename})


async def api_cabinet_material_link(request):
    """Выдаёт временную подписанную ссылку на файл материала, только если день уже
    разблокирован. Для материалов с обычной внешней ссылкой просто отдаёт её обратно."""
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    try:
        mat_id = int(request.match_info["id"])
    except ValueError:
        return web.json_response({"ok": False, "error": "bad_request"}, status=400)
    row = await DB_POOL.fetchrow("SELECT * FROM materials WHERE id=$1", mat_id)
    if not row:
        return web.json_response({"ok": False, "error": "not_found"}, status=404)
    today = marathon_day_today(await get_marathon_start(), user_tz(request))
    if row["day"] is not None and row["day"] > today:
        return web.json_response({"ok": False, "error": "locked"}, status=403)
    if row.get("close_day") is not None and row["close_day"] < today:
        return web.json_response({"ok": False, "error": "closed"}, status=403)
    url = row["url"] or ""
    if not url.startswith("storage:materials/"):
        return web.json_response({"ok": True, "url": url})
    storage_path = url[len("storage:materials/"):]
    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/storage/v1/object/sign/materials/{storage_path}",
            json={"expiresIn": 300},
            headers={"apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {SUPABASE_ANON_KEY}"},
        ) as resp:
            result = await resp.json()
            if resp.status >= 400:
                return web.json_response({"ok": False, "error": "sign_failed"}, status=502)
    signed = result.get("signedURL") or result.get("signedUrl") or ""
    return web.json_response({"ok": True, "url": f"{SUPABASE_URL}/storage/v1{signed}"})


AVATAR_UPLOAD_MAX_BYTES = 5 * 1024 * 1024


async def api_cabinet_avatar_upload(request):
    user = await require_cabinet_user(request)
    if not user:
        return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return web.json_response({"ok": False, "error": "storage_not_configured"}, status=500)
    reader = await request.multipart()
    field = await reader.next()
    if field is None or field.name != "file":
        return web.json_response({"ok": False, "error": "file field required"}, status=400)
    ext = Path(field.filename or "").suffix.lower()
    if ext not in (".jpg", ".jpeg", ".png", ".webp", ".gif"):
        ext = ".jpg"
    content_type = field.headers.get("Content-Type", "image/jpeg")
    chunks = []
    total = 0
    while True:
        chunk = await field.read_chunk(1024 * 256)
        if not chunk:
            break
        total += len(chunk)
        if total > AVATAR_UPLOAD_MAX_BYTES:
            return web.json_response({"ok": False, "error": "file_too_large"}, status=413)
        chunks.append(chunk)
    body = b"".join(chunks)
    storage_path = f"{user['id']}/avatar{ext}"
    async with ClientSession() as session:
        async with session.post(
            f"{SUPABASE_URL}/storage/v1/object/avatars/{storage_path}",
            data=body,
            headers={
                "apikey": SUPABASE_ANON_KEY, "Authorization": f"Bearer {SUPABASE_ANON_KEY}",
                "Content-Type": content_type, "x-upsert": "true",
            },
        ) as resp:
            if resp.status >= 400:
                err = await resp.text()
                return web.json_response({"ok": False, "error": "upload_failed", "detail": err[:300]}, status=502)
    photo_url = f"{SUPABASE_URL}/storage/v1/object/public/avatars/{storage_path}?v={int(time.time())}"
    await DB_POOL.execute("UPDATE profiles SET photo_url=$2 WHERE id=$1", user["id"], photo_url)
    return web.json_response({"ok": True, "photo_url": photo_url})


async def api_calendar_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM calendar_events ORDER BY date")
    return web.json_response([_calendar_json(r) for r in rows])


async def api_calendar_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    title = str(data.get("title", "")).strip()
    date_str = str(data.get("date", "")).strip()
    if not title or not date_str:
        return web.json_response({"error": "title and date required"}, status=400)
    try:
        ev_date = date.fromisoformat(date_str)
    except ValueError:
        return web.json_response({"error": "bad date"}, status=400)
    row_id = await DB_POOL.fetchval(
        "INSERT INTO calendar_events (date, title, type, time, link, created, record_link, record_pass) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id",
        ev_date, title, str(data.get("type", "")).strip(), str(data.get("time", "")).strip(),
        str(data.get("link", "")).strip(), time.time(), str(data.get("record_link", "")).strip(),
        str(data.get("record_pass", "")).strip(),
    )
    row = await DB_POOL.fetchrow("SELECT * FROM calendar_events WHERE id=$1", row_id)
    return web.json_response(_calendar_json(row), status=201)


async def api_calendar_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    ev_id = int(request.match_info["id"])
    data = await request.json()
    title = str(data.get("title", "")).strip()
    date_str = str(data.get("date", "")).strip()
    if not title or not date_str:
        return web.json_response({"error": "title and date required"}, status=400)
    try:
        ev_date = date.fromisoformat(date_str)
    except ValueError:
        return web.json_response({"error": "bad date"}, status=400)
    await DB_POOL.execute(
        "UPDATE calendar_events SET date=$2, title=$3, type=$4, time=$5, link=$6, record_link=$7, record_pass=$8 WHERE id=$1",
        ev_id, ev_date, title, str(data.get("type", "")).strip(), str(data.get("time", "")).strip(),
        str(data.get("link", "")).strip(), str(data.get("record_link", "")).strip(),
        str(data.get("record_pass", "")).strip(),
    )
    row = await DB_POOL.fetchrow("SELECT * FROM calendar_events WHERE id=$1", ev_id)
    if row is None:
        return web.json_response({"error": "not_found"}, status=404)
    return web.json_response(_calendar_json(row))


async def api_calendar_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM calendar_events WHERE id=$1", int(request.match_info["id"]))
    return web.json_response({"ok": True})


async def api_mila_events_list(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    rows = await DB_POOL.fetch("SELECT * FROM mila_events ORDER BY id DESC")
    return web.json_response([_mila_event_json(r) for r in rows])


async def api_mila_events_add(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    title = str(data.get("title", "")).strip()
    date_label = str(data.get("date", "")).strip()
    place_label = str(data.get("place", "")).strip()
    if not title or not date_label:
        return web.json_response({"error": "title and date required"}, status=400)
    date_place = date_label + (", " + place_label if place_label else "")
    row_id = await DB_POOL.fetchval(
        "INSERT INTO mila_events (title, date_place, date_label, place_label, photo_url, link, color, description, created) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id",
        title, date_place, date_label, place_label, data.get("photo") or None,
        str(data.get("link", "")).strip(), str(data.get("color", "lav")).strip(),
        str(data.get("description", "")).strip(), time.time(),
    )
    row = await DB_POOL.fetchrow("SELECT * FROM mila_events WHERE id=$1", row_id)
    return web.json_response(_mila_event_json(row), status=201)


async def api_mila_events_update(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    ev_id = int(request.match_info["id"])
    data = await request.json()
    title = str(data.get("title", "")).strip()
    date_label = str(data.get("date", "")).strip()
    place_label = str(data.get("place", "")).strip()
    if not title or not date_label:
        return web.json_response({"error": "title and date required"}, status=400)
    date_place = date_label + (", " + place_label if place_label else "")
    await DB_POOL.execute(
        "UPDATE mila_events SET title=$2, date_place=$3, date_label=$4, place_label=$5, "
        "photo_url=COALESCE($6, photo_url), link=$7, color=$8, description=$9 WHERE id=$1",
        ev_id, title, date_place, date_label, place_label, data.get("photo") or None,
        str(data.get("link", "")).strip(), str(data.get("color", "lav")).strip(),
        str(data.get("description", "")).strip(),
    )
    row = await DB_POOL.fetchrow("SELECT * FROM mila_events WHERE id=$1", ev_id)
    if row is None:
        return web.json_response({"error": "not_found"}, status=404)
    return web.json_response(_mila_event_json(row))


async def api_mila_events_delete(request):
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    await DB_POOL.execute("DELETE FROM mila_events WHERE id=$1", int(request.match_info["id"]))
    return web.json_response({"ok": True})


async def get_setting(key: str, default=None):
    row = await DB_POOL.fetchrow("SELECT value FROM settings WHERE key=$1", key)
    return row["value"] if row else default


async def set_setting(key: str, value: str):
    await DB_POOL.execute(
        "INSERT INTO settings (key, value) VALUES ($1,$2) "
        "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
        key, value,
    )


async def cabinet_is_open() -> bool:
    """Разовое открытие доступа всем оплатившим сразу (не по одному при оплате) –
    см. решение 2026-10-13 в памяти проекта. Пока в кабинет ещё никто не стучится
    (шаг 3 не готов), это просто готовый примитив для будущей проверки логина."""
    raw = await get_setting("cabinet_opens_at")
    if not raw:
        return False
    try:
        return time.time() >= float(raw)
    except ValueError:
        return False


async def api_settings_cabinet_opens(request):
    """GET – текущее значение; POST {"opens_at": unix-время или null} – задать/снять."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    if request.method == "POST":
        data = await request.json()
        raw = data.get("opens_at")
        if raw in (None, ""):
            await DB_POOL.execute("DELETE FROM settings WHERE key='cabinet_opens_at'")
        else:
            await set_setting("cabinet_opens_at", str(float(raw)))
    opens_at = await get_setting("cabinet_opens_at")
    return web.json_response({
        "opens_at": float(opens_at) if opens_at else None,
        "is_open": await cabinet_is_open(),
    })


async def api_settings_marathon_start(request):
    """GET – текущая дата старта марафона (YYYY-MM-DD); POST {"marathon_start": "YYYY-MM-DD"} – задать."""
    if not admin_token_ok(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    if request.method == "POST":
        data = await request.json()
        raw = str(data.get("marathon_start", "")).strip()
        try:
            date.fromisoformat(raw)
        except ValueError:
            return web.json_response({"error": "bad_date"}, status=400)
        await set_setting("marathon_start", raw)
    return web.json_response({"marathon_start": await get_marathon_start()})


async def cabinet(request):
    return html_response(CABINET_APP_HTML)


async def root(request):
    """Один сервер отвечает на нескольких доменах – отличаем по Host, чтобы
    admin.serenitymoonevents.com/ не показывал кабинет участниц."""
    host = (request.host or "").split(":")[0]
    if host.startswith("admin."):
        raise web.HTTPFound("/admin")
    return html_response(CABINET_APP_HTML)


async def health(request):
    await DB_POOL.fetchval("SELECT 1")
    return web.Response(text="ok")


EVENTS_HOSTS = ("serenitymoonevents.com", "www.serenitymoonevents.com")
EVENTS_DIR = HERE / "club"
EVENTS_TYPES = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp", ".svg": "image/svg+xml"}


@web.middleware
async def events_host_middleware(request, handler):
    """serenitymoonevents.com (сайт SM EVENTS) отдаётся этим же сервером: на этом домене
    только сама страница club/index.html и её картинки, никакого кабинета/админки."""
    host = (request.host or "").split(":")[0].lower()
    if host not in EVENTS_HOSTS:
        return await handler(request)
    if host.startswith("www."):
        raise web.HTTPMovedPermanently("https://serenitymoonevents.com" + request.path_qs)
    if request.path == "/club/register":
        return await handler(request)
    if request.path.startswith("/img/"):
        f = (EVENTS_DIR / "img" / Path(request.path).name)
        if f.suffix.lower() in EVENTS_TYPES and f.is_file():
            return web.Response(body=f.read_bytes(), content_type=EVENTS_TYPES[f.suffix.lower()],
                                headers={"Cache-Control": "public, max-age=86400"})
        raise web.HTTPNotFound()
    if request.path not in ("/", "/index.html"):
        raise web.HTTPFound("/")
    return web.Response(text=(EVENTS_DIR / "index.html").read_text(encoding="utf-8"), content_type="text/html",
                        headers={"Cache-Control": "no-cache"})


@web.middleware
async def cors_middleware(request, handler):
    """Лендинг (gh-pages / свой домен) и сервер – разные источники для браузера,
    без этих заголовков браузер блокирует ответ на fetch('/register', ...) с
    фронта даже если сам запрос реально дошёл до сервера. Остальные роуты
    (кабинет/админка) вызываются только с того же домена, что их отдаёт –
    им кросс-доменные заголовки не нужны, и лишний раз светить их наружу незачем."""
    if request.method == "OPTIONS":
        resp = web.Response()
    else:
        resp = await handler(request)
    if request.path in ("/register", "/club/register"):
        resp.headers["Access-Control-Allow-Origin"] = "*"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        resp.headers["Access-Control-Allow-Headers"] = "*"
    return resp


async def cors_preflight(request):
    return web.Response()


def make_app():
    if not SECRET:
        raise SystemExit("Нет PLATFORM_SECRET в .env – см. .env.example")
    if not ADMIN_PASSWORD:
        print("[ПРЕДУПРЕЖДЕНИЕ] ADMIN_PASSWORD не задан – вход в /admin не сработает, см. .env.example")
    app = web.Application(middlewares=[events_host_middleware, cors_middleware], client_max_size=15 * 1024 * 1024)
    app.on_startup.append(init_db)
    app.on_startup.append(start_email_scheduler)
    app.on_cleanup.append(stop_email_scheduler)
    app.on_cleanup.append(close_db)
    app.add_routes([
        web.options("/register", cors_preflight),
        web.post("/register", register),
        web.options("/club/register", cors_preflight),
        web.post("/club/register", club_register),
        web.post("/webhook/stripe", stripe_webhook),
        web.get("/admin", admin),
        web.get("/admin/login", admin_login_page),
        web.post("/admin/login", admin_login_post),
        web.get("/admin/export.csv", admin_export),
        web.get("/admin/export-club.csv", admin_export_club),
        web.get("/admin/export-fullmoon.csv", admin_export_fullmoon),
        web.get("/admin/export-progress.csv", admin_export_progress),
        web.get("/admin/logout", admin_logout),
        web.get("/health", health),
        web.post("/api/auth/register", api_auth_register),
        web.post("/api/auth/login", api_auth_login),
        web.post("/api/auth/refresh", api_auth_refresh),
        web.post("/api/auth/recover", api_auth_recover),
        web.put("/api/auth/set-password", api_auth_set_password),
        web.get("/api/auth/me", api_auth_me),
        web.put("/api/cabinet/profile", api_cabinet_profile_update),
        web.post("/api/cabinet/avatar", api_cabinet_avatar_upload),
        web.get("/api/cabinet/materials/{id}/link", api_cabinet_material_link),
        web.get("/api/cabinet/habits", api_cabinet_habits_list),
        web.put("/api/cabinet/habits", api_cabinet_habits_replace),
        web.get("/api/cabinet/logs", api_cabinet_logs_list),
        web.put("/api/cabinet/logs", api_cabinet_log_upsert),
        web.put("/api/cabinet/notes", api_cabinet_note_upsert),
        web.post("/api/cabinet/mastermind", api_cabinet_mastermind_redeem),
        web.get("/api/cabinet/bootstrap", api_cabinet_bootstrap),
        web.get("/cabinet", cabinet),
        web.get("/eng", cabinet),
        web.get("/eng/", cabinet),
        web.get("/", root),
        # ---- JSON api админки (cookie-сессия /admin) ----
        web.get("/api/admin/signups", api_signups_list),
        web.get("/api/admin/participants", api_admin_participants),
        web.get("/api/admin/emails", api_emails_list),
        web.put("/api/admin/emails/system/{key}", api_emails_system_update),
        web.post("/api/admin/emails/scheduled", api_emails_sched_add),
        web.put("/api/admin/emails/scheduled/{id}", api_emails_sched_update),
        web.delete("/api/admin/emails/scheduled/{id}", api_emails_sched_delete),
        web.post("/api/admin/emails/scheduled/{id}/send", api_emails_sched_send_now),
        web.post("/api/admin/emails/test", api_emails_test),
        web.delete("/api/admin/participants/{id}", api_admin_participant_delete),
        web.put("/api/admin/participants/{id}/news", api_admin_participant_news),
        web.post("/api/admin/signups", api_signup_add),
        web.post("/api/admin/signups/{id}/confirm", api_signup_confirm),
        web.post("/api/admin/signups/{id}/note", api_signup_note),
        web.put("/api/admin/signups-emails", api_signups_emails_bulk),
        web.get("/api/admin/club-signups", api_club_list),
        web.get("/api/admin/analytics", api_admin_analytics),
        web.post("/api/admin/club-signups", api_club_add),
        web.post("/api/admin/club-signups/import", api_club_import),
        web.put("/api/admin/club-signups/{id}", api_club_update),
        web.delete("/api/admin/club-signups/{id}", api_club_delete),
        web.delete("/api/admin/signups/{id}", api_signup_delete),
        web.get("/api/admin/settings/cabinet-opens", api_settings_cabinet_opens),
        web.post("/api/admin/settings/cabinet-opens", api_settings_cabinet_opens),
        web.get("/api/admin/settings/marathon-start", api_settings_marathon_start),
        web.post("/api/admin/settings/marathon-start", api_settings_marathon_start),
        web.get("/api/admin/folders", api_folders_list),
        web.post("/api/admin/folders", api_folders_add),
        web.delete("/api/admin/folders/{id}", api_folders_delete),
        web.get("/api/admin/themes", api_themes_list),
        web.post("/api/admin/themes", api_themes_add),
        web.delete("/api/admin/themes/{id}", api_themes_delete),
        web.put("/api/admin/themes/{id}", api_themes_update),
        web.get("/api/admin/materials", api_materials_list),
        web.post("/api/admin/materials", api_materials_add),
        web.put("/api/admin/materials/{id}", api_materials_update),
        web.delete("/api/admin/materials/{id}", api_materials_delete),
        web.post("/api/admin/materials/upload", api_materials_upload),
        web.post("/api/admin/materials/upload-url", api_materials_upload_url),
        web.get("/api/admin/calendar-events", api_calendar_list),
        web.post("/api/admin/calendar-events", api_calendar_add),
        web.put("/api/admin/calendar-events/{id}", api_calendar_update),
        web.delete("/api/admin/calendar-events/{id}", api_calendar_delete),
        web.get("/api/admin/mila-events", api_mila_events_list),
        web.post("/api/admin/mila-events", api_mila_events_add),
        web.put("/api/admin/mila-events/{id}", api_mila_events_update),
        web.delete("/api/admin/mila-events/{id}", api_mila_events_delete),
        web.route("OPTIONS", "/{tail:.*}", cors_preflight),
    ])
    return app


if __name__ == "__main__":
    web.run_app(make_app(), host=HOST, port=PORT)
