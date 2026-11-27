import os
import sqlite3
import asyncio
import logging
from datetime import date, datetime, timezone
from contextlib import asynccontextmanager

import jdatetime
from fastapi import FastAPI, HTTPException, Depends, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import RPCError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("host-manager")

# ---------------------------------------------------------------------------
# تنظیمات از Environment Variables رندر
# ---------------------------------------------------------------------------
API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION_STRING = os.environ["TG_SESSION_STRING"]
API_KEY = os.environ.get("APP_API_KEY", "")  # کلید محافظت از API، باید ست کنی
DB_PATH = os.environ.get("HOSTS_DB_PATH", "hosts.db")
ALERT_DAYS_DEFAULT = int(os.environ.get("ALERT_DAYS", "2"))
CARD_DEFAULT = os.environ.get("DEFAULT_CARD", "")
OWNER_DEFAULT = os.environ.get("DEFAULT_OWNER", "تیم مدیریت EA")
CHECK_INTERVAL_HOURS = int(os.environ.get("CHECK_INTERVAL_HOURS", "6"))

DIGITS_FA = "۰۱۲۳۴۵۶۷۸۹"


def fa_digits(s: str) -> str:
    return "".join(DIGITS_FA[int(c)] if c.isdigit() else c for c in s)


def fa_num(n) -> str:
    """عدد با جداکننده هزارگان (کاما) — برای قیمت و مبالغ."""
    return fa_digits(f"{int(n):,}")


def fa_plain(n) -> str:
    """عدد ساده بدون کاما — برای روز/سال و مواردی که نباید جداکننده بخوره."""
    return fa_digits(str(int(n)))


def fa_date(iso: str) -> str:
    y, m, d = map(int, iso.split("-"))
    jd = jdatetime.date.fromgregorian(date=date(y, m, d))
    months = ["فروردین", "اردیبهشت", "خرداد", "تیر", "مرداد", "شهریور",
              "مهر", "آبان", "آذر", "دی", "بهمن", "اسفند"]
    return f"{fa_plain(jd.day)} {months[jd.month - 1]} {fa_plain(jd.year)}"


def days_left(end_iso: str) -> int:
    y, m, d = map(int, end_iso.split("-"))
    end = date(y, m, d)
    return (end - date.today()).days


# ---------------------------------------------------------------------------
# دیتابیس (sqlite ساده، روی دیسک رندر؛ هر بار دیپلوی جدید پاک میشه مگه دیسک دائمی وصل کنی)
# ---------------------------------------------------------------------------
def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS hosts(
            id TEXT PRIMARY KEY,
            name TEXT, start TEXT, end TEXT,
            buyer TEXT, price INTEGER,
            notified_at TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS config(
            k TEXT PRIMARY KEY, v TEXT
        )
    """)
    conn.commit()
    conn.close()


def get_cfg(k, default=""):
    conn = db()
    row = conn.execute("SELECT v FROM config WHERE k=?", (k,)).fetchone()
    conn.close()
    return row["v"] if row else default


def set_cfg(k, v):
    conn = db()
    conn.execute("INSERT INTO config(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# کلاینت تلگرام — با همون اکانت خودت لاگین میشه (نه ربات)
# توجه: ساخته نمی‌شود تا زمانی که یک event loop در حال اجرا باشد (داخل lifespan)
# ---------------------------------------------------------------------------
tg_client: TelegramClient | None = None


def build_msg(h: sqlite3.Row, kind: str) -> str:
    card = get_cfg("card", CARD_DEFAULT)
    owner = get_cfg("owner", OWNER_DEFAULT)
    remain = days_left(h["end"])
    remain_txt = "منقضی‌شده" if remain < 0 else ("امروز آخرین روز است" if remain == 0 else f"{fa_plain(remain)} روز")
    if kind == "new":
        return (
            "📋 اطلاعات سرویس هاست\n\n"
            f"📅 تاریخ شروع هاست: {fa_date(h['start'])}\n"
            f"📅 تاریخ پایان هاست: {fa_date(h['end'])}\n"
            f"⏳ مدت باقی‌مانده: {remain_txt}\n"
            f"💰 هزینه تمدید ماهانه: {fa_num(h['price'])} تومان\n\n"
            "لطفا پیش از اتمام مدت هاست، نسبت به تمدید سرویس اقدام فرمایید\n\n"
            "تیم مدیریت EA"
        )
    return (
        "⚠️ اطلاعیه مهم | سررسید تمدید هاست\n\n"
        "📋 اطلاعات سرویس هاست\n"
        f"📅 تاریخ شروع هاست: {fa_date(h['start'])}\n"
        f"📅 تاریخ پایان هاست: {fa_date(h['end'])}\n"
        "🔴 وضعیت سرویس: زمان تمدید فرا رسیده است.\n"
        f"💰 هزینه تمدید ماهانه: {fa_num(h['price'])} تومان\n\n"
        "💳 اطلاعات پرداخت\n"
        f"شماره کارت: {card}\n"
        f"به نام: {owner}\n\n"
        "⚠️ لطفاً جهت جلوگیری از قطع سرویس، نسبت به پرداخت هزینه تمدید اقدام فرمایید.\n"
        "📩 پس از واریز، رسید پرداخت را جهت تأیید برای همین اکانت ارسال کنید.\n\n"
        "تیم مدیریت EA"
    )


async def resolve_entity(buyer: str):
    buyer = buyer.strip()
    if buyer.lstrip("-").isdigit():
        return await tg_client.get_entity(int(buyer))
    return await tg_client.get_entity(buyer.lstrip("@"))


async def send_and_pin(h: sqlite3.Row, kind: str) -> None:
    text = build_msg(h, kind)
    entity = await resolve_entity(h["buyer"])
    msg = await tg_client.send_message(entity, text)
    try:
        await tg_client.pin_message(entity, msg, notify=True)
    except RPCError as e:
        log.warning("pin failed for %s: %s", h["name"], e)


# ---------------------------------------------------------------------------
# چک دوره‌ای: هاست‌هایی که به سررسید نزدیک‌اند یا منقضی شدن رو پیام میده و پین می‌کنه
# ---------------------------------------------------------------------------
async def check_alerts():
    alert_days = int(get_cfg("days", str(ALERT_DAYS_DEFAULT)))
    conn = db()
    rows = conn.execute("SELECT * FROM hosts").fetchall()
    today = date.today().isoformat()
    for h in rows:
        d = days_left(h["end"])
        already = h["notified_at"] == today
        if d <= alert_days and not already:
            try:
                await send_and_pin(h, "renew")
                conn.execute("UPDATE hosts SET notified_at=? WHERE id=?", (today, h["id"]))
                conn.commit()
                log.info("reminder sent+pinned for %s (%s days left)", h["name"], d)
            except Exception as e:
                log.error("failed to notify %s: %s", h["name"], e)
    conn.close()


scheduler = AsyncIOScheduler()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global tg_client
    init_db()
    tg_client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
    await tg_client.start()
    scheduler.add_job(check_alerts, "interval", hours=CHECK_INTERVAL_HOURS, next_run_time=datetime.now(timezone.utc))
    scheduler.start()
    log.info("logged in, scheduler running every %sh", CHECK_INTERVAL_HOURS)
    yield
    scheduler.shutdown(wait=False)
    await tg_client.disconnect()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def auth(x_api_key: str = Header(default="")):
    if not API_KEY or x_api_key != API_KEY:
        raise HTTPException(401, "invalid api key")


class HostIn(BaseModel):
    name: str
    start: str
    end: str
    buyer: str
    price: int


class ConfigIn(BaseModel):
    card: str | None = None
    owner: str | None = None
    days: int | None = None


def row_to_dict(h: sqlite3.Row) -> dict:
    return {
        "id": h["id"], "name": h["name"], "start": h["start"], "end": h["end"],
        "buyer": h["buyer"], "price": h["price"],
        "daysLeft": days_left(h["end"]),
    }


@app.get("/api/hosts", dependencies=[Depends(auth)])
def list_hosts():
    conn = db()
    rows = conn.execute("SELECT * FROM hosts ORDER BY end ASC").fetchall()
    conn.close()
    return [row_to_dict(r) for r in rows]


@app.post("/api/hosts", dependencies=[Depends(auth)])
async def create_host(h: HostIn):
    hid = f"{int(datetime.now().timestamp()*1000):x}"
    conn = db()
    conn.execute(
        "INSERT INTO hosts(id,name,start,end,buyer,price,notified_at) VALUES(?,?,?,?,?,?,NULL)",
        (hid, h.name, h.start, h.end, h.buyer, h.price),
    )
    conn.commit()
    row = conn.execute("SELECT * FROM hosts WHERE id=?", (hid,)).fetchone()
    conn.close()
    try:
        await send_and_pin(row, "new")
    except Exception as e:
        log.error("new-host message failed for %s: %s", h.name, e)
    return row_to_dict(row)


@app.put("/api/hosts/{hid}", dependencies=[Depends(auth)])
def update_host(hid: str, h: HostIn):
    conn = db()
    cur = conn.execute("SELECT * FROM hosts WHERE id=?", (hid,)).fetchone()
    if not cur:
        conn.close()
        raise HTTPException(404, "not found")
    reset_notice = cur["end"] != h.end
    conn.execute(
        "UPDATE hosts SET name=?,start=?,end=?,buyer=?,price=?,notified_at=? WHERE id=?",
        (h.name, h.start, h.end, h.buyer, h.price, None if reset_notice else cur["notified_at"], hid),
    )
    conn.commit()
    row = conn.execute("SELECT * FROM hosts WHERE id=?", (hid,)).fetchone()
    conn.close()
    return row_to_dict(row)


@app.delete("/api/hosts/{hid}", dependencies=[Depends(auth)])
def delete_host(hid: str):
    conn = db()
    conn.execute("DELETE FROM hosts WHERE id=?", (hid,))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/api/hosts/{hid}/send", dependencies=[Depends(auth)])
async def manual_send(hid: str):
    conn = db()
    row = conn.execute("SELECT * FROM hosts WHERE id=?", (hid,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(404, "not found")
    await send_and_pin(row, "renew")
    today = date.today().isoformat()
    conn = db()
    conn.execute("UPDATE hosts SET notified_at=? WHERE id=?", (today, hid))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.get("/api/config", dependencies=[Depends(auth)])
def read_config():
    return {
        "card": get_cfg("card", CARD_DEFAULT),
        "owner": get_cfg("owner", OWNER_DEFAULT),
        "days": int(get_cfg("days", str(ALERT_DAYS_DEFAULT))),
    }


@app.post("/api/config", dependencies=[Depends(auth)])
def write_config(c: ConfigIn):
    if c.card is not None:
        set_cfg("card", c.card)
    if c.owner is not None:
        set_cfg("owner", c.owner)
    if c.days is not None:
        set_cfg("days", str(c.days))
    return read_config()


@app.get("/health")
def health():
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
