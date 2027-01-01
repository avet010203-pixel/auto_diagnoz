"""Auto Diagnoz · Python 3.11 · один процесс long polling.

Установка:
    python -m pip install "aiogram>=3.13,<4" "aiohttp>=3.9,<4" "python-dotenv>=1,<2"
    python bot.py

Переменные среды или .env рядом с bot.py:
    BOT_TOKEN, PROVIDER_TOKEN, APIPOINT_TOKEN, ADMIN_ID
    DATA_DIR=/app/data  (подключите постоянное хранилище Bothost)

По заданию при отсутствии цен в Stars используется RUB и нужен PROVIDER_TOKEN.
Перед тестом RUB проверьте текущий минимум в https://core.telegram.org/bots/payments/currencies.json
Счёт ниже минимума Telegram отклоняет. Бот не повышает указанную цену.
Для продажи цифровых отчётов внутри Telegram включите Stars, задав ОБЕ цены
целыми числами: STARS_PRICE и STARS_DISCOUNTED_PRICE. Токен провайдера тогда
не нужен. Telegram не задаёт фиксированного курса к рублю.
https://core.telegram.org/bots/payments-stars
Форматы источников: https://apipoint.ru/documentation
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import tempfile
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import wraps
from pathlib import Path
from typing import Any, Callable

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramAPIError, TelegramNetworkError, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery, ErrorEvent, InlineKeyboardButton, InlineKeyboardMarkup,
    LabeledPrice, Message, PreCheckoutQuery, SuccessfulPayment,
)
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().with_name(".env"))
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PROVIDER_TOKEN = os.getenv("PROVIDER_TOKEN", "").strip()
APIPOINT_TOKEN = os.getenv("APIPOINT_TOKEN", "").strip()
ADMIN_ID = os.getenv("ADMIN_ID", "").strip()
DATA_DIR = os.getenv("DATA_DIR", "/app/data")

PRICE = 79
BONUS = 15
API_URL = "https://apipoint.ru/api/call"
LOG = logging.getLogger("auto_diagnoz")
HINT = "Чтобы проверить другой автомобиль — просто отправь его госномер или VIN в этот чат"
NO_DATA = "нет данных"
UNAVAILABLE = "⚪ Источник временно недоступен. Сведения не подтверждены."
NO_DECODE = "ℹ️ Заводская расшифровка по данному VIN недоступна"
MSK = timezone(timedelta(hours=3))


@dataclass(frozen=True)
class Tariff:
    currency: str = "RUB"
    full: int = PRICE * 100
    discounted: int = (PRICE - BONUS) * 100

    def amount(self, bonus: int) -> int:
        return self.discounted if bonus >= BONUS else self.full

    def label(self, amount: int) -> str:
        return f"{amount // 100} ₽" if self.currency == "RUB" else f"{amount} ⭐"


def configuration() -> Tariff:
    if not BOT_TOKEN or not APIPOINT_TOKEN or not re.fullmatch(r"-?[1-9][0-9]{0,18}", ADMIN_ID):
        raise SystemExit("Проверьте BOT_TOKEN, APIPOINT_TOKEN и числовой ADMIN_ID.")
    full = os.getenv("STARS_PRICE", "").strip()
    reduced = os.getenv("STARS_DISCOUNTED_PRICE", "").strip()
    if full or reduced:
        if not all(re.fullmatch(r"[1-9][0-9]{0,5}", s) for s in (full, reduced)):
            raise SystemExit("Нужны две целые цены STARS_PRICE и STARS_DISCOUNTED_PRICE.")
        if not 0 < int(reduced) < int(full) <= 100000:
            raise SystemExit("Проверьте обычную и льготную цены в Stars.")
        return Tariff("XTR", int(full), int(reduced))
    if not PROVIDER_TOKEN:
        raise SystemExit("Укажите PROVIDER_TOKEN для RUB или обе цены в Stars.")
    LOG.warning("Выбран RUB. Для цифровых услуг внутри Telegram требуется оплата в Stars.")
    return Tariff()


def database_path() -> str:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with tempfile.TemporaryFile(dir=DATA_DIR):
            pass
        return os.path.join(DATA_DIR, "bot_data.db")
    except OSError:
        LOG.warning("DATA_DIR недоступен для записи. База в текущей папке может быть временной.")
        return os.path.abspath("bot_data.db")


LATIN = "ABEKMHOPCTYX"
CYRILLIC = "АВЕКМНОРСТУХ"
VIN_RE = re.compile(r"[A-HJ-NPR-Z0-9]{17}")
PLATE_RE = re.compile(rf"[{CYRILLIC}](?!000)[0-9]{{3}}[{CYRILLIC}]{{2}}(?!0+$)[0-9]{{2,3}}")


def vehicle_id(raw: Any) -> str | None:
    if not isinstance(raw, str) or len(raw) > 80:
        return None
    value = re.sub(r"[\s\-–—]", "", raw).upper()
    vin = value.translate(str.maketrans(CYRILLIC, LATIN))
    if VIN_RE.fullmatch(vin):
        return vin
    plate = value.translate(str.maketrans(LATIN, CYRILLIC))
    return plate if PLATE_RE.fullmatch(plate) else None


# Каждая операция выполняется целиком в одном потоке с отдельным соединением.
# BEGIN IMMEDIATE исключает одновременное списание одного и того же кредита.
def transaction(method: Callable) -> Callable:
    @wraps(method)
    async def execute(self, *args):
        def run():
            with closing(sqlite3.connect(self.path, timeout=10)) as db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA foreign_keys=ON")
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    return method(self, db, *args)
        # Отмена задачи не останавливает поток SQLite. Перед выходом дождёмся
        # завершения транзакции и закрытия файла (в том числе на Windows).
        task = asyncio.create_task(asyncio.to_thread(run))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise
    return execute


def ensure_user(db: sqlite3.Connection, uid: int) -> None:
    db.execute("INSERT OR IGNORE INTO users(user_id) VALUES (?)", (uid,))


class Store:
    def __init__(self, path: str, tariff: Tariff):
        self.path = path
        self.tariff = tariff

    def initialize(self) -> None:
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA foreign_keys=ON;
                CREATE TABLE IF NOT EXISTS users(
                    user_id INTEGER PRIMARY KEY,
                    bonus_claimed INTEGER NOT NULL DEFAULT 0 CHECK(bonus_claimed IN (0,1)),
                    bonus INTEGER NOT NULL DEFAULT 0 CHECK(bonus>=0),
                    credits INTEGER NOT NULL DEFAULT 0 CHECK(credits>=0),
                    reports INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS orders(
                    id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL REFERENCES users(user_id),
                    request_id INTEGER NOT NULL,
                    vehicle TEXT,
                    state TEXT NOT NULL CHECK(state IN
                        ('pending','cancelled','queued','running','done','returned')),
                    amount INTEGER NOT NULL,
                    currency TEXT NOT NULL,
                    discount INTEGER NOT NULL,
                    invoice_id INTEGER,
                    pages TEXT,
                    sent INTEGER NOT NULL DEFAULT 0,
                    created INTEGER NOT NULL DEFAULT (strftime('%s','now')),
                    UNIQUE(user_id,request_id)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS only_one_pending
                    ON orders(user_id) WHERE state='pending';
                CREATE INDEX IF NOT EXISTS jobs ON orders(state,created);
                CREATE TABLE IF NOT EXISTS payments(
                    charge TEXT PRIMARY KEY,
                    provider_charge TEXT NOT NULL,
                    user_id INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    currency TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    created INTEGER NOT NULL DEFAULT (strftime('%s','now'))
                );
                UPDATE orders SET state='queued' WHERE state='running';
            """)

    @transaction
    def profile(self, db, uid: int) -> sqlite3.Row:
        ensure_user(db, uid)
        return db.execute("SELECT * FROM users WHERE user_id=?", (uid,)).fetchone()

    @transaction
    def claim(self, db, uid: int) -> bool:
        ensure_user(db, uid)
        return bool(db.execute(
            "UPDATE users SET bonus_claimed=1, bonus=bonus+? WHERE user_id=? AND bonus_claimed=0",
            (BONUS, uid),
        ).rowcount)

    @transaction
    def create(self, db, uid: int, request_id: int, vehicle: str):
        ensure_user(db, uid)
        # Устаревший или повторно доставленный ввод не должен заменить новый счёт.
        if db.execute("SELECT 1 FROM orders WHERE user_id=? AND request_id>=? LIMIT 1",
                      (uid, request_id)).fetchone():
            return None, None
        old = db.execute(
            "UPDATE orders SET state='cancelled', vehicle=NULL "
            "WHERE user_id=? AND state='pending' RETURNING invoice_id", (uid,),
        ).fetchone()
        user = db.execute("SELECT bonus,credits FROM users WHERE user_id=?", (uid,)).fetchone()
        credit = user["credits"] > 0
        if credit:
            db.execute("UPDATE users SET credits=credits-1 WHERE user_id=?", (uid,))
        order = db.execute("""
            INSERT INTO orders(id,user_id,request_id,vehicle,state,amount,currency,discount)
            VALUES(?,?,?,?,?,?,?,?) RETURNING *
        """, (uuid.uuid4().hex, uid, request_id, vehicle, "queued" if credit else "pending",
              0 if credit else self.tariff.amount(user["bonus"]), self.tariff.currency,
              BONUS if not credit and user["bonus"] >= BONUS else 0)).fetchone()
        return order, old["invoice_id"] if old else None

    @transaction
    def attach_invoice(self, db, oid: str, message_id: int) -> bool:
        return bool(db.execute(
            "UPDATE orders SET invoice_id=? WHERE id=? AND state='pending'", (message_id, oid),
        ).rowcount)

    @transaction
    def cancel(self, db, uid: int, oid: str) -> bool:
        return bool(db.execute(
            "UPDATE orders SET state='cancelled',vehicle=NULL "
            "WHERE id=? AND user_id=? AND state='pending'", (oid, uid),
        ).rowcount)

    @transaction
    def payment(self, db, uid: int, pay: SuccessfulPayment) -> str:
        charge = pay.telegram_payment_charge_id
        if db.execute("SELECT 1 FROM payments WHERE charge=?", (charge,)).fetchone():
            return "duplicate"
        order = db.execute(
            "SELECT * FROM orders WHERE id=? AND user_id=?", (pay.invoice_payload, uid),
        ).fetchone()
        outcome = "review"
        if (order and pay.currency == order["currency"]
                and pay.total_amount == order["amount"] > 0):
            # Скидка расходуется только после подтверждённого платежа.
            if order["discount"]:
                db.execute("UPDATE users SET bonus=max(0,bonus-?) WHERE user_id=?",
                           (order["discount"], uid))
            if order["state"] == "pending":
                db.execute("UPDATE orders SET state='queued' WHERE id=?", (order["id"],))
                outcome = "queued"
            else:
                # Новый реальный платёж по закрытому счёту, включая гонку с отменой.
                db.execute("UPDATE users SET credits=credits+1 WHERE user_id=?", (uid,))
                outcome = "credit"
        db.execute("""
            INSERT INTO payments(charge,provider_charge,user_id,payload,amount,currency,outcome)
            VALUES(?,?,?,?,?,?,?)
        """, (charge, pay.provider_payment_charge_id, uid, pay.invoice_payload,
              pay.total_amount, pay.currency, outcome))
        return outcome

    @transaction
    def take_job(self, db) -> sqlite3.Row | None:
        # У одного пользователя части двух отчётов не перемешиваются.
        return db.execute("""
            UPDATE orders SET state='running' WHERE id=(
              SELECT q.id FROM orders q WHERE q.state='queued'
              AND NOT EXISTS (SELECT 1 FROM orders r
                              WHERE r.user_id=q.user_id AND r.state='running')
              ORDER BY q.created,q.rowid LIMIT 1
            ) RETURNING *
        """).fetchone()

    @transaction
    def save_pages(self, db, oid: str, pages: list[str]) -> None:
        db.execute("UPDATE orders SET pages=? WHERE id=? AND state='running'",
                   (json.dumps(pages, ensure_ascii=False), oid))

    @transaction
    def delivered(self, db, oid: str, count: int) -> None:
        db.execute("UPDATE orders SET sent=? WHERE id=? AND state='running'", (count, oid))

    @transaction
    def finish(self, db, oid: str, success: bool) -> bool:
        row = db.execute("""
            UPDATE orders SET state=?, pages=NULL, vehicle=NULL
            WHERE id=? AND state='running' RETURNING user_id
        """, ("done" if success else "returned", oid)).fetchone()
        if not row:
            return False
        db.execute("UPDATE users SET reports=reports+?, credits=credits+? WHERE user_id=?",
                   (int(success), int(not success), row["user_id"]))
        return True


# Ответы APIPoint. Никаких дампов ответов, автоматического вывода словарей
# или рекурсивного поиска произвольных полей name в отчёте.
class BadData(ValueError):
    """Ответ нельзя достоверно трактовать как наличие или отсутствие сведений."""


def key(name: str) -> str:
    return name.casefold().replace("_", "").replace("-", "")


def filter_object(obj: dict) -> dict:
    return {key(k): v for k, v in obj.items() if key(k) not in {
        "pledgors", "birthday", "birthdate", "fio", "ownername", "fullname",
        "firstname", "lastname", "middlename", "passport", "phone", "address",
    }}


def decode(raw: str | bytes) -> Any:
    return json.loads(raw, object_hook=filter_object)


def get(obj: Any, *fields: str, default=None):
    if isinstance(obj, dict):
        for field in fields:
            value = obj.get(key(field))
            if value is not None and value != "":
                return value
    return default


def flag(value: Any) -> bool | None:
    s = str(value).strip().casefold()
    if s in {"true", "1", "да", "есть", "имеется", "имеются", "присутствуют"}:
        return True
    if s in {"false", "0", "нет", "отсутствует", "отсутствуют", "не найдено"}:
        return False
    return None


def validate(obj: Any) -> None:
    if not isinstance(obj, dict):
        return
    error = get(obj, "error", "errors")
    status = str(get(obj, "status", default="")).strip().lower()
    if ((error and flag(error) is not False) or flag(get(obj, "success")) is False
            or (re.fullmatch(r"[0-9]{3}", status) and status != "200")
            or status in {"failed", "error", "ошибка", "false", "0", "timeout"}):
        raise BadData


def unwrap(obj: Any, *names: str) -> Any:
    for _ in range(6):
        if isinstance(obj, str) and obj.lstrip().startswith(("{", "[")):
            obj = decode(obj)
        validate(obj)
        nested = get(obj, *names)
        if nested is None:
            return obj
        obj = nested
    raise BadData


def source_data(raw: bytes, source: str) -> Any:
    root = decode(raw)
    validate(root)
    entry = get(get(root, "result"), source)
    if entry is None:
        raise BadData
    validate(entry)
    return entry


def records(obj: Any, containers: tuple[str, ...], fields: tuple[str, ...]) -> list[dict]:
    """Пустой список и явный отрицательный флаг имеют смысл. Неизвестная схема — нет."""
    negative = ("found", "hasDtp", "hasRecords", "hasPledge", "hasLeasing", "hasRecall")
    explicit_empty = False
    positive = False
    for _ in range(6):
        obj = unwrap(obj)
        if isinstance(obj, list):
            if (not obj and positive) or (obj and explicit_empty):
                raise BadData
            for row in obj:
                validate(row)
                if not isinstance(row, dict) or get(row, *fields) is None:
                    raise BadData
            return obj
        if not isinstance(obj, dict):
            raise BadData
        mark = flag(get(obj, *negative))
        count = get(obj, "count", "total", "num")
        explicit_empty |= mark is False or str(count) == "0"
        positive |= mark is True or bool(re.fullmatch(r"[1-9][0-9]*", str(count)))
        nested = get(obj, *containers, "result", "rez", "items", "records", "data")
        if nested is not None:
            obj = nested
        elif get(obj, *fields) is not None:
            return [obj]
        elif explicit_empty and not positive:
            return []
        else:
            raise BadData
    raise BadData


def moment(value: Any) -> datetime | None:
    raw = str(value or "").strip()
    unix = re.fullmatch(r"(?:/Date\()?([0-9]{9,10}|[0-9]{13})(?:[+-]\d{4})?(?:\)/)?", raw)
    try:
        if unix:
            n = unix[1]
            return datetime.fromtimestamp(int(n) / (1000 if len(n) == 13 else 1), MSK).replace(tzinfo=None)
        if re.match(r"^\d{4}-\d\d-\d\d", raw):
            dt = datetime.fromisoformat(raw)
            return dt.astimezone(MSK).replace(tzinfo=None) if dt.tzinfo else dt
        m = re.match(r"^(\d{1,2})[./-](\d{1,2})[./-](\d{4})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?", raw)
        if m:
            day, month, year, hour, minute, second = (int(v or 0) for v in m.groups())
            return datetime(year, month, day, hour, minute, second)
    except (ValueError, OverflowError, OSError):
        pass
    return None


def date_text(value: Any) -> str:
    dt = moment(value)
    return dt.strftime("%d.%m.%Y") if dt else NO_DATA


def distance(value: Any) -> int | None:
    s = re.sub(r"[\s,]", "", str(value)).lower().removesuffix("км").removesuffix("km")
    return int(s) if re.fullmatch(r"[0-9]{1,9}", s) else None


PRIVATE_OR_TECH = re.compile(
    r"[/\\]date\(|[{}<>\[\]@]|https?://|www\.|\+?\d[\d ()-]{9,}\d|"
    r"\b(?:status|tatalpages|totalpages|requesttime|datesecond|error|result|page|num|f|"
    r"фио|паспорт|залогодатель|телефон|рождения|физлицо|ип|гражданин)\b|"
    r"\b[а-яё-]+(?:ович|евич|ичн[аы]|овн[аы]|евн[аы]|оглы|кызы)\b|"
    r"\b[а-яё]\.\s*[а-яё]\.", re.I,
)
PERSON = re.compile(r"\b[А-ЯЁ][а-яё-]{2,}(?:\s+[А-ЯЁ][а-яё-]{2,}){2}\b")


def clean(value: Any, limit: int = 120, *, russian: bool = False) -> str:
    if not isinstance(value, str):
        return ""
    value = " ".join(value.split())
    if (len(value) > limit or PRIVATE_OR_TECH.search(value) or PERSON.search(value)
            or (russian and not re.search(r"[А-Яа-яЁё]", value))
            or any(not ch.isprintable() for ch in value)):
        return ""
    return value


ORG = re.compile(
    r"\b(?:ООО|ПАО|АО|ЗАО|ОАО|НАО|АОЗТ|НКО|ГУП|ФГУП|МУП|АКБ|ПАОКБ|КБ|"
    r"общество с ограниченной ответственностью|акционерное общество|"
    r"банк|[а-яё-]+банк|[а-яё-]+лизинг|государственная корпорация)\b", re.I,
)


def organization(obj: Any) -> str:
    if isinstance(obj, dict):
        kind = str(get(obj, "type", "ownerType", "nameDetal", "personType", default=""))
        if re.search(r"физ|индивидуальн|person\b|individual", kind, re.I):
            return ""
        obj = get(obj, "name", "shortName", "orgName", "companyName")
    name = clean(obj, 180, russian=True)
    if not ORG.search(name) or re.search(r"физическ|предпринимат|[,;]\s*[А-ЯЁ][а-яё]+ ", name):
        return ""
    return name


def organizations(value: Any) -> str:
    values = value if isinstance(value, list) else [value]
    names = dict.fromkeys(name for item in values if (name := organization(item)))
    return ", ".join(names) or "организация не указана"


def vocabulary(groups: dict[str, str]) -> dict[str, str]:
    return {s.casefold(): label for label, codes in groups.items()
            for s in [label, *codes.split("|")] if s}


COUNTRIES = vocabulary({
    "Россия": "ru|rus|russia|russian federation", "Германия": "de|deu|germany",
    "Япония": "jp|jpn|japan", "Китай": "cn|chn|china|people's republic of china",
    "США": "us|usa|united states|united states of america", "Канада": "ca|canada",
    "Южная Корея": "kr|kor|south korea|korea|korea, republic of|republic of korea|корея",
    "Великобритания": "uk|gb|great britain|united kingdom|england", "Франция": "fr|france",
    "Италия": "it|italy", "Испания": "es|spain", "Португалия": "pt|portugal",
    "Польша": "pl|poland", "Швеция": "se|sweden", "Бельгия": "be|belgium",
    "Турция": "tr|turkey|türkiye", "Чехия": "cz|czech republic|czechia",
    "Словакия": "sk|slovakia", "Венгрия": "hu|hungary", "Румыния": "ro|romania",
    "Австрия": "at|austria", "Индия": "in|india", "Мексика": "mx|mexico",
    "Таиланд": "th|thailand", "Казахстан": "kz|kazakhstan", "Беларусь": "by|belarus",
    "Узбекистан": "uz|uzbekistan", "Украина": "ua|ukraine", "Бразилия": "br|brazil",
    "Нидерланды": "nl|netherlands", "ЮАР": "za|south africa", "Финляндия": "fi|finland",
})
BODIES = vocabulary({
    "седан": "sd|sed|sdn|sedan|saloon", "хэтчбек": "hb|hat|htb|hatchback|хетчбек",
    "купе": "cp|cpe|coupe|coupé", "внедорожник": "suv|off-road|off road",
    "кроссовер": "cuv|sav|crossover", "купе-кроссовер": "sac|suv coupe",
    "универсал": "sw|wag|wagon|estate|station wagon|combi",
    "лифтбек": "lb|liftback", "минивэн": "mpv|minivan|минивен",
    "фургон": "van|фургон", "кабриолет": "cab|cabrio|convertible|cabriolet",
    "пикап": "pic|pickup|pick-up", "родстер": "roadster",
})
GEARS = vocabulary({
    "автоматическая": "aut|automatic|auto|at|a/t|акпп|автомат",
    "механическая": "man|manual|mt|m/t|мкпп|механика",
    "вариатор": "cvt|continuously variable", "роботизированная": "amt|robot|dsg|dct|робот",
})
FUELS = vocabulary({
    "бензин": "p|po|gasoline|gasoline engine|petrol|бензиновый",
    "дизель": "d|do|dt|diesel|дизельный", "электрический": "ev|e|electric|electricity|электро",
    "гибрид": "h|hev|phev|hybrid|гибридный", "газ": "g|lpg|cng|gas",
})


def translate(value: Any, table: dict[str, str]) -> str:
    if isinstance(value, dict):
        value = get(value, "ru", "russian", "name", "code")
    if isinstance(value, list):
        parts = dict.fromkeys(translate(v, table) for v in value)
        return " / ".join(p for p in parts if p)
    return table.get(str(value).strip().casefold(), "")


def volume(value: Any) -> str:
    if isinstance(value, dict):
        value = get(value, "l", "liters", "ccm", "cc")
    m = re.fullmatch(r"(\d{1,5}(?:[,.]\d{1,4})?)\s*(?:л|l|см³|см3|ccm|cc)?", str(value).lower())
    if not m:
        return ""
    n = float(m[1].replace(",", "."))
    if n >= 100:
        n /= 1000
    return f"{n:g}".replace(".", ",") + " л" if 0 < n <= 50 else ""


def factory(obj: Any) -> str:
    if flag(get(obj, "found")) is False:
        return NO_DECODE
    data = unwrap(obj, "decode", "reports", "result", "rez", "data")
    variants = []
    for item in data if isinstance(data, list) else [data]:
        car = unwrap(item, "data")
        if not isinstance(car, dict):
            continue
        produced = str(get(car, "produceDate", "productionDate", "year", "releaseYear", default=""))
        year = re.search(r"\b(?:19|20)\d{2}\b", produced)
        model_year = str(get(car, "modelYear", default=""))
        # startYear — начало выпуска поколения, а не год этого экземпляра.
        fields = [
            ("Марка", clean(get(car, "brand", "make", "marka"), 50)),
            ("Модель", clean(get(car, "model"), 70)),
            ("Год выпуска", year[0] if year else ""),
            ("Модельный год", model_year if not year and re.fullmatch(r"(?:19|20)\d{2}", model_year) else ""),
            ("Страна сборки", translate(get(car, "assemblyCountry", "country", "countryOfOrigin"), COUNTRIES)),
            ("Кузов", translate(get(car, "body", "bodyType"), BODIES)),
            ("Объём двигателя", volume(get(car, "engineVolume", "volume", "displacement"))),
            ("Тип двигателя", translate(get(car, "fuelType", "engineType", "fuel"), FUELS)),
            ("Коробка передач", translate(get(car, "gear", "transmission", "gearbox"), GEARS)),
        ]
        description = "\n".join(f"{k} — {v}" for k, v in fields if v)
        if description and description not in variants:
            variants.append(description)
    if not variants:
        if isinstance(data, dict) and data and get(data, "brand", "model", "reports") is None:
            raise BadData
        return NO_DECODE
    if len(variants) == 1:
        return variants[0]
    return "По VIN возможны несколько вариантов\n" + "\n".join(
        f"• Вариант {i}\n{v}" for i, v in enumerate(variants, 1)
    )


def epts(obj: Any) -> str:
    if flag(get(obj, "found")) is False:
        return "ℹ️ Электронный ПТС не найден."
    item = unwrap(obj, "rez", "result", "data")
    if item == [] or flag(get(item, "found")) is False:
        return "ℹ️ Электронный ПТС не найден."
    if isinstance(item, list):
        item = item[0]
    state = translate(get(item, "statuspts", "ptsStatus", "status"), vocabulary({
        "действующий": "active|valid|действует", "аннулированный": "cancelled|canceled|аннулирован",
        "погашенный": "погашен", "незавершённый": "незавершенный|incomplete",
        "утилизированный": "утилизирован",
    }))
    fee = get(item, "displosal_fee", "disposalFee", "utilizationFee", "recyclingFee")
    fee_text = str(fee).casefold()
    if flag(fee) is False or re.search(r"не\s*(?:уплачен|оплачен)|unpaid|not paid", fee_text):
        paid = "нет отметки об уплате"
    elif flag(fee) is True or re.search(r"уплачен|оплачен|\bpaid\b", fee_text):
        paid = "уплачен"
    elif "освобожд" in fee_text or "не требуется" in fee_text:
        paid = "уплата не требуется"
    else:
        paid = NO_DATA

    def restrictions(*names: str) -> str:
        value = get(item, *names)
        if value is None:
            return NO_DATA
        if isinstance(value, list):
            return "есть" if value else "отсутствуют"
        if flag(value) is not None:
            return "есть" if flag(value) else "отсутствуют"
        s = str(value).casefold()
        if re.search(r"отсутств|не установ|не обнаруж|не выяв|^none$", s):
            return "отсутствуют"
        if re.search(r"установлен|запрет|ограничен|заложен|имеютс|имеетс", s):
            return "есть"
        return NO_DATA

    customs = restrictions("custenc", "customsRestrictions", "customsEncumbrances", "vipusk")
    liens = restrictions("restrictions", "encumbrances", "burdens")
    if not state and paid == customs == liens == NO_DATA:
        raise BadData
    return (f"Статус ЭПТС — {state or NO_DATA}\nУтилизационный сбор — {paid}\n"
            f"Таможенные ограничения — {customs}\nОбременения — {liens}")


def operation(value: Any) -> str:
    # Только категории действий, без возможных свободных примечаний инспектора.
    s = str(value).casefold()
    for pattern, label in (
        (r"смен[аы] (?:владельца|собственника)|изменение собственника|переход права", "смена собственника"),
        (r"прекращен|прекращён", "прекращение регистрации"),
        (r"снятие|снят с", "снятие с учёта"),
        (r"восстановлен|возобновлен", "возобновление регистрации"),
        (r"перерегистрац", "перерегистрация"),
        (r"замена.*знак", "замена госномера"),
        (r"замена.*документ", "замена документов"),
        (r"изменен|корректиров", "изменение регистрационных данных"),
        (r"первичн|постановк|регистрация", "постановка на учёт"),
    ):
        if re.search(pattern, s):
            return label
    return ""


def history(obj: Any) -> str:
    block = unwrap(obj, "result", "requestResult", "ownershipPeriods", "rez")
    rows = records(block, ("periods", "period", "owners"),
                   ("startDate", "ownerType", "dateStart", "from", "personType", "simplePersonType"))
    if not rows:
        return "ℹ️ Сведения о регистрациях отсутствуют."
    n = str(get(block, "ownersCount", "ownerCount", "countOwners", default=""))
    owner_total = n if re.fullmatch(r"[1-9]\d{0,4}", n) else f"{len(rows)} по числу периодов, возможны повторы"
    lines = [f"Собственников — {owner_total}"]
    for row in rows:
        kind = str(get(row, "ownerType", "personType", "simplePersonType", default="")).casefold()
        if kind.startswith(("физ", "natural", "private")) or kind in {"фл", "individual", "person"}:
            who = "физлицо"
        elif kind.startswith(("юр", "legal", "company")) or kind in {"юл", "organization"}:
            who = "юрлицо"
        else:
            who = "тип собственника неизвестен"
        start = date_text(get(row, "startDate", "dateStart", "from"))
        end = get(row, "endDate", "dateEnd", "to")
        until = date_text(end) if end else "по настоящее время"
        reason = operation(get(row, "operationReason", "reason", "operationName",
                               "operation", "lastOperation", "operationType", "regAction"))
        lines.append(f"• {who} · {start} — {until}" + (f" · {reason}" if reason else ""))
    return "\n".join(lines)


def accidents(obj: Any) -> str:
    rows = records(obj, ("dtpData", "accident", "accidents", "dtp", "requestResult"),
                   ("type", "accidentType", "accidentDate", "region", "date", "accidentDateTime"))
    if not rows:
        return "✅ Зарегистрированных ДТП не найдено"
    lines = []
    for row in rows:
        when = date_text(get(row, "date", "accidentDate", "accidentDateTime", "dateString"))
        event = clean(get(row, "type", "accidentType", "kind"), russian=True)
        region = clean(get(row, "region", "regionName", "accidentPlace"), russian=True)
        if not re.search(r"наезд|столкнов|съезд|опрокид|падение|опрокин|иное|прочее|иной вид", event, re.I):
            event = "вид ДТП не указан"
        if not re.search(r"обл\.?|край|округ|республ|москва|петербург|севастополь|^г\.|ао\b", region, re.I):
            region = "регион не указан"
        lines.append(f"• {when} · {event} · {region}")
    return "\n".join(lines)


def odometer_source(value: Any) -> str:
    name = clean(value, 80, russian=True)
    if re.search(r"осмотр|еаисто|дилер|объявлен|продаж|сервис|страхов|диагност|"
                 r"авто\.?ру|авито|дром|гибдд|аукцион|ремонт|\bто\b|обслуживан", name, re.I):
        return name
    return {"dealer": "дилер", "service": "сервис", "inspection": "техосмотр",
            "eaisto": "техосмотр", "avito": "Авито", "auto.ru": "Авто.ру",
            "drom": "Дром"}.get(str(value).casefold(), "источник не указан")


def mileage(obj: Any) -> str:
    rows = records(obj, ("mileages", "history"), ("probeg", "mileage", "odometer"))
    if not rows:
        return "ℹ️ Записей о пробеге нет."
    entries = []
    for row in rows:
        raw_date = get(row, "dateString")
        dt = moment(raw_date) or moment(get(row, "date", "datesecond"))
        when = dt.strftime("%d.%m.%Y") if dt else "дата не указана"
        if dt and isinstance(raw_date, str) and re.fullmatch(
            r"\d{2}\.\d{2}\.\d{4}|\d{4}-\d{2}-\d{2}", raw_date[:10]
        ) and moment(raw_date):
            when = raw_date[:10]
        km = distance(get(row, "probeg", "mileage", "odometer"))
        source = odometer_source(get(row, "sourceName", "source"))
        entries.append((dt, km, source, when))
    entries.sort(key=lambda entry: entry[0] or datetime.max)
    lines = []
    previous = None
    rollback = False
    for dt, km, source, when in entries:
        if dt is not None and km is not None:
            if previous and dt > previous[0] and km < previous[1]:
                rollback = True
            previous = (dt, km)
        reading = f"{km:,} км" if km is not None else "пробег не указан"
        lines.append(f"• {when} — {reading} ({source})")
    if rollback:
        lines.append("🚨 ВНИМАНИЕ: Обнаружена скрутка пробега!")
        lines.append("Позднее показание меньше предыдущего. Сверь записи с документами на случай ошибки.")
    return "\n".join(lines)


def inspections(obj: Any) -> str:
    rows = records(obj, ("eaisto", "cards", "diagnosticCards"),
                   ("date", "dateString", "inspectionDate", "dateStart", "issueDate", "cardNumber",
                    "dcNumber", "diagnosticCardNumber", "number", "num", "probeg", "mileage"))
    if not rows:
        return "ℹ️ Сведения о диагностических картах отсутствуют"
    lines = []
    for row in rows:
        when = date_text(get(row, "date", "dateString", "inspectionDate", "dateStart", "issueDate"))
        card = str(get(row, "cardNumber", "diagnosticCardNumber", "dcNumber", "num", "number", default=""))
        label = f"карта № {card}" if re.fullmatch(r"[0-9XХ*№ /-]{3,36}", card) else "номер карты не указан"
        km = distance(get(row, "probeg", "odometer", "mileage", "odometerValue", "run"))
        reading = f"{km:,} км" if km is not None else "пробег не указан"
        lines.append(f"• {when} · {label} · {reading}")
    return "\n".join(lines)


def pledges(obj: Any) -> str:
    rows = records(obj, ("pledges", "notary"), ("regDate", "regDateUnix", "registrationDate", "pledgees"))
    if not rows:
        return "✅ В реестре залогов не числится"
    lines = ["⚠️ Находится в залоге!"]
    for row in rows:
        when = date_text(get(row, "regDate", "regDateUnix", "registrationDate"))
        lenders = organizations(get(row, "pledgees"))
        lines.append(f"• Регистрация — {when}\n  Залогодержатель — {lenders}")
    return "\n".join(lines)


def leasing(obj: Any) -> str:
    rows = records(obj, ("leasing", "contracts"), ("dateStart", "startDate", "lessor", "dateEnd",
                   "dateFrom", "dateTo", "contractDate", "lessorName", "leasingCompany", "endDate"))
    if not rows:
        return "✅ В реестре лизинга не числится"
    lines = []
    for row in rows:
        start = date_text(get(row, "dateStart", "startDate", "contractDate", "dateFrom"))
        end = date_text(get(row, "dateEnd", "endDate", "dateTo", "expirationDate"))
        keys = ("lessor", "lessorName", "leasingCompany", "lizingodatel", "leasingGiver")
        info = get(row, "info")
        lessor = get(row, *keys, default=get(info, *keys))
        if not lessor and isinstance(info, str) and re.match(r"^лизингодатель\s*[:—-]", info, re.I):
            lessor = re.split(r"[:—-]", info, maxsplit=1)[-1].strip()
        lines.append(f"• Договор · {start} — {end}\n  Лизингодатель — {organizations(lessor)}")
    return "\n".join(lines)


def recalls(obj: Any) -> str:
    rows = records(obj, ("gost", "campaigns", "recalls"),
                   ("date", "organizator", "organizer", "startDate", "reasons", "reason", "reasonText"))
    if not rows:
        return "✅ Действующих отзывных кампаний не найдено"
    lines = []
    for row in rows:
        when = date_text(get(row, "date", "startDate", "dateStart"))
        company = organizations(get(row, "organizator", "organizer", "company", "manufacturer"))
        why = clean(get(row, "reasons", "reason", "reasonText"), 2400, russian=True)
        why = re.sub(r"^причина отзыва(?: транспортных средств)?\s*:\s*", "", why, flags=re.I)
        lines.append(f"• {when} · {company}\n  Причина — {why or NO_DATA}")
    return "\n".join(lines)


SOURCES = {
    "vindecode": ("🏭 Заводские характеристики", factory),
    "elpts": ("📑 Электронный ПТС", epts),
    "gibddhistory": ("📋 Регистрации в ГИБДД", history),
    "dtp": ("💥 История ДТП", accidents),
    "probeg2": ("⏱ История пробегов", mileage),
    "eaisto": ("🛠 Пройденные ТО", inspections),
    "notary": ("🏦 Реестр залогов", pledges),
    "leasing": ("📄 Реестр лизинга", leasing),
    "gost": ("🔧 Отзывные кампании", recalls),
}


def split_report(text: str) -> list[str]:
    """Сохраняем все записи и учитываем длину эмодзи в UTF-16."""
    pages = []
    current = ""
    for line in text.splitlines(keepends=True):
        if current and len((current + line).encode("utf-16-le")) > 7800:
            pages.append(current.rstrip())
            current = ""
        while len(line.encode("utf-16-le")) > 7800:
            pages.append(line[:1950].rstrip())
            line = line[1950:]
        current += line
    if current.strip():
        pages.append(current.rstrip())
    return [p for p in pages if p]


class ApiPoint:
    def __init__(self, session: aiohttp.ClientSession, token: str):
        self.session = session
        self.headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}

    async def call(self, source: str, vehicle: str) -> Any:
        param = "gosnomer" if source == "number2vin" else "vin"
        body = {"sources": source, param: vehicle}
        if source == "eaisto":
            body["cache"] = False
        async with asyncio.timeout(10):
            async with self.session.post(API_URL, json=body, headers=self.headers,
                                         allow_redirects=False) as response:
                if response.status != 200:
                    raise BadData
                return source_data(await response.read(), source)

    async def resolve(self, plate: str) -> str | None:
        data = unwrap(await self.call("number2vin", plate), "result", "rez", "data")
        if isinstance(data, list):
            data = data[0] if data else {}
        vin = vehicle_id(data if isinstance(data, str) else get(data, "vin"))
        return vin if vin and VIN_RE.fullmatch(vin) else None

    async def section(self, source: str, vin: str) -> str | None:
        try:
            data = await self.call(source, vin)
            return SOURCES[source][1](data)
        except Exception as exc:
            # Один повреждённый ответ не прерывает остальные восемь запросов.
            LOG.warning("Источник %s недоступен (%s)", source, type(exc).__name__)
            return None

    async def report(self, vehicle: str, vin: str) -> list[str] | None:
        results = await asyncio.gather(*(self.section(source, vin) for source in SOURCES))
        if not any(results):
            return None
        title = "🚘 Auto Diagnoz"
        if vehicle != vin:
            title += f" · {vehicle}"
        parts = [f"{title}\nVIN {vin}"]
        for (name, (heading, _)), content in zip(SOURCES.items(), results, strict=True):
            fallback = NO_DECODE if name == "vindecode" else UNAVAILABLE
            parts.append(f"{heading}\n{content or fallback}")
        parts.append(HINT)
        return split_report("\n\n".join(parts))


# Меню остаётся доступным после выдачи отчёта. Ввод VIN не зависит от FSM.
def button(label: str, action: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=label, callback_data=action)


def keyboard(*rows: list[InlineKeyboardButton]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=list(rows))


MENU = keyboard(
    [button("🔍 Проверить авто", "check")],
    [button("👤 Профиль", "profile"), button("ℹ️ О сервисе", "about")],
)
BACK = keyboard([button("◀️ В главное меню", "back_to_menu")])
CANCEL_INPUT = keyboard([button("◀️ Отменить / В меню", "back_to_menu")])
GIFT = keyboard([button("🎁 Забрать 15 ₽", "claim_bonus")])
ASK = "Отправь госномер РФ с регионом, например А123ВС77, или VIN из 17 символов."
MENU_TEXT = "Главное меню\n\n" + ASK


def invoice_keyboard(oid: str, price: str) -> InlineKeyboardMarkup:
    return keyboard(
        [InlineKeyboardButton(text=f"💳 Заплатить {price}", pay=True)],
        [button("❌ Отменить", f"cancel_order:{oid}")],
    )


def about(tariff: Tariff) -> str:
    return (
        "🚘 Auto Diagnoz\n\n"
        "Перед встречей с продавцом сравни заявленный пробег с показаниями по годам. "
        "Посмотри, когда машина меняла владельцев, попадала ли в ДТП и есть ли "
        "записи о залоге или лизинге.\n\n"
        "В одном отчёте — девять разделов, включая данные об ЭПТС, техосмотрах, "
        "заводских характеристиках и отзывных кампаниях.\n\n"
        f"Проверка стоит {tariff.label(tariff.full)}. С приветственным бонусом — "
        f"{tariff.label(tariff.discounted)}. Один кредит даёт одну проверку без доплаты. "
        "Если VIN не найдётся или все источники будут недоступны, начислим кредит. "
        "При частичном ответе покажем доступные сведения и отметим пропуски.\n\n"
        "По вопросам оплаты используй /paysupport.\n\n"
        "Правовая информация\n"
        "Отчёт носит справочный характер. Данные могут обновляться с задержкой. "
        "Отсутствие записи не гарантирует отсутствия события или обременения. "
        "Перед сделкой проверь документы, официальные реестры и состояние автомобиля.\n"
        "Для проверки госномер или VIN передаётся APIPoint. Для учёта заказов и оплат "
        "бот хранит идентификатор Telegram и сведения о заказах. "
        "Используй сервис только при наличии законных оснований для запроса."
    )


async def send(bot: Bot, uid: int, text: str, markup: InlineKeyboardMarkup | None = None) -> bool:
    """Ограниченное число повторов, без записи текста сообщений или токенов в журнал."""
    for attempt in range(3):
        try:
            await bot.send_message(uid, text, reply_markup=markup, request_timeout=20)
            return True
        except TelegramRetryAfter as exc:
            if exc.retry_after > 60:
                break
            delay = exc.retry_after + 1
        except (TelegramNetworkError, TimeoutError):
            delay = 2 ** attempt
        except TelegramAPIError as exc:
            LOG.warning("Telegram отклонил сообщение (%s)", type(exc).__name__)
            return False
        if attempt < 2:
            await asyncio.sleep(delay)
    LOG.warning("Не удалось доставить сообщение.")
    return False


async def notify_admin(bot: Bot, text: str) -> bool:
    return await send(bot, int(ADMIN_ID), "Auto Diagnoz\n" + text)


async def delete_invoice(bot: Bot, uid: int, message_id: int | None) -> None:
    if not message_id:
        return
    try:
        await bot.delete_message(uid, message_id, request_timeout=5)
    except (TelegramAPIError, TimeoutError):
        # В частности, Telegram ограничивает удаление старых сообщений.
        LOG.info("Не удалось удалить закрытый счёт из чата.")
        try:
            await bot.edit_message_reply_markup(chat_id=uid, message_id=message_id,
                                                reply_markup=None, request_timeout=5)
        except (TelegramAPIError, TimeoutError):
            pass


class ReportQueue:
    """Задания лежат в SQLite. Событие только ускоряет пробуждение обработчиков."""
    def __init__(self, store: Store, api: ApiPoint, bot: Bot):
        self.store = store
        self.api = api
        self.bot = bot
        self.wake = asyncio.Event()

    async def fail(self, job: sqlite3.Row, text: str, alert: str = "") -> None:
        if await self.store.finish(job["id"], False):
            if alert:
                await notify_admin(self.bot, f"{alert}\nЗаказ {job['id']}. Начислен 1 кредит.")
            await send(self.bot, job["user_id"], text, MENU)

    async def handle(self, job: sqlite3.Row) -> None:
        oid, uid, vehicle = job["id"], job["user_id"], job["vehicle"]
        if job["pages"]:
            pages = json.loads(job["pages"])
        else:
            await send(self.bot, uid, f"🔎 Проверяю {vehicle}. Отчёт придёт в этот чат.")
            vin = vehicle
            if not VIN_RE.fullmatch(vehicle):
                problem = ""
                try:
                    vin = await self.api.resolve(vehicle)
                except (aiohttp.ClientError, TimeoutError, ValueError, UnicodeError):
                    vin = None
                    problem = "Ошибка при поиске VIN по госномеру."
                if not vin:
                    await self.fail(
                        job, f"Не удалось найти VIN по номеру {vehicle}. Начислен 1 кредит. "
                        "Для бесплатной повторной проверки пришли VIN из 17 символов.", problem,
                    )
                    return
            pages = await self.api.report(vehicle, vin)
            if not pages:
                await self.fail(
                    job, f"По {vehicle} сейчас недоступны все источники. Начислен 1 кредит. "
                    "Повтори проверку позже без доплаты.", "Не ответил ни один из девяти источников.",
                )
                return
            await self.store.save_pages(oid, pages)

        for index in range(job["sent"], len(pages)):
            last = index == len(pages) - 1
            if not await send(self.bot, uid, pages[index], MENU if last else None):
                await self.fail(job, "Не удалось доставить весь отчёт. Возвращён 1 кредит.",
                                "Ошибка доставки отчёта.")
                return
            if not last:
                await self.store.delivered(oid, index + 1)
                await asyncio.sleep(1)
        await self.store.finish(oid, True)

    async def worker(self) -> None:
        while True:
            self.wake.clear()
            try:
                job = await self.store.take_job()
                if job is None:
                    try:
                        await asyncio.wait_for(self.wake.wait(), timeout=15)
                    except TimeoutError:
                        pass
                    continue
                try:
                    await self.handle(job)
                except Exception as exc:
                    LOG.error("Ошибка обработки заказа %s (%s)", job["id"], type(exc).__name__)
                    await self.fail(job, "Проверка прервалась. Начислен 1 кредит, попробуй ещё раз.",
                                    "Не удалось подготовить отчёт.")
            except Exception as exc:
                LOG.error("Ошибка очереди (%s)", type(exc).__name__)
                await asyncio.sleep(3)


class Search(StatesGroup):
    waiting = State()


router = Router()
router.message.filter(F.chat.type == "private")
router.callback_query.filter(F.message.chat.type == "private")


@router.pre_checkout_query()
async def checkout(query: PreCheckoutQuery) -> None:
    await query.answer(ok=True)


@router.message(F.successful_payment)
async def paid(message: Message, bot: Bot, store: Store, queue: ReportQueue) -> None:
    uid = message.chat.id
    pay = message.successful_payment
    outcome = await store.payment(uid, pay)
    if outcome == "queued":
        queue.wake.set()
    elif outcome == "credit":
        await send(bot, uid, "Оплата поступила по уже закрытому счёту. Начислен 1 кредит. "
                   "Пришли госномер или VIN для проверки без доплаты.", MENU)
    elif outcome == "review":
        await notify_admin(bot, f"Нужна сверка платежа. Пользователь {uid}, сообщение "
                           f"{message.message_id}, сумма в минимальных единицах "
                           f"{pay.total_amount} {pay.currency}. См. таблицу payments.")
        await send(bot, uid, "Оплата получена, но её нужно сверить с заказом. "
                   "Повторно платить не нужно. Для связи используй /paysupport.", MENU)


@router.message(CommandStart())
async def start(message: Message, state: FSMContext, store: Store) -> None:
    await state.clear()
    user = await store.profile(message.chat.id)
    if not user["bonus_claimed"]:
        await message.answer("Привет! Это Auto Diagnoz. Забери 15 ₽ на первую проверку авто.",
                             reply_markup=GIFT)
    else:
        await message.answer(MENU_TEXT, reply_markup=MENU)


@router.message(Command("menu", "cancel"))
async def menu(message: Message, state: FSMContext) -> None:
    await state.clear()
    await message.answer(MENU_TEXT, reply_markup=MENU)


@router.message(Command("paysupport"))
async def support(message: Message) -> None:
    await message.answer(
        "Если нужна помощь с оплатой, нажми кнопку. Администратор получит твой "
        "идентификатор Telegram и сможет проверить платежи. Не отправляй данные карты.",
        reply_markup=keyboard([button("Связаться с поддержкой", "payment_help")],
                              [button("◀️ В главное меню", "back_to_menu")]),
    )


@router.callback_query(F.data == "payment_help")
async def payment_help(query: CallbackQuery, bot: Bot) -> None:
    await query.answer()
    uid = query.from_user.id
    delivered = await notify_admin(bot, f"Запрос по оплате от пользователя {uid}. "
                                   "Проверьте последние платежи и свяжитесь с пользователем.")
    text = "Запрос передан администратору." if delivered else "Не удалось передать запрос. Попробуй позже."
    await send(bot, uid, text, MENU)


@router.callback_query(F.data == "claim_bonus")
async def claim_bonus(query: CallbackQuery, bot: Bot, state: FSMContext, store: Store) -> None:
    await query.answer()
    await state.clear()
    uid = query.from_user.id
    gained = await store.claim(uid)
    text = "🎁 На бонусном балансе 15 ₽." if gained else "Приветственный бонус уже получен."
    await send(bot, uid, f"{text}\n\n{ASK}", MENU)


@router.callback_query(F.data == "back_to_menu")
async def go_back(query: CallbackQuery, bot: Bot, state: FSMContext) -> None:
    await query.answer()
    await state.clear()
    await send(bot, query.from_user.id, MENU_TEXT, MENU)


@router.callback_query(F.data == "check")
async def check(query: CallbackQuery, bot: Bot, state: FSMContext) -> None:
    await query.answer()
    await state.set_state(Search.waiting)
    await send(bot, query.from_user.id, ASK, CANCEL_INPUT)


@router.callback_query(F.data == "profile")
async def profile(query: CallbackQuery, bot: Bot, state: FSMContext, store: Store) -> None:
    await query.answer()
    await state.clear()
    uid = query.from_user.id
    user = await store.profile(uid)
    price = store.tariff.label(store.tariff.amount(user["bonus"]))
    if user["credits"]:
        price = "без доплаты за 1 кредит"
    text = (f"👤 Профиль\n\nID {uid}\nБонусный баланс — {user['bonus']} ₽\n"
            f"Кредиты — {user['credits']}\nВыполненные отчёты — {user['reports']}\n"
            f"Следующая проверка — {price}")
    await send(bot, uid, text, BACK)


@router.callback_query(F.data == "about")
async def info(query: CallbackQuery, bot: Bot, state: FSMContext, store: Store) -> None:
    await query.answer()
    await state.clear()
    await send(bot, query.from_user.id, about(store.tariff), BACK)


@router.callback_query(F.data.startswith("cancel_order:"))
async def cancel_order(query: CallbackQuery, bot: Bot, state: FSMContext, store: Store) -> None:
    await query.answer()
    uid = query.from_user.id
    oid = query.data.partition(":")[2]
    if query.message.chat.id != uid or not await store.cancel(uid, oid):
        await send(bot, uid, "Этот счёт уже закрыт.", MENU)
        return
    await state.clear()
    await delete_invoice(bot, uid, query.message.message_id)
    await send(bot, uid, "❌ Оплата отменена. Отправь другой госномер или VIN", MENU)


@router.message(F.text)
async def search(message: Message, bot: Bot, state: FSMContext, store: Store, queue: ReportQueue) -> None:
    uid = message.chat.id
    vehicle = vehicle_id(message.text)
    if not vehicle:
        await send(bot, uid, "Не удалось распознать номер. " + ASK, CANCEL_INPUT)
        return
    await state.clear()
    order, old_invoice = await store.create(uid, message.message_id, vehicle)
    if order is None:
        return
    if order["state"] == "queued":
        queue.wake.set()
    await delete_invoice(bot, uid, old_invoice)
    if order["state"] == "queued":
        return
    oid = order["id"]
    label = store.tariff.label(order["amount"])
    discount = " Приветственный бонус учтён." if order["discount"] else ""
    try:
        invoice = await bot.send_invoice(
            chat_id=uid,
            title="Auto Diagnoz · Проверка авто",
            description=f"Отчёт по {vehicle} из девяти источников.{discount}",
            payload=oid,
            start_parameter=f"order-{oid}",
            provider_token=PROVIDER_TOKEN if order["currency"] == "RUB" else "",
            currency=order["currency"],
            prices=[LabeledPrice(label="Проверка автомобиля", amount=order["amount"])],
            reply_markup=invoice_keyboard(oid, label),
            request_timeout=20,
        )
    except (TelegramAPIError, TimeoutError) as exc:
        LOG.warning("Не удалось выставить счёт (%s)", type(exc).__name__)
        if await store.cancel(uid, oid):
            await send(bot, uid, "Не удалось выставить счёт. Попробуй отправить номер ещё раз.", MENU)
            await notify_admin(bot, f"Не удалось выставить счёт по заказу {oid}. Проверьте настройки оплаты.")
        return
    # За время send_invoice пользователь мог прислать ещё один госномер.
    if not await store.attach_invoice(oid, invoice.message_id):
        await delete_invoice(bot, uid, invoice.message_id)


@router.errors()
async def unexpected(event: ErrorEvent, bot: Bot) -> bool:
    update = event.update
    LOG.error("Ошибка Telegram-обновления %s (%s)", update.update_id, type(event.exception).__name__)
    msg = update.message
    if msg and msg.successful_payment:
        await notify_admin(bot, f"Ошибка сохранения платежа. Проверьте пользователя {msg.chat.id}, "
                           f"сообщение {msg.message_id}.")
        await send(bot, msg.chat.id, "Не повторяй оплату. Нужна проверка платежа через /paysupport.", MENU)
    elif msg and msg.chat.type == "private":
        await send(bot, msg.chat.id, "Не удалось обработать запрос. Попробуй ещё раз.", MENU)
    return True


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    tariff = configuration()
    store = Store(database_path(), tariff)
    store.initialize()
    LOG.info("SQLite: %s", os.path.abspath(store.path))
    dp = Dispatcher()
    dp.include_router(router)
    timeout = aiohttp.ClientTimeout(total=10)
    async with Bot(token=BOT_TOKEN) as bot, aiohttp.ClientSession(timeout=timeout) as session:
        queue = ReportQueue(store, ApiPoint(session, APIPOINT_TOKEN), bot)
        await bot.delete_webhook(drop_pending_updates=False)
        workers = [asyncio.create_task(queue.worker()) for _ in range(4)]
        try:
            await dp.start_polling(bot, store=store, queue=queue, close_bot_session=False,
                                   allowed_updates=dp.resolve_used_update_types())
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())

