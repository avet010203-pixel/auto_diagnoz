import asyncio
import html
import json
import logging
import os
import re
import sqlite3
import uuid

from datetime import datetime, timezone
from typing import Any, Optional

import aiohttp
from dotenv import load_dotenv

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
)

# ============================================================
# 1. CONFIGURATION
# ============================================================

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
PROVIDER_TOKEN = os.getenv("PROVIDER_TOKEN")
APIPOINT_TOKEN = os.getenv("APIPOINT_TOKEN")
ADMIN_ID = os.getenv("ADMIN_ID")

BASE_PRICE = 79
WELCOME_BONUS = 15
DISCOUNTED_PRICE = BASE_PRICE - WELCOME_BONUS

DATABASE = "bot_data.db"

APIPOINT_URL = "https://apipoint.ru/api/call"

REQUEST_TIMEOUT = 35
API_RETRIES = 2
REPORT_CHUNK_SIZE = 4000

if not BOT_TOKEN:
    raise RuntimeError("Не задан BOT_TOKEN в .env")

if not PROVIDER_TOKEN:
    raise RuntimeError("Не задан PROVIDER_TOKEN в .env")

if not APIPOINT_TOKEN:
    raise RuntimeError("Не задан APIPOINT_TOKEN в .env")

if not ADMIN_ID or not ADMIN_ID.isdigit():
    raise RuntimeError("ADMIN_ID должен быть числовым Telegram ID")

ADMIN_ID = int(ADMIN_ID)

# ============================================================
# 2. TEXT CONSTANTS
# ============================================================

WELCOME_TEXT = (
    "🚗 <b>Добро пожаловать в Auto Diagnoz!</b>\n\n"
    "Покупаешь автомобиль с пробегом? Давай сначала "
    "проверим его историю.\n\n"
    "Узнай:\n"
    "• Было ли авто в ДТП.\n"
    "• Как менялся пробег.\n"
    "• Работало ли оно в такси.\n"
    "• Есть ли залоги и ограничения.\n\n"
    "Проверка занимает около 10 секунд. "
    "Стоимость — в 4 раза ниже многих аналогичных сервисов.\n\n"
    "Забери приветственные 15 ₽ на первую проверку!"
)

BONUS_BUTTON_TEXT = "🎁 Забрать 15 ₽"

BONUS_RECEIVED_TEXT = (
    "🎉 <b>15 ₽ начислены!</b>\n\n"
    "Бонус уже на твоём балансе.\n\n"
    "Отправь российский госномер или 17-значный VIN "
    "для проверки автомобиля."
)

MAIN_MENU_TEXT = (
    "🚗 <b>Auto Diagnoz</b>\n\n"
    "Проверим историю автомобиля перед покупкой.\n\n"
    "Отправь российский госномер или 17-значный VIN "
    "либо выбери нужный раздел."
)

ENTER_CAR_TEXT = (
    "🔍 <b>Проверка автомобиля</b>\n\n"
    "Отправь российский госномер или 17-значный VIN.\n\n"
    "Пример госномера: <code>А123ВС777</code>\n"
    "Пример VIN: <code>XTA210990Y1234567</code>"
)

INVALID_NUMBER_TEXT = (
    "⚠️ Не удалось распознать номер.\n\n"
    "Отправь корректный российский госномер "
    "или VIN из 17 символов.\n\n"
    "VIN не должен содержать буквы I, O и Q."
)

PROFILE_TEXT = (
    "👤 <b>Твой профиль Auto Diagnoz</b>\n\n"
    "🆔 ID: <code>{user_id}</code>\n"
    "💰 Бонусный баланс: <b>{balance} ₽</b>\n"
    "🎟 Оплаченных проверок: <b>{credits}</b>\n"
    "📊 Выполненных отчётов: <b>{reports}</b>\n\n"
    "💳 Стоимость следующего отчёта: <b>{price} ₽</b>"
)

ABOUT_TEXT = (
    "🚗 <b>Auto Diagnoz — проверка автомобиля "
    "перед покупкой</b>\n\n"
    "Покупка автомобиля с пробегом — серьёзное решение. "
    "За красивыми фотографиями и уверенными словами "
    "продавца иногда скрывается совсем другая история.\n\n"
    "Auto Diagnoz помогает посмотреть на автомобиль "
    "через доступные информационные источники.\n\n"
    "🔎 <b>Что можно узнать?</b>\n\n"
    "• Историю регистраций ГИБДД.\n"
    "• Сведения о зарегистрированных ДТП.\n"
    "• Историю зафиксированных показаний пробега.\n"
    "• Информацию о залогах.\n"
    "• Данные о лизинге.\n"
    "• Доступные сведения о штрафах.\n"
    "• Фотографии автомобиля из доступных источников.\n\n"
    "⚡ <b>Быстро</b>\n"
    "Отправь госномер или VIN. Бот обратится к "
    "подключённым источникам. Время ответа зависит "
    "от их доступности.\n\n"
    "💰 <b>Без подписок</b>\n"
    "Оплата производится за отдельную проверку. "
    "Нет обязательных ежемесячных платежей.\n\n"
    "🛡 <b>Дополнительная информация</b>\n"
    "Несколько категорий сведений помогают заметить "
    "обстоятельства, которые стоит дополнительно "
    "обсудить с продавцом и проверить документально.\n\n"
    "━━━━━━━━━━━━━━━━━━\n"
    "<b>Правовая информация</b>\n\n"
    "Сервис имеет информационно-справочный характер. "
    "Отчёт не является гарантией юридической чистоты "
    "автомобиля.\n\n"
    "Отражаются события, официально зафиксированные "
    "и доступные в подключённых источниках. Скрытые "
    "гаражные ремонты, неофициальные изменения пробега "
    "и другие незарегистрированные события могут "
    "отсутствовать.\n\n"
    "Сервис не запрашивает у поставщиков отчётов "
    "персональные данные владельцев автомобилей. "
    "Данные пользователей обрабатываются в соответствии "
    "с опубликованной политикой конфиденциальности "
    "и применимыми требованиями законодательства."
)

PAYMENT_SUCCESS_TEXT = (
    "✅ <b>Оплата получена!</b>\n\n"
    "Начинаем проверку автомобиля."
)

PAYMENT_ERROR_TEXT = (
    "⚠️ Не удалось подготовить оплату. "
    "Попробуй ещё раз немного позже."
)

PAYMENT_PENDING_TEXT = (
    "⏳ У тебя уже есть неоплаченный счёт.\n\n"
    "Заверши текущую оплату или дождись её отмены, "
    "прежде чем создавать новый заказ."
)

VIN_NOT_FOUND_TEXT = (
    "⚠️ Не удалось определить VIN по госномеру.\n\n"
    "Отправь 17-значный VIN этого автомобиля. "
    "Повторная проверка будет бесплатной."
)

REPORT_START_TEXT = (
    "🔎 <b>Проверяем автомобиль...</b>\n\n"
    "Обращаемся к доступным информационным источникам. "
    "Пожалуйста, подожди."
)

REPORT_ERROR_TEXT = (
    "⚠️ Сейчас не удалось получить данные "
    "из источников проверки.\n\n"
    "Твой кредит возвращён на баланс. "
    "Попробуй повторить проверку позднее."
)

CREDIT_RETURN_TEXT = (
    "🎟 Проверка не завершилась. "
    "Кредит возвращён на баланс."
)

SOURCE_NAMES = {
    "gibddhistory": "Регистрации ГИБДД",
    "dtp": "История ДТП",
    "probeg2": "История пробега",
    "notary": "Реестр залогов",
    "fedresurs": "Лизинг",
    "gosuslugifineinfo": "Штрафы",
    "nomerogram": "Фотографии автомобиля",
}

# ============================================================
# 3. LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("auto_diagnoz")

# ============================================================
# 4. DATABASE
# ============================================================


def get_connection():
    connection = sqlite3.connect(
        DATABASE,
        timeout=30,
    )
    connection.row_factory = sqlite3.Row
    return connection


def init_database():

    with get_connection() as db:

        db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                bonus_claimed INTEGER NOT NULL DEFAULT 0,
                bonus_balance INTEGER NOT NULL DEFAULT 0,
                credits INTEGER NOT NULL DEFAULT 0,
                reports_count INTEGER NOT NULL DEFAULT 0
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                car_number TEXT NOT NULL,
                amount INTEGER NOT NULL,
                discount_used INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TEXT NOT NULL,
                telegram_charge_id TEXT,
                provider_charge_id TEXT,
                FOREIGN KEY(user_id) REFERENCES users(user_id)
            )
        """)

        db.execute("""
            CREATE INDEX IF NOT EXISTS idx_orders_user
            ON orders(user_id)
        """)

        db.commit()


def get_user(user_id: int):

    with get_connection() as db:

        db.execute(
            "INSERT OR IGNORE INTO users (user_id) VALUES (?)",
            (user_id,),
        )

        db.commit()

        return db.execute(
            "SELECT * FROM users WHERE user_id = ?",
            (user_id,),
        ).fetchone()


def claim_bonus(user_id: int) -> bool:

    with get_connection() as db:

        db.execute(
            "INSERT OR IGNORE INTO users (user_id) VALUES (?)",
            (user_id,),
        )

        cursor = db.execute("""
            UPDATE users
            SET bonus_claimed = 1,
                bonus_balance = bonus_balance + ?
            WHERE user_id = ?
              AND bonus_claimed = 0
        """, (
            WELCOME_BONUS,
            user_id,
        ))

        db.commit()

        return cursor.rowcount == 1


def add_credit(user_id: int, amount: int = 1):

    with get_connection() as db:

        db.execute("""
            UPDATE users
            SET credits = credits + ?
            WHERE user_id = ?
        """, (
            amount,
            user_id,
        ))

        db.commit()


def consume_credit(user_id: int) -> bool:

    with get_connection() as db:

        cursor = db.execute("""
            UPDATE users
            SET credits = credits - 1
            WHERE user_id = ?
              AND credits > 0
        """, (user_id,))

        db.commit()

        return cursor.rowcount == 1


def increment_reports(user_id: int):

    with get_connection() as db:

        db.execute("""
            UPDATE users
            SET reports_count = reports_count + 1
            WHERE user_id = ?
        """, (user_id,))

        db.commit()


def get_pending_order(user_id: int):

    with get_connection() as db:

        return db.execute("""
            SELECT *
            FROM orders
            WHERE user_id = ?
              AND status = 'pending'
            ORDER BY created_at DESC
            LIMIT 1
        """, (user_id,)).fetchone()


def create_order(
    order_id: str,
    user_id: int,
    car_number: str,
    amount: int,
    discount_used: bool,
) -> bool:

    with get_connection() as db:

        db.execute("BEGIN IMMEDIATE")

        pending = db.execute("""
            SELECT order_id
            FROM orders
            WHERE user_id = ?
              AND status = 'pending'
            LIMIT 1
        """, (user_id,)).fetchone()

        if pending:
            db.rollback()
            return False

        user = db.execute("""
            SELECT bonus_balance
            FROM users
            WHERE user_id = ?
        """, (user_id,)).fetchone()

        if not user:
            db.rollback()
            return False

        if discount_used and user["bonus_balance"] < WELCOME_BONUS:
            db.rollback()
            return False

        db.execute("""
            INSERT INTO orders (
                order_id,
                user_id,
                car_number,
                amount,
                discount_used,
                status,
                created_at
            )
            VALUES (?, ?, ?, ?, ?, 'pending', ?)
        """, (
            order_id,
            user_id,
            car_number,
            amount,
            int(discount_used),
            datetime.now(timezone.utc).isoformat(),
        ))

        db.commit()

        return True


def get_order(order_id: str):

    with get_connection() as db:

        return db.execute(
            "SELECT * FROM orders WHERE order_id = ?",
            (order_id,),
        ).fetchone()


def complete_order(
    order_id: str,
    telegram_charge_id: str,
    provider_charge_id: str,
) -> Optional[dict]:

    """
    Атомарное подтверждение заказа.

    Бонус списывается только после успешной оплаты.
    Повторная обработка одного заказа не списывает
    бонус повторно.
    """

    with get_connection() as db:

        db.execute("BEGIN IMMEDIATE")

        order = db.execute(
            "SELECT * FROM orders WHERE order_id = ?",
            (order_id,),
        ).fetchone()

        if not order or order["status"] != "pending":

            db.rollback()
            return None

        if order["discount_used"]:

            cursor = db.execute("""
                UPDATE users
                SET bonus_balance = bonus_balance - ?
                WHERE user_id = ?
                  AND bonus_balance >= ?
            """, (
                WELCOME_BONUS,
                order["user_id"],
                WELCOME_BONUS,
            ))

            if cursor.rowcount != 1:

                db.rollback()
                return None

        db.execute("""
            UPDATE orders
            SET status = 'paid',
                telegram_charge_id = ?,
                provider_charge_id = ?
            WHERE order_id = ?
              AND status = 'pending'
        """, (
            telegram_charge_id,
            provider_charge_id,
            order_id,
        ))

        db.commit()

        return dict(order)


# ============================================================
# 5. FSM
# ============================================================


class UserStates(StatesGroup):

    waiting_for_car = State()


# ============================================================
# 6. KEYBOARDS
# ============================================================


def bonus_keyboard():

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=BONUS_BUTTON_TEXT,
                    callback_data="claim_bonus",
                )
            ]
        ]
    )


def main_keyboard():

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🔍 Проверить авто",
                    callback_data="check_car",
                )
            ],
            [
                InlineKeyboardButton(
                    text="👤 Профиль",
                    callback_data="profile",
                )
            ],
            [
                InlineKeyboardButton(
                    text="ℹ️ О сервисе",
                    callback_data="about",
                )
            ],
        ]
    )


# ============================================================
# 7. VALIDATION
# ============================================================


CYRILLIC_TO_LATIN = str.maketrans({
    "А": "A",
    "В": "B",
    "Е": "E",
    "К": "K",
    "М": "M",
    "Н": "H",
    "О": "O",
    "Р": "P",
    "С": "C",
    "Т": "T",
    "У": "Y",
    "Х": "X",
})

PLATE_PATTERN = re.compile(
    r"^[ABEKMHOPCTYX]\d{3}[ABEKMHOPCTYX]{2}\d{2,3}$"
)

VIN_PATTERN = re.compile(
    r"^[A-HJ-NPR-Z0-9]{17}$"
)


def normalize_car_number(value: str):

    value = value.strip().upper()

    value = value.translate(CYRILLIC_TO_LATIN)

    value = re.sub(r"[\s\-]", "", value)

    if PLATE_PATTERN.fullmatch(value):

        return "plate", value

    if VIN_PATTERN.fullmatch(value):

        return "vin", value

    return None


# ============================================================
# 8. APIPOINT CLIENT
# ============================================================


class APIPointClient:

    def __init__(self):

        self.headers = {
            "Authorization": f"Bearer {APIPOINT_TOKEN}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

        self.timeout = aiohttp.ClientTimeout(
            total=REQUEST_TIMEOUT
        )

    async def request(
        self,
        session: aiohttp.ClientSession,
        source: str,
        vin: Optional[str] = None,
        gosnomer: Optional[str] = None,
    ):

        payload = {
            "sources": source,
        }

        if vin:
            payload["vin"] = vin

        if gosnomer:
            payload["gosnomer"] = gosnomer

        for attempt in range(API_RETRIES + 1):

            try:

                async with session.post(
                    APIPOINT_URL,
                    headers=self.headers,
                    json=payload,
                    timeout=self.timeout,
                ) as response:

                    if response.status == 200:

                        try:

                            return await response.json(
                                content_type=None
                            )

                        except (
                            ValueError,
                            aiohttp.ContentTypeError,
                        ):

                            raw = await response.text()

                            return {
                                "raw": raw
                            } if raw else None

                    body = await response.text()

                    logger.warning(
                        "APIPoint source=%s status=%s attempt=%s body=%s",
                        source,
                        response.status,
                        attempt + 1,
                        body[:300],
                    )

                    if (
                        response.status < 500
                        and response.status != 429
                    ):
                        return None

            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
            ) as error:

                logger.warning(
                    "APIPoint network error %s: %s",
                    source,
                    error,
                )

            if attempt < API_RETRIES:

                await asyncio.sleep(
                    1.5 * (attempt + 1)
                )

        return None

    async def resolve_vin(
        self,
        session: aiohttp.ClientSession,
        gosnomer: str,
    ):

        result = await self.request(
            session=session,
            source="number2vin",
            gosnomer=gosnomer,
        )

        if not result:
            return None

        return find_vin(result)

    async def get_report(self, vin: str):

        async with aiohttp.ClientSession() as session:

            source_names = list(SOURCE_NAMES.keys())

            results = await asyncio.gather(
                *[
                    self.request(
                        session=session,
                        source=source,
                        vin=vin,
                    )
                    for source in source_names
                ],
                return_exceptions=True,
            )

            report = {}

            for source, result in zip(
                source_names,
                results,
            ):

                if isinstance(result, BaseException):

                    logger.error(
                        "Source %s failed: %s",
                        source,
                        result,
                    )

                    report[source] = None

                else:

                    report[source] = result

            return report


def find_vin(data: Any):

    if isinstance(data, dict):

        for key, value in data.items():

            if str(key).lower() in (
                "vin",
                "vin_code",
                "vehicle_vin",
            ):

                if isinstance(value, str):

                    candidate = value.upper().strip()

                    if VIN_PATTERN.fullmatch(candidate):
                        return candidate

        for value in data.values():

            found = find_vin(value)

            if found:
                return found

    elif isinstance(data, list):

        for item in data:

            found = find_vin(item)

            if found:
                return found

    elif isinstance(data, str):

        candidate = data.upper().strip()

        if VIN_PATTERN.fullmatch(candidate):
            return candidate

    return None


# ============================================================
# 9. REPORT FORMATTING
# ============================================================


def stringify_value(value: Any):

    if value is None:
        return "Нет данных"

    if isinstance(value, bool):
        return "Да" if value else "Нет"

    if isinstance(value, (int, float)):
        return str(value)

    if isinstance(value, str):
        return html.escape(value.strip())

    if isinstance(value, list):

        if not value:
            return "Записи отсутствуют"

        parts = []

        for index, item in enumerate(value, 1):

            parts.append(
                f"<b>{index}.</b> {stringify_value(item)}"
            )

        return "\n".join(parts)

    if isinstance(value, dict):

        parts = []

        for key, item in value.items():

            if item is None or item == "":
                continue

            label = str(key).replace(
                "_",
                " ",
            ).strip().capitalize()

            parts.append(
                f"<b>{html.escape(label)}:</b> "
                f"{stringify_value(item)}"
            )

        return "\n".join(parts) if parts else "Записи отсутствуют"

    return html.escape(str(value))


def format_report(vin: str, report: dict):

    lines = [
        "🚗 <b>AUTO DIAGNOZ — ОТЧЁТ</b>",
        "",
        f"VIN: <code>{html.escape(vin)}</code>",
        "",
        "━━━━━━━━━━━━━━━━━━",
    ]

    successful_sources = 0

    for source, title in SOURCE_NAMES.items():

        data = report.get(source)

        lines.extend([
            "",
            f"📌 <b>{title}</b>",
            "",
        ])

        if data is None:

            lines.append(
                "⚪ Источник временно недоступен."
            )

            continue

        successful_sources += 1

        if isinstance(data, dict):

            if data.get("success") is False:

                lines.append(
                    "Данные не предоставлены источником."
                )

                continue

            content = data.get("data")

            if content is None:
                content = data.get("result")

            if content is None:
                content = data

        else:

            content = data

        formatted = stringify_value(content)

        lines.append(
            formatted if formatted.strip()
            else "Записи отсутствуют."
        )

        lines.append("")
        lines.append("━━━━━━━━━━━━━━━━━━")

    lines.extend([
        "",
        "ℹ️ <i>Отчёт носит информационно-справочный "
        "характер. Отсутствие записи не является гарантией "
        "отсутствия соответствующего события.</i>",
    ])

    return "\n".join(lines), successful_sources


def split_message(text: str, limit: int = REPORT_CHUNK_SIZE):

    chunks = []

    while len(text) > limit:

        split_at = text.rfind(
            "\n",
            0,
            limit,
        )

        if split_at < limit // 2:
            split_at = limit

        chunks.append(text[:split_at])

        text = text[split_at:].lstrip("\n")

    if text:
        chunks.append(text)

    return chunks


# ============================================================
# 10. BOT INITIALIZATION
# ============================================================


bot = Bot(
    token=BOT_TOKEN,
    default=DefaultBotProperties(
        parse_mode=ParseMode.HTML,
    ),
)

dp = Dispatcher(
    storage=MemoryStorage(),
)

router = Router()

dp.include_router(router)

api_client = APIPointClient()


# ============================================================
# 11. ADMIN NOTIFICATION
# ============================================================


async def notify_admin(text: str):

    try:

        await bot.send_message(
            ADMIN_ID,
            text,
            parse_mode=ParseMode.HTML,
        )

    except Exception:

        logger.exception(
            "Failed to notify administrator"
        )


# ============================================================
# 12. REPORT PROCESSING
# ============================================================


async def send_report(
    message: Message,
    car_type: str,
    car_number: str,
):

    await message.answer(
        REPORT_START_TEXT
    )

    try:

        if car_type == "plate":

            async with aiohttp.ClientSession() as session:

                vin = await api_client.resolve_vin(
                    session,
                    car_number,
                )

            if not vin:

                add_credit(
                    message.from_user.id,
                    1,
                )

                await message.answer(
                    VIN_NOT_FOUND_TEXT,
                    reply_markup=main_keyboard(),
                )

                return

        else:

            vin = car_number

        report = await api_client.get_report(vin)

        successful_sources = sum(
            1
            for value in report.values()
            if value is not None
        )

        if successful_sources == 0:

            add_credit(
                message.from_user.id,
                1,
            )

            await message.answer(
                REPORT_ERROR_TEXT,
                reply_markup=main_keyboard(),
            )

            await notify_admin(
                "🚨 <b>Ошибка формирования отчёта</b>\n\n"
                f"User ID: <code>{message.from_user.id}</code>\n"
                f"VIN: <code>{html.escape(vin)}</code>\n"
                "Все семь источников недоступны."
            )

            return

        report_text, _ = format_report(
            vin,
            report,
        )

        for chunk in split_message(report_text):

            await message.answer(
                chunk,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )

        increment_reports(
            message.from_user.id
        )

        await message.answer(
            "✅ Проверка завершена.\n\n"
            "Для следующей проверки отправь другой "
            "госномер или VIN.",
            reply_markup=main_keyboard(),
        )

    except Exception as error:

        logger.exception(
            "Report processing error: %s",
            error,
        )

        add_credit(
            message.from_user.id,
            1,
        )

        await message.answer(
            REPORT_ERROR_TEXT,
            reply_markup=main_keyboard(),
        )

        await notify_admin(
            "🚨 <b>Ошибка обработки отчёта</b>\n\n"
            f"User ID: <code>{message.from_user.id}</code>\n"
            f"Номер: <code>{html.escape(car_number)}</code>\n"
            f"Ошибка: <code>{html.escape(str(error)[:1000])}</code>"
        )


# ============================================================
# 13. PAYMENT INVOICE
# ============================================================


async def create_invoice(
    message: Message,
    car_type: str,
    car_number: str,
):

    user_id = message.from_user.id

    user = get_user(user_id)

    discount_used = (
        user["bonus_balance"] >= WELCOME_BONUS
    )

    amount = (
        DISCOUNTED_PRICE
        if discount_used
        else BASE_PRICE
    )

    order_id = str(uuid.uuid4())

    try:

        created = create_order(
            order_id=order_id,
            user_id=user_id,
            car_number=car_number,
            amount=amount,
            discount_used=discount_used,
        )

        if not created:

            await message.answer(
                PAYMENT_PENDING_TEXT,
                reply_markup=main_keyboard(),
            )

            return

        description = (
            f"Проверка истории автомобиля {car_number}"
        )

        # provider_data намеренно отсутствует.
        # Email у покупателя не запрашивается.

        await message.answer_invoice(
            title="Проверка автомобиля",
            description=description,
            payload=order_id,
            provider_token=PROVIDER_TOKEN,
            currency="RUB",
            prices=[
                LabeledPrice(
                    label="Проверка автомобиля",
                    amount=amount * 100,
                )
            ],
            start_parameter=f"auto_{order_id[:20]}",
        )

    except Exception as error:

        logger.exception(
            "Invoice creation error: %s",
            error,
        )

        await message.answer(
            PAYMENT_ERROR_TEXT,
            reply_markup=main_keyboard(),
        )


# ============================================================
# 14. START
# ============================================================


@router.message(CommandStart())
async def start_handler(
    message: Message,
    state: FSMContext,
):

    await state.clear()

    user = get_user(
        message.from_user.id
    )

    if user["bonus_claimed"] == 0:

        await message.answer(
            WELCOME_TEXT,
            reply_markup=bonus_keyboard(),
        )

        return

    await message.answer(
        MAIN_MENU_TEXT,
        reply_markup=main_keyboard(),
    )


# ============================================================
# 15. BONUS
# ============================================================


@router.callback_query(F.data == "claim_bonus")
async def claim_bonus_handler(
    callback: CallbackQuery,
):

    claimed = claim_bonus(
        callback.from_user.id
    )

    if claimed:

        text = BONUS_RECEIVED_TEXT

    else:

        text = (
            "🎁 Приветственный бонус уже был получен "
            "ранее.\n\n"
            "Можешь продолжить пользоваться Auto Diagnoz."
        )

    try:

        await callback.message.edit_text(
            text,
            reply_markup=main_keyboard(),
        )

    except TelegramBadRequest:

        await callback.message.answer(
            text,
            reply_markup=main_keyboard(),
        )

    await callback.answer()


# ============================================================
# 16. MAIN MENU
# ============================================================


@router.callback_query(F.data == "check_car")
async def check_car_handler(
    callback: CallbackQuery,
    state: FSMContext,
):

    await state.set_state(
        UserStates.waiting_for_car
    )

    await callback.message.answer(
        ENTER_CAR_TEXT
    )

    await callback.answer()


@router.callback_query(F.data == "profile")
async def profile_handler(
    callback: CallbackQuery,
):

    user = get_user(
        callback.from_user.id
    )

    price = (
        DISCOUNTED_PRICE
        if user["bonus_balance"] >= WELCOME_BONUS
        else BASE_PRICE
    )

    text = PROFILE_TEXT.format(
        user_id=user["user_id"],
        balance=user["bonus_balance"],
        credits=user["credits"],
        reports=user["reports_count"],
        price=price,
    )

    await callback.message.answer(
        text,
        reply_markup=main_keyboard(),
    )

    await callback.answer()


@router.callback_query(F.data == "about")
async def about_handler(
    callback: CallbackQuery,
):

    await callback.message.answer(
        ABOUT_TEXT,
        reply_markup=main_keyboard(),
    )

    await callback.answer()


# ============================================================
# 17. CAR NUMBER INPUT
# ============================================================


async def process_car_number(
    message: Message,
    car_number_text: str,
):

    normalized = normalize_car_number(
        car_number_text
    )

    if not normalized:

        await message.answer(
            INVALID_NUMBER_TEXT
        )

        return

    car_type, car_number = normalized

    user_id = message.from_user.id

    # Оплаченный кредит используется первым.
    if consume_credit(user_id):

        await send_report(
            message,
            car_type,
            car_number,
        )

        return

    # Если кредитов нет, выставляем счёт.
    await create_invoice(
        message,
        car_type,
        car_number,
    )


@router.message(
    UserStates.waiting_for_car,
    F.text,
)
async def car_input_handler(
    message: Message,
    state: FSMContext,
):

    await state.clear()

    await process_car_number(
        message,
        message.text,
    )


# ============================================================
# 18. DIRECT INPUT FROM MAIN MENU
# ============================================================


@router.message(F.text)
async def general_text_handler(
    message: Message,
    state: FSMContext,
):

    current_state = await state.get_state()

    if current_state is not None:
        return

    await process_car_number(
        message,
        message.text,
    )


# ============================================================
# 19. PRE-CHECKOUT
# ============================================================


@router.pre_checkout_query()
async def pre_checkout_handler(
    query: PreCheckoutQuery,
):

    order = get_order(
        query.invoice_payload
    )

    if not order:

        await query.answer(
            ok=False,
            error_message="Заказ не найден.",
        )

        return

    if order["status"] != "pending":

        await query.answer(
            ok=False,
            error_message="Этот заказ уже обработан.",
        )

        return

    if order["user_id"] != query.from_user.id:

        await query.answer(
            ok=False,
            error_message="Заказ принадлежит другому пользователю.",
        )

        return

    if query.currency != "RUB":

        await query.answer(
            ok=False,
            error_message="Неверная валюта платежа.",
        )

        return

    if query.total_amount != order["amount"] * 100:

        await query.answer(
            ok=False,
            error_message="Сумма платежа не совпадает с заказом.",
        )

        return

    await query.answer(
        ok=True
    )


# ============================================================
# 20. SUCCESSFUL PAYMENT
# ============================================================


@router.message(F.successful_payment)
async def successful_payment_handler(
    message: Message,
    state: FSMContext,
):

    payment = message.successful_payment

    order_id = payment.invoice_payload

    order = get_order(order_id)

    if not order:

        logger.error(
            "Payment for unknown order: %s",
            order_id,
        )

        await message.answer(
            "Оплата получена, но заказ не найден. "
            "Обратись к администратору."
        )

        await notify_admin(
            "🚨 <b>Неизвестный платёж</b>\n\n"
            f"User ID: <code>{message.from_user.id}</code>\n"
            f"Payload: <code>{html.escape(order_id)}</code>"
        )

        return

    if (
        payment.currency != "RUB"
        or payment.total_amount != order["amount"] * 100
        or order["user_id"] != message.from_user.id
    ):

        logger.error(
            "Payment mismatch: %s",
            order_id,
        )

        await message.answer(
            "Платёж получен, но параметры заказа "
            "не совпали. Обратись к администратору."
        )

        await notify_admin(
            "🚨 <b>Несовпадение параметров платежа</b>\n\n"
            f"Order: <code>{html.escape(order_id)}</code>\n"
            f"User ID: <code>{message.from_user.id}</code>"
        )

        return

    completed = complete_order(
        order_id=order_id,
        telegram_charge_id=payment.telegram_payment_charge_id,
        provider_charge_id=payment.provider_payment_charge_id,
    )

    if not completed:

        logger.warning(
            "Duplicate or invalid payment: %s",
            order_id,
        )

        await message.answer(
            "Платёж уже обрабатывается или заказ требует "
            "проверки администратором."
        )

        return

    await state.clear()

    await message.answer(
        PAYMENT_SUCCESS_TEXT
    )

    normalized = normalize_car_number(
        completed["car_number"]
    )

    if not normalized:

        add_credit(
            message.from_user.id,
            1,
        )

        await message.answer(
            CREDIT_RETURN_TEXT,
            reply_markup=main_keyboard(),
        )

        return

    car_type, car_number = normalized

    await send_report(
        message,
        car_type,
        car_number,
    )


# ============================================================
# 21. NON-TEXT MESSAGES
# ============================================================


@router.message(
    UserStates.waiting_for_car
)
async def invalid_car_message(
    message: Message,
):

    await message.answer(
        INVALID_NUMBER_TEXT
    )


# ============================================================
# 22. STARTUP
# ============================================================


async def main():

    init_database()

    logger.info(
        "Auto Diagnoz starting..."
    )

    try:

        await bot.delete_webhook(
            drop_pending_updates=False
        )

        await notify_admin(
            "🚀 <b>Auto Diagnoz запущен.</b>"
        )

        await dp.start_polling(
            bot,
            allowed_updates=dp.resolve_used_update_types(),
        )

    finally:

        await bot.session.close()


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        logger.info(
            "Auto Diagnoz stopped."
        )

