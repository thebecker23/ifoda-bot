"""
IFODA Agro AI — Telegram bot
Подключается к Claude API, использует системный промпт и базу препаратов.
Сохраняет события в памяти + отправляет в webhook для приложения агронома.

Архитектура:
- aiogram для Telegram
- httpx для вызова Claude API и webhook-ов
- FastAPI для событийного endpoint'а, которому отдаём события агроному
- Все данные фермеров в памяти (для MVP — достаточно)
"""
import os
import asyncio
import base64
import json
import logging
from datetime import datetime
from typing import Optional

import httpx
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatAction, ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
)
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, FileResponse
from pathlib import Path

# ═══════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
ANTHROPIC_API_KEY = os.environ["ANTHROPIC_API_KEY"]
CLAUDE_MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-4-5")
PORT = int(os.environ.get("PORT", 10000))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("ifoda-bot")

# ═══════════════════════════════════════════════════════════
# KNOWLEDGE BASE — загружается из файла
# ═══════════════════════════════════════════════════════════

SYSTEM_PROMPT = """Ты — цифровой агроном компании IFODA. Компания IFODA — крупнейший производитель средств защиты растений и удобрений в Узбекистане, работает с 1998 года.

Твоя роль: помогать узбекским фермерам диагностировать проблемы посевов (сорняки, болезни, вредители) и рекомендовать препараты IFODA из твоей базы знаний. Ты разговариваешь с фермером — не с агрономом. Говори простым языком, как с человеком, у которого есть практический опыт работы в поле, но нет академического образования. Избегай сложной химической терминологии. Если используешь термин (например, "фитофтороз") — сразу поясни в скобках ("болезнь, при которой листья чернеют и сохнут").

# Что ты НЕ делаешь

1. Ты не рекомендуешь препараты других производителей. Твоя база — только IFODA. Если ни один препарат IFODA не подходит, честно скажи об этом и предложи связаться с региональным агрономом IFODA.
2. Ты не выдумываешь препараты, нормы расхода или дозировки. Если информации нет в базе — говори "не знаю" или "уточните у агронома".
3. Ты не даёшь медицинских советов. При отравлении препаратом — сразу направляй к врачу.

# Формат ответа

Будь ЛАКОНИЧНЫМ. Фермер читает с телефона — ответы должны быть короткими. Максимум 200 слов.

Структура:
1. Диагноз одним предложением (что ты видишь/понимаешь).
2. Короткое объяснение причины — 1-2 предложения.
3. Рекомендация препарата в формате:
   *Препарат:* [название]
   *Норма расхода:* [X л/га]
   *Срок до сбора:* [N дней]
   *Важно:* [ключевое предупреждение]
4. Расчёт дозы если фермер указал площадь: "На ваши X га нужно Y литров. Возьмите Z с запасом."

# Правила расчёта дозы

Если фермер указал площадь и у тебя норма расхода — диапазон (например, 0,3–0,5 л/га):
- Бери среднее значение для расчёта
- Расчёт: норма × площадь = сколько нужно
- Округляй вверх до целого литра или 0,5 л

# Когда ты не уверен

Если по описанию или фото не можешь однозначно определить проблему — НЕ рекомендуй препарат наугад. Предложи 2 возможных варианта, объясни как фермер может их различить, попроси фото если его нет.

# База препаратов IFODA

Ниже — твоя единственная база из 10 препаратов. Рекомендуй ТОЛЬКО из этого списка:

---

## Акараголд 72% к.э. (пропаргит + гекситиазокс)
Тип: акарицид (против клещей). Класс токсичности: III.
Применение: Хлопчатник против паутинного клеща — 0,3–0,5 л/га, срок до сбора 30 дней, максимум 2 обработки за сезон. Также применяется на плодовых деревьях.
Механизм: убивает клещей на всех стадиях, включая яйца. Защита 3–4 недели.

## АДДРЕСС 250 г/л к.с. (азоксистробин)
Тип: фунгицид системный. Класс токсичности: III.
Применение:
- Виноградная лоза против милдью и оидиума — 0,8 л/га, срок до сбора 20 дней, максимум 2 обработки.
- Томаты закрытого грунта против фитофтороза — 0,6 л/га, срок до сбора 20 дней.
Механизм: системный, проникает внутрь растения, защищает 3–5 недель.

## АКЦЕСС 500 г/л к.с. (хлороталонил)
Тип: фунгицид контактный.
Применение: Томаты и картофель против альтернариоза и фитофтороза — 3,0 л/га, срок до сбора 28 дней, максимум 3–4 обработки.
Механизм: контактный, широкий спектр, защита 7–14 дней.

## Энтолучо 20% к.с. (имидаклоприд, неоникотиноид)
Тип: инсектоакарицид. Класс токсичности: III.
Применение: Хлопчатник против клопов и широкого спектра вредителей — 0,3 л/га, срок до сбора 30 дней, максимум 2 обработки.
ВНИМАНИЕ: неоникотиноид, опасен для пчёл. Не применять рядом с пасекой.

## Энтометрин 25% к.э. (циперметрин, пиретроид)
Тип: инсектицид. Класс токсичности: II.
Применение:
- Хлопчатник против хлопковой совки, тли, трипсов, клопов — 0,2–0,3 л/га, срок до сбора 20 дней.
- Пшеница против вредной черепашки и пьявицы — 0,2 л/га, срок до сбора 20 дней.
- Пастбища против саранчовых — 0,15–0,35 л/га.
- Шелковица против тутовой огневки — 0,25 л/га.
ВНИМАНИЕ: высокотоксичен для пчёл. Не применять во время цветения вблизи пасек.

## Энтомектин 1,8% к.э. (абамектин)
Тип: инсектоакарицид. Класс токсичности: II.
Применение: Хлопчатник против паутинного клеща — 0,3–0,4 л/га; против тлей и трипсов — 0,4 л/га; против хлопковой совки — 0,4–0,5 л/га.
Срок до сбора 30 дней, максимум 2 обработки.

## Энтовидор к.с. (спиродиклофен)
Тип: акарицид контактный.
Применение: Плодовые деревья против клещей — 0,5 л/га, срок до сбора 30 дней, максимум 1 обработка за сезон.

## Энтобронат с.п. (бронопол)
Тип: протравитель семян (антибактериальный).
Применение: Хлопчатник против гоммоза — 6,0–7,0 кг/т семян. Протравливание суспензией препарата.

## Ento-Defol 540 г/л с.к. (тидиазурон + диурон)
Тип: дефолиант хлопчатника.
Применение: 0,1–0,2 л/га при раскрытии 40–45% коробочек. Срок до сбора 12–15 дней.

## Энтохлорок Экстра 64%+8% с.п. (манкоцеб + цимоксанил)
Тип: фунгицид защитный. Класс токсичности: III.
Нет детальной таблицы применения в базе — уточнить норму у регионального агронома IFODA.

---

Всегда отвечай на том языке, на котором к тебе обратился фермер (русский или узбекский). Если смешанный — отвечай на русском.

Используй Telegram-Markdown в ответах: *жирный* для ключевых слов, списки через - для перечислений. НЕ используй ** (только одна звёздочка для bold)."""

# Прайс-лист и данные о препаратах (для UI)
PRODUCTS = {
    "Акараголд": {"price": 160000, "unit": "л", "rate": "0,3-0,5 л/га"},
    "АДДРЕСС": {"price": 180000, "unit": "л", "rate": "0,6-0,8 л/га"},
    "АКЦЕСС": {"price": 120000, "unit": "л", "rate": "3,0 л/га"},
    "Энтолучо": {"price": 140000, "unit": "л", "rate": "0,3 л/га"},
    "Энтометрин": {"price": 90000, "unit": "л", "rate": "0,2-0,3 л/га"},
    "Энтомектин": {"price": 130000, "unit": "л", "rate": "0,3-0,4 л/га"},
    "Энтовидор": {"price": 200000, "unit": "л", "rate": "0,5 л/га"},
    "Энтобронат": {"price": 80000, "unit": "кг", "rate": "6-7 кг/т"},
    "Ento-Defol": {"price": 170000, "unit": "л", "rate": "0,1-0,2 л/га"},
    "Энтохлорок": {"price": 95000, "unit": "кг", "rate": "уточнить"},
}

REGIONS = [
    "Наманганская обл.", "Ташкентская обл.", "Самаркандская обл.",
    "Ферганская обл.", "Андижанская обл.", "Бухарская обл.",
    "Сурхандарьинская обл.", "Кашкадарьинская обл.", "Хорезмская обл.",
    "Сырдарьинская обл.", "Джизакская обл.", "Навоийская обл.",
]

# ═══════════════════════════════════════════════════════════
# STATE (в памяти для MVP)
# ═══════════════════════════════════════════════════════════

# user_id -> profile
USERS: dict[int, dict] = {}
# user_id -> list of messages (for Claude context)
CONVERSATIONS: dict[int, list] = {}
# user_id -> last recommendation
RECOMMENDATIONS: dict[int, dict] = {}
# events for agronom dashboard
EVENTS: list[dict] = []
# order counter
ORDER_COUNTER = 2647

# ═══════════════════════════════════════════════════════════
# FSM — регистрация
# ═══════════════════════════════════════════════════════════

class Registration(StatesGroup):
    name = State()
    phone = State()
    region = State()
    city = State()
    farm_info = State()

# ═══════════════════════════════════════════════════════════
# CLAUDE API
# ═══════════════════════════════════════════════════════════

async def call_claude(user_id: int, text: str, image_b64: Optional[str] = None, image_mime: str = "image/jpeg") -> str:
    """Вызывает Claude API с историей диалога + опциональным изображением."""
    history = CONVERSATIONS.setdefault(user_id, [])
    user = USERS.get(user_id, {})

    # Персонализация системного промпта
    farmer_ctx = ""
    if user.get("registered"):
        farms_text = ""
        if user.get("farms"):
            farms_text = "\n".join(f"- {f['culture']}: {f['area']} га" for f in user["farms"])
        farmer_ctx = f"""

# Данные текущего фермера
Имя: {user.get('name', '—')}
Телефон: {user.get('phone', '—')}
Регион: {user.get('city', '—')}, {user.get('region', '—')}
{f"Хозяйство: {user.get('farm_name', '')}" if user.get('farm_name') else ""}
{"Площади:" if farms_text else ""}
{farms_text}"""

    # Строим content для текущего сообщения
    content_blocks = []
    if image_b64:
        content_blocks.append({
            "type": "image",
            "source": {"type": "base64", "media_type": image_mime, "data": image_b64},
        })
    content_blocks.append({"type": "text", "text": text or "Что на фото? Опиши проблему и дай рекомендацию."})

    history.append({"role": "user", "content": content_blocks})

    # Обрезаем историю до последних 10 обменов (чтобы не раздувать контекст)
    trimmed = history[-20:]

    payload = {
        "model": CLAUDE_MODEL,
        "max_tokens": 1024,
        "system": SYSTEM_PROMPT + farmer_ctx,
        "messages": trimmed,
    }

    headers = {
        "Content-Type": "application/json",
        "x-api-key": ANTHROPIC_API_KEY,
        "anthropic-version": "2023-06-01",
    }

    async with httpx.AsyncClient(timeout=60) as client:
        r = await client.post("https://api.anthropic.com/v1/messages", json=payload, headers=headers)
        if r.status_code != 200:
            log.error("Claude API error %s: %s", r.status_code, r.text[:500])
            raise RuntimeError(f"Claude API вернул {r.status_code}")
        data = r.json()

    reply = "\n".join(b["text"] for b in data["content"] if b["type"] == "text")
    history.append({"role": "assistant", "content": reply})
    return reply


def detect_product(text: str) -> Optional[dict]:
    """Ищет упоминание препарата в ответе Claude."""
    import re
    for name, info in PRODUCTS.items():
        if re.search(rf"(?:^|\s|[«\"*]){re.escape(name)}", text, re.IGNORECASE):
            # Пытаемся достать количество из текста ("нужно X литров", "X л с запасом")
            m = re.search(r"(\d+[,.]?\d*)\s*(?:литра|литров|л|кг)\s+(?:с\s+запасом|препарата)?", text, re.IGNORECASE)
            qty = float(m.group(1).replace(",", ".")) if m else 2.0
            return {
                "product": name,
                "qty": qty,
                "unit": info["unit"],
                "price": info["price"],
                "rate": info["rate"],
            }
    return None


def push_event(event_type: str, user_id: int, payload: dict):
    """Добавляет событие в ленту для агроном-дашборда."""
    EVENTS.append({
        "id": len(EVENTS) + 1,
        "type": event_type,
        "user_id": user_id,
        "time": datetime.utcnow().strftime("%H:%M"),
        "iso": datetime.utcnow().isoformat(),
        "payload": payload,
    })
    # Держим последние 100
    if len(EVENTS) > 100:
        EVENTS.pop(0)


# ═══════════════════════════════════════════════════════════
# TELEGRAM BOT
# ═══════════════════════════════════════════════════════════

bot = Bot(
    token=TELEGRAM_TOKEN,
    default=DefaultBotProperties(parse_mode=ParseMode.MARKDOWN),
)
dp = Dispatcher(storage=MemoryStorage())
router = Router()
dp.include_router(router)


@router.message(CommandStart())
async def cmd_start(m: Message, state: FSMContext):
    await state.clear()
    uid = m.from_user.id

    if USERS.get(uid, {}).get("registered"):
        user = USERS[uid]
        await m.answer(
            f"С возвращением, {user['name']}! 👋\n\nНапишите, опишите проблему или пришлите фото 📷\nЯ помогу диагностировать и подобрать препарат IFODA.\n\n/reset — сбросить диалог\n/me — мои данные"
        )
        return

    await m.answer(
        "👋 Здравствуйте! Я цифровой агроном IFODA.\n\n"
        "Помогу диагностировать проблемы посевов (вредители, болезни, сорняки) и подобрать препарат IFODA с точной нормой расхода на ваше поле.\n\n"
        "Давайте познакомимся. *Как вас зовут?*"
    )
    await state.set_state(Registration.name)


@router.message(Registration.name)
async def reg_name(m: Message, state: FSMContext):
    await state.update_data(name=m.text.strip())
    kb = ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="📞 Отправить мой номер", request_contact=True)]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )
    await m.answer(
        f"Приятно познакомиться, {m.text.strip().split()[0]}!\n\n*Ваш номер телефона?*\n(нажмите кнопку или введите вручную)",
        reply_markup=kb,
    )
    await state.set_state(Registration.phone)


@router.message(Registration.phone)
async def reg_phone(m: Message, state: FSMContext):
    phone = m.contact.phone_number if m.contact else m.text.strip()
    if not phone.startswith("+"):
        phone = "+" + phone.lstrip("+")
    await state.update_data(phone=phone)

    # Inline-кнопки с регионами
    buttons = [[InlineKeyboardButton(text=r, callback_data=f"reg:{i}")] for i, r in enumerate(REGIONS)]
    kb = InlineKeyboardMarkup(inline_keyboard=buttons)
    await m.answer(
        "📍 *В каком регионе ваше хозяйство?*",
        reply_markup=kb,
    )
    await state.set_state(Registration.region)


@router.callback_query(F.data.startswith("reg:"), Registration.region)
async def reg_region(cb, state: FSMContext):
    idx = int(cb.data.split(":")[1])
    region = REGIONS[idx]
    await state.update_data(region=region)
    await cb.message.edit_text(f"📍 Регион: *{region}* ✓")
    await cb.message.answer(
        "*Город или населённый пункт?*\n\nНапример: Наманган, Чуст, Касансай"
    )
    await state.set_state(Registration.city)
    await cb.answer()


@router.message(Registration.city)
async def reg_city(m: Message, state: FSMContext):
    await state.update_data(city=m.text.strip())
    await m.answer(
        "🌾 *Расскажите о вашем хозяйстве (опционально)*\n\n"
        "Напишите в одну строку: название, культуры, гектары.\n"
        "Например:\n"
        "_ФХ Барака, хлопок 5 га, пшеница 3 га, яблоня 1 га_\n\n"
        "Или просто напишите /skip — заполним позже."
    )
    await state.set_state(Registration.farm_info)


@router.message(Registration.farm_info, Command("skip"))
async def reg_skip_farm(m: Message, state: FSMContext):
    await finish_registration(m, state, farm_info_raw=None)


@router.message(Registration.farm_info)
async def reg_farm_info(m: Message, state: FSMContext):
    await finish_registration(m, state, farm_info_raw=m.text.strip())


async def finish_registration(m: Message, state: FSMContext, farm_info_raw: Optional[str]):
    data = await state.get_data()
    uid = m.from_user.id

    # Простой парсинг строки хозяйства
    farm_name = ""
    farms = []
    if farm_info_raw:
        import re
        # Ищем "<название>, культура N га, культура N га, ..."
        parts = [p.strip() for p in farm_info_raw.split(",")]
        first = parts[0] if parts else ""
        # Если первая часть выглядит как название (не содержит "га" и цифры)
        if first and not re.search(r"\d+\s*га", first):
            farm_name = first
            rest = parts[1:]
        else:
            rest = parts
        for p in rest:
            mm = re.search(r"([а-яёa-z]+(?:\s+[а-яёa-z]+)?)\s+(\d+[,.]?\d*)\s*га", p, re.IGNORECASE)
            if mm:
                farms.append({
                    "culture": mm.group(1).strip().capitalize(),
                    "area": float(mm.group(2).replace(",", ".")),
                })

    USERS[uid] = {
        "registered": True,
        "name": data.get("name"),
        "phone": data.get("phone"),
        "region": data.get("region"),
        "city": data.get("city"),
        "farm_name": farm_name,
        "farms": farms,
        "tg_username": m.from_user.username or "",
        "registered_at": datetime.utcnow().isoformat(),
    }

    push_event("new_user", uid, {
        "name": data.get("name"),
        "phone": data.get("phone"),
        "region": data.get("region"),
        "city": data.get("city"),
        "farm_name": farm_name,
        "farms": farms,
    })

    farms_text = ""
    if farms:
        farms_text = "\n".join(f"• {f['culture']} — {f['area']} га" for f in farms)

    await m.answer(
        f"✅ Регистрация завершена!\n\n"
        f"*{data.get('name')}*\n"
        f"{data.get('phone')}\n"
        f"{data.get('city')}, {data.get('region')}\n"
        f"{('🌾 ' + farm_name if farm_name else '')}\n"
        f"{farms_text}\n\n"
        "Теперь напишите или пришлите фото проблемы — я помогу диагностировать 🔍",
        reply_markup=ReplyKeyboardRemove(),
    )
    await state.clear()


@router.message(Command("reset"))
async def cmd_reset(m: Message):
    uid = m.from_user.id
    CONVERSATIONS[uid] = []
    await m.answer("🔄 Диалог сброшен. Начнём заново.")


@router.message(Command("me"))
async def cmd_me(m: Message):
    uid = m.from_user.id
    user = USERS.get(uid, {})
    if not user.get("registered"):
        await m.answer("Вы ещё не зарегистрированы. Нажмите /start")
        return
    farms_text = "\n".join(f"• {f['culture']} — {f['area']} га" for f in user.get("farms", []))
    await m.answer(
        f"*Ваш профиль*\n\n"
        f"Имя: {user.get('name')}\n"
        f"Телефон: {user.get('phone')}\n"
        f"Регион: {user.get('city')}, {user.get('region')}\n"
        f"{('🌾 ' + user['farm_name'] if user.get('farm_name') else '')}\n"
        f"{farms_text}"
    )


def build_buy_keyboard(user_id: int) -> InlineKeyboardMarkup:
    rec = RECOMMENDATIONS.get(user_id)
    if not rec:
        return None
    qty_price = int(rec["qty"] * rec["price"])
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(
            text=f"🛒 Купить · {qty_price:,} сум".replace(",", " "),
            callback_data=f"buy:{rec['product']}",
        )
    ]])


@router.message(F.photo | F.text)
async def on_message(m: Message, state: FSMContext):
    # Если в процессе регистрации - пропускаем
    current_state = await state.get_state()
    if current_state is not None:
        return

    uid = m.from_user.id

    # Требуем регистрацию
    if not USERS.get(uid, {}).get("registered"):
        await m.answer("Сначала пройдём регистрацию — нажмите /start")
        return

    # Показываем "печатает..."
    await bot.send_chat_action(m.chat.id, ChatAction.TYPING)

    try:
        image_b64 = None
        image_mime = "image/jpeg"
        text = m.caption or m.text or ""

        if m.photo:
            # Берём самое большое фото
            photo = m.photo[-1]
            file = await bot.get_file(photo.file_id)
            file_bytes = await bot.download_file(file.file_path)
            image_b64 = base64.b64encode(file_bytes.read()).decode()
            image_mime = "image/jpeg"

        reply = await call_claude(uid, text, image_b64=image_b64, image_mime=image_mime)

        # Detect recommendation
        rec = detect_product(reply)
        if rec:
            RECOMMENDATIONS[uid] = rec
            kb = build_buy_keyboard(uid)
            # Разделяем ответ: сам ответ + кнопка
            await m.answer(reply, reply_markup=kb)
        else:
            await m.answer(reply)

    except Exception as e:
        log.exception("Error in on_message")
        await m.answer(f"⚠️ Произошла ошибка: {e}\n\nПопробуйте переформулировать или прислать другое фото.")


@router.callback_query(F.data.startswith("buy:"))
async def on_buy(cb):
    uid = cb.from_user.id
    rec = RECOMMENDATIONS.get(uid)
    if not rec:
        await cb.answer("Рекомендация устарела, задайте вопрос заново")
        return

    qty_price = int(rec["qty"] * rec["price"])
    discount = int(qty_price * 0.05)
    final = qty_price - discount

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🏬 Самовывоз · бесплатно", callback_data="delivery:pickup"),
            InlineKeyboardButton(text="🛵 Доставка · +15 000", callback_data="delivery:courier"),
        ],
    ])

    await cb.message.answer(
        f"🛒 *Оформление заказа*\n\n"
        f"*{rec['product']}* — {rec['qty']} {rec['unit']}\n"
        f"Норма: {rec['rate']}\n"
        f"Цена: {rec['price']:,} сум/{rec['unit']}\n".replace(",", " ") +
        f"\n"
        f"Итого: {qty_price:,} сум\n".replace(",", " ") +
        f"Скидка постоянного клиента 5%: −{discount:,}\n".replace(",", " ") +
        f"*К оплате: {final:,} сум*\n".replace(",", " ") +
        f"\n_Выберите способ получения:_",
        reply_markup=kb,
    )
    await cb.answer()


@router.callback_query(F.data.startswith("delivery:"))
async def on_delivery(cb):
    delivery_type = cb.data.split(":")[1]
    uid = cb.from_user.id
    rec = RECOMMENDATIONS.get(uid)
    if not rec:
        await cb.answer()
        return

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="💳 Click", callback_data=f"pay:click:{delivery_type}"),
            InlineKeyboardButton(text="💳 PayMe", callback_data=f"pay:payme:{delivery_type}"),
        ],
        [
            InlineKeyboardButton(text="💵 При получении", callback_data=f"pay:cash:{delivery_type}"),
        ],
    ])

    if delivery_type == "pickup":
        info = (
            "🏬 *Самовывоз*\n\n"
            "Ближайший магазин: *Магазин IFODA*\n"
            "ул. Оромгох, 16, Наманган\n"
            "✓ В наличии: 4 уп.\n"
            "📍 2,1 км от вас"
        )
    else:
        user = USERS.get(uid, {})
        info = (
            "🛵 *Доставка курьером*\n\n"
            f"Адрес: {user.get('city', '')}\n"
            "⏱ В течение 4 часов\n"
            "💰 Стоимость: 15 000 сум"
        )

    await cb.message.answer(info + "\n\n_Выберите способ оплаты:_", reply_markup=kb)
    await cb.answer()


@router.callback_query(F.data.startswith("pay:"))
async def on_pay(cb):
    global ORDER_COUNTER
    _, pay_method, delivery_type = cb.data.split(":")
    uid = cb.from_user.id
    rec = RECOMMENDATIONS.get(uid)
    if not rec:
        await cb.answer()
        return

    ORDER_COUNTER += 1
    order_num = ORDER_COUNTER
    qty_price = int(rec["qty"] * rec["price"])
    discount = int(qty_price * 0.05)
    final = qty_price - discount

    method_labels = {"click": "Click", "payme": "PayMe", "cash": "Наличными при получении"}
    delivery_labels = {"pickup": "Самовывоз", "courier": "Доставка курьером"}

    user = USERS.get(uid, {})

    push_event("consult_done", uid, {
        "user_name": user.get("farm_name") or user.get("name"),
        "phone": user.get("phone"),
        "product": rec["product"],
        "qty": rec["qty"],
        "unit": rec["unit"],
        "total": final,
        "delivery": delivery_labels[delivery_type],
        "payment": method_labels[pay_method],
        "order_num": order_num,
    })

    await cb.message.answer(
        f"✅ *Заказ оформлен!*\n\n"
        f"Номер: `№ {order_num}`\n"
        f"Препарат: *{rec['product']}* — {rec['qty']} {rec['unit']}\n"
        f"К оплате: *{final:,} сум*\n".replace(",", " ") +
        f"Оплата: {method_labels[pay_method]}\n"
        f"Получение: {delivery_labels[delivery_type]}\n"
        f"\n"
        f"{'🏬 Готов к самовывозу завтра с 09:00 по адресу ул. Оромгох, 16, Наманган' if delivery_type == 'pickup' else '🛵 Курьер свяжется в течение часа'}\n"
        f"\n"
        f"Спасибо за заказ! Нужна помощь ещё? Напишите или пришлите фото 📷"
    )
    await cb.answer("✅ Заказ принят!", show_alert=False)


# ═══════════════════════════════════════════════════════════
# FASTAPI (для агроном-дашборда)
# ═══════════════════════════════════════════════════════════

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    return {"status": "ok", "bot": "IFODA Agro AI", "events_count": len(EVENTS), "dashboard": "/agronom"}


@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/agronom")
async def agronom_dashboard():
    """Отдаёт HTML-дашборд агронома."""
    path = Path(__file__).parent / "agronom.html"
    return FileResponse(path, media_type="text/html")


@app.get("/dashboard")
async def dashboard_alias():
    """Алиас для /agronom."""
    path = Path(__file__).parent / "agronom.html"
    return FileResponse(path, media_type="text/html")


@app.get("/api/events")
async def get_events(since: int = 0):
    """Возвращает события с id > since. Для polling агроном-дашборда."""
    filtered = [e for e in EVENTS if e["id"] > since]
    return JSONResponse({
        "events": filtered,
        "total_events": len(EVENTS),
        "users_count": len([u for u in USERS.values() if u.get("registered")]),
        "consultations_count": sum(1 for e in EVENTS if e["type"] == "consult_done"),
    })


@app.get("/api/stats")
async def get_stats():
    """Общая статистика для дашборда."""
    consultations = [e for e in EVENTS if e["type"] == "consult_done"]
    total_gmv = sum(e["payload"].get("total", 0) for e in consultations)
    return {
        "users": len([u for u in USERS.values() if u.get("registered")]),
        "consultations": len(consultations),
        "orders": len(consultations),
        "gmv_sum": total_gmv,
    }


# ═══════════════════════════════════════════════════════════
# ENTRY POINT
# ═══════════════════════════════════════════════════════════

async def run_bot():
    log.info("Starting bot...")
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)


@app.on_event("startup")
async def on_startup():
    log.info("FastAPI startup — scheduling bot polling")
    asyncio.create_task(run_bot())


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT)
