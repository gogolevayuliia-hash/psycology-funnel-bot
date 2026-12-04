import os

MARKETING_BOT_TOKEN = os.environ["MARKETING_BOT_TOKEN"]
ADMIN_CHAT_ID = os.environ["ADMIN_CHAT_ID"]

NOTION_TOKEN = os.environ["NOTION_TOKEN"]
NOTION_LEADS_DB_ID = os.environ["NOTION_LEADS_DB_ID"]

# Кодовое слово для получения гайда
GUIDE_KEYWORD = "гайд"

# Ссылка на видеоурок «Нам надо поговорить» на Tribute (скидка 25% для бота, 742 ₽)
TRIPWIRE_URL = os.environ.get("TRIPWIRE_URL", "https://t.me/tribute/app?startapp=sX40_pc_EPMMBB")

# Ссылка на практикум «Точка побега» на Tribute
ESCAPE_LESSON_URL = os.environ.get("ESCAPE_LESSON_URL", "https://t.me/tribute/app?startapp=sVVg_pc_DTNY")

# Ссылка на практикум «Эмоциональный голод» (со скидкой до выхода)
HUNGER_LESSON_URL = os.environ.get("HUNGER_LESSON_URL", "https://t.me/tribute/app?startapp=sVVl_pc_U0ZQUFOY")

# Ссылка на открытый канал
CHANNEL_URL = "https://t.me/gogolevajuls"

# Токен для доступа к дашборду аналитики: /dashboard?token=...
# Без небезопасного дефолта: пустая переменная = доступ закрыт (fail-closed).
DASHBOARD_TOKEN = os.environ.get("DASHBOARD_TOKEN", "")

# Tribute API ключ — для верификации входящих вебхуков
TRIBUTE_API_KEY = os.environ.get("TRIBUTE_API_KEY", "")

# Путь к PDF шпаргалке видеоурока (отправляется покупателям)
# Абсолютный путь — работает независимо от рабочей директории Railway
LESSON_PDF_PATH = os.path.join(os.path.dirname(__file__), "lesson.pdf")

# Путь к гайду «Переводчик с мужского» (лид-магнит)
TRANSLATOR_GUIDE_PATH = os.path.join(os.path.dirname(__file__), "guide_translator.pdf")
