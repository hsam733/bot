import os

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
API_ID = int(os.getenv("API_ID", "23269382"))
API_HASH = os.getenv("API_HASH", "")

ADMIN_IDS = {1679930864}  # ضع معرفك الرقمي هنا

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESSIONS_DIR = os.path.join(BASE_DIR, "sessions")
DB_PATH = os.path.join(BASE_DIR, "joiner.db")

DEFAULT_BATCH_SIZE = 5
MIN_ITEM_DELAY = 12
MAX_ITEM_DELAY = 25
MIN_BATCH_REST = 300
MAX_BATCH_REST = 420

os.makedirs(SESSIONS_DIR, exist_ok=True)
