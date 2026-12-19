import sqlite3
import time
from config import DB_PATH


def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _ensure_column(cur, table: str, column: str, definition: str):
    cur.execute(f"PRAGMA table_info({table})")
    cols = {r["name"] for r in cur.fetchall()}
    if column not in cols:
        cur.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def init_db():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS users (
        user_id INTEGER PRIMARY KEY,
        full_name TEXT DEFAULT '',
        username TEXT DEFAULT '',
        first_seen REAL NOT NULL,
        last_seen REAL NOT NULL
    )
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS accounts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        owner_id INTEGER NOT NULL DEFAULT 0,
        phone TEXT NOT NULL,
        label TEXT DEFAULT '',
        session_name TEXT NOT NULL,
        status TEXT DEFAULT 'ready',
        flood_until REAL DEFAULT 0,
        UNIQUE(owner_id, phone)
    )
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL,
        mode TEXT NOT NULL,
        batch_size INTEGER DEFAULT 5,
        min_rest INTEGER DEFAULT 300,
        max_rest INTEGER DEFAULT 420,
        status TEXT DEFAULT 'running',
        created_at REAL NOT NULL
    )
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS task_links (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        raw_link TEXT NOT NULL,
        normalized_target TEXT NOT NULL,
        assigned_phone TEXT DEFAULT '',
        status TEXT DEFAULT 'pending',
        note TEXT DEFAULT '',
        FOREIGN KEY (task_id) REFERENCES tasks(id)
    )
    """)

    _ensure_column(cur, "accounts", "owner_id", "INTEGER NOT NULL DEFAULT 0")

    conn.commit()
    conn.close()


def upsert_user(user_id: int, full_name: str, username: str) -> bool:
    """يسجل المستخدم أو يحدث بياناته ويرجع True إذا كان مستخدماً جديداً لأول مرة."""
    conn = get_conn()
    cur = conn.cursor()
    now = time.time()

    cur.execute("SELECT user_id FROM users WHERE user_id = ?", (user_id,))
    exists = cur.fetchone() is not None

    if exists:
        cur.execute(
            """
            UPDATE users
            SET full_name = ?, username = ?, last_seen = ?
            WHERE user_id = ?
            """,
            (full_name, username, now, user_id),
        )
    else:
        cur.execute(
            """
            INSERT INTO users (user_id, full_name, username, first_seen, last_seen)
            VALUES (?, ?, ?, ?, ?)
            """,
            (user_id, full_name, username, now, now),
        )

    conn.commit()
    conn.close()
    return not exists


def add_account(owner_id: int, phone: str, label: str, session_name: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
    INSERT INTO accounts (owner_id, phone, label, session_name, status, flood_until)
    VALUES (?, ?, ?, ?, 'ready', 0)
    ON CONFLICT(owner_id, phone) DO UPDATE SET
        label = excluded.label,
        session_name = excluded.session_name,
        status = 'ready',
        flood_until = 0
    """, (owner_id, phone, label, session_name))
    conn.commit()
    conn.close()


def get_accounts(owner_id: int, only_ready: bool = False):
    conn = get_conn()
    cur = conn.cursor()
    now = time.time()

    cur.execute("""
    UPDATE accounts
    SET status = 'ready', flood_until = 0
    WHERE owner_id = ? AND status = 'flood_wait' AND flood_until > 0 AND flood_until <= ?
    """, (owner_id, now))
    conn.commit()

    if only_ready:
        cur.execute(
            "SELECT * FROM accounts WHERE owner_id = ? AND status = 'ready' ORDER BY id ASC",
            (owner_id,),
        )
    else:
        cur.execute(
            "SELECT * FROM accounts WHERE owner_id = ? ORDER BY id ASC",
            (owner_id,),
        )

    rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return rows


def set_account_status(owner_id: int, phone: str, status: str, flood_until: float = 0):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
    UPDATE accounts
    SET status = ?, flood_until = ?
    WHERE owner_id = ? AND phone = ?
    """, (status, flood_until, owner_id, phone))
    conn.commit()
    conn.close()


def create_task(user_id: int, mode: str, batch_size: int, min_rest: int, max_rest: int, links: list[tuple[str, str]]) -> int:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
    INSERT INTO tasks (user_id, mode, batch_size, min_rest, max_rest, status, created_at)
    VALUES (?, ?, ?, ?, ?, 'running', ?)
    """, (user_id, mode, batch_size, min_rest, max_rest, time.time()))
    task_id = cur.lastrowid

    cur.executemany("""
    INSERT INTO task_links (task_id, raw_link, normalized_target, status)
    VALUES (?, ?, ?, 'pending')
    """, [(task_id, raw, norm) for raw, norm in links])

    conn.commit()
    conn.close()
    return task_id


def set_task_status(task_id: int, new_status: str):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("UPDATE tasks SET status = ? WHERE id = ?", (new_status, task_id))
    conn.commit()
    conn.close()


def get_task_status_value(task_id: int) -> str:
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT status FROM tasks WHERE id = ?", (task_id,))
    row = cur.fetchone()
    conn.close()
    return row["status"] if row else "unknown"
