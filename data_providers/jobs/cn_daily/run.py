"""Run-folder, locking and atomic JSON helpers shared by the CN daily-close steps."""
import fcntl
import json
import os
from contextlib import contextmanager
from datetime import UTC, date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
CLOSE = time(15, 0)


def now():
    return datetime.now(UTC).isoformat()


def read(path):
    return json.loads(Path(path).read_bytes())


def save(path, obj):
    """Replace ``path`` atomically after the new contents reach the disk."""
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w") as out:
        json.dump(obj, out, default=str, indent=2)
        out.flush()
        os.fsync(out.fileno())
    tmp.replace(path)


@contextmanager
def locked(path):
    """Hold an exclusive, non-blocking kernel lock; another owner raises BlockingIOError."""
    path = Path(path)
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def session_root(home, session):
    """The established per-session run folder, shared with the screener's readers."""
    session = date.fromisoformat(str(session))
    return Path(home) / "var" / "maintenance" / f"market-catchup-cn-{session:%Y%m%d}"


def assert_closed(session, clock=None):
    """Refuse to acquire a session before the mainland 15:00 close."""
    session = date.fromisoformat(str(session))
    local = (clock or datetime.now(UTC)).astimezone(SHANGHAI)
    if (local.date(), local.time()) < (session, CLOSE):
        raise RuntimeError(f"CN session {session} has not closed (now {local:%Y-%m-%d %H:%M} Shanghai)")


def assert_full_session(con, session):
    """The reference calendar must mark the date as one full open CN session."""
    rows = con.execute("SELECT is_open, session FROM calendar WHERE venue='CN' AND day=?",
                       [date.fromisoformat(str(session))]).fetchall()
    if rows != [(True, "full")]:
        raise RuntimeError(f"Reference calendar does not mark {session} as a full CN session: {rows}")
