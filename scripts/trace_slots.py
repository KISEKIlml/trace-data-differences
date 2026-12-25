"""Two durable OneSQL reservations per environment and engine, shared by local work directories."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import tempfile


@contextmanager
def try_lock(path):
    with path.open("ab") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield None
        else:
            yield handle


class Reservation:
    def __init__(self, path, database):
        self.path = path
        self.database = database

    def owner(self):
        if not self.path.exists():
            return None
        owner = json.loads(self.path.read_bytes())
        return Path(owner["database"]), owner["execution"]

    def available(self):
        owner = self.owner()
        if owner is None or owner[0] == self.database:
            return True
        # A crash after the terminal commit can leave the marker. Never clear it by age or PID.
        try:
            db = sqlite3.connect(owner[0].as_uri() + "?mode=ro", uri=True, timeout=1)
            try:
                row = db.execute("SELECT phase FROM batches WHERE id=?", (owner[1],)).fetchone()
            finally:
                db.close()
        except sqlite3.Error:
            return False
        return bool(row and row[0] in ("done", "failed"))

    def hold(self, execution):
        if self.owner() == (self.database, execution):
            return
        with tempfile.NamedTemporaryFile(dir=self.path.parent, mode="w", delete=False) as f:
            json.dump({"database": str(self.database), "execution": execution}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(f.name, self.path)
        directory = os.open(self.path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def release(self):
        self.path.unlink()


@contextmanager
def contenders(root, database, env, engine, workers):
    """Advertise a live consumer. The lock drops on process exit; abandoned tickets cannot block a lane."""
    if root is None:
        yield None
        return
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    lane = root / f"{env}-{engine}.waiters"
    lane.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=lane, mode="w") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        json.dump([str(database), workers], f)
        f.flush()
        ticket = Path(f.name + ".ready")
        os.link(f.name, ticket)
        try:
            yield lane
        finally:
            ticket.unlink(missing_ok=True)


def earlier_consumer(lane, database, env, engine, queued_ns):
    if lane is None:
        return False
    for ticket in lane.glob("*.ready"):
        try:
            f = ticket.open()
        except FileNotFoundError:
            continue
        with f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                path, workers = json.load(f)
            else:
                ticket.unlink(missing_ok=True)
                continue
        if path == str(database):
            continue
        try:
            peer = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)
        except sqlite3.OperationalError:
            if not ticket.exists():
                continue
            raise
        try:
            head = peer.execute("SELECT queued_ns FROM jobs WHERE env=? AND engine=? AND phase='waiting' "
                                "ORDER BY id LIMIT 1", (env, engine)).fetchone()
            if head and (head[0], path) < (queued_ns, str(database)):
                busy = peer.execute("SELECT COUNT(*) FROM batches WHERE env=? AND engine=? "
                                    "AND phase NOT IN ('done','failed')", (env, engine)).fetchone()[0]
                if busy < workers:
                    return True
        finally:
            peer.close()
    return False


@contextmanager
def global_slot(root, database, env, engine, number):
    if root is None:
        yield True, None
        return
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    name = f"{env}-{engine}-{number}"
    with try_lock(root / (name + ".lock")) as lock:
        reservation = Reservation(root / (name + ".json"), database)
        yield bool(lock) and reservation.available(), reservation
