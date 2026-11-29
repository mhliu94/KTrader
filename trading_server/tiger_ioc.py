"""Durable deadlines and single cancellation claims for Tiger IOC tickets."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3


class TigerIocJournal:
    def __init__(self, path):
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with closing(self._open()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS ioc_tickets (
                account TEXT NOT NULL, command_id TEXT NOT NULL, intent TEXT NOT NULL,
                ticket TEXT, due REAL, state TEXT NOT NULL, PRIMARY KEY(account,command_id))""")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS ioc_exact_ticket ON ioc_tickets(account,ticket)")

    def _open(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        return db

    def reserve(self, account, command):
        key = command.get("command_id")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("A stable command ID is required for a live Tiger IOC")
        intent = json.dumps({k:command.get(k) for k in ("account_id","symbol","side","qty_shares","limit_price")},
                            sort_keys=True)
        with closing(self._open()) as db, db:
            inserted = db.execute("INSERT OR IGNORE INTO ioc_tickets VALUES(?,?,?,NULL,NULL,'submitting')",
                                  (account,key,intent)).rowcount
            row = db.execute("SELECT * FROM ioc_tickets WHERE account=? AND command_id=?", (account,key)).fetchone()
            if row["intent"] != intent:
                raise ValueError("Tiger IOC command ID was reused with a different order")
            if not inserted and row["ticket"] is None:
                raise RuntimeError("Earlier Tiger IOC has no verified ticket; reconcile the original submission")
            return None if inserted else dict(row)

    def acknowledge(self, account, key, ticket, due):
        with closing(self._open()) as db, db:
            if db.execute("""UPDATE ioc_tickets SET ticket=?,due=?,state='pending'
                    WHERE account=? AND command_id=? AND state='submitting' AND ticket IS NULL""",
                    (str(ticket),due,account,key)).rowcount != 1:
                raise RuntimeError("Tiger IOC acknowledgement conflicts with the original intent")

    def claim_cancel(self, account, key, ticket):
        with closing(self._open()) as db, db:
            return db.execute("""UPDATE ioc_tickets SET state='cancel_dispatching'
                WHERE account=? AND command_id=? AND ticket=? AND state='pending'""",
                (account,key,str(ticket))).rowcount == 1

    def terminal(self, account, ticket):
        with closing(self._open()) as db, db:
            db.execute("UPDATE ioc_tickets SET state='closed' WHERE account=? AND ticket=? AND state!='closed'",
                       (account,str(ticket)))

    def requested(self, account, key):
        with closing(self._open()) as db, db:
            db.execute("UPDATE ioc_tickets SET state='cancel_requested' WHERE account=? AND command_id=? AND state='cancel_dispatching'",
                       (account,key))

    def pending(self):
        with closing(self._open()) as db:
            return [dict(row) for row in db.execute("SELECT * FROM ioc_tickets WHERE state='pending'")]
