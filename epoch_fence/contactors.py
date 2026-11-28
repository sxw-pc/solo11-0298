"""Small offline contactor simulator with a durable single-command interface."""

import json
import sqlite3
from contextlib import closing

from .engine import encode, require, text


CONTACTORS = frozenset(('primary', 'alternate', 'bridge'))


class ContactorBank:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS contactors (name TEXT PRIMARY KEY, on_line INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS commands (ticket TEXT PRIMARY KEY, body TEXT NOT NULL, result TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS service (enabled INTEGER NOT NULL);
                INSERT OR IGNORE INTO contactors VALUES ('primary',1),('alternate',0),('bridge',0);
                INSERT INTO service SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM service);
            """)

    @staticmethod
    def _state(db):
        return {
            'service': bool(db.execute('SELECT enabled FROM service').fetchone()[0]),
            'on': sorted(name for (name,) in db.execute('SELECT name FROM contactors WHERE on_line=1')),
        }

    def read(self):
        with closing(sqlite3.connect(self.path)) as db:
            return self._state(db)

    def command(self, ticket, operation, expected, *, contactor=None):
        ticket = text(ticket)
        require(operation in ('on', 'off', 'pause', 'resume'), 'unknown_contactor_operation')
        require(contactor in CONTACTORS if operation in ('on', 'off') else contactor is None, 'invalid_contactor')
        body = encode([operation, expected, contactor])
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.execute('BEGIN IMMEDIATE')
            with db:
                prior = db.execute('SELECT body,result FROM commands WHERE ticket=?', (ticket,)).fetchone()
                if prior:
                    require(prior[0] == body, 'contactor_ticket_conflict')
                    return json.loads(prior[1])
                before = self._state(db)
                require(before == expected, 'contactor_state_changed', actual=before)
                if contactor is None:
                    db.execute('UPDATE service SET enabled=?', (int(operation == 'resume'),))
                else:
                    db.execute('UPDATE contactors SET on_line=? WHERE name=?', (int(operation == 'on'), contactor))
                after = self._state(db)
                require(not ({'primary', 'alternate'} <= set(after['on'])), 'contactor_feeder_conflict')
                require(not after['service'] or bool(after['on']), 'contactor_requires_feed')
                result = {'ticket': ticket, 'before': before, 'after': after}
                db.execute('INSERT INTO commands VALUES (?,?,?)', (ticket, body, encode(result)))
                return result
