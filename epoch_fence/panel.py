"""Export committed settings to a local control fixture with independent durability."""

import json
import sqlite3
from contextlib import closing

from . import chain
from .engine import digest, encode, integer, require, text


def committed_image(journal, resource, index):
    resource, index = text(resource), integer(index, 1)
    with journal.transaction():
        frames = chain.canonical(journal.db, resource)
        require(index <= len(frames), 'panel_requires_commit')
        _, head = chain.tip(resource, frames, index)
        return {'resource': resource, 'index': index, 'head': head, 'image': chain.state_at(frames, index)}


class Panel:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS live (resource TEXT PRIMARY KEY, idx INTEGER, head TEXT, image TEXT)')

    def deploy(self, journal, resource, index):
        snapshot = committed_image(journal, resource, index)
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.execute('BEGIN IMMEDIATE')
            with db:
                current = db.execute('SELECT idx,head FROM live WHERE resource=?', (resource,)).fetchone()
                require(current is None or current == (index, snapshot['head']) or current[0] < index,
                        'panel_checkpoint_regressed')
                db.execute('INSERT OR REPLACE INTO live VALUES (?,?,?,?)',
                           (resource, index, snapshot['head'], encode(snapshot['image'])))
        return {'resource': resource, 'index': index, 'head': snapshot['head'], 'image': digest(snapshot['image'])}

    def read(self, resource):
        with closing(sqlite3.connect(self.path)) as db:
            current = db.execute('SELECT idx,head,image FROM live WHERE resource=?', (text(resource),)).fetchone()
        return None if current is None else {'index': current[0], 'head': current[1], 'image': json.loads(current[2])}
