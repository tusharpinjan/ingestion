"""Single-site SQLite persistence. All writers use short immediate transactions."""

import sqlite3
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals(
 id TEXT PRIMARY KEY, at INTEGER NOT NULL, scope TEXT NOT NULL, kind TEXT NOT NULL,
 body TEXT NOT NULL, result TEXT);
CREATE TABLE IF NOT EXISTS incidents(
 id INTEGER PRIMARY KEY, scope TEXT NOT NULL, opened INTEGER, updated INTEGER,
 state TEXT, severity TEXT, reason TEXT, healthy INTEGER DEFAULT 0);
CREATE UNIQUE INDEX IF NOT EXISTS active ON incidents(scope) WHERE state!='resolved';
CREATE TABLE IF NOT EXISTS history(
 event TEXT PRIMARY KEY REFERENCES signals(id), incident INTEGER REFERENCES incidents(id),
 at INTEGER, state TEXT, severity TEXT, reason TEXT);
CREATE TABLE IF NOT EXISTS outbox(
 event TEXT PRIMARY KEY REFERENCES history(event), message TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS email_deliveries(
 event TEXT PRIMARY KEY REFERENCES outbox(event), sent_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS knowledge(
 id INTEGER PRIMARY KEY, incident INTEGER REFERENCES incidents(id), reason TEXT,
 step TEXT, author TEXT, reviewer TEXT, status TEXT DEFAULT 'draft');
CREATE TABLE IF NOT EXISTS invoices(
 channel TEXT, invoice_id TEXT, amount_cents INTEGER NOT NULL CHECK(amount_cents>=0),
 PRIMARY KEY(channel,invoice_id));
CREATE TABLE IF NOT EXISTS loads(
 id TEXT PRIMARY KEY, digest TEXT, records INTEGER, amount_cents INTEGER);
CREATE TABLE IF NOT EXISTS offsets(
 channel TEXT, position INTEGER, digest TEXT, PRIMARY KEY(channel,position));
CREATE TABLE IF NOT EXISTS investigations(
 event TEXT PRIMARY KEY REFERENCES history(event), result TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS timers(
 scope TEXT PRIMARY KEY, deadline INTEGER, published INTEGER, fired INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS lookup ON signals(scope,at);
PRAGMA user_version=1;
"""


def connect(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    if db.execute("PRAGMA user_version").fetchone()[0] > 1:
        raise ValueError("Unsupported database version")
    db.executescript(SCHEMA)
    return db


@contextmanager
def write(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise
