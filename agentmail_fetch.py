#!/usr/bin/env python3
"""
AgentMail Inbox Fetcher & Store

Fetches messages from one or more AgentMail inboxes, stores metadata + body
in SQLite, and downloads attachments to disk. Designed as the ingestion layer
for an agent that processes incoming email.

Usage:
    python agentmail_fetch.py                    # fetch all inboxes
    python agentmail_fetch.py --inbox <id>       # fetch specific inbox
    python agentmail_fetch.py --list             # list stored messages
    python agentmail_fetch.py --show <msg_uid>   # show a specific message
    python agentmail_fetch.py --pending          # show unprocessed messages
    python agentmail_fetch.py --mark-done <uid>  # mark message as processed

Storage layout:
    data/
      mail.db              # SQLite database
      attachments/          # downloaded files: {msg_uid}_{original_filename}
"""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv

# Load .env from the same directory as this script
load_dotenv(Path(__file__).parent / ".env")

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

API_BASE = os.environ.get("AGENTMAIL_API_BASE", "https://api.agentmail.to/v0")
API_KEY = os.environ["AGENTMAIL_API_KEY"]

# Support multiple inboxes: AGENTMAIL_INBOX_IDS (comma-separated) takes
# precedence, falling back to the singular AGENTMAIL_INBOX_ID for compat.
_inbox_ids_raw = os.environ.get("AGENTMAIL_INBOX_IDS", "")
if _inbox_ids_raw.strip():
    INBOX_IDS = [x.strip() for x in _inbox_ids_raw.split(",") if x.strip()]
else:
    INBOX_IDS = [os.environ["AGENTMAIL_INBOX_ID"]]

DATA_DIR = Path(__file__).parent / "data"
DB_PATH = DATA_DIR / "mail.db"
ATTACHMENTS_DIR = DATA_DIR / "attachments"

FETCH_LIMIT = int(os.environ.get("FETCH_LIMIT", "25"))


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def api_headers():
    return {"Authorization": f"Bearer {API_KEY}"}


def api_get(path: str, params: dict | None = None) -> dict:
    """GET from AgentMail API, returning parsed JSON."""
    url = f"{API_BASE}{path}"
    resp = requests.get(url, headers=api_headers(), params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def download_file(url: str, dest: Path):
    """Stream-download a file to disk."""
    resp = requests.get(url, stream=True, timeout=60)
    resp.raise_for_status()
    with open(dest, "wb") as f:
        for chunk in resp.iter_content(chunk_size=8192):
            f.write(chunk)


# ---------------------------------------------------------------------------
# Unique message ID
# ---------------------------------------------------------------------------

def make_uid(message_id: str) -> str:
    """
    Derive a short, filesystem-safe unique ID from the RFC 5322 Message-ID.
    Uses first 12 hex chars of SHA-256 — collision-free at inbox scale.
    """
    return hashlib.sha256(message_id.encode()).hexdigest()[:12]


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    uid           TEXT PRIMARY KEY,   -- 12-char hex derived from message_id
    message_id    TEXT UNIQUE,        -- RFC 5322 Message-ID (angle brackets)
    thread_id     TEXT,
    inbox_id      TEXT,
    timestamp     TEXT,               -- ISO 8601 from API
    from_addr     TEXT,
    to_addrs      TEXT,               -- JSON array
    subject       TEXT,
    preview       TEXT,
    text_body     TEXT,               -- plain text body
    html_body     TEXT,               -- HTML body
    labels        TEXT,               -- JSON array
    in_reply_to   TEXT,
    refs          TEXT,               -- JSON array of References
    raw_meta      TEXT,               -- full API response as JSON
    direction     TEXT,               -- received | sent (based on from_addr vs inbox_id)
    status        TEXT DEFAULT 'unprocessed',  -- unprocessed | reviewed | done | error
    agent_notes   TEXT,               -- agent can write notes/results here
    action        TEXT,               -- recommended action: reply | forward | note_only | no_action | NA
    draft         TEXT,               -- JSON: generated content for the action (reply text, fwd address, etc.)
    fetched_at    TEXT,
    processed_at  TEXT
);

CREATE TABLE IF NOT EXISTS attachments (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    msg_uid         TEXT REFERENCES messages(uid),
    attachment_id   TEXT,
    filename        TEXT,              -- original filename
    stored_filename TEXT,              -- filename on disk (includes msg_uid)
    content_type    TEXT,
    size            INTEGER,
    content_id      TEXT,
    downloaded      INTEGER DEFAULT 0  -- 0 = pending, 1 = downloaded
);

CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(status);
CREATE INDEX IF NOT EXISTS idx_messages_timestamp ON messages(timestamp);
CREATE INDEX IF NOT EXISTS idx_messages_inbox ON messages(inbox_id);
CREATE INDEX IF NOT EXISTS idx_attachments_msg ON attachments(msg_uid);
"""


def init_db() -> sqlite3.Connection:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    ATTACHMENTS_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    # Migrate existing DBs: add new columns if missing
    for col in ("action", "draft", "direction"):
        try:
            conn.execute(f"ALTER TABLE messages ADD COLUMN {col} TEXT")
        except sqlite3.OperationalError:
            pass  # column already exists
    # Backfill direction for existing rows that don't have it yet
    conn.execute("""
        UPDATE messages SET direction = 'sent',
            status = 'done', action = 'NA'
        WHERE direction IS NULL AND inbox_id IS NOT NULL
            AND from_addr LIKE '%' || inbox_id || '%'
    """)
    conn.execute("""
        UPDATE messages SET direction = 'received'
        WHERE direction IS NULL
    """)
    conn.commit()
    return conn


def msg_exists(conn: sqlite3.Connection, message_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM messages WHERE message_id = ?", (message_id,)
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def short_inbox(inbox_id: str) -> str:
    """Return just the local part of an inbox address for display."""
    return inbox_id.split("@")[0] if "@" in inbox_id else inbox_id


# ---------------------------------------------------------------------------
# Fetch pipeline
# ---------------------------------------------------------------------------

def fetch_message_list(inbox_id: str, limit: int = FETCH_LIMIT) -> list[dict]:
    """Fetch message list (metadata only, no body) for a specific inbox."""
    all_messages = []
    params = {"limit": limit}

    while True:
        data = api_get(f"/inboxes/{inbox_id}/messages", params=params)
        all_messages.extend(data.get("messages", []))
        token = data.get("next_page_token")
        if not token or len(data.get("messages", [])) < limit:
            break
        params["page_token"] = token

    return all_messages


def fetch_message_detail(inbox_id: str, message_id: str) -> dict:
    """Fetch single message with full body (text + html)."""
    encoded_id = quote(message_id, safe="")
    return api_get(f"/inboxes/{inbox_id}/messages/{encoded_id}")


def fetch_attachment_url(inbox_id: str, message_id: str, attachment_id: str) -> dict:
    """Get signed download URL for an attachment."""
    encoded_msg = quote(message_id, safe="")
    return api_get(
        f"/inboxes/{inbox_id}/messages/{encoded_msg}/attachments/{attachment_id}"
    )


def sanitize_filename(name: str) -> str:
    """Remove characters that are problematic in filenames."""
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name)


def detect_direction(from_addr: str, inbox_id: str) -> str:
    """Determine if a message is 'sent' or 'received' based on from address."""
    if inbox_id and inbox_id in (from_addr or ""):
        return "sent"
    return "received"


def store_message(conn: sqlite3.Connection, detail: dict) -> str:
    """Store a fully-fetched message. Returns the uid."""
    message_id = detail["message_id"]
    uid = make_uid(message_id)
    now = datetime.now(timezone.utc).isoformat()
    from_addr = detail.get("from", "")
    inbox_id = detail.get("inbox_id", "")
    direction = detect_direction(from_addr, inbox_id)

    # Sent messages get status=done and action=NA (no processing needed)
    if direction == "sent":
        status = "done"
        action = "NA"
    else:
        status = "unprocessed"
        action = None

    conn.execute(
        """INSERT OR IGNORE INTO messages
           (uid, message_id, thread_id, inbox_id, timestamp, from_addr,
            to_addrs, subject, preview, text_body, html_body, labels,
            in_reply_to, refs, raw_meta, direction, status, action, fetched_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            uid,
            message_id,
            detail.get("thread_id"),
            inbox_id,
            detail.get("timestamp"),
            from_addr,
            json.dumps(detail.get("to", [])),
            detail.get("subject"),
            detail.get("preview"),
            detail.get("text") or detail.get("extracted_text"),
            detail.get("html") or detail.get("extracted_html"),
            json.dumps(detail.get("labels", [])),
            detail.get("in_reply_to"),
            json.dumps(detail.get("references", [])),
            json.dumps(detail),
            direction,
            status,
            action,
            now,
        ),
    )

    # Store attachment metadata
    for att in detail.get("attachments", []):
        orig_name = att.get("filename") or f"attachment_{att['attachment_id'][:8]}"
        stored_name = f"{uid}_{sanitize_filename(orig_name)}"
        conn.execute(
            """INSERT OR IGNORE INTO attachments
               (msg_uid, attachment_id, filename, stored_filename,
                content_type, size, content_id)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                uid,
                att["attachment_id"],
                orig_name,
                stored_name,
                att.get("content_type"),
                att.get("size"),
                att.get("content_id"),
            ),
        )

    conn.commit()
    return uid


def download_attachments(conn: sqlite3.Connection, uid: str, inbox_id: str, message_id: str):
    """Download all pending attachments for a message."""
    rows = conn.execute(
        "SELECT * FROM attachments WHERE msg_uid = ? AND downloaded = 0", (uid,)
    ).fetchall()

    for row in rows:
        try:
            info = fetch_attachment_url(inbox_id, message_id, row["attachment_id"])
            download_url = info.get("download_url")
            if not download_url:
                print(f"  [warn] No download_url for {row['filename']}")
                continue

            dest = ATTACHMENTS_DIR / row["stored_filename"]
            print(f"  downloading: {row['filename']} ({row['size']} bytes) → {dest.name}")
            download_file(download_url, dest)

            conn.execute(
                "UPDATE attachments SET downloaded = 1 WHERE id = ?", (row["id"],)
            )
            conn.commit()
        except Exception as e:
            print(f"  [error] Failed to download {row['filename']}: {e}")


# ---------------------------------------------------------------------------
# Main fetch flow
# ---------------------------------------------------------------------------

def fetch_new_messages(inbox_ids: list[str] | None = None, quiet: bool = False) -> int:
    """Fetch all messages from specified inboxes (default: all configured).
    Returns the number of new messages stored."""
    if inbox_ids is None:
        inbox_ids = INBOX_IDS

    conn = init_db()
    total_new = 0

    for inbox_id in inbox_ids:
        if not quiet:
            print(f"\nFetching message list from {inbox_id}...")
        messages = fetch_message_list(inbox_id)
        if not quiet:
            print(f"Found {len(messages)} messages in {short_inbox(inbox_id)}")

        new_count = 0
        for msg in messages:
            message_id = msg["message_id"]
            if msg_exists(conn, message_id):
                if not quiet:
                    print(f"  [skip] {msg['subject'][:60]}")
                continue

            if not quiet:
                print(f"  [new]  {msg['subject'][:60]}")
            detail = fetch_message_detail(inbox_id, message_id)
            uid = store_message(conn, detail)
            new_count += 1

            if detail.get("attachments"):
                download_attachments(conn, uid, inbox_id, message_id)

            time.sleep(0.2)  # gentle rate limiting

        total_new += new_count
        if not quiet:
            print(f"{new_count} new messages from {short_inbox(inbox_id)}")

    if not quiet:
        print(f"\nDone. {total_new} new messages stored. DB: {DB_PATH}")
    conn.close()
    return total_new


# ---------------------------------------------------------------------------
# Query helpers
# ---------------------------------------------------------------------------

def list_messages(inbox_id: str | None = None, include_sent: bool = False):
    conn = init_db()

    query = """SELECT uid, inbox_id, direction, timestamp, from_addr, subject, status, action, text_body,
                  agent_notes, draft,
                  (SELECT COUNT(*) FROM attachments WHERE msg_uid = m.uid) as att_count
           FROM messages m"""
    conditions = []
    params = []
    if not include_sent:
        conditions.append("direction = 'received'")
    if inbox_id:
        conditions.append("inbox_id = ?")
        params.append(inbox_id)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " ORDER BY timestamp DESC"

    rows = conn.execute(query, params).fetchall()

    if not rows:
        print("No messages stored yet.")
        return

    print(f"{'UID':<14} {'Inbox':<18} {'Dir':<5} {'Date':<22} {'Status':<13} {'Action':<12} {'Att':>3}  {'From':<30} {'Subject'}")
    print("-" * 170)
    for r in rows:
        ts = r["timestamp"][:19] if r["timestamp"] else "?"
        frm = (r["from_addr"] or "?")[:30]
        subj = (r["subject"] or "")[:50]
        inbox = short_inbox(r["inbox_id"] or "?")[:18]
        dirn = "IN" if r["direction"] == "received" else "OUT"
        act = (r["action"] or "")[:12]
        print(f"{r['uid']:<14} {inbox:<18} {dirn:<6} {ts:<22} {r['status']:<13} {act:<12} {r['att_count']:>3}  {frm:<30} {subj}")

        # Show agent note summary if present
        notes = r["agent_notes"] or ""
        if notes:
            try:
                note_data = json.loads(notes)
                summary = note_data.get("summary", "")
            except (json.JSONDecodeError, TypeError):
                summary = notes
            if summary:
                print(f"  {'Note:':<12} {summary[:120]}")

        # Show draft content if present (reply text or forward details)
        draft_str = r["draft"] or ""
        if draft_str:
            try:
                draft_data = json.loads(draft_str)
                action = r["action"] or ""
                if action == "reply":
                    reply_text = draft_data.get("text", "")
                    # Show first 2 lines of reply, truncated
                    lines = reply_text.strip().splitlines()[:2]
                    preview = " | ".join(l.strip() for l in lines)[:120]
                    print(f"  {'Draft reply:':<12} {preview}")
                elif action == "forward":
                    fwd_to = draft_data.get("to", "?")
                    fwd_note = draft_data.get("note", "")[:80]
                    print(f"  {'Fwd to:':<12} {fwd_to}  {fwd_note}")
                elif action == "note_only":
                    pass  # already shown in agent_notes above
            except (json.JSONDecodeError, TypeError):
                pass

        print()

    conn.close()


def print_schema():
    """Print the database schema in a readable format."""
    conn = init_db()
    # Get actual schema from sqlite_master
    tables = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    indexes = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL ORDER BY name"
    ).fetchall()
    conn.close()

    print("Database:", DB_PATH)
    print()
    for t in tables:
        print(t["sql"] + ";")
        print()
    if indexes:
        print("-- Indexes")
        for idx in indexes:
            print(idx["sql"] + ";")
        print()


def export_csv(inbox_id: str | None = None, include_sent: bool = False,
               outfile: str | None = None):
    """Export the messages table as CSV, to stdout or a file."""
    conn = init_db()

    query = "SELECT * FROM messages m"
    conditions = []
    params = []
    if not include_sent:
        conditions.append("direction = 'received'")
    if inbox_id:
        conditions.append("inbox_id = ?")
        params.append(inbox_id)
    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += " ORDER BY timestamp DESC"

    rows = conn.execute(query, params).fetchall()
    if not rows:
        print("No messages to export.")
        conn.close()
        return

    columns = rows[0].keys()

    if outfile:
        f = open(outfile, "w", newline="")
    else:
        f = sys.stdout

    writer = csv.writer(f)
    writer.writerow(columns)
    for r in rows:
        writer.writerow([r[col] for col in columns])

    if outfile:
        f.close()
        print(f"Exported {len(rows)} messages to {outfile}")

    conn.close()


def show_message(uid: str):
    conn = init_db()
    row = conn.execute("SELECT * FROM messages WHERE uid = ?", (uid,)).fetchone()
    if not row:
        print(f"No message with uid={uid}")
        return

    print(f"UID:       {row['uid']}")
    print(f"MessageID: {row['message_id']}")
    print(f"Inbox:     {row['inbox_id']}")
    print(f"Thread:    {row['thread_id']}")
    print(f"Date:      {row['timestamp']}")
    print(f"From:      {row['from_addr']}")
    print(f"To:        {row['to_addrs']}")
    print(f"Subject:   {row['subject']}")
    print(f"Status:    {row['status']}")
    print(f"Labels:    {row['labels']}")
    if row["in_reply_to"]:
        print(f"ReplyTo:   {row['in_reply_to']}")
    print()

    # Attachments
    atts = conn.execute(
        "SELECT * FROM attachments WHERE msg_uid = ?", (uid,)
    ).fetchall()
    if atts:
        print("Attachments:")
        for a in atts:
            dl = "✓" if a["downloaded"] else "✗"
            print(f"  [{dl}] {a['stored_filename']} ({a['content_type']}, {a['size']} bytes)")
        print()

    # Body (text, truncated for display)
    body = row["text_body"] or ""
    if body:
        lines = body.splitlines()
        preview_lines = lines[:40]
        print("Body (text):")
        print("-" * 60)
        print("\n".join(preview_lines))
        if len(lines) > 40:
            print(f"\n... ({len(lines) - 40} more lines)")
    else:
        print("(no text body)")

    # Action & agent note
    action = row["action"] or ""
    if action:
        print()
        print(f"Action:    {action}")

    notes = row["agent_notes"] or ""
    if notes:
        try:
            note_data = json.loads(notes)
            print()
            print("Agent Note:")
            print("-" * 60)
            for k, v in note_data.items():
                if isinstance(v, list):
                    print(f"  {k}: {', '.join(str(i) for i in v) if v else '(none)'}")
                else:
                    print(f"  {k}: {v}")
        except (json.JSONDecodeError, TypeError):
            print(f"\nAgent Note: {notes}")

    # Draft (proposed reply/forward)
    draft_str = row["draft"] or ""
    if draft_str:
        try:
            draft_data = json.loads(draft_str)
            print()
            if action == "reply":
                print("Draft Reply:")
                print("-" * 60)
                print(draft_data.get("text", "(empty)"))
            elif action == "forward":
                print(f"Forward To: {draft_data.get('to', '?')}")
                print()
                print("Forward Note:")
                print("-" * 60)
                print(draft_data.get("note", draft_data.get("text", "(empty)")))
            else:
                print("Draft:")
                print("-" * 60)
                print(json.dumps(draft_data, indent=2))
        except (json.JSONDecodeError, TypeError):
            print(f"\nDraft: {draft_str}")

    conn.close()


def list_pending(inbox_id: str | None = None):
    conn = init_db()

    query = """SELECT uid, inbox_id, timestamp, from_addr, subject,
                  (SELECT COUNT(*) FROM attachments WHERE msg_uid = m.uid) as att_count
           FROM messages m WHERE status = 'unprocessed' AND direction = 'received'"""
    params = []
    if inbox_id:
        query += " AND inbox_id = ?"
        params.append(inbox_id)
    query += " ORDER BY timestamp ASC"

    rows = conn.execute(query, params).fetchall()

    if not rows:
        print("No unprocessed messages.")
        return

    print(f"{len(rows)} unprocessed message(s):\n")
    for r in rows:
        ts = r["timestamp"][:19] if r["timestamp"] else "?"
        inbox = short_inbox(r["inbox_id"] or "?")
        print(f"  {r['uid']}  [{inbox}]  {ts}  {r['from_addr']}  {r['subject'][:50]}")
        if r["att_count"]:
            print(f"  {'':>14}  ({r['att_count']} attachment(s))")

    conn.close()


def mark_done(uids: list[str], notes: str | None = None):
    """Mark one or more messages as done by UID."""
    conn = init_db()
    now = datetime.now(timezone.utc).isoformat()
    for uid in uids:
        row = conn.execute("SELECT uid FROM messages WHERE uid = ?", (uid,)).fetchone()
        if not row:
            print(f"No message with uid={uid}, skipping.")
            continue
        conn.execute(
            "UPDATE messages SET status = 'done', processed_at = ? WHERE uid = ?",
            (now, uid),
        )
        print(f"Marked {uid} as done.")
    conn.commit()
    conn.close()


def mark_done_all(inbox_id: str | None = None):
    """Mark all reviewed messages as done."""
    conn = init_db()
    now = datetime.now(timezone.utc).isoformat()

    query = "UPDATE messages SET status = 'done', processed_at = ? WHERE status = 'reviewed'"
    params = [now]
    if inbox_id:
        query += " AND inbox_id = ?"
        params.append(inbox_id)

    cursor = conn.execute(query, params)
    count = cursor.rowcount
    conn.commit()
    conn.close()

    if count:
        print(f"Marked {count} reviewed message(s) as done.")
    else:
        print("No reviewed messages to mark.")


# ---------------------------------------------------------------------------
# Agent processing interface
# ---------------------------------------------------------------------------

def get_unprocessed(conn: sqlite3.Connection | None = None, inbox_id: str | None = None) -> list[dict]:
    """
    Returns unprocessed messages as plain dicts — ready to hand to an agent.
    Each dict includes: uid, message_id, inbox_id, from, to, subject, text_body,
    attachments (list of {filename, stored_filename, content_type, path}).
    Optionally filter by inbox_id.
    """
    own_conn = conn is None
    if own_conn:
        conn = init_db()

    query = "SELECT * FROM messages WHERE status = 'unprocessed' AND direction = 'received'"
    params = []
    if inbox_id:
        query += " AND inbox_id = ?"
        params.append(inbox_id)
    query += " ORDER BY timestamp ASC"

    rows = conn.execute(query, params).fetchall()

    results = []
    for r in rows:
        atts = conn.execute(
            "SELECT * FROM attachments WHERE msg_uid = ?", (r["uid"],)
        ).fetchall()

        results.append({
            "uid": r["uid"],
            "message_id": r["message_id"],
            "inbox_id": r["inbox_id"],
            "thread_id": r["thread_id"],
            "from": r["from_addr"],
            "to": json.loads(r["to_addrs"]) if r["to_addrs"] else [],
            "subject": r["subject"],
            "timestamp": r["timestamp"],
            "labels": json.loads(r["labels"]) if r["labels"] else [],
            "text_body": r["text_body"],
            "html_body": r["html_body"],
            "in_reply_to": r["in_reply_to"],
            "attachments": [
                {
                    "filename": a["filename"],
                    "stored_filename": a["stored_filename"],
                    "content_type": a["content_type"],
                    "size": a["size"],
                    "path": str(ATTACHMENTS_DIR / a["stored_filename"]) if a["downloaded"] else None,
                }
                for a in atts
            ],
        })

    if own_conn:
        conn.close()

    return results


def update_status(uid: str, status: str, notes: str | None = None,
                   action: str | None = None, draft: str | None = None):
    """Update message processing status. Called by agent after processing."""
    conn = init_db()
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """UPDATE messages SET status = ?, processed_at = ?, agent_notes = ?,
           action = ?, draft = ? WHERE uid = ?""",
        (status, now, notes, action, draft, uid),
    )
    conn.commit()
    conn.close()


def get_reviewed(conn: sqlite3.Connection | None = None, inbox_id: str | None = None) -> list[dict]:
    """Return messages in 'reviewed' status with action reply or forward (need approval)."""
    own_conn = conn is None
    if own_conn:
        conn = init_db()

    query = "SELECT * FROM messages WHERE status = 'reviewed' AND action IN ('reply', 'forward')"
    params = []
    if inbox_id:
        query += " AND inbox_id = ?"
        params.append(inbox_id)
    query += " ORDER BY timestamp ASC"

    rows = conn.execute(query, params).fetchall()
    results = [dict(r) for r in rows]

    if own_conn:
        conn.close()

    return results


def list_reviewed_json(inbox_id: str | None = None):
    """Print reviewed messages as JSON array — structured output for agents.
    Includes all reviewed messages (reply, forward, note_only, no_action)."""
    conn = init_db()

    query = "SELECT uid, inbox_id, timestamp, from_addr, subject, action, agent_notes, draft FROM messages WHERE status = 'reviewed'"
    params = []
    if inbox_id:
        query += " AND inbox_id = ?"
        params.append(inbox_id)
    query += " ORDER BY timestamp ASC"

    rows = conn.execute(query, params).fetchall()
    conn.close()

    records = []
    for r in rows:
        rec = {
            "uid": r["uid"],
            "inbox_id": r["inbox_id"],
            "timestamp": r["timestamp"],
            "from": r["from_addr"],
            "subject": r["subject"],
            "action": r["action"],
        }
        # Parse JSON fields
        if r["agent_notes"]:
            try:
                rec["note"] = json.loads(r["agent_notes"])
            except (json.JSONDecodeError, TypeError):
                rec["note"] = r["agent_notes"]
        if r["draft"]:
            try:
                rec["draft"] = json.loads(r["draft"])
            except (json.JSONDecodeError, TypeError):
                rec["draft"] = r["draft"]

        records.append(rec)

    print(json.dumps(records, indent=2))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="AgentMail Inbox Fetcher & Store")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--list", action="store_true", help="List stored messages")
    group.add_argument("--show", metavar="UID", help="Show a specific message")
    group.add_argument("--pending", action="store_true", help="Show unprocessed messages")
    group.add_argument("--mark-done", nargs="+", metavar="UID",
                       help="Mark one or more messages as done")
    group.add_argument("--mark-done-all", action="store_true",
                       help="Mark all reviewed messages as done")
    group.add_argument("--fetch", action="store_true", help="Fetch new messages (default)")
    group.add_argument("--inboxes", action="store_true",
                       help="List configured inbox IDs")
    group.add_argument("--check", action="store_true",
                       help="Fetch and check for new mail. Prints true/false, exits 0/1")
    group.add_argument("--schema", action="store_true", help="Print database schema")
    group.add_argument("--reviewed", action="store_true",
                       help="Output reviewed messages as JSON (for agent consumption)")
    group.add_argument("--csv", nargs="?", const="-", metavar="FILE",
                       help="Export messages as CSV (to FILE, or stdout if omitted)")
    parser.add_argument("--inbox", metavar="ID", help="Filter to a specific inbox ID")
    parser.add_argument("--all", action="store_true", help="Include sent messages in --list")


    args = parser.parse_args()

    if args.schema:
        print_schema()
    elif args.reviewed:
        list_reviewed_json(inbox_id=args.inbox)
    elif args.csv is not None:
        outfile = None if args.csv == "-" else args.csv
        export_csv(inbox_id=args.inbox, include_sent=args.all, outfile=outfile)
    elif args.list:
        list_messages(inbox_id=args.inbox, include_sent=args.all)
    elif args.show:
        show_message(args.show)
    elif args.pending:
        list_pending(inbox_id=args.inbox)
    elif args.mark_done:
        mark_done(args.mark_done)
    elif args.mark_done_all:
        mark_done_all(inbox_id=args.inbox)
    elif args.inboxes:
        for inbox_id in INBOX_IDS:
            print(inbox_id)
    elif args.check:
        inbox_ids = [args.inbox] if args.inbox else None
        count = fetch_new_messages(inbox_ids=inbox_ids, quiet=True)
        print(count)
        sys.exit(0 if count > 0 else 1)
    else:
        # Fetch: use --inbox to target one, otherwise fetch all
        inbox_ids = [args.inbox] if args.inbox else None
        fetch_new_messages(inbox_ids=inbox_ids)


if __name__ == "__main__":
    main()
