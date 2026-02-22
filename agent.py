#!/usr/bin/env python3
"""
AgentMail Processing Agent

Reads unprocessed messages from the local mail store, sends each to Claude
for analysis, and executes the resulting actions (reply, summarize, flag, etc.).

Workflow:
    1. python agent.py --dry-run           # analyze all, store recommendations
    2. python agent.py --review            # see pending approvals
    3. python agent.py --approve           # interactive approve each reply/forward
       python agent.py --approve <uid>     # approve a specific message
       python agent.py --approve-all       # approve all pending

Direct mode (skips review):
    python agent.py                        # analyze + execute immediately

Architecture:
    agentmail_fetch.py  →  mail.db  →  agent.py  →  Claude API  →  actions
         (ingestion)       (store)      (processing)               (reply / log)
"""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import anthropic
import requests
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / ".env")

import agentmail_fetch as fetch

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-4-5")
MAX_BODY_CHARS = 12000
MAX_ATTACHMENT_READ = 50000

RESULTS_DIR = fetch.DATA_DIR / "results"

# AgentMail API (reuse from fetcher)
API_BASE = fetch.API_BASE
API_KEY = fetch.API_KEY

def resolve_anthropic_key() -> str | None:
    return os.environ.get("ANTHROPIC_API_KEY")

# ---------------------------------------------------------------------------
# Tool definitions for Claude
# ---------------------------------------------------------------------------

TOOLS = [
    {
        "name": "reply_to_email",
        "description": (
            "Send a reply to the current email. The reply will be sent from the "
            "agent's inbox back to the original sender. Use this when the email "
            "requests a response, asks a question, or when a reply would be helpful."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "text": {
                    "type": "string",
                    "description": "Plain text body of the reply",
                },
                "html": {
                    "type": "string",
                    "description": "Optional HTML body of the reply. If omitted, text is used.",
                },
            },
            "required": ["text"],
        },
    },
    {
        "name": "forward_email",
        "description": (
            "Forward the current email to another address with an optional note. "
            "Use this when the email contains content meant for someone else, "
            "when the instructions say to forward, or when the email needs to be "
            "brought to the system owner's attention (forward to their personal email)."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "to": {
                    "type": "string",
                    "description": "Email address to forward to",
                },
                "note": {
                    "type": "string",
                    "description": "Optional note to prepend to the forwarded message",
                },
            },
            "required": ["to"],
        },
    },
    {
        "name": "save_note",
        "description": (
            "Save a structured note/summary about this email for the user's review. "
            "Use this for every email — even if you also reply or forward."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "summary": {
                    "type": "string",
                    "description": "1-3 sentence summary of the email content",
                },
                "category": {
                    "type": "string",
                    "enum": [
                        "newsletter",
                        "personal",
                        "actionable",
                        "notification",
                        "spam",
                        "bounce",
                        "other",
                    ],
                    "description": "Category of the email",
                },
                "priority": {
                    "type": "string",
                    "enum": ["high", "normal", "low"],
                    "description": "Priority level",
                },
                "action_items": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "List of action items extracted from the email, if any",
                },
                "key_links": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Notable URLs found in the email",
                },
            },
            "required": ["summary", "category", "priority"],
        },
    },
    {
        "name": "no_action",
        "description": (
            "Explicitly mark that no action is needed for this email beyond logging. "
            "Use for spam, bounces, or messages that need no response."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "reason": {
                    "type": "string",
                    "description": "Brief reason why no action is needed",
                },
            },
            "required": ["reason"],
        },
    },
]

# ---------------------------------------------------------------------------
# System prompt
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """\
You are an email processing agent for the user's AgentMail inbox \
({inbox_id}). Your job is to analyze each incoming email \
and take appropriate action.

## Your capabilities
- **reply_to_email**: Send a reply back to the sender
- **forward_email**: Forward the message to another address
- **save_note**: Record a summary, category, priority, and action items
- **no_action**: Mark the email as needing no response

## Guidelines

1. **Always call save_note** for every email — this creates the processing record.
2. Only call reply_to_email if the email genuinely warrants a response \
   (a question directed at the user, a request, an introduction, etc.). \
   Do NOT reply to newsletters, automated notifications, bounces, or bulk mail.
3. When replying, write in a friendly but concise style. Sign as "Agent Zero" \
   and note that this is an automated response from the user's AI assistant.
4. If the email contains explicit instructions (e.g., "forward this to X", \
   "reply saying Y"), follow them.
5. If an email needs the user's personal attention, forward it to {user_email}.
6. For newsletters and forwarded articles, extract the key thesis and any \
   notable links in your save_note.
7. Classify priority:
   - **high**: requires user's personal attention or has a deadline
   - **normal**: useful information, standard correspondence
   - **low**: bulk mail, notifications, bounces

## Context
- The user's personal email: {user_email}
- Current date: {current_date}
- You will receive the email metadata and body. Attachments are described \
  but their content may be included if they are text-readable.
"""

# ---------------------------------------------------------------------------
# Email → LLM message formatting
# ---------------------------------------------------------------------------

def format_email_for_llm(msg: dict) -> str:
    """Format a message dict into a text block for the LLM."""
    parts = []
    parts.append(f"From: {msg['from']}")
    parts.append(f"To: {', '.join(msg['to'])}")
    parts.append(f"Date: {msg['timestamp']}")
    parts.append(f"Subject: {msg['subject']}")
    parts.append(f"Inbox: {msg['inbox_id']}")
    if msg.get("in_reply_to"):
        parts.append(f"In-Reply-To: {msg['in_reply_to']}")
    parts.append("")

    # Body
    body = msg.get("text_body") or ""
    if len(body) > MAX_BODY_CHARS:
        body = body[:MAX_BODY_CHARS] + f"\n\n[... truncated, {len(body)} chars total]"
    parts.append(body)

    # Attachments
    if msg.get("attachments"):
        parts.append("\n--- Attachments ---")
        for att in msg["attachments"]:
            size_kb = (att.get("size") or 0) / 1024
            parts.append(f"  [{att['content_type']}] {att['filename']} ({size_kb:.1f} KB)")
            # Include content of text-readable attachments
            if att.get("path") and att["content_type"] in (
                "text/plain", "text/csv", "text/markdown", "text/html",
                "application/json", "message/rfc822", "message/delivery-status",
            ):
                try:
                    content = Path(att["path"]).read_text(errors="replace")
                    if len(content) > MAX_ATTACHMENT_READ:
                        content = content[:MAX_ATTACHMENT_READ] + "\n[... truncated]"
                    parts.append(f"  --- Content of {att['filename']} ---")
                    parts.append(content)
                except Exception:
                    pass

    return "\n".join(parts)

# ---------------------------------------------------------------------------
# Action executors
# ---------------------------------------------------------------------------

def execute_reply(msg: dict, tool_input: dict, dry_run: bool = False) -> str:
    """Send a reply via AgentMail API. Uses the message's own inbox_id."""
    inbox_id = msg["inbox_id"]
    if dry_run:
        return f"[DRY RUN] Would reply to {msg['from']} via {inbox_id}:\n{tool_input['text'][:200]}"

    encoded_msg_id = quote(msg["message_id"], safe="")
    url = f"{API_BASE}/inboxes/{inbox_id}/messages/{encoded_msg_id}/reply"

    payload = {"text": tool_input["text"]}
    if tool_input.get("html"):
        payload["html"] = tool_input["html"]

    resp = requests.post(
        url,
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    result = resp.json()
    return f"Reply sent via {inbox_id} (message_id={result.get('message_id')})"


def execute_forward(msg: dict, tool_input: dict, dry_run: bool = False) -> str:
    """Forward via AgentMail send endpoint. Uses the message's own inbox_id."""
    inbox_id = msg["inbox_id"]
    if dry_run:
        return f"[DRY RUN] Would forward to {tool_input['to']} via {inbox_id}"

    url = f"{API_BASE}/inboxes/{inbox_id}/messages/send"

    note = tool_input.get("note", "")
    fwd_body = f"{note}\n\n---------- Forwarded message ----------\n"
    fwd_body += f"From: {msg['from']}\n"
    fwd_body += f"Date: {msg['timestamp']}\n"
    fwd_body += f"Subject: {msg['subject']}\n\n"
    fwd_body += msg.get("text_body") or "(no text body)"

    payload = {
        "to": tool_input["to"],
        "subject": f"Fwd: {msg['subject']}",
        "text": fwd_body,
    }

    resp = requests.post(
        url,
        headers={"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"},
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    result = resp.json()
    return f"Forwarded to {tool_input['to']} via {inbox_id} (message_id={result.get('message_id')})"


def save_result(uid: str, result: dict):
    """Save the full processing result as JSON."""
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / f"{uid}.json"
    path.write_text(json.dumps(result, indent=2))


# ---------------------------------------------------------------------------
# Derive action + draft from tool calls
# ---------------------------------------------------------------------------

def derive_action_and_draft(result: dict) -> tuple[str, dict]:
    """
    Determine the primary action and draft content from the processing result.
    Priority: reply > forward > note_only > no_action.
    Returns (action_str, draft_dict).
    """
    action = "note_only"
    draft = {}

    for act in result.get("actions", []):
        tool = act["tool"]
        inp = act["input"]

        if tool == "reply_to_email":
            action = "reply"
            draft = {"to": result["from"], "text": inp["text"]}
            if inp.get("html"):
                draft["html"] = inp["html"]

        elif tool == "forward_email" and action != "reply":
            action = "forward"
            draft = {"to": inp["to"]}
            if inp.get("note"):
                draft["note"] = inp["note"]

        elif tool == "no_action" and action == "note_only":
            action = "no_action"
            draft = {"reason": inp.get("reason", "")}

    # If only save_note, use it as the draft
    if action == "note_only" and result.get("note"):
        draft = result["note"]

    return action, draft


# ---------------------------------------------------------------------------
# Core processing loop
# ---------------------------------------------------------------------------

def process_message(
    msg: dict,
    client: anthropic.Anthropic,
    dry_run: bool = False,
) -> dict:
    """
    Send a single message to Claude for analysis and execute resulting actions.
    Returns a result dict with all actions taken.
    """
    uid = msg["uid"]
    inbox_id = msg["inbox_id"]
    email_text = format_email_for_llm(msg)
    current_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    print(f"\n{'='*70}")
    print(f"Processing: {uid}  [{fetch.short_inbox(inbox_id)}]  {msg['subject'][:50]}")
    print(f"  From: {msg['from']}")
    print(f"{'='*70}")

    # Call Claude with tools — system prompt uses this message's inbox_id
    user_email = os.environ.get("USER_EMAIL", "unknown")
    system = SYSTEM_PROMPT.format(
        current_date=current_date,
        user_email=user_email,
        inbox_id=inbox_id,
    )
    messages = [{"role": "user", "content": f"Process this email:\n\n{email_text}"}]

    result = {
        "uid": uid,
        "inbox_id": inbox_id,
        "subject": msg["subject"],
        "from": msg["from"],
        "timestamp": msg["timestamp"],
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "actions": [],
        "note": None,
        "action": None,
        "draft": None,
        "error": None,
    }

    # Agentic tool-use loop: Claude may call multiple tools
    max_turns = 5
    for turn in range(max_turns):
        response = client.messages.create(
            model=MODEL,
            max_tokens=2048,
            system=system,
            tools=TOOLS,
            messages=messages,
        )

        # Collect text blocks
        for block in response.content:
            if block.type == "text" and block.text.strip():
                print(f"  [thinking] {block.text[:150]}")

        # If no tool use, we're done
        tool_uses = [b for b in response.content if b.type == "tool_use"]
        if not tool_uses:
            break

        # Execute each tool call
        tool_results = []
        for tool_use in tool_uses:
            name = tool_use.name
            inp = tool_use.input
            action_record = {"tool": name, "input": inp, "result": None}

            print(f"  [{name}]", end="")

            if name == "reply_to_email":
                r = execute_reply(msg, inp, dry_run)
                action_record["result"] = r
                print(f" → {r}")

            elif name == "forward_email":
                r = execute_forward(msg, inp, dry_run)
                action_record["result"] = r
                print(f" → {r}")

            elif name == "save_note":
                result["note"] = inp
                action_record["result"] = "Note saved"
                cat = inp.get("category", "?")
                pri = inp.get("priority", "?")
                print(f" [{cat}/{pri}] {inp.get('summary', '')[:80]}")
                if inp.get("action_items"):
                    for item in inp["action_items"]:
                        print(f"    → {item}")

            elif name == "no_action":
                action_record["result"] = f"No action: {inp.get('reason', '')}"
                print(f" → {inp.get('reason', '')}")

            else:
                action_record["result"] = f"Unknown tool: {name}"
                print(f" → unknown tool")

            result["actions"].append(action_record)
            tool_results.append({
                "type": "tool_result",
                "tool_use_id": tool_use.id,
                "content": action_record["result"],
            })

        # Feed tool results back for next turn
        messages.append({"role": "assistant", "content": response.content})
        messages.append({"role": "user", "content": tool_results})

        # If model signaled stop, break
        if response.stop_reason == "end_turn":
            break

    # Derive action + draft from the tool calls
    action, draft = derive_action_and_draft(result)
    result["action"] = action
    result["draft"] = draft

    return result


def process_all(
    dry_run: bool = False,
    target_uid: str | None = None,
    reprocess: bool = False,
    inbox_id: str | None = None,
):
    """Process unprocessed messages (or a specific uid). Optionally filter by inbox."""
    api_key = resolve_anthropic_key()
    if not api_key:
        print("Error: No Anthropic API key found. Set ANTHROPIC_API_KEY in .env")
        return
    client = anthropic.Anthropic(api_key=api_key)
    conn = fetch.init_db()

    if target_uid:
        # Fetch specific message
        if reprocess:
            row = conn.execute(
                "SELECT * FROM messages WHERE uid = ?", (target_uid,)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM messages WHERE uid = ? AND status = 'unprocessed'",
                (target_uid,),
            ).fetchone()

        if not row:
            print(f"No {'message' if reprocess else 'unprocessed message'} with uid={target_uid}")
            conn.close()
            return

        # Build the same dict format as get_unprocessed
        atts = conn.execute(
            "SELECT * FROM attachments WHERE msg_uid = ?", (target_uid,)
        ).fetchall()
        messages = [{
            "uid": row["uid"],
            "message_id": row["message_id"],
            "inbox_id": row["inbox_id"],
            "thread_id": row["thread_id"],
            "from": row["from_addr"],
            "to": json.loads(row["to_addrs"]) if row["to_addrs"] else [],
            "subject": row["subject"],
            "timestamp": row["timestamp"],
            "labels": json.loads(row["labels"]) if row["labels"] else [],
            "text_body": row["text_body"],
            "html_body": row["html_body"],
            "in_reply_to": row["in_reply_to"],
            "attachments": [{
                "filename": a["filename"],
                "stored_filename": a["stored_filename"],
                "content_type": a["content_type"],
                "size": a["size"],
                "path": str(fetch.ATTACHMENTS_DIR / a["stored_filename"]) if a["downloaded"] else None,
            } for a in atts],
        }]
    else:
        messages = fetch.get_unprocessed(conn, inbox_id=inbox_id)

    conn.close()

    if not messages:
        print("No unprocessed messages.")
        return

    print(f"Processing {len(messages)} message(s)..." + (" [DRY RUN]" if dry_run else ""))

    for msg in messages:
        try:
            result = process_message(msg, client, dry_run)
            save_result(msg["uid"], result)

            notes_str = json.dumps(result.get("note")) if result.get("note") else None
            action = result.get("action")
            draft_str = json.dumps(result.get("draft")) if result.get("draft") else None

            if dry_run:
                # Store analysis but mark as reviewed (pending approval)
                fetch.update_status(msg["uid"], "reviewed", notes_str,
                                    action=action, draft=draft_str)
            else:
                # Direct mode: already executed, mark done
                fetch.update_status(msg["uid"], "done", notes_str,
                                    action=action, draft=draft_str)

        except Exception as e:
            print(f"  [ERROR] {e}")
            if not dry_run:
                fetch.update_status(msg["uid"], "error", str(e))

    print(f"\nDone. Results saved to {RESULTS_DIR}/")



# ---------------------------------------------------------------------------
# Review & Approve
# ---------------------------------------------------------------------------

def review_pending(inbox_id: str | None = None):
    """Show all reviewed messages that have pending outgoing actions."""
    rows = fetch.get_reviewed(inbox_id=inbox_id)

    if not rows:
        print("No pending approvals.")
        return

    print(f"{len(rows)} message(s) awaiting approval:\n")
    for r in rows:
        uid = r["uid"]
        action = r["action"]
        draft = json.loads(r["draft"]) if r["draft"] else {}
        inbox = fetch.short_inbox(r["inbox_id"] or "?")

        print(f"{'='*70}")
        print(f"  UID:     {uid}")
        print(f"  Inbox:   {inbox}")
        print(f"  From:    {r['from_addr']}")
        print(f"  Subject: {r['subject']}")
        print(f"  Action:  {action}")

        if action == "reply":
            print(f"  Reply to: {draft.get('to', '?')}")
            print(f"  --- Draft reply ---")
            print(f"  {draft.get('text', '(empty)')}")
        elif action == "forward":
            print(f"  Forward to: {draft.get('to', '?')}")
            if draft.get("note"):
                print(f"  Note: {draft['note']}")
        print()


def approve_message(uid: str):
    """Execute the stored draft action for a reviewed message."""
    conn = fetch.init_db()
    row = conn.execute(
        "SELECT * FROM messages WHERE uid = ? AND status = 'reviewed'", (uid,)
    ).fetchone()

    if not row:
        print(f"No reviewed message with uid={uid}")
        conn.close()
        return False

    action = row["action"]
    draft = json.loads(row["draft"]) if row["draft"] else {}

    if action not in ("reply", "forward"):
        print(f"  {uid}: action is '{action}' — nothing to execute, marking done.")
        fetch.update_status(uid, "done")
        conn.close()
        return True

    # Build a minimal msg dict for the execute functions
    msg = {
        "uid": row["uid"],
        "message_id": row["message_id"],
        "inbox_id": row["inbox_id"],
        "from": row["from_addr"],
        "to": json.loads(row["to_addrs"]) if row["to_addrs"] else [],
        "subject": row["subject"],
        "timestamp": row["timestamp"],
        "text_body": row["text_body"],
    }
    conn.close()

    try:
        if action == "reply":
            result = execute_reply(msg, draft, dry_run=False)
            print(f"  {uid}: {result}")
        elif action == "forward":
            result = execute_forward(msg, draft, dry_run=False)
            print(f"  {uid}: {result}")

        fetch.update_status(uid, "done")
        return True

    except Exception as e:
        print(f"  {uid}: [ERROR] {e}")
        fetch.update_status(uid, "error", str(e))
        return False


def approve_interactive(inbox_id: str | None = None):
    """Walk through each pending approval interactively."""
    rows = fetch.get_reviewed(inbox_id=inbox_id)

    if not rows:
        print("No pending approvals.")
        return

    print(f"{len(rows)} message(s) awaiting approval:\n")
    approved = 0
    skipped = 0

    for r in rows:
        uid = r["uid"]
        action = r["action"]
        draft = json.loads(r["draft"]) if r["draft"] else {}
        inbox = fetch.short_inbox(r["inbox_id"] or "?")

        print(f"{'='*70}")
        print(f"  UID:     {uid}")
        print(f"  Inbox:   {inbox}")
        print(f"  From:    {r['from_addr']}")
        print(f"  Subject: {r['subject']}")
        print(f"  Action:  {action}")

        if action == "reply":
            print(f"  Reply to: {draft.get('to', '?')}")
            print(f"  --- Draft reply ---")
            for line in draft.get("text", "(empty)").splitlines():
                print(f"  {line}")
            print(f"  --- End draft ---")
        elif action == "forward":
            print(f"  Forward to: {draft.get('to', '?')}")
            if draft.get("note"):
                print(f"  Note: {draft['note']}")

        choice = input(f"\n  Approve? [y/n/q] ").strip().lower()
        if choice == "q":
            print("  Stopped.")
            break
        elif choice == "y":
            if approve_message(uid):
                approved += 1
        else:
            skipped += 1
            print(f"  Skipped {uid}")
        print()

    print(f"\n{approved} approved, {skipped} skipped.")


def approve_all(inbox_id: str | None = None):
    """Approve and execute all pending reviewed messages."""
    rows = fetch.get_reviewed(inbox_id=inbox_id)

    if not rows:
        print("No pending approvals.")
        return

    print(f"Approving {len(rows)} message(s)...\n")
    for r in rows:
        approve_message(r["uid"])

    print("\nDone.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="AgentMail Processing Agent")
    parser.add_argument("--dry-run", action="store_true",
                        help="Analyze emails, store recommendations, don't execute")
    parser.add_argument("--uid", metavar="UID",
                        help="Process a single message by UID")
    parser.add_argument("--reprocess", metavar="UID",
                        help="Re-analyze an already-processed message")
    parser.add_argument("--inbox", metavar="ID",
                        help="Fetch/process only a specific inbox")
    parser.add_argument("--model", default=None,
                        help="Claude model to use")
    parser.add_argument("--review", action="store_true",
                        help="Show reviewed messages with pending approvals")
    parser.add_argument("--approve", nargs="?", const="__interactive__", metavar="UID",
                        help="Approve: no arg = interactive, UID = approve specific message")
    parser.add_argument("--approve-all", action="store_true",
                        help="Approve and execute all pending reviewed actions")
    parser.add_argument("--done", nargs="*", metavar="UID",
                        help="Mark as done: no arg = interactive, UIDs = mark specific messages")
    parser.add_argument("--done-all", action="store_true",
                        help="Mark all reviewed messages as done (no action executed)")

    args = parser.parse_args()

    if args.model:
        global MODEL
        MODEL = args.model

    # Review mode: just display
    if args.review:
        review_pending(inbox_id=args.inbox)
        return

    # Approve mode
    if args.approve_all:
        approve_all(inbox_id=args.inbox)
        return

    if args.approve is not None:
        if args.approve == "__interactive__":
            approve_interactive(inbox_id=args.inbox)
        else:
            approve_message(args.approve)
        return

    # Done mode: mark reviewed messages as done without executing actions
    if args.done_all:
        fetch.mark_done_all(inbox_id=args.inbox)
        return

    if args.done is not None:
        if args.done:
            fetch.mark_done(args.done)
        else:
            # No UIDs given — interactive: walk through reviewed messages
            reviewed = fetch.get_reviewed(inbox_id=args.inbox)
            if not reviewed:
                print("No reviewed messages pending.")
                return
            for msg in reviewed:
                print(f"\n{'='*60}")
                print(f"UID:     {msg['uid']}")
                print(f"From:    {msg['from_addr']}")
                print(f"Subject: {msg['subject']}")
                print(f"Action:  {msg['action']}")
                choice = input("Mark as done (skip outgoing action)? [y/n/q] ").strip().lower()
                if choice == "q":
                    break
                if choice == "y":
                    fetch.mark_done([msg["uid"]])
        return

    # Fetch + process mode
    if args.inbox and not args.uid and not args.reprocess:
        print(f"Fetching new mail from {args.inbox}...")
        fetch.fetch_new_messages(inbox_ids=[args.inbox])
        print()

    uid = args.uid or args.reprocess
    reprocess = args.reprocess is not None

    process_all(
        dry_run=args.dry_run,
        target_uid=uid,
        reprocess=reprocess,
        inbox_id=args.inbox,
    )


if __name__ == "__main__":
    main()
