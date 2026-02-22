# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

AgentMail is an email ingestion and processing pipeline. Fetches messages from multiple AgentMail inboxes, stores them in SQLite, then sends each to Claude for analysis and automated actions (reply, forward, categorize).

## Architecture

```
agentmail_fetch.py  →  data/mail.db  →  agent.py  →  Claude API  →  actions (reply/forward/log)
     (ingestion)         (SQLite)       (processing)                  (AgentMail send API)
```

- **`agentmail_fetch.py`** — Ingestion layer. Fetches from one or more AgentMail inboxes via REST API, stores metadata + bodies in SQLite, downloads attachments to disk. Also provides the DB access functions (`init_db`, `get_unprocessed`, `update_status`) that `agent.py` imports.
- **`agent.py`** — Processing layer. Imports `agentmail_fetch` as `fetch`. Sends each unprocessed email to Claude with tool-use (reply, forward, save_note, no_action). Uses the per-message `inbox_id` for replies/forwards. Saves per-message JSON results to `data/results/`.
- **`data/`** — Runtime artifacts (gitignored): `mail.db` (SQLite), `attachments/`, `results/`.

## Setup

```bash
cd agentmail
source venv/bin/activate
pip install -r requirements.txt
```

All config is in `.env` (see below).

## Commands

```bash
source venv/bin/activate

# Fetch — all inboxes or a specific one
python agentmail_fetch.py                          # fetch all inboxes
python agentmail_fetch.py --inbox <id>             # fetch specific inbox
python agentmail_fetch.py --inboxes                # list configured inbox IDs
python agentmail_fetch.py --check                  # fetch quietly, print new count, exit 0/1
python agentmail_fetch.py --check --inbox <id>     # check a specific inbox

# Query — optionally filter by --inbox
python agentmail_fetch.py --list                   # list stored messages (received only)
python agentmail_fetch.py --list --all             # include sent messages
python agentmail_fetch.py --list --inbox <id>      # list from one inbox
python agentmail_fetch.py --pending                # show unprocessed
python agentmail_fetch.py --show <uid>             # show message + action + note + draft
python agentmail_fetch.py --reviewed               # output reviewed messages as JSON
python agentmail_fetch.py --reviewed --inbox <id>  # reviewed for one inbox
python agentmail_fetch.py --schema                 # print database schema
python agentmail_fetch.py --csv                    # export messages as CSV to stdout
python agentmail_fetch.py --csv data/export.csv    # export messages as CSV to file

# Process — optionally filter by --inbox
python agent.py                                    # process all unprocessed
python agent.py --dry-run                          # analyze without sending replies
python agent.py --uid <uid>                        # process single message
python agent.py --reprocess <uid>                  # re-analyze already-processed message
python agent.py --inbox <id>                       # fetch + process one inbox only
python agent.py --model <model_id>                 # override Claude model

# Review & Approve (after --dry-run)
python agent.py --review                           # show pending approvals
python agent.py --approve                          # interactive: review each, y/n/q
python agent.py --approve <uid>                    # approve specific message
python agent.py --approve-all                      # approve all pending

# Mark done (close without executing outgoing action)
python agent.py --done                             # interactive: review each, y/n/q
python agent.py --done <uid> [uid2 ...]            # mark specific message(s) as done
python agent.py --done-all                         # mark all reviewed as done
python agentmail_fetch.py --mark-done <uid> [...]  # mark specific message(s) as done
python agentmail_fetch.py --mark-done-all           # mark all reviewed as done
```

## Workflow

The standard workflow is dry-run → review → approve:

```
unprocessed → reviewed → done
   ↑ --dry-run (Claude analyzes, stores action + draft)
                 ↑ --approve (executes the outgoing reply/forward)
```

1. `--dry-run` sends each email to Claude, stores the recommended `action` (reply/forward/note_only/no_action) and `draft` (the generated content) in the DB, sets status to `reviewed`
2. `--review` shows messages with pending outgoing actions
3. `--approve` executes the stored draft and sets status to `done`

Running without `--dry-run` skips review and executes immediately (direct mode).

## Configuration (.env)

All credentials and config loaded from `.env` via `python-dotenv`:
- `AGENTMAIL_API_KEY` / `AGENTMAIL_API_BASE` — AgentMail API access
- `AGENTMAIL_INBOX_IDS` — comma-separated list of inbox IDs (e.g. `inbox-one@agentmail.to,inbox-two@agentmail.to`)
- `ANTHROPIC_API_KEY` — required for Claude API access
- `CLAUDE_MODEL` — default `claude-sonnet-4-5`
- `USER_EMAIL` — user's personal email (used in agent system prompt)
- `FETCH_LIMIT` — messages per API page (default 25)

## Key Details

- **Multi-inbox**: One API key controls multiple inboxes. Each message stores its `inbox_id` in the DB. Replies/forwards use the message's own inbox_id, not a global.
- **Message UIDs**: 12-char hex from SHA-256 of the RFC 5322 Message-ID. Used as primary key and filename prefix throughout.
- **Direction tracking**: Each message is tagged `received` or `sent` (based on whether `inbox_id` appears in `from_addr`). Sent messages are auto-marked `done`/`NA`. Only received messages are processed by `agent.py`. `--list` excludes sent by default (use `--all` to include).
- **Tool-use loop**: `agent.py` runs an agentic loop (up to 5 turns) where Claude can call multiple tools per message. `save_note` is expected on every message.
- **DB columns**: `action` (reply/forward/note_only/no_action/NA) and `draft` (JSON with generated content) store Claude's recommendations. `agent_notes` stores the save_note content. `--show <uid>` displays all of these together with the original message.

## Plans

- [Project cleanup plan](~/.claude/plans/distributed-sprouting-hedgehog.md) — restructuring from flat layout to .env/venv/requirements.txt setup, then multi-inbox support
