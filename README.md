# AgentMail

Email ingestion and processing pipeline. Fetches messages from multiple AgentMail inboxes, stores them in SQLite, then sends each to Claude for analysis and automated actions (reply, forward, categorize).

This project provides a more reliable and token-efficient way to retrieve email for OpenClaw agents. It centralizes the workflow by fetching messages once, storing them in a structured local format, and sending only the necessary context to Claude for consistent downstream processing and actions.

Created interactively with claude-code, see `CLAUDE.md` for the project docs generated in the process.

## Setup

```bash
cd agentmail
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Copy `.env.example` to `.env` and fill in your credentials (or edit the existing `.env`).

## Usage

```bash
# Fetch — all inboxes or a specific one
python agentmail_fetch.py --inboxes                # list configured inbox IDs

python agentmail_fetch.py                          # fetch all configured inboxes
python agentmail_fetch.py --inbox <id>             # ...specific inbox
python agentmail_fetch.py --check                  # fetch quietly, print new count
python agentmail_fetch.py --check --inbox <id>     # ...check a specific inbox

# Query — optionally filter by --inbox
python agentmail_fetch.py --list                   # list received messages (with notes/drafts)
python agentmail_fetch.py --list --all             # include sent messages
python agentmail_fetch.py --list --inbox <id>      # list from one inbox
python agentmail_fetch.py --pending                # show unprocessed
python agentmail_fetch.py --show <uid>             # show message + action + note + draft

# Reviewed (structured JSON output for agents)
python agentmail_fetch.py --reviewed               # all reviewed messages as JSON
python agentmail_fetch.py --reviewed --inbox <id>  # reviewed for one inbox

# Database
python agentmail_fetch.py --schema                 # print database schema
python agentmail_fetch.py --csv                    # export messages as CSV to stdout
python agentmail_fetch.py --csv data/export.csv    # export to file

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

## Project Structure

```
agentmail/
├── .env                  # credentials (gitignored)
├── .env.example          # placeholder template
├── .gitignore
├── CLAUDE.md
├── README.md
├── agent.py              # processing layer
├── agentmail_fetch.py    # ingestion layer
├── requirements.txt
├── venv/                 # Python venv (gitignored)
└── data/                 # runtime artifacts (gitignored)
    ├── mail.db
    ├── attachments/
    └── results/
```

| File | Purpose |
|---|---|
| `.env` | Real credentials (gitignored) |
| `.env.example` | Placeholder template (safe to commit) |
| `.gitignore` | Ignores `.env`, `venv/`, `data/`, `__pycache__/` |
| `CLAUDE.md` | Project docs for Claude Code |
| `README.md` | Setup and usage docs |
| `agent.py` | Processing layer — sends emails to Claude, executes actions |
| `agentmail_fetch.py` | Ingestion layer — fetches from API, stores in SQLite |
| `requirements.txt` | Pinned Python dependencies |
| `venv/` | Isolated Python environment (gitignored) |
| `data/` | Runtime artifacts: DB, attachments, results (gitignored) |

## Architecture

```
agentmail_fetch.py  →  data/mail.db  →  agent.py  →  Claude API  →  actions
     (ingestion)         (SQLite)       (processing)               (reply/forward/log)
```

Data is stored locally in `data/` (gitignored):
- `mail.db` — SQLite database
- `attachments/` — downloaded files
- `results/` — per-message JSON processing logs
