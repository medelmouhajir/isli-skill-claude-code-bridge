"""
Claude Code Bridge — ISLI Skill
================================
Bridges ISLI agents to the locally installed Claude Code CLI.

Actions
-------
plan                 Ask Claude Code to produce a structured plan (dry-run, no writes).
approve_plan         Store a plan in DB so the agent can confirm before execution.
execute              Run a plan (or ad-hoc prompt) headlessly; stream output events back.
interactive_execute  Same as execute but routes permission/clarification prompts back to
                     the ISLI task channel so a human (or another agent) can respond.
get_status           Return the current state of a running or finished session.
send_user_reply      Inject a user reply into a waiting interactive session.
abort                Kill a running session.

Payload contract (all actions)
-------------------------------
{
  "action":  "<action>",
  "payload": {
    "session_id":  "<uuid>",          # required for everything except plan/execute
    "prompt":      "<natural-lang>",  # required for plan / execute / interactive_execute
    "plan_id":     "<uuid>",          # required for approve_plan / execute (plan-based)
    "reply":       "<string>",        # required for send_user_reply
    "cwd":         "/path/to/repo",   # optional override of config.working_dir
    "allowed_tools": [...],           # optional per-call override
    "permission_mode": "acceptEdits"  # optional per-call override
  }
}

DB schema (SQLAlchemy-style, isli-core creates tables automatically via Alembic)
----------------------------------------------------------------------------------
claude_code_sessions  — tracks running / completed headless sessions
claude_code_plans     — stores generated plans awaiting approval
claude_code_events    — append-only event log per session (output streaming)
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import subprocess
import threading
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

# ── ISLI skill contract ────────────────────────────────────────────────────────
# isli-core calls  handle(action, payload, db)
# db is a SQLAlchemy Session (sync)
# Return value must be JSON-serialisable dict.
# Raise SkillError(message) for user-facing errors.
# ──────────────────────────────────────────────────────────────────────────────

try:
    from isli_skill_sdk import SkillError  # type: ignore
except ImportError:
    class SkillError(Exception):  # type: ignore
        pass


# ════════════════════════════════════════════════════════════════════════════════
#  Domain models (plain dicts stored as JSON in DB TEXT columns)
# ════════════════════════════════════════════════════════════════════════════════

class SessionStatus(str, Enum):
    PENDING     = "pending"
    PLANNING    = "planning"
    PLAN_READY  = "plan_ready"
    APPROVED    = "approved"
    RUNNING     = "running"
    WAITING     = "waiting"    # blocked on user intervention
    COMPLETED   = "completed"
    FAILED      = "failed"
    ABORTED     = "aborted"


# ════════════════════════════════════════════════════════════════════════════════
#  DB helpers  (raw SQL via SQLAlchemy text() so no migration is needed
#               beyond the CREATE TABLE statements below)
# ════════════════════════════════════════════════════════════════════════════════

_TABLES_CREATED = False

_DDL = """
CREATE TABLE IF NOT EXISTS claude_code_sessions (
    id            TEXT PRIMARY KEY,
    status        TEXT NOT NULL DEFAULT 'pending',
    prompt        TEXT,
    plan_id       TEXT,
    cwd           TEXT,
    pid           INTEGER,
    session_ref   TEXT,
    error         TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS claude_code_plans (
    id            TEXT PRIMARY KEY,
    session_id    TEXT NOT NULL,
    content       TEXT NOT NULL,
    approved      INTEGER NOT NULL DEFAULT 0,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS claude_code_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id    TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    data          TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
"""


def _ensure_tables(db) -> None:
    global _TABLES_CREATED
    if _TABLES_CREATED:
        return
    try:
        from sqlalchemy import text
        for stmt in _DDL.strip().split(";"):
            stmt = stmt.strip()
            if stmt:
                db.execute(text(stmt))
        db.commit()
    except Exception:
        pass  # Postgres doesn't support IF NOT EXISTS on all versions; best-effort
    _TABLES_CREATED = True


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _upsert_session(db, session_id: str, **kwargs) -> None:
    from sqlalchemy import text
    kwargs["updated_at"] = _now()
    sets = ", ".join(f"{k} = :{k}" for k in kwargs)
    kwargs["id"] = session_id
    db.execute(
        text(f"UPDATE claude_code_sessions SET {sets} WHERE id = :id"),
        kwargs,
    )
    if db.execute(text("SELECT changes()")).scalar() == 0:
        kwargs.setdefault("created_at", _now())
        kwargs.setdefault("status", SessionStatus.PENDING)
        cols = ", ".join(kwargs.keys())
        vals = ", ".join(f":{k}" for k in kwargs.keys())
        db.execute(text(f"INSERT INTO claude_code_sessions ({cols}) VALUES ({vals})"), kwargs)
    db.commit()


def _get_session(db, session_id: str) -> Optional[Dict]:
    from sqlalchemy import text
    row = db.execute(
        text("SELECT * FROM claude_code_sessions WHERE id = :id"),
        {"id": session_id},
    ).fetchone()
    return dict(row._mapping) if row else None


def _append_event(db, session_id: str, event_type: str, data: Any) -> None:
    from sqlalchemy import text
    db.execute(
        text(
            "INSERT INTO claude_code_events (session_id, event_type, data, created_at) "
            "VALUES (:sid, :et, :data, :ts)"
        ),
        {
            "sid": session_id,
            "et": event_type,
            "data": json.dumps(data, ensure_ascii=False),
            "ts": _now(),
        },
    )
    db.commit()


def _get_events(db, session_id: str, limit: int = 100) -> List[Dict]:
    from sqlalchemy import text
    rows = db.execute(
        text(
            "SELECT event_type, data, created_at FROM claude_code_events "
            "WHERE session_id = :sid ORDER BY id DESC LIMIT :lim"
        ),
        {"sid": session_id, "lim": limit},
    ).fetchall()
    return [{"type": r.event_type, "data": json.loads(r.data), "ts": r.created_at} for r in reversed(rows)]


def _save_plan(db, session_id: str, content: str) -> str:
    from sqlalchemy import text
    plan_id = str(uuid.uuid4())
    db.execute(
        text(
            "INSERT INTO claude_code_plans (id, session_id, content, approved, created_at) "
            "VALUES (:id, :sid, :content, 0, :ts)"
        ),
        {"id": plan_id, "sid": session_id, "content": content, "ts": _now()},
    )
    db.commit()
    return plan_id


def _get_plan(db, plan_id: str) -> Optional[Dict]:
    from sqlalchemy import text
    row = db.execute(
        text("SELECT * FROM claude_code_plans WHERE id = :id"),
        {"id": plan_id},
    ).fetchone()
    return dict(row._mapping) if row else None


def _approve_plan(db, plan_id: str) -> None:
    from sqlalchemy import text
    db.execute(
        text("UPDATE claude_code_plans SET approved = 1 WHERE id = :id"),
        {"id": plan_id},
    )
    db.commit()


# ════════════════════════════════════════════════════════════════════════════════
#  Config helpers
# ════════════════════════════════════════════════════════════════════════════════

_DEFAULT_CONFIG = {
    "claude_bin":      "claude",
    "working_dir":     ".",
    "permission_mode": "default",
    "allowed_tools":   ["Read", "Write", "Edit", "Bash"],
    "model":           "claude-sonnet-4-5",
    "timeout_seconds": 300,
}

# isli-core injects skill config via the module-level `SKILL_CONFIG` dict
# (populated before handle() is called).  Falls back to env vars.
try:
    from isli_skill_sdk import SKILL_CONFIG  # type: ignore
except ImportError:
    SKILL_CONFIG: Dict[str, Any] = {}


def _cfg(key: str, payload_override: Optional[Any] = None) -> Any:
    if payload_override is not None:
        return payload_override
    return SKILL_CONFIG.get(key, os.environ.get(f"CLAUDE_CODE_{key.upper()}", _DEFAULT_CONFIG[key]))


def _resolve_bin() -> str:
    bin_path = str(_cfg("claude_bin"))
    resolved = shutil.which(bin_path)
    if not resolved:
        raise SkillError(
            f"Claude Code CLI not found: '{bin_path}'. "
            "Install it with: npm install -g @anthropic-ai/claude-code"
        )
    return resolved


# ════════════════════════════════════════════════════════════════════════════════
#  In-process subprocess registry (keyed by session_id)
#  Each entry: {"proc": Popen, "thread": Thread, "reply_queue": Queue}
# ════════════════════════════════════════════════════════════════════════════════

_SESSIONS: Dict[str, Dict] = {}
_SESSIONS_LOCK = threading.Lock()


# ════════════════════════════════════════════════════════════════════════════════
#  Claude Code CLI wrappers
# ════════════════════════════════════════════════════════════════════════════════

def _build_headless_cmd(
    claude_bin: str,
    prompt: str,
    cwd: str,
    allowed_tools: List[str],
    permission_mode: str,
    model: str,
    session_ref: Optional[str] = None,
    interactive: bool = False,
) -> List[str]:
    cmd = [
        claude_bin,
        "--print",
        "--output-format", "stream-json",
        "--model", model,
        "--cwd", cwd,
    ]
    if allowed_tools:
        cmd += ["--allowedTools", ",".join(allowed_tools)]
    if permission_mode != "default":
        cmd += ["--permission-mode", permission_mode]
    if interactive:
        # Route permission prompts through stdin/stdout control protocol
        cmd += ["--input-format", "stream-json", "--permission-prompt-tool", "stdio"]
    if session_ref:
        cmd += ["--resume", session_ref]
    cmd.append(prompt)
    return cmd


def _run_plan_mode(
    claude_bin: str,
    prompt: str,
    cwd: str,
    model: str,
    timeout: int,
) -> str:
    """
    Run claude -p with a planning system-prompt override.
    Returns the text content of the response.
    """
    plan_prompt = (
        "You are operating in PLANNING MODE — do NOT write, edit or execute anything. "
        "Produce a detailed, numbered action plan for the following task. "
        "For each step state: (1) what you will do, (2) which tool/command, "
        "(3) expected outcome, (4) potential risk. "
        "End with a summary line: 'TOTAL STEPS: N'\n\n"
        f"TASK:\n{prompt}"
    )
    cmd = [
        claude_bin, "--print",
        "--output-format", "json",
        "--model", model,
        "--cwd", cwd,
        "--allowedTools", "Read",       # read-only during planning
        "--permission-mode", "default",
        plan_prompt,
    ]
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            env={**os.environ},
        )
    except subprocess.TimeoutExpired:
        raise SkillError("Claude Code planning timed out.")
    if result.returncode != 0:
        raise SkillError(f"Claude Code exited {result.returncode}: {result.stderr[:500]}")
    try:
        data = json.loads(result.stdout)
        # stream-json produces multiple lines; json mode produces single object
        text_content = ""
        if isinstance(data, dict):
            for block in data.get("result", []) or []:
                if isinstance(block, dict) and block.get("type") == "text":
                    text_content += block.get("text", "")
        return text_content or result.stdout
    except json.JSONDecodeError:
        return result.stdout


class _StreamingSession:
    """
    Manages a long-lived `claude --print --output-format stream-json` subprocess.
    Reads NDJSON from stdout in a background thread and appends events to DB.
    For interactive sessions, exposes reply_queue for injecting user responses.
    """

    def __init__(
        self,
        session_id: str,
        cmd: List[str],
        db_factory,          # callable returning a new DB session (thread-safe)
        interactive: bool,
        timeout: int,
    ):
        self.session_id  = session_id
        self.cmd         = cmd
        self.interactive = interactive
        self.timeout     = timeout
        self.db_factory  = db_factory
        self.reply_queue: "asyncio.Queue[str]" = None  # set below if interactive
        self._proc: Optional[subprocess.Popen] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE  if self.interactive else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env={**os.environ},
        )
        if self.interactive:
            import queue
            self.reply_queue = queue.Queue()

        self._thread = threading.Thread(
            target=self._reader_loop, daemon=True, name=f"cc-{self.session_id[:8]}"
        )
        self._thread.start()

        with _SESSIONS_LOCK:
            _SESSIONS[self.session_id] = {
                "proc":        self._proc,
                "thread":      self._thread,
                "reply_queue": self.reply_queue,
                "interactive": self.interactive,
            }

    def _reader_loop(self) -> None:
        db = self.db_factory()
        try:
            _upsert_session(db, self.session_id, status=SessionStatus.RUNNING, pid=self._proc.pid)
            _append_event(db, self.session_id, "started", {"pid": self._proc.pid, "cmd": self.cmd})

            for raw_line in self._proc.stdout:
                line = raw_line.rstrip("\n")
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    _append_event(db, self.session_id, "raw_output", {"line": line})
                    continue

                self._dispatch_event(db, event)

            # Process finished
            self._proc.wait(timeout=5)
            rc = self._proc.returncode
            stderr_tail = (self._proc.stderr.read() or "")[-1000:]

            if rc == 0:
                _upsert_session(db, self.session_id, status=SessionStatus.COMPLETED)
                _append_event(db, self.session_id, "completed", {"returncode": rc})
            else:
                _upsert_session(
                    db, self.session_id,
                    status=SessionStatus.FAILED,
                    error=f"exit {rc}: {stderr_tail}",
                )
                _append_event(db, self.session_id, "failed", {"returncode": rc, "stderr": stderr_tail})

        except Exception as exc:
            try:
                _upsert_session(db, self.session_id, status=SessionStatus.FAILED, error=str(exc))
                _append_event(db, self.session_id, "error", {"message": str(exc)})
            except Exception:
                pass
        finally:
            with _SESSIONS_LOCK:
                _SESSIONS.pop(self.session_id, None)
            try:
                db.close()
            except Exception:
                pass

    def _dispatch_event(self, db, event: Dict) -> None:
        """
        Parse stream-json events from Claude Code and record them.
        Handles permission_request type by flipping session to WAITING
        and waiting for a reply injected via send_user_reply.
        """
        etype = event.get("type", "unknown")

        if etype in ("text", "message_start", "message_stop", "message_delta"):
            _append_event(db, self.session_id, etype, event)

        elif etype == "tool_use":
            _append_event(db, self.session_id, "tool_use", {
                "tool": event.get("name"),
                "input": event.get("input"),
            })

        elif etype == "tool_result":
            _append_event(db, self.session_id, "tool_result", {
                "tool_use_id": event.get("tool_use_id"),
                "content":     event.get("content"),
            })

        elif etype == "permission_request":
            # Claude Code is asking for user approval through the control protocol
            request_id = event.get("request_id") or event.get("id", "")
            tool_name  = event.get("tool_name") or event.get("name", "unknown")
            tool_input = event.get("tool_input") or event.get("input", {})

            _upsert_session(db, self.session_id, status=SessionStatus.WAITING)
            _append_event(db, self.session_id, "permission_request", {
                "request_id": request_id,
                "tool":       tool_name,
                "input":      tool_input,
                "message":    f"Claude Code wants to use '{tool_name}'. Approve? (yes/no/always)",
            })

            if self.interactive and self.reply_queue is not None:
                # Block the reader thread until a reply arrives (or timeout)
                import queue as q_mod
                try:
                    reply = self.reply_queue.get(timeout=600)  # 10 min max wait
                except q_mod.Empty:
                    reply = "no"

                decision = "allow" if reply.strip().lower() in ("yes", "y", "always", "allow") else "deny"
                response = json.dumps({
                    "type":       "permission_response",
                    "request_id": request_id,
                    "decision":   decision,
                }) + "\n"
                if self._proc and self._proc.stdin:
                    self._proc.stdin.write(response)
                    self._proc.stdin.flush()

                _upsert_session(db, self.session_id, status=SessionStatus.RUNNING)
                _append_event(db, self.session_id, "permission_response", {
                    "request_id": request_id,
                    "decision":   decision,
                    "raw_reply":  reply,
                })
            else:
                # Non-interactive: auto-deny unknown permission requests
                _append_event(db, self.session_id, "permission_auto_denied", {
                    "request_id": request_id,
                    "tool":       tool_name,
                })

        elif etype == "error":
            _append_event(db, self.session_id, "claude_error", event)

        else:
            _append_event(db, self.session_id, etype, event)

    def abort(self) -> None:
        if self._proc and self._proc.poll() is None:
            try:
                os.kill(self._proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass


# ════════════════════════════════════════════════════════════════════════════════
#  Public handle() entry-point
# ════════════════════════════════════════════════════════════════════════════════

def handle(action: str, payload: Dict[str, Any], db) -> Dict[str, Any]:
    """
    ISLI skill entry-point.

    Parameters
    ----------
    action  : str   — one of the actions declared in skill.json
    payload : dict  — arbitrary caller-supplied parameters
    db      : SQLAlchemy Session (sync)

    Returns
    -------
    dict — JSON-serialisable result forwarded to the calling agent
    """
    _ensure_tables(db)

    # Route
    if action == "plan":
        return _handle_plan(payload, db)
    elif action == "approve_plan":
        return _handle_approve_plan(payload, db)
    elif action == "execute":
        return _handle_execute(payload, db, interactive=False)
    elif action == "interactive_execute":
        return _handle_execute(payload, db, interactive=True)
    elif action == "get_status":
        return _handle_get_status(payload, db)
    elif action == "send_user_reply":
        return _handle_send_user_reply(payload, db)
    elif action == "abort":
        return _handle_abort(payload, db)
    else:
        raise SkillError(f"Unknown action '{action}'. Valid: plan, approve_plan, execute, interactive_execute, get_status, send_user_reply, abort")


# ════════════════════════════════════════════════════════════════════════════════
#  Action handlers
# ════════════════════════════════════════════════════════════════════════════════

def _handle_plan(payload: Dict, db) -> Dict:
    prompt = payload.get("prompt", "").strip()
    if not prompt:
        raise SkillError("'prompt' is required for action 'plan'.")

    session_id = str(uuid.uuid4())
    cwd        = str(payload.get("cwd") or _cfg("working_dir"))
    model      = str(payload.get("model") or _cfg("model"))
    timeout    = int(payload.get("timeout_seconds") or _cfg("timeout_seconds"))
    claude_bin = _resolve_bin()

    _upsert_session(db, session_id,
                    status=SessionStatus.PLANNING, prompt=prompt, cwd=cwd)
    _append_event(db, session_id, "plan_requested", {"prompt": prompt})

    try:
        plan_text = _run_plan_mode(claude_bin, prompt, cwd, model, timeout)
    except SkillError:
        _upsert_session(db, session_id, status=SessionStatus.FAILED)
        raise

    plan_id = _save_plan(db, session_id, plan_text)
    _upsert_session(db, session_id, status=SessionStatus.PLAN_READY, plan_id=plan_id)
    _append_event(db, session_id, "plan_ready", {"plan_id": plan_id, "length": len(plan_text)})

    return {
        "session_id": session_id,
        "plan_id":    plan_id,
        "status":     SessionStatus.PLAN_READY,
        "plan":       plan_text,
        "next_steps": [
            "Review the plan above.",
            "Call action='approve_plan' with plan_id to approve.",
            "Then call action='execute' or 'interactive_execute' with session_id.",
        ],
    }


def _handle_approve_plan(payload: Dict, db) -> Dict:
    plan_id = payload.get("plan_id", "").strip()
    if not plan_id:
        raise SkillError("'plan_id' is required for action 'approve_plan'.")

    plan = _get_plan(db, plan_id)
    if not plan:
        raise SkillError(f"Plan '{plan_id}' not found.")
    if plan["approved"]:
        return {"plan_id": plan_id, "status": "already_approved"}

    _approve_plan(db, plan_id)
    _upsert_session(db, plan["session_id"], status=SessionStatus.APPROVED)
    _append_event(db, plan["session_id"], "plan_approved", {"plan_id": plan_id})

    return {
        "plan_id":    plan_id,
        "session_id": plan["session_id"],
        "status":     SessionStatus.APPROVED,
        "message":    "Plan approved. Call 'execute' or 'interactive_execute' to run it.",
    }


def _handle_execute(payload: Dict, db, *, interactive: bool) -> Dict:
    session_id = payload.get("session_id", "").strip() or str(uuid.uuid4())
    prompt     = payload.get("prompt", "").strip()
    plan_id    = payload.get("plan_id", "").strip()

    # Resolve the actual prompt to run
    if plan_id:
        plan = _get_plan(db, plan_id)
        if not plan:
            raise SkillError(f"Plan '{plan_id}' not found.")
        if not plan["approved"] and not payload.get("skip_approval"):
            raise SkillError(
                f"Plan '{plan_id}' is not approved yet. "
                "Call 'approve_plan' first, or pass skip_approval=true."
            )
        effective_prompt = (
            "Execute the following plan step by step:\n\n" + plan["content"]
        )
    elif prompt:
        effective_prompt = prompt
    else:
        raise SkillError("Provide either 'prompt' or 'plan_id'.")

    cwd             = str(payload.get("cwd") or _cfg("working_dir"))
    allowed_tools   = payload.get("allowed_tools") or _cfg("allowed_tools")
    permission_mode = str(payload.get("permission_mode") or _cfg("permission_mode"))
    model           = str(payload.get("model") or _cfg("model"))
    timeout         = int(payload.get("timeout_seconds") or _cfg("timeout_seconds"))
    session_ref     = payload.get("session_ref")  # --resume a previous claude session
    claude_bin      = _resolve_bin()

    # Kill any existing process for this session_id (idempotent restart)
    with _SESSIONS_LOCK:
        existing = _SESSIONS.get(session_id)
    if existing:
        existing["proc"].terminate()
        _SESSIONS.pop(session_id, None)

    cmd = _build_headless_cmd(
        claude_bin, effective_prompt, cwd,
        allowed_tools, permission_mode, model,
        session_ref=session_ref, interactive=interactive,
    )

    # We need a thread-safe DB factory; isli-core provides a sessionmaker
    # via the SKILL_DB_FACTORY env or the db object's bind.
    def db_factory():
        try:
            from isli_skill_sdk import create_db_session  # type: ignore
            return create_db_session()
        except ImportError:
            # Fall back: create a new session from the same engine
            try:
                return db.__class__(bind=db.bind)
            except Exception:
                return db  # Last resort: reuse (not thread-safe, but won't crash)

    streamer = _StreamingSession(
        session_id=session_id,
        cmd=cmd,
        db_factory=db_factory,
        interactive=interactive,
        timeout=timeout,
    )
    streamer.start()

    _upsert_session(db, session_id,
                    status=SessionStatus.RUNNING,
                    prompt=effective_prompt,
                    cwd=cwd,
                    plan_id=plan_id or None)
    _append_event(db, session_id, "execution_started", {
        "interactive": interactive,
        "cmd_summary": f"claude --print --output-format stream-json ... [{cwd}]",
    })

    return {
        "session_id": session_id,
        "status":     SessionStatus.RUNNING,
        "interactive": interactive,
        "message": (
            "Execution started. Poll 'get_status' for progress. "
            + ("Send user replies via 'send_user_reply' when status is 'waiting'."
               if interactive else
               "No user intervention expected (non-interactive mode).")
        ),
    }


def _handle_get_status(payload: Dict, db) -> Dict:
    session_id = payload.get("session_id", "").strip()
    if not session_id:
        raise SkillError("'session_id' is required for action 'get_status'.")

    row = _get_session(db, session_id)
    if not row:
        raise SkillError(f"Session '{session_id}' not found.")

    events     = _get_events(db, session_id, limit=int(payload.get("event_limit", 50)))
    is_live    = session_id in _SESSIONS

    # Extract the latest text output for convenience
    latest_text = ""
    for ev in reversed(events):
        if ev["type"] in ("text", "message_delta"):
            d = ev["data"]
            latest_text = d.get("text") or d.get("delta", {}).get("text", "") or ""
            if latest_text:
                break

    # Find pending permission request if waiting
    pending_permission = None
    if row["status"] == SessionStatus.WAITING:
        for ev in reversed(events):
            if ev["type"] == "permission_request":
                pending_permission = ev["data"]
                break

    return {
        "session_id":         session_id,
        "status":             row["status"],
        "is_live":            is_live,
        "created_at":         row["created_at"],
        "updated_at":         row["updated_at"],
        "error":              row.get("error"),
        "latest_text":        latest_text,
        "pending_permission": pending_permission,
        "events":             events,
    }


def _handle_send_user_reply(payload: Dict, db) -> Dict:
    session_id = payload.get("session_id", "").strip()
    reply      = payload.get("reply", "").strip()

    if not session_id:
        raise SkillError("'session_id' is required.")
    if not reply:
        raise SkillError("'reply' is required.")

    with _SESSIONS_LOCK:
        entry = _SESSIONS.get(session_id)

    if not entry:
        raise SkillError(f"No live session '{session_id}'. It may have completed or never started.")
    if not entry.get("interactive"):
        raise SkillError(f"Session '{session_id}' is not interactive. Use 'interactive_execute' to start one.")
    if not entry.get("reply_queue"):
        raise SkillError(f"Session '{session_id}' has no reply channel.")

    entry["reply_queue"].put(reply)
    _append_event(db, session_id, "user_reply_sent", {"reply": reply})

    return {
        "session_id": session_id,
        "reply":      reply,
        "message":    "Reply injected. Session will resume.",
    }


def _handle_abort(payload: Dict, db) -> Dict:
    session_id = payload.get("session_id", "").strip()
    if not session_id:
        raise SkillError("'session_id' is required for action 'abort'.")

    with _SESSIONS_LOCK:
        entry = _SESSIONS.get(session_id)

    if entry:
        try:
            os.kill(entry["proc"].pid, signal.SIGTERM)
        except (ProcessLookupError, OSError):
            pass
        with _SESSIONS_LOCK:
            _SESSIONS.pop(session_id, None)

    _upsert_session(db, session_id, status=SessionStatus.ABORTED)
    _append_event(db, session_id, "aborted", {"by": "skill_abort_action"})

    return {
        "session_id": session_id,
        "status":     SessionStatus.ABORTED,
        "message":    "Session aborted.",
    }
