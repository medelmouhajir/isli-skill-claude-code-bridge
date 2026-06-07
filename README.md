# Claude Code Bridge — ISLI Skill

Bridges any ISLI agent to the **locally installed Claude Code CLI**, giving agents
the ability to generate development plans, execute them headlessly with streamed
output, and (when needed) pause for human approval before proceeding.

---

## Installation

1. Install the Claude Code CLI on the host machine:
   ```bash
   npm install -g @anthropic-ai/claude-code
   claude --version   # verify
   ```

2. Install this skill via the ISLI Board UI → Skill Hub → **Claude Code Bridge**,
   or manually:
   ```bash
   # isli-core clones and loads dynamically
   POST /v1/skills/install  {"git_url": "https://github.com/medelmouhajir/isli-skill-claude-code-bridge"}
   ```

3. Assign the skill to your agent:
   ```json
   { "skills": ["claude-code-bridge"] }
   ```

---

## Configuration (`skill.json` → `config_schema`)

| Key              | Default                        | Description |
|------------------|-------------------------------|-------------|
| `claude_bin`     | `"claude"`                    | Path to the CLI binary |
| `working_dir`    | `"."`                         | Default CWD passed to `--cwd` |
| `permission_mode`| `"default"`                   | `default` / `acceptEdits` / `bypassPermissions` |
| `allowed_tools`  | `["Read","Write","Edit","Bash"]` | Tools Claude Code may use |
| `model`          | `"claude-sonnet-4-5"`         | `--model` flag value |
| `timeout_seconds`| `300`                         | Hard timeout per execution |

All config values can be overridden per-call in `payload`.

---

## Actions & Payload Contract

### `plan`
Ask Claude Code to produce a **dry-run numbered plan** — no writes, no shell commands.

```json
{
  "action": "plan",
  "payload": {
    "prompt": "Refactor the auth module to use JWT refresh tokens",
    "cwd": "/srv/myapp",
    "model": "claude-opus-4-6"
  }
}
```

**Returns:**
```json
{
  "session_id": "<uuid>",
  "plan_id":    "<uuid>",
  "status":     "plan_ready",
  "plan":       "Step 1: Read auth/jwt.py ...\nStep 2: ...",
  "next_steps": ["..."]
}
```

---

### `approve_plan`
Mark a plan as approved (required before `execute` unless `skip_approval: true`).

```json
{
  "action": "approve_plan",
  "payload": { "plan_id": "<plan_id>" }
}
```

---

### `execute`
Run a plan (or ad-hoc prompt) **headlessly** — no user intervention.
Streams output events to `claude_code_events` table in real time.

```json
{
  "action": "execute",
  "payload": {
    "session_id": "<session_id>",   // from plan step — or omit for new session
    "plan_id":    "<plan_id>",      // OR provide "prompt" directly
    "cwd":        "/srv/myapp",
    "permission_mode": "acceptEdits"
  }
}
```

---

### `interactive_execute`
Same as `execute`, but **pauses on every permission request** and surfaces it back
to the caller as a `waiting` status. A human (or another agent) sends a reply via
`send_user_reply` to resume.

```json
{
  "action": "interactive_execute",
  "payload": {
    "prompt": "Add Redis caching to the product listing endpoint",
    "cwd": "/srv/myapp"
  }
}
```

---

### `get_status`
Poll a session for current status, the latest text output, and the last N events.
Returns `pending_permission` when status is `waiting`.

```json
{
  "action": "get_status",
  "payload": {
    "session_id": "<session_id>",
    "event_limit": 20
  }
}
```

**Returns (waiting example):**
```json
{
  "status": "waiting",
  "pending_permission": {
    "request_id": "req_abc",
    "tool": "Bash",
    "input": { "command": "npm run db:migrate" },
    "message": "Claude Code wants to use 'Bash'. Approve? (yes/no/always)"
  }
}
```

---

### `send_user_reply`
Inject a user response into a **waiting** interactive session.

```json
{
  "action": "send_user_reply",
  "payload": {
    "session_id": "<session_id>",
    "reply": "yes"
  }
}
```

Accepted values: `yes` / `y` / `always` / `allow` → `allow`.  
Everything else → `deny`.

---

### `abort`
Terminate a running session (SIGTERM).

```json
{
  "action": "abort",
  "payload": { "session_id": "<session_id>" }
}
```

---

## Typical Agent Workflow

```
Agent → plan("Add Redis caching to product listing")
      ← {plan_id, plan_text, status: "plan_ready"}

Agent → approve_plan(plan_id)          # or escalate to human via task channel
      ← {status: "approved"}

Agent → interactive_execute(session_id, plan_id)
      ← {status: "running"}

Agent → get_status(session_id)  [polling loop]
      ← {status: "waiting", pending_permission: {tool: "Bash", ...}}

Human (via ISLI Board task channel) → send_user_reply(session_id, "yes")
      ← {reply: "yes", message: "Reply injected"}

Agent → get_status(session_id)
      ← {status: "completed", latest_text: "Done. 3 files modified."}
```

---

## DB Tables Created

| Table                   | Purpose |
|-------------------------|---------|
| `claude_code_sessions`  | One row per session — status, PID, CWD, error |
| `claude_code_plans`     | Generated plans with approval flag |
| `claude_code_events`    | Append-only event log (stream-json events from CLI) |

Tables are created automatically on first use (no migration needed).

---

## Security Notes

- `permission_mode: "bypassPermissions"` skips all approval prompts.
  Use only in isolated/trusted environments.
- `allowed_tools` restricts which Claude Code tools can be invoked.
  Minimum viable set for read-only planning: `["Read"]`.
- The CLI process runs under the same OS user as isli-core.
  Mount your codebase read-only if the agent should never write.

---

## Requirements

- Node.js ≥ 18 (for the Claude Code CLI)
- `@anthropic-ai/claude-code` installed globally
- `ANTHROPIC_API_KEY` set in the environment (isli-core env or docker-compose)
- Python ≥ 3.10 (isli-core standard)

---

## License

MIT — WAN Solutions / medelmouhajir
