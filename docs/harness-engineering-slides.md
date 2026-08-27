# Claude Code Harness Engineering
## Automating Bioinformatics Pipeline Development with AI-Driven CI/CD

**LIFT Project — Acme QC Pipeline Team**

---

# Agenda

1. What is Claude Code Harness Engineering?
2. Configuration Layers (CLAUDE.md, Settings, Permissions)
3. Hook System — Event-Driven Automation
4. GitLab CI/CD Pipeline
5. Skills & Agents — Domain-Specific AI Modules
6. The babysit-mr-ci Loop — Autonomous CI Repair
7. End-to-End Workflow Demo
8. _(Git Flow — added manually)_

---

# 1. What is Claude Code Harness Engineering?

## Definition

Configuring the Claude Code CLI as a **development harness** — a structured shell around an AI coding agent — so that it enforces project rules, automates repetitive tasks, and integrates with CI/CD **without manual intervention**.

## Why It Matters

| Traditional Dev | Harness-Engineered Dev |
|----------------|----------------------|
| Developer writes code, runs tests, pushes, waits for CI, reads logs, fixes, repeats | AI agent writes code within enforced guardrails, hooks auto-commit, CI runs, agent reads logs and self-repairs |
| Human context-switches between coding and ops | Single-loop: code → commit → CI → fix → merge |

## Core Principle

> **"Encode your team's rules into machine-readable config, not tribal knowledge."**

---

# 2. Configuration Layers

## The 4-Layer Config Stack

```
┌──────────────────────────────────────────────┐
│  Layer 4: User Global (~/.claude/settings.json)  │  ← Plugins, statusline, effort level
├──────────────────────────────────────────────┤
│  Layer 3: Project Local (.claude/settings.local.json)│  ← Permissions, auto-mode rules
├──────────────────────────────────────────────┤
│  Layer 2: Project Shared (.claude/settings.json)     │  ← Hooks, env vars, deny rules
├──────────────────────────────────────────────┤
│  Layer 1: CLAUDE.md                                  │  ← Domain context, critical rules
└──────────────────────────────────────────────┘
```

Precedence: **Local overrides Shared overrides Global**. CLAUDE.md provides the AI's "briefing document."

---

# 2a. CLAUDE.md — The AI Briefing Document

## What Goes In CLAUDE.md

| Section | Purpose | Example |
|---------|---------|---------|
| Project Identity | What is this repo? | "LIFT is an Airflow 3 bioinformatics pipeline platform" |
| Critical Rules | Hard constraints the AI must never violate | "No direct commits to main", "Never edit frozen DAG" |
| SSH Connection Matrix | Domain-specific infrastructure rules | "Never use datatransfer_conn for /lustre1 paths" |
| Active DAGs & Status | Current state of work | DAG status table (COMPLETED / IN DEVELOPMENT) |
| Skill Triggers | When to invoke specialized behaviors | "Before writing any def in dags/, invoke dag-plugin-sync" |

## Key Design Pattern

CLAUDE.md is **checked into the repo** — every team member and every CI job reads the same rules. It is the **single source of truth** for how the AI agent should behave in this project.

---

# 2b. Settings & Permissions

## Permission System (settings.json)

```json
{
  "permissions": {
    "allow": [
      "Edit(dags/*_dag.py)",
      "Bash(git push:*)",
      "Bash(python3:*)",
      "Bash(docker compose:*)"
    ],
    "deny": [
      "Edit(dags/Illumina_sav_run.sharetable_dag.py)",
      "Bash(rm -fr *)",
      "Bash(chmod *)"
    ]
  }
}
```

**Pattern**: `Tool(glob_pattern)` — fine-grained control over what the AI can touch.

## Auto-Mode Soft Deny Rules

```json
{
  "autoMode": {
    "soft_deny": [
      "Never push directly to the main branch",
      "Never write to /home/airflow/LIFT (production)",
      "Never use datatransfer_conn for /lustre1 paths",
      "Never edit frozen DAG files",
      "Never create git worktrees"
    ]
  }
}
```

These act as **natural-language guardrails** — the AI reads and obeys them even when running autonomously.

---

# 2c. Auto-Mode Environment Context

## Teaching the AI About Its World

```json
{
  "autoMode": {
    "environment": [
      "Organization: Acme, sequencing and bioinformatics service",
      "Source control: self-hosted GitLab at http://gitlab.internal.example",
      "HPC: ssh_remote_server → /lustre1 + /shared + SGE",
      "Trusted internal APIs: api.example.com (LIMS)",
      "Customer delivery: per-order S3/GCS/SFTP endpoints",
      "Dev: /home/airflow/LIFT_dev | Prod: /home/airflow/LIFT"
    ]
  }
}
```

This gives the AI **situational awareness** without reading every config file every session. It knows:
- Which hosts are trusted (no security prompts for internal APIs)
- Which SSH connections go where
- Where production vs. development lives

---

# 3. Hook System — Event-Driven Automation

## Hook Architecture

```
   Claude Code Session
         │
    ┌────┴────┐
    │  Event  │
    └────┬────┘
         │
    ┌────▼────────────────┐
    │  Matcher (glob)     │──── "Write|Edit" / "Glob|Grep" / "Stop"
    └────┬────────────────┘
         │
    ┌────▼────────────────┐
    │  Shell Command      │──── Runs bash script, reads stdin (JSON context)
    └────┬────────────────┘
         │
    ┌────▼────────────────┐
    │  Output (JSON)      │──── Injects messages back into AI context
    └─────────────────────┘
```

## Available Hook Events

| Event | When It Fires | Use Case |
|-------|---------------|----------|
| `PreToolUse` | Before a tool executes | Inject context, redirect behavior |
| `PostToolUse` | After a tool completes | Auto-commit, graph refresh |
| `Stop` | Session ends or pauses | Context warnings, auto-MR creation |
| `SessionStart` | Conversation begins | Load environment context |

---

# 3a. PreToolUse Hook — Knowledge Graph Injection

## The Hook

```json
{
  "PreToolUse": [{
    "matcher": "Glob|Grep",
    "hooks": [{
      "type": "command",
      "command": "[ -f graphify-out/graph.json ] && echo '{\"hookSpecificOutput\":{...\"Read graphify-out/GRAPH_REPORT.md before searching raw files.\"}}' || true"
    }]
  }]
}
```

## What It Does

Every time the AI tries to search files (`Glob` or `Grep`), this hook **injects a reminder** to check the knowledge graph first.

```
┌──────────────┐     ┌───────────────────┐     ┌──────────────────┐
│ AI: "Let me  │────▶│ Hook fires:       │────▶│ AI now reads     │
│ grep for X"  │     │ "Check graph      │     │ GRAPH_REPORT.md  │
│              │     │  first!"          │     │ before grepping  │
└──────────────┘     └───────────────────┘     └──────────────────┘
```

**Result**: The AI finds functions faster via the knowledge graph community index instead of brute-force grep.

---

# 3b. PostToolUse Hook — Auto-Commit

## The Hook

```json
{
  "PostToolUse": [{
    "matcher": "Write|Edit",
    "hooks": [{
      "type": "command",
      "command": "bash .claude/hooks/auto_commit.sh",
      "async": true,
      "statusMessage": "Auto-committing large file and refreshing graph..."
    }]
  }]
}
```

## auto_commit.sh Logic

```
File edited/written by AI
         │
    ┌────▼────────────────┐
    │ File ≥ 100 lines?   │── No → skip
    └────┬────────────────┘
         │ Yes
    ┌────▼────────────────┐
    │ Skip graphify-out/, │
    │ .git/, .claude/     │
    └────┬────────────────┘
         │
    ┌────▼────────────────┐
    │ git add + commit    │──── "auto: update <file> (N insertions, M deletions)"
    └────┬────────────────┘
         │
    ┌────▼────────────────┐
    │ Refresh graphify    │──── _rebuild_code(Path('.'))
    │ knowledge graph     │
    └─────────────────────┘
```

**Runs async** — does not block the AI from continuing work. The AI never has to remember to commit large changes.

---

# 3c. Stop Hook — Context Window Monitor

## The Hook (Global: ~/.claude/settings.json)

```json
{
  "Stop": [{
    "hooks": [{
      "type": "command",
      "command": "...jq context_window.used_percentage... [ $pct_int -ge 50 ] && echo 'Context at N% — run /refresh-session'",
      "timeout": 5
    }]
  }]
}
```

## Why This Matters

Claude Code has a finite context window. When it fills up (>50%), the AI starts losing earlier conversation context.

```
  0%──────────50%──────────80%──────────100%
  │  Normal   │  Warning   │  Critical  │  Out of context
  │           │  ⚠ hook    │  🔴 hook   │
  │           │  fires     │  fires     │
```

The hook **injects a system message** reminding to compact the session before context is lost.

---

# 3d. Custom Status Line

## The StatusLine (Global)

```json
{
  "statusLine": {
    "type": "command",
    "command": "bash ~/.claude/statusline-command.sh"
  }
}
```

## Output Format

```
airflow@gatekeeper:/home/airflow/LIFT_dev ctx:34% rem:66% Claude Opus 4.6
```

| Segment | Color | Meaning |
|---------|-------|---------|
| `airflow@gatekeeper` | Green | User and host |
| `/home/airflow/LIFT_dev` | Blue | Working directory |
| `ctx:34%` | Green/Yellow/Red | Context window used (color changes at 50%, 80%) |
| `rem:66%` | Grey | Context remaining |
| `Claude Opus 4.6` | Purple | Active model |

Provides **real-time situational awareness** in the terminal — how much context is left, which model is active, and where you are.

---

# 3e. Hooks Config System

## Centralized Hook Configuration

```
.claude/hooks/config/
├── hooks-config.json          ← Shared (checked in): GitLab URL, project, flags
└── hooks-config.local.json    ← Local only (gitignored): tokens, secrets
```

### hooks-config.json (Shared)
```json
{
  "gitlabUrl": "http://gitlab.internal.example",
  "gitlabProject": "qc_pipeline/lift",
  "mrTargetBranch": "main",
  "disableAutoCommit": false,
  "disableAutoMR": false
}
```

### hooks-config.local.json (Local)
```json
{
  "gitlabToken": "glpat-****"
}
```

**Design Pattern**: Shared config is version-controlled; secrets stay local. Any hook can read both files to get the full picture.

---

# 4. GitLab CI/CD Pipeline

## Pipeline Stages

```
┌─────────────────────┐     ┌─────────────────────┐
│  Stage 1: validate  │────▶│  Stage 2: integration│
│  ─────────────────  │     │  ───────────────────  │
│  DAG import check   │     │  End-to-end test      │
│  (DagBag parse)     │     │  (live Docker stack)  │
│  ~1 min             │     │  ~15-30 min           │
└─────────────────────┘     └─────────────────────┘
```

## Stage 1: validate:dags

```yaml
validate:dags:
  stage: validate
  before_script:
    - pip install apache-airflow==3.1.7
        apache-airflow-providers-ssh
        apache-airflow-providers-postgres
        gspread google-auth
    - airflow db migrate
  script:
    - python3 scripts/validate_dags.py    # DagBag import check
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
    - if: $CI_COMMIT_BRANCH == "main"
```

Fast gate — catches syntax errors, missing imports, broken DAG definitions in ~1 minute.

---

# 4a. Integration Test Stage

## Stage 2: integration:test

```yaml
integration:test:
  stage: integration
  needs: [validate:dags]
  variables:
    AIRFLOW_API_URL: "http://localhost:8091"
    PRODUCTION_DB_HOST: "localhost"
    PRODUCTION_DB_PORT: "5443"
  script:
    - python3 scripts/integration_test.py
  timeout: 45m
```

## 5-Phase End-to-End Test

| Phase | Name | What It Tests |
|-------|------|---------------|
| 1 | STAGE | SCP test files to remote server via SSH |
| 2 | SEED | INSERT test order into production DB |
| 3 | TRIGGER | Trigger the poller DAG via Airflow API |
| 4 | MONITOR | Watch DAG run to completion, check task states |
| 5 | VERIFY | Validate delivered files at destination |

**Key**: Tests run against the **live Docker Compose stack** on the CI runner — not mocks.

---

# 4b. CI Trigger Rules

## When Does CI Run?

```yaml
rules:
  - if: $CI_PIPELINE_SOURCE == "merge_request_event"   # MR opened/updated
  - if: $CI_COMMIT_BRANCH == "main"                     # Direct push to main (post-merge)
```

## Runner Configuration

- **Shell executor** on `gatekeeper` (the development server)
- Accesses the live Docker Compose stack (Airflow, PostgreSQL, Redis)
- SSH to HPC clusters for staging test files
- No containerized CI — tests need real infrastructure access

```
┌─────────┐     ┌──────────┐     ┌──────────────┐
│ GitLab  │────▶│ Runner   │────▶│ Docker Stack  │
│ Server  │     │ (gatekeeper)    │     │ (Airflow 3)   │
│         │     │          │────▶│ Prod DB       │
│         │     │          │────▶│ HPC (SSH)     │
└─────────┘     └──────────┘     └──────────────┘
```

---

# 5. Skills & Agents — Domain-Specific AI Modules

## What Are Skills?

Skills are **markdown-defined behavioral modules** that teach the AI how to handle specific domains. They are invoked explicitly (`/skill-name`) or triggered by context.

```
.claude/skills/
├── dag-plugin-sync/SKILL.md     ← Enforce plugin-first architecture
├── check-dags/SKILL.md          ← Analyze Airflow logs for DAG health
~/.claude/skills/
├── babysit-mr-ci/SKILL.md       ← Autonomous CI repair loop
└── graphify/SKILL.md            ← Knowledge graph generation
```

## Skill Design Pattern

```markdown
---
name: skill-name
description: When to invoke this skill
---

# Title
## Phase 1 — Check something
## Phase 2 — Do something
## Rules & Constraints
```

A skill is a **structured decision tree** in markdown that the AI follows step by step.

---

# 5a. dag-plugin-sync Skill

## Purpose

Enforces the LIFT architectural rule: **DAG files contain only imports and `with DAG():` blocks. All callable logic lives in `plugins/`.**

## Flow

```
About to write a function in dags/*.py
         │
    ┌────▼────────────────────────┐
    │ Phase 1: Does it already    │
    │ exist in plugins/?          │
    │                             │
    │ 1a. Query knowledge graph   │──── graphify-plugins-out/ (30 communities)
    │ 1b. Grep fallback           │──── grep -r "def <name>" plugins/
    │ 1c. Decide                  │
    └────┬────────────────────────┘
         │
    ┌────▼────────────────────────┐
    │ Phase 2: If new function    │
    │ was written in DAG file,    │
    │ extract to plugins/         │
    │                             │
    │ - Identify target plugin    │
    │ - Move function body        │
    │ - Add import to DAG         │
    │ - Update knowledge graph    │
    └─────────────────────────────┘
```

**Target Invariant**: `dags/*.py` → imports only | `plugins/` → all logic

---

# 5b. check-dags Skill

## Purpose

After modifying DAG files, verify they parse and execute correctly by reading Airflow logs — then **auto-fix errors**.

## Scope

Only checks **recently modified** DAGs (git diff), not all DAGs.

## Output: DAG Health Report

```
## DAG Health Report — Modified DAGs (2026-05-11)

### Parsing Status
| DAG File                         | Status | Details    |
|----------------------------------|--------|------------|
| order_delivery_triggerer_dag.py  | OK     |            |
| order_info_scheduler_dag.py      | ERROR  | ImportError|

### Execution Status
| DAG ID              | Latest Run    | Tasks  | Status |
|---------------------|---------------|--------|--------|
| order_info_scheduler| scheduled__.. | 4/4 OK | OK     |
```

## Auto-Fix

Reads traceback → maps to source file → applies minimal fix → re-validates.

---

# 5c. Agents — Tiered Model Routing

## Agent Architecture

```
.claude/agents/
├── lift-fast-helper.md    ← Haiku (cheap), maxTurns: 4, quick tasks
└── lift-dag-helper.md     ← Opus (full), maxTurns: 6, complex DAG work
```

## /lift-smart Command — Cost-Optimized Routing

```
User Request
     │
┌────▼─────────────────┐
│ Step 1: Haiku agent   │──── Fast search, small edits
│ (lift-fast-helper)    │     maxTurns: 4
└────┬─────────────────┘
     │
     │ Needs escalation?
     │
┌────▼─────────────────┐     ┌──────────────────────┐
│ No → Return result   │     │ Yes → Opus agent     │
│                      │     │ (lift-dag-helper)    │
└──────────────────────┘     │ Deep reasoning       │
                             │ maxTurns: 6          │
                             └──────────────────────┘
```

**Result**: ~80% of tasks handled by the cheap model; expensive model only for complex reasoning.

---

# 6. The babysit-mr-ci Skill

## The Problem

After pushing a feature branch, the developer must:
1. Wait for CI pipeline to start
2. Wait for it to finish (15-30 min)
3. If it fails: read job logs, diagnose, fix code, push, repeat

This is **repetitive, interruptive, and slow**.

## The Solution

`/babysit-mr-ci` — an **autonomous CI repair loop** that monitors the pipeline, reads failure logs, fixes code, pushes, and repeats until CI passes.

---

# 6a. babysit-mr-ci — Flow Diagram

```
┌───────────────────┐
│ Invoke / Wake up  │
└────────┬──────────┘
         │
    ┌────▼────────────┐
    │ On feature      │── main → STOP
    │ branch?         │
    └────┬────────────┘
         │ yes
    ┌────▼────────────┐
    │ Unpushed        │── yes → git push
    │ commits?        │
    └────┬────────────┘
         │
    ┌────▼────────────┐
    │ GET latest      │
    │ pipeline status │
    └────┬────────────┘
         │
    ┌────┴────────────────────────────────────┐
    │              │              │            │
  running       success        failed      no pipeline
    │              │              │            │
  sleep 120s    STOP ✅       iteration    create MR
  (in cache     Report MR     > 10?        sleep 60s
   window)      URL              │
                            ┌────┴────┐
                           yes       no
                            │         │
                         STOP ⛔    Read job logs
                         max iter   Diagnose error
                                        │
                                   ┌────┴────┐
                                 fixable?   not fixable
                                   │              │
                              Fix code         STOP ⛔
                              Commit           Report error
                              Push
                              sleep 90s
```

---

# 6b. babysit-mr-ci — GitLab API Integration

## Config Resolution (First Iteration Only)

```bash
# Read from hooks config
GITLAB_URL="http://gitlab.internal.example"           # hooks-config.json
GITLAB_PROJECT="qc_pipeline/lift"          # hooks-config.json
TOKEN="glpat-****"                         # hooks-config.local.json
PROJECT_ID=$(curl .../projects?search=lift) # API lookup, cached
BRANCH=$(git rev-parse --abbrev-ref HEAD)
```

## API Calls Used

| Action | API Endpoint |
|--------|-------------|
| Get pipeline status | `GET /projects/:id/pipelines?ref=$BRANCH&per_page=1` |
| List failed jobs | `GET /projects/:id/pipelines/:pid/jobs` |
| Read job logs | `GET /projects/:id/jobs/:jid/trace` |
| Check/create MR | `GET/POST /projects/:id/merge_requests` |

All using the GitLab v4 REST API with `PRIVATE-TOKEN` header.

---

# 6c. babysit-mr-ci — Failure Diagnosis

## Stage-Specific Diagnosis

### validate:dags (Stage 1 — ~1 min)

```
Log contains Python traceback → file path + line number
   → Read DAG file at that line
   → Fix syntax/import error
   → Validate locally: python3 scripts/validate_dags.py
   → Commit + push
```

### integration:test (Stage 2 — ~15-30 min)

| Phase | Log Keyword | Likely Cause | Fix Strategy |
|-------|-------------|-------------|--------------|
| STAGE (1) | `scp` / `mkdir` | SSH/file issue | Report to user |
| SEED (2) | `INSERT` | DB schema mismatch | Fix column names |
| TRIGGER (3) | `Poller.*failed` | Poller DAG error | Fix plugin code |
| MONITOR (4) | task + `failed` | Delivery task error | Read traceback → fix plugin |
| VERIFY (5) | delivery mismatch | FTP issue | Currently skipped |

---

# 6d. babysit-mr-ci — Timing Strategy

## ScheduleWakeup Intervals

| Situation | Delay | Why |
|-----------|-------|-----|
| Pipeline running (validate stage) | 120s | Stay in prompt cache window (5-min TTL) |
| Just pushed a fix | 90s | CI starts in ~30s, validate ~60s |
| Waiting for pipeline to appear | 60s | Short wait for GitLab to create |
| Integration test running | 270s | Test takes 15-30 min, stay in cache |

## Prompt Cache Optimization

```
 0s────────60s────────120s────────180s────────240s────────300s
 │          │          │           │           │           │
 │  Cache warm (cheap, fast)                  │  Cache expires
 │◄──────────────────────────────────────────▶│  (cold restart)
 │                                                        │
 │  All sleeps stay under 270s to reuse cached context    │
```

## Stop Conditions (No More Wakeups)

1. **CI passed** → Report MR URL
2. **10+ iterations** → Report last error, ask for help
3. **Unfixable** → Infrastructure/credential issue → Report and stop

---

# 7. End-to-End Workflow

## From Feature to Merge — Fully Automated

```
Developer                    Claude Code                    GitLab
    │                            │                            │
    │  "Add FTP delivery"        │                            │
    ├───────────────────────────▶│                            │
    │                            │                            │
    │                    ┌───────┴────────┐                   │
    │                    │ dag-plugin-sync │                   │
    │                    │ Check plugins/  │                   │
    │                    │ graph first     │                   │
    │                    └───────┬────────┘                   │
    │                            │                            │
    │                    ┌───────┴────────┐                   │
    │                    │ Write code     │                   │
    │                    │ in plugins/    │                   │
    │                    └───────┬────────┘                   │
    │                            │                            │
    │                    ┌───────┴────────┐                   │
    │                    │ PostToolUse    │                   │
    │                    │ auto_commit.sh │                   │
    │                    │ + graphify     │                   │
    │                    └───────┬────────┘                   │
    │                            │                            │
    │  "/babysit-mr-ci"          │                            │
    ├───────────────────────────▶│                            │
    │                            │  git push                  │
    │                            ├───────────────────────────▶│
    │                            │                  CI starts │
    │                            │◄───────────────────────────┤
    │                            │                            │
    │                    ┌───────┴────────┐                   │
    │                    │ Sleep 120s     │                   │
    │                    │ (cache warm)   │                   │
    │                    └───────┬────────┘                   │
    │                            │                            │
    │                            │  GET pipeline status       │
    │                            ├───────────────────────────▶│
    │                            │          status: failed    │
    │                            │◄───────────────────────────┤
    │                            │                            │
    │                    ┌───────┴────────┐                   │
    │                    │ Read job trace │                   │
    │                    │ Diagnose error │                   │
    │                    │ Fix code       │                   │
    │                    │ Commit + push  │                   │
    │                    └───────┬────────┘                   │
    │                            │  git push (fix)            │
    │                            ├───────────────────────────▶│
    │                            │                  CI starts │
    │                            │                            │
    │                            │  ... (repeat loop) ...     │
    │                            │                            │
    │                            │  GET pipeline status       │
    │                            ├───────────────────────────▶│
    │                            │         status: success    │
    │                            │◄───────────────────────────┤
    │                            │                            │
    │  "CI passed! MR ready"     │                            │
    │◄───────────────────────────┤                            │
    │                            │                            │
    │  Developer reviews + merges                             │
    ├─────────────────────────────────────────────────────────▶
```

---

# 7a. Configuration File Map

## Complete Harness File Tree

```
LIFT_dev/
├── CLAUDE.md                              ← AI briefing (rules, SSH, DAGs)
├── .gitlab-ci.yml                         ← 2-stage CI pipeline
├── .claude/
│   ├── settings.json                      ← Hooks, permissions (shared)
│   ├── settings.local.json                ← Permissions, auto-mode (local)
│   ├── hooks/
│   │   ├── auto_commit.sh                 ← PostToolUse: auto-commit + graphify
│   │   └── config/
│   │       ├── hooks-config.json          ← GitLab URL, project (shared)
│   │       └── hooks-config.local.json    ← GitLab token (local, gitignored)
│   ├── skills/
│   │   ├── dag-plugin-sync/SKILL.md       ← Enforce plugin-first architecture
│   │   └── check-dags/SKILL.md            ← DAG health check + auto-fix
│   ├── agents/
│   │   ├── lift-fast-helper.md            ← Haiku (cheap) agent
│   │   └── lift-dag-helper.md             ← Opus (full) agent
│   └── commands/
│       ├── lift-smart.md                  ← Cost-optimized routing
│       └── lift-loop-dag-health.md        ← Periodic DAG parse check
│
~/.claude/
├── settings.json                          ← Global: plugins, statusline, Stop hook
└── skills/
    └── babysit-mr-ci/SKILL.md             ← Autonomous CI repair (cross-project)
```

---

# 7b. Metrics & Impact

## Before vs. After Harness Engineering

| Metric | Before | After |
|--------|--------|-------|
| CI failure → fix → re-run cycle | 30-60 min (manual) | 5-15 min (automated) |
| Context switches per CI failure | 3-5 (read logs, find file, fix, test, push) | 0 (fully autonomous) |
| Forgotten commits (large edits) | Common | Eliminated (auto-commit hook) |
| Wrong SSH connection used | Occasional | Blocked (auto-mode + CLAUDE.md) |
| Code in DAG files (architecture violation) | Frequent | Prevented (dag-plugin-sync skill) |
| Knowledge graph staleness | Manual updates | Auto-refreshed on every edit |

## Cost Optimization

| Task Type | Model Used | Relative Cost |
|-----------|-----------|---------------|
| File search, small edits | Haiku (lift-fast-helper) | 1x |
| DAG debugging, complex logic | Opus (lift-dag-helper) | ~20x |
| Routing decision | /lift-smart command | Haiku first, escalate if needed |

---

# Summary

## The 5 Pillars of Harness Engineering

| Pillar | Implementation | What It Prevents |
|--------|---------------|-----------------|
| **1. Rules as Config** | CLAUDE.md + auto-mode soft_deny | AI violating project/infra constraints |
| **2. Event-Driven Hooks** | PreToolUse, PostToolUse, Stop | Forgotten commits, stale graphs, context overflow |
| **3. CI/CD Integration** | .gitlab-ci.yml + babysit-mr-ci | Manual CI babysitting, slow fix cycles |
| **4. Domain Skills** | dag-plugin-sync, check-dags | Architecture violations, undetected DAG errors |
| **5. Cost-Optimized Agents** | lift-fast-helper + lift-dag-helper | Expensive model usage for trivial tasks |

## Key Takeaway

> **Harness Engineering turns an AI coding assistant into a disciplined team member** — one that follows your rules, automates your ops, and fixes its own CI failures.

---

# _(Git Flow slides — to be added manually)_
