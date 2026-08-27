# dag-plugin-sync Skill Design

**Date:** 2026-05-01  
**Branch:** `feat/order_delivery_triggerer_improvements`  
**Status:** Approved (Approach A)

---

## Summary

Replace the `PreToolUse` Python hook (`dag_plugin_check.py`) with a Claude skill that enforces the LIFT plugin-first architecture: DAG files in `dags/` must only contain `with DAG():` blocks and imports — all callable logic lives in `plugins/`.

The hook only blocked writes reactively. The skill guides Claude proactively: check before writing, then also refactor if new functions were created.

---

## Skill Location

```
.claude/skills/dag-plugin-sync/SKILL.md   # project-local skill
```

CLAUDE.md에 트리거 규칙 추가:
```
Before writing any def in dags/, invoke the dag-plugin-sync skill.
```

---

## Skill Content Design

### Frontmatter

```yaml
---
name: dag-plugin-sync
description: Use when writing or editing Python files inside dags/ — especially before adding a new def, function body, or callable logic to a DAG file
---
```

### Checklist (what Claude does when skill is invoked)

**Phase 1 — Before writing:**

1. Grep `plugins/` for the function name(s) about to be written.
2. Also grep for synonymous names and similar logic (e.g. `deliver_ftp`, `ftp_deliver`, `_deliver_ftp`).
3. **Found exact match** → stop, import from the existing plugin module instead.
4. **Found similar function** → generalise the plugin function to cover the new use-case, then import.
5. **Not found** → proceed to write in DAG file, but mark for Phase 2 extraction.

**Phase 2 — After writing (if new def was created in DAG file):**

6. Identify which `plugins/order_delivery_*.py` file the new function belongs in (by feature/DB-access grouping).
7. Move the function body there, preserving all imports it needs.
8. Add the corresponding import line to the DAG file.
9. Verify the DAG file contains no `def` bodies (only `with DAG():` block + imports).

### Target state invariant

```
dags/*.py  →  imports + with DAG(): block only
plugins/   →  all callable logic (task functions, helpers, constants)
```

---

## Files Changed

| File | Action |
|------|--------|
| `.claude/skills/dag-plugin-sync/SKILL.md` | **Create** |
| `CLAUDE.md` | **Add** trigger rule in a new `## Skills` section |
| `.claude/hooks/dag_plugin_check.py` | **Delete** |
| `.claude/settings.json` | **Remove** `Edit\|Write` PreToolUse hook entry |

---

## Key Decisions

| Decision | Rationale |
|----------|-----------|
| Project-local (`.claude/skills/`) not global | LIFT-specific architecture pattern; would be noise in other projects |
| Skill replaces hook entirely | Skill covers both detection AND refactoring; hook only blocked writes |
| Phase 1 + Phase 2 split | Phase 1 prevents duplication; Phase 2 cleans up when it slips through |
| CLAUDE.md trigger (not manual `/skill`) | Automatic — Claude shouldn't need to be told to check every time |
