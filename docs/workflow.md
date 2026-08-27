# Branch & GitLab MR Workflow

## Branch Naming Rules

| Prefix | Usage | Example |
|--------|-------|---------|
| `feat/` | New feature | `feat/order-delivery-ftp` |
| `fix/` | Bug fix | `fix/dag-parse-error` |
| `refactor/` | Refactoring | `refactor/fastq-deliverables` |
| `chore/` | Maintenance/Config | `chore/update-airflow-version` |

## Workflow

```bash
git checkout -b feat/<feature-name>     # 1. Create branch
# ... code ...
git push -u origin feat/<feature-name>  # 2. Push → auto-MR created
# 3. GitLab CI passes → merge to main
```

GitLab MR: http://gitlab.internal.example/qc_pipeline/lift/-/merge_requests

> Push failing with `403 You are not allowed to push code`? See
> [gitlab-credentials.md](gitlab-credentials.md) — usually the wrong (CI) credential is
> being selected from `~/.git-credentials`.

## Rules

- **No worktrees** — branches only
- **No direct commits to main** — `branch-guard.sh` blocks automatically
- **MR required** — no merges without CI passing

## Commit Message Convention

Format: `<type>: <description>`

| Type | When | Example |
|------|------|---------|
| `feat` | New feature | `feat: add FTP delivery for order triggerer` |
| `fix` | Bug fix | `fix: dag-parse-error on missing order_id` |
| `refactor` | Restructure only | `refactor: extract fastq path resolver to plugin` |
| `chore` | Config, CI, tooling | `chore: update airflow version to 3.1.7` |
| `docs` | Docs only | `docs: add SSH connection matrix to project-rules` |

- Lowercase after colon, present tense imperative
- Multi-area: `feat: add FTP delivery — update triggerer DAG and plugin`
- Run `git log --oneline -5` before committing to match existing style

## Automation Hooks

| Hook | Trigger | Action |
|------|---------|--------|
| `auto-commit.py` | Edit/Write (≥5 files or ≥100 lines) | Auto-commit with generated message |
| `auto-mr.py` | `git push` or Claude Stop event | Push if needed → create GitLab MR |
| `branch-guard.sh` | Any `git commit/push` via Claude | Block if on `main` |
| `post-dag-edit-check.sh` | Edit/Write on `*_dag.py` | Syntax check + dag_processor log scan |

### GitLab Token Setup (required for auto-MR)

```bash
# GitLab → User Settings → Access Tokens → scope: api
echo "GITLAB_TOKEN=<your_token>" >> .env
```

Disable locally via `.claude/hooks/config/hooks-config.local.json`:
```json
{ "disableAutoCommit": true, "disableAutoMR": true }
```
