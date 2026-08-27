# GitLab Credentials (push/pull to `qc_pipeline/lift`)

The LIFT repo lives on the self-hosted GitLab at `http://gitlab.internal.example/qc_pipeline/lift.git`.
This host is HTTP (not SSH), so git authenticates with a username + token pulled from a
credential helper.

## How auth is wired

```bash
git config --get credential.helper   # → store
```

The `store` helper reads `~/.git-credentials`, one credential per line:

```
http://<username>:<token>@gitlab.internal.example
```

## The gotcha that bit us (403 on push)

`~/.git-credentials` can hold **multiple credentials for the same host**. Ours had three:

```
http://gitlab-ci-token:***@gitlab.internal.example                 # CI job token — READ ONLY, cannot push
http://oauth2:***@gitlab.internal.example                          # personal access token (write) ✅
http://arbitrary_username_ignored_by_gitlab:***@gitlab.internal.example
```

When the remote URL carries **no username**, the `store` helper matches on host only and
returns the **first matching line** — the `gitlab-ci-token`. That token can `fetch`/`clone`
but has **no push rights**, so `git push` fails with:

```
remote: You are not allowed to push code to this project.
fatal: ... The requested URL returned error: 403
```

Read worked, write didn't — the classic symptom of the wrong (CI) credential being selected.

## The fix — pin the username in the remote URL

Put the username in the remote so `store` matches on `host + username` and returns the
correct (write-capable) token:

```bash
git remote set-url origin http://oauth2@gitlab.internal.example/qc_pipeline/lift.git
```

Verify which credential git will actually use:

```bash
printf 'protocol=http\nhost=gitlab.internal.example\nusername=oauth2\n\n' | git credential fill
# → username=oauth2  password=<the write token>
```

Confirm push rights without publishing anything:

```bash
git push --dry-run -u origin <branch>   # "* [new branch]" = auth OK
```

## Requirements for the push token

The `oauth2` token must be a **Personal/Project Access Token** belonging to an account with
**Developer role or higher** and the **`write_repository`** scope. Otherwise you still get 403
even after pinning the username.

## Troubleshooting checklist

```bash
git remote -v                                             # username present in URL?
git config --get credential.helper                        # store?
sed -E 's#(://[^:]+:)[^@]+@#\1***@#g' ~/.git-credentials  # which creds exist (masked)?
printf 'protocol=http\nhost=gitlab.internal.example\n\n' | git credential fill   # which one git picks
```

- **403 on push, fetch fine** → wrong credential selected (CI token first). Pin username as above.
- **`couldn't find remote ref <branch>`** → branch not yet on remote; it's local-only. Push it.
- Never delete the `gitlab-ci-token` line blind — CI may rely on it. Prefer pinning the username.
