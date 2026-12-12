# Contributing to QuickCart

## Before making changes

```bash
git switch develop
git pull --rebase origin develop
git switch -c feature/<owner>-<module>
```

Use the branch names in `docs/GIT_WORKFLOW.md`.

## While working

- Work primarily inside your owned folders.
- Do not independently rename shared topics, JSON fields, Redis key namespaces, API routes or Parquet table names.
- If a shared contract needs changing, open a small PR or raise it in the team integration channel first.
- Commit at meaningful checkpoints; do not wait until the module is complete.
- Keep generated data and secrets out of Git.

## Before opening a PR

```bash
git status
git diff --check
# Run the tests relevant to your module
git fetch origin
git rebase origin/develop
git push -u origin HEAD
```

Open a PR from your feature branch into `develop`. Include:

1. What changed.
2. How to run it.
3. Tests run and their results.
4. Interface/schema changes.
5. Known limitations or follow-up work.
6. A screenshot or short clip for UI changes.

## Review and merge

- The module owner confirms the implementation.
- Kshitij checks the relevant tests and integration impact.
- Ishan approves shared-contract and integration changes and merges the PR.
- Resolve conflicts with the owner of the affected files. Do not force-push shared branches.

## Commit message convention

Use concise imperative messages with a scope:

```text
feat(streaming): publish rider location events
feat(order): reserve full basket atomically
fix(batch): flag invalid store-sku combinations
test(inventory): cover concurrent reservations
docs(contracts): clarify order status payload
```
