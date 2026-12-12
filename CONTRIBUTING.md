# Contributing to QuickCart

## Current branch ownership

Ishan is building the complete integrated product directly on `develop` for the current hackathon sprint. The other five contributors must work only in their own feature branches. Do not push to `develop` or `main`, and do not merge your branch unless Ishan requests it.

Read [docs/GIT_WORKFLOW.md](docs/GIT_WORKFLOW.md) for the branch map and exact commands.

## Member workflow

```bash
git fetch origin
git switch --track origin/feature/<your-assigned-branch>
git status --short --branch
```

Work inside your owned folder, commit meaningful increments and push only your feature branch:

```bash
git add <your-owned-folder>
git commit -m "feat(scope): describe your work"
git push -u origin HEAD
```

## Handoff to Ishan

When your independent module is ready, share:

1. Feature branch and latest commit SHA.
2. Exact setup/install/run commands.
3. Tests run and their output.
4. Example input and output.
5. Public function/API/schema contracts.
6. Known limitations and unfinished work.

Do not assume that a branch has been merged simply because it has been pushed.

## Safety rules

- Do not commit `.env`, credentials, API keys, extracted source data, generated Parquet, caches or temporary load-test data.
- Do not change common event schemas, Kafka topic names, Redis key patterns or API routes without approval from Ishan.
- Never force-push or rewrite shared branch history.
