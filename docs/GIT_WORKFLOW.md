# Git workflow — Ishan's solo integration build

## Current operating model

Ishan is building the complete integrated QuickCart application directly on `develop` so the project does not wait for the five parallel contributors. The other five members must continue to work only on their assigned feature branches. Their work remains separate until Ishan explicitly reviews and chooses to integrate it.

This is a deliberate temporary workflow for the hackathon. It is not the team's usual production branching convention.

## Branch ownership

| Branch | Owner | Rule |
|---|---|---|
| `main` | Ishan / release owner | Submission-ready branch; do not push during active development |
| `develop` | Ishan | Ishan's complete end-to-end implementation and integration branch |
| `feature/siddhi-streaming` | Siddhi | Streaming experiments and independently developed module only |
| `feature/rutik-batch-etl` | Rutik | Batch ETL and independent Gold outputs only |
| `feature/ankita-ml` | Ankita | ETA and demand model module only |
| `feature/harsh-fullstack` | Harsh | FastAPI/React module only |
| `feature/kshitij-qa` | Kshitij | QA, load and reliability tests only |
| `feature/ishan-platform-order` | Reserved | Not used for Ishan's current solo build; do not push here unless Ishan asks |

## Ishan's workflow

Ishan works directly on `develop`:

```bash
git switch develop
git pull --ff-only origin develop
# edit and test the integrated application
git status
git add <specific-files>
git commit -m "feat(scope): describe implementation"
git push origin develop
```

Before each push, run at least:

```bash
python -m compileall -q api services simulator streaming batch ml scripts tests
python -m pytest -q
git diff --check
```

Run Docker/Spark integration checks whenever the local environment is available. Do not claim throughput or failure-resilience targets without measured results.

## Other members' workflow

The five contributors work only on their own feature branch. They must not push to `develop` or `main`.

```bash
git clone https://github.com/Er-Ishan-Srivastav/QuickCart-Team5.git
cd QuickCart-Team5
git fetch origin
git switch --track origin/feature/<your-assigned-branch>
```

Commit and push only to that branch:

```bash
git status --short --branch
git add <your-owned-folder>
git commit -m "feat(scope): describe your change"
git push -u origin HEAD
```

Do not merge or open an automatic PR into `develop` unless Ishan specifically requests it. At handoff, give Ishan the branch name, latest commit SHA, setup/run commands, test results, sample input/output and known limitations.

## Shared repository rules

- Never use `git push --force` on shared branches.
- Do not change common event schemas, topic names, Redis key namespaces, API routes or data contracts without telling Ishan first.
- Do not commit `.env`, credentials, extracted raw data, generated Parquet, caches or temporary benchmark output.
- Do not rewrite history or amend a commit that has already been pushed.
- If a conflict occurs, stop and ask Ishan; do not resolve another owner's changes by guessing.

## Commit message convention

```text
feat(order): reserve complete basket atomically
feat(streaming): add five-minute store windows
feat(batch): write store-hour Gold metrics
feat(ml): add four-hour SKU forecast
feat(frontend): show live order and stock updates
test(reliability): verify restart and replay behavior
docs(platform): update local run instructions
```
