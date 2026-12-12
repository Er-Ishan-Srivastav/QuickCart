# GitHub collaboration workflow

## Branch model

- `main`: stable final submission only.
- `develop`: shared integration branch; it must remain runnable.
- Feature branches are short-lived and owned by one person.

The starter repository has `main`, `develop`, and one empty feature branch per owner pre-created. Check out your assigned branch after cloning.

Recommended branches:

| Owner | Branch |
|---|---|
| Ishan | `feature/ishan-platform-order` |
| Siddhi | `feature/siddhi-streaming` |
| Rutik | `feature/rutik-batch-etl` |
| Ankita | `feature/ankita-ml` |
| Harsh | `feature/harsh-fullstack` |
| Kshitij | `feature/kshitij-qa` |

## One-time GitHub setup (Ishan)

1. Create an empty GitHub repository named `QuickCart-Team5` (do not initialise it with a README if this local starter already has one).
2. Add the five teammates as collaborators with **Write** access. Keep repository administration with the team lead.
3. Push all initial branches using the command below. `main` and `develop` are already initialized locally.
4. Protect `main` so changes go through a PR; keep Ishan as the release integrator.
5. Create a GitHub Project board with columns: `Backlog`, `Ready`, `In Progress`, `Review`, `Blocked`, `Done`.
6. Add labels: `platform`, `streaming`, `batch`, `ml`, `frontend`, `qa`, `integration`, `blocker`, `p0`, `p1`.
7. Share the repository URL and confirm every member can clone, create a branch and push.

## Initial push (Ishan)

After creating the empty GitHub repository, run from the project root:

```bash
git remote add origin https://github.com/<OWNER>/QuickCart-Team5.git
git push -u origin --all
```

Replace `<OWNER>` with the GitHub account or organisation that owns the repository.

## Clone (all members)

```bash
git clone https://github.com/<OWNER>/QuickCart-Team5.git
cd QuickCart-Team5
git fetch origin
```

Then check out the exact branch assigned to you:

| Member | Command |
|---|---|
| Ishan | `git switch --track origin/feature/ishan-platform-order` |
| Siddhi | `git switch --track origin/feature/siddhi-streaming` |
| Rutik | `git switch --track origin/feature/rutik-batch-etl` |
| Ankita | `git switch --track origin/feature/ankita-ml` |
| Harsh | `git switch --track origin/feature/harsh-fullstack` |
| Kshitij | `git switch --track origin/feature/kshitij-qa` |

## Set your commit identity (each member, once per clone)

The starter's two setup commits use a neutral local placeholder identity. Set your own Git identity before making your first personal commit:

```bash
git config user.name "Your Full Name"
git config user.email "your-verified-github-email-or-noreply-address"
```

Use an email associated with your GitHub account (or its GitHub-provided noreply address) if you want your commits attributed to your profile.

## Daily/continuous work loop

At the start of a work slice:

```bash
git switch develop
git pull --rebase origin develop
git switch -c feature/<your-name>-<module>
```

Commit and push frequently:

```bash
git add <your-owned-files>
git commit -m "feat(scope): describe the change"
git push -u origin HEAD
```

Open a Pull Request with:

- **base:** `develop`
- **compare:** your feature branch
- **reviewers:** Ishan plus the relevant adjacent owner; Kshitij checks tests where relevant

After review, merge the PR (prefer squash merge for short hackathon branches), then delete the feature branch. Before starting the next slice, sync with `develop` again.

## Integration cadence

- Every member pushes a first skeleton/interface commit early.
- Integrate at least once per hour, or immediately when a contract is ready.
- Do not hold large branches until the module is "finished".
- Keep `develop` runnable; do not merge knowingly broken work.
- Only Ishan merges `develop` into `main` for release/submission.

## Avoiding conflicts

- Keep each member inside their owned folders.
- Shared files (`docs/INTEGRATION_CONTRACTS.md`, dependency manifests, Compose files and common config) require Ishan's coordination.
- Do not let two members edit the same dependency file in parallel. Send additions to the owner, who merges them together.
- Rebase only your own feature branch. Never rebase or force-push `develop` or `main`.
- Do not commit generated CSV/Parquet, extracted data, models larger than the repository limit, local databases or `.env`.

## Quick recovery commands

```bash
# See current branch and uncommitted work
git status --short --branch

# Update your feature branch from the integration branch
git fetch origin
git rebase origin/develop

# If a rebase becomes confusing, abort it safely
git rebase --abort

# Inspect recent history
git log --oneline --graph --decorate -12
```

Do not use `git reset --hard`, `git clean -fd`, or force-push as a routine conflict-resolution method. Ask the file owner before discarding shared work.
