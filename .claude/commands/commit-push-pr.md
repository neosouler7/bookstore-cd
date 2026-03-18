# Commit → Push → PR

Stage, commit, push, and open a pull request.

## Steps

1. Run `git status` and `git diff` to review changes.
2. Run `go build ./...` and `go vet ./...` — abort if either fails.
3. Stage relevant files (`git add`).
4. Write a concise commit message (imperative mood, ≤72 chars subject).
5. Commit and push to the current branch.
6. If on a feature branch, create a PR with `gh pr create` including a summary of what changed and why.
