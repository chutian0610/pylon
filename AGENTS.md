# Pylon

Agent instructions for this repo.

## Agent skills

### Issue tracker

Issues live in GitHub Issues (chutian0610/pylon), managed with the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one `CONTEXT.md` + `docs/adr/` at the repo root. See `docs/agents/domain.md`.

### Verification

Keep review and issue-closure evidence durable in the repository, CI, or issue
tracker. See `docs/agents/verification.md`.
