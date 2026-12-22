# Verification Evidence

Before requesting code review or closing an issue, retain durable evidence for the
verification that supports the decision. Conversation history alone is not durable
evidence.

Record at least one durable source per claim:

- **Correctness**: exact formatting, lint, and test commands with their outcomes.
- **Acceptance**: milestone or end-to-end run commands, outcomes, CI run URLs, and
  retained reports or artifacts.
- **Performance**: benchmark configuration, machine context, committed output, or
  issue-comment evidence with repeated-run statistics where practical.
- **Failure diagnostics**: exact failure output, log locations, artifacts, and the
  hypothesis or root cause they support.

Committed documentation, CI run URLs, and issue comments are durable. Shell history
and assistant-session logs are not.
