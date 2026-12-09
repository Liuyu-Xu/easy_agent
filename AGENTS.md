# Project testing rules

The source release includes a local smoke test in [README.md](README.md).
The maintainer's development checkout also contains the full regression suite.
After each round of changes in that checkout, follow its regression procedure
and record the actual results. Run the deterministic suite first. Use the
combined regression entry point for a single foreground live test with an
explicitly authorized model account. Treat a failed live request as a failed check.

Read credentials only inside local test/runtime processes. Never print, copy,
commit, or include secret values in commands, logs, exceptions, or evidence.
Keep the external account file read-only. Use only the credentials for the
authorized model account.

Document unresolved public behavior and implement against
the approved scope and written design. Live smoke tests do not replace fault
injection, concurrency, or deterministic regression tests.
