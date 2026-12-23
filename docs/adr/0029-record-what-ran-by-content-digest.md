---
status: accepted
---

# Record what ran by content digest

`transformation_run` names the SHA-256 of a script, but nothing keeps the text behind it, the parameters or the Python it ran on. Once the file changes, nobody can say what an earlier version did.

Migration `007_transformation_lineage.sql` adds two tables that grow with deployments, not with telemetry:

- `transformation_script` holds the text of each script version.
- `transformation_definition` holds one JSON document with everything besides the Batch that decides a run: the entry point, the `context` argument exactly as the script receives it (label, script version, contract version, parameters, declared outputs), and the runtime (Python version and platform, the packages the interpreter can import, and the digest of the runner).

Both are identified by the SHA-256 of their content. A check constraint computes it again, so the database itself refuses a row whose content does not match its identity. The document has type `json`, which keeps the text; `jsonb` would rewrite numbers and the order of keys, and a script can notice both.

Every run names its definition, so a hundred Batches cost one definition. It is written in the transaction of the first run that uses it. The Python worker reports its runtime each time it starts, so an upgrade below a running Transformer leads to a new definition instead of a wrong one.

Texts and definitions are a few kilobytes per deployment and have no time limit; the reviewer chose this on 2026-12-23. Scripts and parameters are stored as they are and can be read by every login in `telemetrix_reader` (ADR-0021). There is no redaction: a script may not use the network, so it has no use for a secret, and a definition with a hidden part could not be repeated. Operators must keep secrets out of both.

## Considered Options

- **Digest only, text in Git** — nothing to store, but the scripts folder is mounted from anywhere, and an edit that was never committed is gone.
- **Script and parameters on every run** — simple to query, but copies the same kilobytes 17,000 times a day for each Asset.
- **Mark parameters as sensitive and hide them** — two different settings would look the same, for a need that the script contract excludes.
- **The digest of the container image as the runtime** — covers more, but the Transformer cannot see it, and it does not exist when running outside a container.

## Consequences

Migration 007 is required as soon as scripting is enabled. Without scripting nothing changes. Runs stored earlier have no definition; the text of their script is found if the same version runs again. Defaults inside a script are part of its text. The contract version stands for the Transformer's own rules, such as the derived Quality, so changing a rule needs a new contract version. Files, clocks and random numbers that a script uses against its contract are not recorded.
