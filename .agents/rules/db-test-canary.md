---
description: DB-gated tests must be non-destructive; SQL-injection/hostile-input proofs use a canary object, never dropping shared tables
condition: "crates/*/tests/**"
---

# DB test hygiene — canary, never destruction

Mandatory whenever you write or modify database-gated tests (they run against a Postgres shared by every test in the run):

1. NEVER drop, truncate, or otherwise destroy shared schema objects (`books`, `book_files`, `categories`, `book_categories`, `jobs`, `sync_runs`, `meta`, `_sqlx_migrations`). Other tests depend on them; one destructive payload fails the whole run.
2. Hostile-input and SQL-injection proofs MUST use the canary approach:
   - the injected payload attempts to create an object nothing else references, e.g. `x'; CREATE TABLE bookshelf_injection_canary(id int)`;
   - assert the canary's expected state — normally absence: `to_regclass('bookshelf_injection_canary') IS NULL`;
   - clean up with `DROP TABLE IF EXISTS bookshelf_injection_canary` regardless of the assertion outcome; a leftover is harmless and manually removable.
3. Throwaway rows must carry a dedicated `source` (e.g. `store-test`); cleanup deletes only those rows — never blanket deletes over shared data.
4. If you cannot prove the point without destruction, stop and surface the constraint — do not "temporarily" drop shared objects.
