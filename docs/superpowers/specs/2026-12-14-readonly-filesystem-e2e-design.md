# E2E tests for ArcadeDB on read-only filesystems

## Intent

IPED (sepinf-inc/IPED#3087) shares forensic cases on DVD-R, read-only network shares and read-only VHDX, so the
evidence cannot be changed by mistake. Neo4j forces them to copy the database to writable storage first. We want CI
proof that ArcadeDB opens and queries a database where it lies.

## Goals

- Embedded (`MODE.READ_ONLY`, IPED's path) and server (`arcadedb.server.defaultDatabaseMode=read_only`) both work.
- Nothing fails, and nothing is written.

## Non-goals (step 1)

- SMB read-only share and Windows VHDX (step 2).
- Opening a database that needs recovery: refusal is the expected behaviour.

## Anti-goals

- A green run that never touched a read-only filesystem (silent skip in CI, or a mount that was writable).
- Fixing engine defects inside the test change. A defect gets its own issue and regression test.

## Approaches

| Option | Trade-off |
|---|---|
| A. Server image with `databases/` mounted `:ro` | Simple, misses the embedded path |
| B. Probe program in a container, using the image's jars | Matches IPED, says nothing about the server |
| **C. Both, one fixture (chosen)** | More code, covers both uses |

## Design

Module `e2e`, Testcontainers, image chosen as in `ArcadeContainerTemplate` (but with its own containers).

**Fixture.** Created by the image under test, closed cleanly: vertex and edge types, a few thousand records, unique,
non-unique, full-text and vector indexes, a time series type, and one type with a very long name (component file
names matter on optical filesystems).

**Probe.** A small Java class in the test sources, run in a container against the image's `lib/*`. It creates the
fixture, or opens it `READ_ONLY` and runs the checks, printing one line per check and exiting non-zero on failure.
Embedded runs are skipped on the native image.

**Storage variants.**

| Variant | How | Privileged |
|---|---|---|
| `:ro` mount | Docker volume or bind mount | No |
| Writable mount, `READ_ONLY` mode | Same, `:rw` | No |
| ISO9660 + Rock Ridge + Joliet | `xorriso`, `mount -o loop,ro` | Yes |
| ISO9660, Joliet names only | same image, `mount -o loop,ro,norock` | Yes |
| UDF | `mkudffs`, copy, remount `ro` | Yes |

**Checks.**

- Count, index lookup, traversal, shortest path, full-text, vector and time series queries return the same results as
  on the writable fixture.
- A large `ORDER BY` / `GROUP BY` query succeeds (catches spill files written beside the data).
- Record writes (SQL and Cypher) and schema changes are rejected.
- Open and close twice.
- No `ReadOnlyFileSystemException` or "Read-only file system" text in the logs (catches swallowed write errors).
- SHA-256 and file list identical before and after. This only means something on the writable mount.
- A database left uncleanly closed (`database.lck` present) is refused with "needs recovery".

The server variant runs the query and rejection checks over HTTP on the `:ro` mount and the ISO.

## Calls made by Claude

- Joliet-only may truncate long names. It passes if the database either works or fails with a clear error; the result
  goes into the reply to IPED.
- A host that cannot loop-mount skips locally and **fails** in CI.

## Left to the builder

- Verify `xorriso` and `udftools` install on the image's Alpine base, and that the CI runner kernel has `udf`.
- File ownership between the image's uid 1000 and the runner.

## Verification

Run `e2e` against a locally built image. To prove the tests can fail: open `READ_WRITE` on the `:ro` mount and
expect red.
