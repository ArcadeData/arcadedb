# Read-only SMB share and VHDX e2e (step 2 of #15510)

## Intent

Step 1 (#15519) proved ArcadeDB opens, queries and closes a database on a `:ro` volume, ISO9660 (Rock Ridge, Joliet) and UDF without writing. Step 2 covers the two media IPED users still report: a read-only SMB share and a read-only VHDX. A Docker `:ro` mount reproduces neither, so each gets its own mount path.

## Goals

- Open and query the fixture database from a read-only SMB share, in both read-only flavours.
- Open and query it from a VHDX attached read-only with NTFS inside.
- Same checks as step 1: same query results as the writable fixture, large `ORDER BY` / `GROUP BY`, writes and schema changes rejected, open and close twice, no write error in the log.
- Medium's file hashes and file list unchanged after the run.

## Non-goals

- A Windows CI job (`diskpart`, `net share`). Decided with the maintainer: Linux only. The Windows file API stays uncovered and is recorded as a gap in the PR.
- Recovery of a database that needs it (refusal is expected), already out of scope in #15510.
- Engine defects found by these tests get their own issues, not fixes in this PR.

## Anti-goal

A test that passes because the mount silently fell back to read-write. Every variant asserts the mount flags from `/proc/mounts` before the probe runs, as `disc.sh` does for `ro`.

## Approaches considered

1. **Linux privileged container per medium, same harness as step 1 (chosen).** Samba and `mount.cifs` over loopback for SMB. `qemu-nbd -r` plus an NTFS driver for VHDX. Reuses `ProbeContainers`, the derived image, exit 42 handling. Costs: needs a host with the `cifs` and `nbd` kernel modules; Docker Desktop on macOS will probably skip.
2. **Two containers for SMB (server and client).** Closer to a real share, but needs a Docker network and the client still needs privilege to mount. More moving parts, nothing extra tested at the file-system level. Rejected.
3. **Windows CI job.** Real VHDX and real SMB redirector, but no Windows e2e infrastructure exists and the user chose Linux only. Deferred.

## Design

Two new scripts next to `disc.sh` in `e2e/src/test/resources/readonly/`, run the same way (`runOnDisc`-style privileged one-shot container, exit 42 means the host cannot mount: skip locally, fail when `CI` is set).

**`smb.sh <variant>`**
- Starts `smbd` on 127.0.0.1 with one share backed by a directory holding the fixture.
- `client-ro`: share writable on the server, client mounts with `-o ro` (writes give EROFS).
- `server-ro`: `read only = yes` in `smb.conf`, client mounts read-write (writes give EACCES, "Permission denied"). This is what a user on a read-only share meets.
- Runs the probe against the CIFS mount point, as `disc.sh` does.

**`vhdx.sh`**
- `qemu-img create -f vhdx`, attach with `qemu-nbd`, `mkfs.ntfs`, copy the fixture, detach.
- Re-attach with `qemu-nbd --read-only`, mount NTFS `ro` (`ntfs3`, fall back to `ntfs-3g`), run the probe.

**Image:** `DiscImage` grows `samba`, `cifs-utils`, `qemu-img`, `qemu-nbd`, `ntfs-3g-progs` (apk), kept in one derived image so the build stays one step.

**Tests:** new `ReadOnlySmbIT` (two methods) and `ReadOnlyVhdxIT` (one method), same assertions as `ReadOnlyOpticalMediaIT`, extended so the log must also not contain "Permission denied" or "Access is denied". Skipped on the native image like the rest of the suite.

**CI:** no workflow change if the runner has the modules. First CI run decides this; if `nbd` is missing, the VHDX test is gated to a documented condition rather than left failing (open risk, see below).

## Review focus (from #15510)

Vector index never searched before close; two concurrent readers; read-only container root filesystem; database directory as mount root; stale `database.lck`. Each is checked against these media where the harness can reach it, or ledgered as covered by step 1.

## Open risks

- GitHub `ubuntu-latest` may lack the `nbd` module. Verified on the first CI run, not assumed.
- Samba and cifs behaviour (locking, mmap, case insensitivity) may expose a real engine defect. Per scope that becomes its own issue.
