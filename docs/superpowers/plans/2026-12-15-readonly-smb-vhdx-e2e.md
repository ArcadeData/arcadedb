# Read-only SMB share and VHDX e2e Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the `ReadOnly*IT` e2e suite with a read-only SMB share (two variants) and a read-only VHDX, issue #15510 step 2.

**Architecture:** One privileged one-shot container per medium, the same shape as `disc.sh` and `ProbeContainers.runOnDisc`. A shell script mounts the medium, asserts the mount is really read-only, then runs `ReadOnlyProbe check` on it as the unprivileged `arcadedb` user. Exit 42 means the host cannot mount: skip locally, fail when `CI` is set.

**Tech Stack:** JUnit 5, AssertJ, Testcontainers, Alpine packages (`samba`, `cifs-utils`, `qemu-img`, `qemu-nbd`, `ntfs-3g`, `ntfs-3g-progs`).

**Spec:** `docs/superpowers/specs/2026-12-15-readonly-smb-vhdx-e2e-design.md`

## Global Constraints

- Linux containers only. No Windows job.
- Files live in `e2e/src/test/java/com/arcadedb/e2e/readonly/` and `e2e/src/test/resources/readonly/`.
- New files carry the Apache 2.0 header of the neighbouring files. AssertJ only. No production code changes. No new Maven dependency.
- The probe runs as the `arcadedb` user, never root: `su arcadedb -s /bin/sh -c "java --add-modules jdk.incubator.vector -cp '/probe:/home/arcadedb/lib/*' com.arcadedb.e2e.readonly.ReadOnlyProbe check <path>/db"`.
- Exit code 42 = mount unsupported (`MOUNT_UNSUPPORTED`). The suite skips on the native image (`ProbeContainers.assumeJvmImage()`).
- Never `rm -rf`, `git reset --hard`, `git push --force`. No commit or push unless the user asks. Work in a worktree under `.worktrees/` on a branch named `test/15510-readonly-smb-vhdx-e2e`.
- Run: `ARCADEDB_DOCKER_IMAGE=<image> ./mvnw verify -Pintegration -pl e2e -Dit.test=<Class>`.
- Docker Desktop on macOS probably cannot mount cifs or attach nbd. A skip there is expected; a green GREEN needs a Linux host or CI.

## Review Focus

- A mount that silently came up read-write: the script asserts the flags itself and the test asserts them from the log.
- `server-ro`: write errors read "Permission denied", not "Read-only file system"; the log must contain neither.
- VHDX attached read-write by mistake: the script prints `NBD-READONLY 1` from `blockdev --getro` and the test asserts it.
- The fixture changing: the script hashes the medium's file list before and after the probe and prints `UNCHANGED` only when equal.
- Host without `cifs` or `nbd`: exit 42, never a plain failure (skip locally, fail on `CI`).

---

### Task 1: SMB share (client-ro and server-ro)

**Files:**
- Create: `e2e/src/test/resources/readonly/smb.sh`
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlySmbIT.java`
- Modify: `e2e/src/test/java/com/arcadedb/e2e/readonly/ProbeContainers.java`
- Modify: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyOpticalMediaIT.java` (use the shared helper)

**Interfaces:**
- Produces: `static Result ProbeContainers.runOnSmb(String volume, String variant)` (variants `client-ro`, `server-ro`); `static Result ProbeContainers.skipOrFailIfUnsupported(Result result, String medium)` which returns `result` unless `exitCode() == 42`, in which case it calls `fail(...)` when env `CI` is set and `assumeTrue(false, ...)` otherwise (the logic now inlined in `ReadOnlyOpticalMediaIT.burnAndCheck`, moved unchanged).
- Consumes: `ProbeContainers.start(...)`, `newFixtureVolume("/data/db")`.

- [ ] **Step 1: Write the failing test.** `ReadOnlySmbIT`, same `@BeforeAll`/`@AfterAll` as `ReadOnlyOpticalMediaIT`. Two tests, `clientMountedReadOnly` and `serverSideReadOnlyShare`, each calling `skipOrFailIfUnsupported(ProbeContainers.runOnSmb(fixture, variant), "SMB")` then asserting `exitCode()` is zero (message = log) and the log:
  - both: contains `"OK second open"`, `"UNCHANGED"`; does not contain `"FAIL "`, `"Read-only file system"`, `"Permission denied"`, `"Access is denied"`.
  - `client-ro`: contains `" /mnt/smb cifs ro"`.
  - `server-ro`: contains `" /mnt/smb cifs rw"` (the client side is writable on purpose) and `"SERVER-REFUSES-WRITE"`.

- [ ] **Step 2: Run it to see it fail.**
  Run: `./mvnw verify -Pintegration -pl e2e -Dit.test=ReadOnlySmbIT`
  Expected: FAIL (`runOnSmb` does not compile). Add the `ProbeContainers` methods as stubs first if needed so the failure is at runtime: script missing, exit 127, not 42.

- [ ] **Step 3: Implement `ProbeContainers`.** Add `SmbImage` next to `DiscImage`, lazy, same pattern, built `from(ProbeImage.NAME).user("root").run("apk add --no-cache samba cifs-utils")` and `copy("smb.sh", "/smb.sh")` (file from classpath `readonly/smb.sh`). Add `runOnSmb(volume, variant)` as `runOnDisc` does (`sh /smb.sh "$@"`, root, privileged, volume bound `ro` at `/data`). Add `skipOrFailIfUnsupported`, with the 42 constant as `static final int MOUNT_UNSUPPORTED = 42` replacing the private one in the optical test.

- [ ] **Step 4: Implement `smb.sh <client-ro|server-ro>`** (header and `MOUNT_UNSUPPORTED=42` as in `disc.sh`):
  - copy `/data/db` to `/srv/smb/db`, `chown -R arcadedb:arcadedb /srv/smb`;
  - write `/etc/samba/smb.conf` with a `[share]` at `/srv/smb`, `guest ok = yes`, `force user = arcadedb`, `map to guest = Bad User`, and `read only = yes` for `server-ro` only, `no` otherwise;
  - start `smbd -D`, wait up to 10 s for `nc -z 127.0.0.1 445`, else exit 1;
  - `mount -t cifs //127.0.0.1/share /mnt/smb -o guest,uid=arcadedb,gid=arcadedb,vers=3.0` plus `ro` for `client-ro`; a failing mount exits `$MOUNT_UNSUPPORTED`;
  - `grep " /mnt/smb " /proc/mounts`;
  - prove the refusal as `arcadedb`: `su arcadedb -s /bin/sh -c "touch /mnt/smb/probe.write"` must fail, else exit 1; on `server-ro` print `SERVER-REFUSES-WRITE` after that; (the refusal message goes to a file, not the log, so the log checks stay clean);
  - `find /mnt/smb -type f | sort | xargs sha256sum > /tmp/before`, run the probe on `/mnt/smb/db`, repeat to `/tmp/after`, `cmp` them and print `UNCHANGED` or exit 1.

- [ ] **Step 5: Refactor `ReadOnlyOpticalMediaIT`** to call `ProbeContainers.skipOrFailIfUnsupported`; remove its private constant and now-unused imports. Run `ReadOnlyOpticalMediaIT` and see the same result as before (all pass, or skip on a host that cannot mount).

- [ ] **Step 6: Run and read.**
  Run: `./mvnw verify -Pintegration -pl e2e -Dit.test=ReadOnlySmbIT+ReadOnlyOpticalMediaIT`
  Expected: PASS on a host with cifs; skipped (not failed) on Docker Desktop. If skipped, say so in the ledger and rely on CI for GREEN.

- [ ] **Step 7: Commit** (only when the user asks): `test(e2e): read-only SMB share, client and server side (#15510)`.

---

### Task 2: VHDX attached read-only

**Files:**
- Create: `e2e/src/test/resources/readonly/vhdx.sh`
- Create: `e2e/src/test/java/com/arcadedb/e2e/readonly/ReadOnlyVhdxIT.java`
- Modify: `e2e/src/test/java/com/arcadedb/e2e/readonly/ProbeContainers.java`

**Interfaces:**
- Consumes: `skipOrFailIfUnsupported(Result, String)`, `MOUNT_UNSUPPORTED` from Task 1.
- Produces: `static Result ProbeContainers.runOnVhdx(String volume)`.

- [ ] **Step 1: Write the failing test.** `ReadOnlyVhdxIT.ntfsInsideReadOnlyVhdx`: `skipOrFailIfUnsupported(runOnVhdx(fixture), "VHDX")`, exit zero, log `containsPattern(" /mnt/vhdx (ntfs3|fuseblk) ro[, ]")`, contains `"NBD-READONLY 1"`, `"UNCHANGED"`, `"OK second open"`; does not contain `"FAIL "`, `"Read-only file system"`, `"Permission denied"`.

- [ ] **Step 2: Run it to see it fail.**
  Run: `./mvnw verify -Pintegration -pl e2e -Dit.test=ReadOnlyVhdxIT`
  Expected: FAIL (exit 127 from the missing script, not a skip).

- [ ] **Step 3: Implement `runOnVhdx`** and a lazy `VhdxImage` in `ProbeContainers`: `apk add --no-cache qemu-img qemu-nbd ntfs-3g ntfs-3g-progs util-linux kmod`; check with `apk search` which package carries `qemu-nbd` and adjust. Same container settings as `runOnSmb`; command `sh /vhdx.sh`.

- [ ] **Step 4: Implement `vhdx.sh`:**
  - `modprobe nbd 2>/dev/null`; if `/sys/block/nbd0` is absent exit `$MOUNT_UNSUPPORTED`; create the node with `[ -b /dev/nbd0 ] || mknod /dev/nbd0 b 43 0` (the container's `/dev` predates the module);
  - `qemu-img create -f vhdx /tmp/disk.vhdx 200M`; `qemu-nbd --connect=/dev/nbd0 --format=vhdx /tmp/disk.vhdx || exit $MOUNT_UNSUPPORTED`;
  - `mkntfs -F -Q /dev/nbd0`, mount (`ntfs3`, falling back to `ntfs-3g`; both failing exits `$MOUNT_UNSUPPORTED`), `cp -a /data/. /mnt/vhdx/`, `umount`, `qemu-nbd --disconnect /dev/nbd0`;
  - `qemu-nbd --connect=/dev/nbd0 --read-only --format=vhdx /tmp/disk.vhdx`; print `NBD-READONLY $(blockdev --getro /dev/nbd0)`;
  - mount NTFS read-only with the same driver choice, plus `uid`/`gid` of `arcadedb`, at `/mnt/vhdx`; `grep " /mnt/vhdx " /proc/mounts`;
  - same file-list hash, probe on `/mnt/vhdx/db` as `arcadedb`, compare, `UNCHANGED`; finally `umount` and `qemu-nbd --disconnect`.
  - Note in a comment that the disk has no partition table, unlike a Windows-made VHDX: the NTFS driver sees the same file system, which is what the test covers.

- [ ] **Step 5: Run and read.**
  Run: `./mvnw verify -Pintegration -pl e2e -Dit.test=ReadOnlyVhdxIT`
  Expected: PASS on a host with nbd; skip on Docker Desktop.

- [ ] **Step 6: Commit** (only when the user asks): `test(e2e): NTFS inside a read-only VHDX (#15510)`.

---

### Task 3: CI host preparation and PR

**Files:**
- Modify: the workflow that runs `-pl e2e` ITs (find with `rtk proxy grep -rn "pl e2e" .github/workflows`; expected `mvn-test.yml`).

- [ ] **Step 1:** In that e2e job add, before the tests, `sudo modprobe nbd max_part=0 || true` (the nbd device nodes need the host module; `cifs` autoloads on mount). Keep the step failure-tolerant: the test itself fails on `CI` when the module is missing, with its log.
- [ ] **Step 2:** Push the branch only when the user asks, then read the CI log of the three new tests. If `nbd` or `cifs` is unavailable on `ubuntu-latest`, report it to the user with the log and propose the gate; do not weaken the `CI` failure on your own.
- [ ] **Step 3:** The PR body says the Windows file API stays uncovered, lists the run commands, and states which of the three tests ran on CI and which skipped.

## Self-review notes

- Spec coverage: SMB both variants (Task 1), VHDX (Task 2), mount-flag and unchanged-hash checks (scripts and tests), CI risk (Task 3). The spec's "one derived image" is changed to one lazy image per medium so the optical tests do not install Samba and QEMU: a ruling, cost of being wrong is slightly more image builds.
- The spec's "extend the log check" is done per test class, not in `ReadOnlyProbe`.
