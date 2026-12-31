# Security export and import (#15716) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** root can export users, groups and API tokens as one document and import it back, over HTTP and gRPC, on one server or a cluster.

**Architecture:** a pure class validates and merges documents. `ServerSecurity` reads and installs them through the three existing replicated entries. `ServerControlPlane` is the one entry point for both protocols.

**Tech stack:** Java, Undertow, gRPC, JUnit 5, AssertJ. No new dependency.

**Spec:** `docs/superpowers/specs/2026-12-29-security-export-import-15716-design.md`

## Global constraints

- Work in a new worktree, branch `feat/15716-security-export-import`. Each task commits on this branch (approved by Roberto, 2026-12-29). No push and no merge.
- No change to Raft entry types, encoding or capabilities.
- `root` is never removed, and changes only with `includeRoot=true`.
- No hash or clear-text secret in a log line or error message.
- Never hold the `ServerSecurity` monitor while closing sessions; never take it on the Raft apply thread.
- Test ports come from the fixture bases.

Commands, with `M` the module and `T` the test class:

- Unit: `mvn -o test -pl M -am -Dtest=T -Dsurefire.failIfNoSpecifiedTests=false`
- IT: `mvn -o verify -Pintegration -pl M -am -Dtest=None -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=T -Dfailsafe.failIfNoSpecifiedTests=false`

## Review focus

- A user or token changed on another node during a merge: the change survives (Task 2).
- Quorum lost while an entry is in flight: it may still commit, so it is reported as unconfirmed, not as "not applied" (Task 2).
- An export from an older server with version 1 groups: imported and migrated, with nothing saved during validation (Task 1).
- A user whose database or group does not exist yet, since databases may be restored later: accepted (Task 1).
- A hand-written document with a clear-text password: refused, and the answer does not repeat it (Task 1).

## Task 1: Document, validation and merge rules

**Files**
- Create in `server/src/main/java/com/arcadedb/server/security/`: `SecurityBackupDocument.java`, `SecurityImportMode.java`
- Modify there: `SecurityGroupFileRepository.java`, to split a static, non-saving `migrateDocument(JSONObject): boolean` out of `migrateConfiguration`
- Test: `server/src/test/java/com/arcadedb/server/security/SecurityBackupDocumentTest.java`

**Produces**
- `enum SecurityImportMode { MERGE, REPLACE }`, with `static SecurityImportMode parse(String)` throwing `IllegalArgumentException` on null or unknown
- `static JSONObject of(JSONArray users, JSONObject groups, JSONObject apiTokens)`, with `version` 1
- `static List<String> problems(JSONObject document, SecurityImportMode mode)`, empty when valid
- `static JSONArray users(JSONArray current, JSONArray imported, SecurityImportMode mode, boolean includeRoot)`
- `static JSONObject groups(JSONObject current, JSONObject imported, SecurityImportMode mode)`
- `static JSONObject apiTokens(JSONObject current, JSONObject imported, SecurityImportMode mode, long now)`

**Steps**
- [ ] Write failing merge tests, one per cell of the spec's table. Also: `root` kept by default in both modes; replaced with `includeRoot`; kept when `includeRoot` is set but the document has no `root`; expired tokens skipped; inputs not mutated.
- [ ] Write failing validation tests, one per rule in the spec, each asserting that the problem names the entry. Include several problems reported together, and the last three Review focus cases.
- [ ] Run the unit command with `-pl server`: both groups fail.
- [ ] Implement. A password must be four `$`-separated parts: a `PBKDF2` algorithm name, a positive integer, and base64 salt and hash. A token hash must have the form `ApiTokenConfiguration.hashToken` produces. Reuse `UserNameCheck`, `SecurityDefinitionCheck` and `shapeProblem`.
- [ ] Run again, plus `SecurityGroupFileRepositoryTest`: all pass.

## Task 2: Export and import in ServerSecurity

**Files**
- Modify: `ServerSecurity.java`, `ApiTokenConfiguration.java`, and `ServerControlPlane.java` one package up
- Create: `SecurityImportResult.java`, `SecurityImportIncompleteException.java`
- Test: `SecurityExportImportTest.java`, using the fixture style of `ClusterWideGroupsAndTokensTest` (`FixtureServer`, `RecordingHAPlugin`)

**Produces**
- `ServerSecurity.exportSecurity(): JSONObject`
- `ServerSecurity.importSecurityClusterWide(JSONObject, SecurityImportMode, boolean includeRoot): SecurityImportResult`
- `record SecurityImportResult(int users, int groups, int apiTokens)`, counting what was taken from the document
- `SecurityImportIncompleteException`, a `RuntimeException` with `applied()`, `unconfirmed()` and `notAttempted()` lists
- `ServerControlPlane.exportSecurity()` and `importSecurity(JSONObject, String mode, boolean includeRoot)`

**Steps**
- [ ] Failing tests, single server: export, delete the config directory, build a new `ServerSecurity`, import in each mode. Password login, group lookup and `authenticateByApiToken` all work.
- [ ] Failing tests, invalid document: `IllegalArgumentException` with every problem, no entry submitted, the three files byte-identical.
- [ ] Failing tests, cluster: entries submitted in the order groups, users, tokens; a refused precondition rebuilds from the new state; a failure on the second entry gives applied = groups, unconfirmed = users, notAttempted = API tokens; a second import completes.
- [ ] Failing test: a stored entry that import would refuse is named in a WARNING at export.
- [ ] Implement export under the monitor, after `requireCurrentSecurityDocuments()` in HA.
- [ ] Implement the cluster import with the existing retry loop per document (`awaitSupersededChange`, `groupsPrecondition`).
- [ ] Implement the single-server import by saving each file before publishing it. Do not call `applyReplicated*` there: it would record a cluster fingerprint on a server with no cluster.
- [ ] After the install and outside the monitor: stop work of removed users, close sessions of removed users and changed passwords, refresh permissions with `refreshPermissionsOf("*")`.
- [ ] Run the new tests, `ClusterWideGroupsAndTokensTest`, `SecurityDocumentCompareAndSetTest` and `ServerSecurityUsersFileTest`: all pass.

## Task 3: HTTP routes, OpenAPI and RemoteServer

**Files**
- Create handlers: `GetSecurityExportHandler.java`, `PostSecurityImportHandler.java`
- Modify: `HttpServer.java`, `SecurityAdminApiSpec.java`, `PostApiTokenHandler.java` (share the transport check, with wording for the operation), `RemoteServer.java`
- Test: `SecurityExportImportIT.java` in `server/src/test/java/com/arcadedb/server/`; extend `SecurityAdminContractIT` and `RemoteServerSecurityControlPlaneIT`

**Produces**
- The two routes in the spec
- `RemoteServer.exportSecurity(): JSONObject` and `importSecurity(JSONObject, String mode, boolean includeRoot): JSONObject`, both with the client-side guard `createApiToken` uses

**Steps**
- [ ] Failing ITs: round trip over HTTP; non-root gets 403 on both; missing `mode` gets 400; a malformed document gets 400 listing all problems; the export has `Cache-Control: no-store`; a session of a user removed by `replace` gets 401.
- [ ] Failing unit test for the transport check: 412 when secure transport is required and the peer is remote and unencrypted; the existing token message is unchanged.
- [ ] Implement in this order: root check, transport check, forward to the leader, run. Map an incomplete import to 503 with the three lists.
- [ ] Log one line per call, refused ones included: user, address, mode, `includeRoot`, counts.
- [ ] Run the ITs, `SecurityAdminApiSpecTest`, `OpenApiSpecGenerationIT` and `ServerRoutesIoThreadDispatchTest`: all pass.

## Task 4: gRPC and RemoteGrpcServer

**Files**
- Modify: `arcadedb-server.proto`, `ArcadeDbGrpcAdminService.java`, `RemoteGrpcServer.java`, `GrpcHttpParityCensusTest.java`
- Test: extend `GrpcAdminServiceIT`

**Produces**
- `rpc ExportSecurity` returning `document_json`
- `rpc ImportSecurity` taking `document_json`, `mode` and `include_root`, and returning three counts
- The same two methods on `RemoteGrpcServer`

**Steps**
- [ ] Add both `onGrpc(...)` lines to the census and the ITs: round trip, `PERMISSION_DENIED` for non-root, `INVALID_ARGUMENT` for a bad document or mode. They fail.
- [ ] Implement with the guards in the order of `createApiToken`: admin, safe transport, leader. Map an incomplete import to `UNAVAILABLE`, with the lists in the message. Log as in Task 3.
- [ ] Run the ITs, both census tests and the `grpc-client` admin tests: all pass.

## Task 5: Cluster tests

**Files**
- Create: `ha-raft/src/test/java/com/arcadedb/server/ha/raft/HaSecurityExportImportIT.java`, extending `BaseRaftHATest`, tagged `slow`

**Steps**
- [ ] An import and an export sent to a follower are forwarded; after the import, every node accepts the imported login and API token.
- [ ] A request already marked as forwarded is refused on a follower, as in `HaSecurityMutationRoutingIT`.
- [ ] With one node advertising no `SECURITY_PRECONDITION` capability, an import still reaches all three nodes.
- [ ] Run it, plus `HaSecurityMutationRoutingIT` and `SecurityEntryCodecTest` (unchanged): all pass.

## Task 6: HA resilience tests, on real containers

These run in the nightly HA Resilience workflow, on both the JVM and the native image, with no workflow change. They cover what Task 5 cannot: a cluster that lost every node, and a real quorum loss.

**Files**
- Create: `e2e-ha/src/test/java/com/arcadedb/containers/ha/SecurityExportImportScenarioIT.java`, extending `ContainersTestTemplate`

**Steps**
- [ ] Scenario 1, `securitySurvivesTheLossOfEveryNode`. Start three nodes with `createArcadeContainer`, which keeps nothing on the host. Create a group, a user holding it and an API token, then export. Stop all three containers and start three new ones.
- [ ] Before the import, assert once per node that the old user and token get 401, which proves the new cluster is really empty.
- [ ] Import through a follower with `mode=replace`. On every node: the user logs in with the old password, the token authenticates, the group's permissions hold, and `root` keeps the new cluster's password. To prove the last point, change `root`'s password on the old cluster just before the export: the template's helpers log in with the fixed `PASSWORD`, so the new cluster has to keep it.
- [ ] Scenario 2, `anImportWithoutQuorumIsCompletedByARetry`. Use `disconnectFromNetwork` on both followers, then import on the isolated leader. Assert that it does not answer 200 and, when the answer is the 503 of Task 3, that no document is listed as applied.
- [ ] Reconnect both followers, wait with `waitForAllNodesKnowLeader`, and repeat the import on the current leader until it answers 200. Every node then accepts the user and the token, and all three export the same document.
- [ ] Space login probes at least 10 seconds apart, as `UserManagementScenarioIT` does: five failed logins within 30 seconds lock the user out and would fake a failure.
- [ ] Build the image from this branch: `./mvnw install -Pdocker -DskipTests`. Roberto approved this `install` for this task only.
- [ ] Run `./mvnw verify -DskipTests -Pintegration -pl e2e-ha -Dit.test=SecurityExportImportScenarioIT -Darcadedb.test.image=<tag just built>`, then `UserManagementScenarioIT` the same way: all pass. The native image is only covered by the nightly run after the merge.

## Task 7: Documentation, in arcadedb-docs as its own PR

- [ ] First commit, can ship now: `backup.adoc`, `restore.adoc` and `auto-backup.adoc` say that users, groups and API tokens are not in a database backup, and that the config directory must be copied.
- [ ] Second commit, with the feature: both calls in `http.adoc` and the gRPC reference, the two modes, `includeRoot`, the document as a secret, and old exports bringing back removed users and tokens.

## Final check

- [ ] Compile all modules, run the security tests of `server`, `grpcw`, `grpc-client`, `network` and `ha-raft`, then review the whole diff against the spec.
