# Export and import of users, groups and API tokens (#15716)

Status: approved by Roberto, 2026-12-29

## Intent

A database backup holds only that database's files. Users, groups and API tokens are server-wide and are in no backup,
so a server rebuilt after losing every node has only `root`. This adds a root-only export and import of the three
security documents over HTTP and gRPC, so that a rebuild brings back the logins as well as the data.

First users: the Kubernetes operator's backup and restore (arcadedb-operator#1), which has no shell on the pods, and the
rebuild of a cluster from backups (#15623).

## Goals

- Export, wipe the config directory, import: the same users log in with the same passwords, groups grant the same
  permissions, and API tokens work.
- Nothing changes when the document is malformed.
- Works on a single server and on an HA cluster, mixed-version clusters included.
- The backup guides say what a database backup does not contain.

## Non-goals

- Encryption of the document: #16250, together with the server's own backups.
- Adding the document to a database backup or to the backup scheduler.
- A Studio page.
- All-or-nothing import across the three documents when the cluster loses its quorum midway.

## Must not happen

- An import that locks the administrator out: `root` is never removed, and is changed only on request.
- A clear-text password or token in the export, or accepted by the import.
- Hashes in a log line or in an error message.

## Approaches

- **A. Reuse the three existing replicated entries (chosen by Roberto, 2026-12-29).** No protocol change. A quorum loss
  midway leaves a partial import, which is reported and completed by running the import again.
- **B. One new replicated entry with all three documents.** Atomic, but needs a new entry type, a peer capability and a
  fallback for mixed-version clusters. Not worth it for a rare failure that a retry fixes.
- **Client script over the existing calls.** Ruled out: creating a user takes a clear-text password, and creating a token
  always generates a new one.

## Agreed in the conversation

- Approach A, and no encryption in this version.

The rest of this document is proposed, and is approved with it.

## API

```
GET  /api/v1/server/security/export
POST /api/v1/server/security/import?mode=merge|replace&includeRoot=false
```

The gRPC admin service gets `ExportSecurity` and `ImportSecurity`. `RemoteServer` and `RemoteGrpcServer` get
`exportSecurity()` and `importSecurity(document, mode, includeRoot)`. The OpenAPI contract describes both routes. The
logic lives once, in `ServerControlPlane` and `ServerSecurity`, and both protocols call it.

### Document

```json
{
  "version": 1,
  "users":     [ { "name": "...", "password": "<hash>", "databases": { } } ],
  "groups":    { "version": 2, "databases": { } },
  "apiTokens": { "version": 1, "tokens": [ { "name": "...", "tokenHash": "..." } ] }
}
```

(The inner version numbers are illustrative.) Each section is what the server stores, unchanged, so a field added to a
stored document later is exported without touching this code. The export includes `root`; the import decides whether to
use it.

### Export

- The three documents are read under the `ServerSecurity` monitor. In HA, the node first makes sure it has applied every
  committed security entry (`HAServerPlugin.requireCurrentSecurityDocuments`), as the seeding of a new peer does.
- HTTP forwards to the leader from a follower. gRPC refuses on a follower and names the leader, as its other security
  calls do.
- The response carries `Cache-Control: no-store`.
- A stored entry that the import would refuse is named in a WARNING, so it is found before the document is needed.

### Import

`mode` is required. A missing or unknown value is a 400.

| | `merge` | `replace` |
|---|---|---|
| Users | Imported user wins on the same name; others stay | Only the imported users stay, plus `root` |
| Groups | Imported group wins on the same database and name; others stay | Only the imported groups stay |
| API tokens | Imported token wins on the same hash or the same name; others stay | Only the imported tokens stay |

- **root:** left as it is, in both modes, unless `includeRoot=true` and the document contains it. So a rebuilt cluster
  keeps the password of its Kubernetes Secret.
- **Expired tokens** are not imported.
- **Order:** groups, then users, then API tokens, so that no user is in force before its groups.
- **Side effects** are those of the existing changes: sessions of removed users and of users whose password changed are
  closed, running work of removed users is stopped, and the permissions of open databases are refreshed.
- **Answer:** the number of users, groups and tokens imported.

### Validation, before any change

All problems found are returned in one 400, each naming its entry and never quoting a hash.

- The document `version` is known, and all three sections are present. A missing section is not an empty one.
- Users: valid name (`UserNameCheck`), readable `databases` (`SecurityDefinitionCheck`), no duplicate name. A `password`,
  when present, has the format of the server's encoded hash, and at most 1,000,000 iterations or the configured
  `arcadedb.server.saltIterations` when that is higher. The password policy cannot be applied to a hash.
- Groups: usable shape, a version this server can read (an older one is migrated by the existing code), every group
  accepted by `SecurityDefinitionCheck.groupProblem`. In `replace`, the `admin` group of `*` must be present, because the
  server refuses to delete it.
- Tokens: a `tokenHash` in the format the server produces, no clear-text `token`, permissions accepted by
  `SecurityDefinitionCheck.tokenPermissionsProblem`, no duplicate hash or name.

### HA

- The import runs on the leader: HTTP forwards, gRPC refuses and names the leader.
- Each document is submitted with the existing compare-and-set precondition and retry. Each attempt rebuilds the
  document from the current state, so a concurrent change is not lost in a merge.
- If a later step fails, the error names the documents already applied and those that were not. Running the same import
  again completes it.
- No new entry type, field or capability.

## Security

- Root only, on both protocols. Anyone else gets 403 or `PERMISSION_DENIED`.
- Both calls always need HTTPS (TLS on gRPC), a loopback client, or a proxy listed in `arcadedb.server.apiTokenTrustedProxies` that
  reports `https`. Unlike for the creation of an API token, `arcadedb.server.apiTokenRequireSecureTransport` does not turn it off:
  no existing client depends on these routes (decided in the review of the pull request).
- The server has no audit log. Every export and import, refused ones included, writes one server log line with the user,
  remote address, mode, `includeRoot` and counts, as backup downloads do.
- A follower does not send an import to the leader over a connection that is not safe: it answers `412`
  before the document leaves the node.
- A statement in flight loses a permission the import revokes, on every node: a user the import does not change keeps its object,
  which is the one the permission refresh reaches.
- A refused permission value is reported by its position, never repeated, because the export logs the same messages.

## Documentation (arcadedb-docs, its own PR)

- Backup, restore and auto-backup guides: a database backup does not contain users, groups or API tokens. This part does
  not depend on the code and can ship first, with the copy of the config directory as the way to save them today.
- With the feature: how to export and import, the two modes, `includeRoot`, that the document is a secret, and that
  importing an old export brings back users and tokens removed since it was taken.

## Verification

Tests are written first.

- Round trip on a single server: export, wipe the config directory, import with each mode. Check password login, group
  permissions and API token authentication.
- Merge and replace rules, one test per cell of the table. `root` untouched by default, changed with `includeRoot=true`,
  never removed.
- Each validation rule: 400, and the three files and the state in memory unchanged.
- Non-root user refused, on HTTP and gRPC.
- A user removed by `replace` can no longer use an open session.
- HA, 3 nodes: an import sent to a follower reaches every member. A failure after the first document reports what was
  applied, and a second import completes it.
- Mixed version: the entries an import submits are byte-compatible with those of the existing user, group and token
  changes, checked with the codec.
- Existing suites touched: security, OpenAPI route contract, HTTP/gRPC parity census, `RemoteServer` and
  `RemoteGrpcServer`.

## Left to the builder

- Class and message names, and whether the import gets its own class next to `ServerSecurity`.
- How the single-server path shares code with the replicated one, as long as the side effects above are the same.
