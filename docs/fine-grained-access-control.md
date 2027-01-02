# Fine-grained access control

A group's `types.<T>` entry grants the four record actions of a type (`access`). It can also carry a `privileges` array that
narrows that grant per record and per property, with a DENY that always wins, as Neo4j's `DENY` does:

```json
"types": {
  "Person": {
    "access": ["readRecord", "updateRecord"],
    "privileges": [
      { "effect": "deny",  "action": "readRecord",     "where": { "property": "secret", "operator": "=", "value": true } },
      { "effect": "grant", "action": "readRecord",     "where": { "property": "level", "operator": "in", "value": ["PUBLIC", "INTERNAL"] } },
      { "effect": "deny",  "action": "deleteRecord" },
      { "effect": "deny",  "action": "readProperty",   "properties": ["ssn", "salary"] },
      { "effect": "grant", "action": "readProperty",   "properties": ["address"], "where": { "property": "public", "operator": "=", "value": true } },
      { "effect": "deny",  "action": "updateProperty", "properties": ["ownerId"] }
    ]
  }
}
```

The group is stored through the groups API (`POST /api/v1/server/groups`), which refuses a malformed privilege. A hand-edited
`server-groups.json` carrying one makes that type entry grant nothing for the group and logs a warning.

## Recipe: multi-tenant rows

Grant `readRecord` conditionally on the tenant column and deny updates of that column, so a user can neither read another tenant's rows nor move a row between tenants:

```json
"acme-readers": { "types": { "Order": {
  "access": ["updateRecord"],
  "privileges": [
    { "effect": "grant", "action": "readRecord",     "where": { "property": "tenant", "operator": "=", "value": "acme" } },
    { "effect": "deny",  "action": "updateProperty", "properties": ["tenant"] } ] } } },
"order-writers": { "types": { "Order": { "access": ["createRecord", "readRecord", "updateRecord"] } } }
```

The same `deny updateProperty` refuses naming the tenant when a row is created, so the readers' group has no `createRecord`: rows are created by
a separate group with no rules (an ingest or service account that stamps the tenant), or by a before-create trigger that sets the tenant from the
session. The rule judges the values the caller supplied, before defaults and before-create triggers run.

## Format

| Field        | Values                                                                                                   |
|--------------|----------------------------------------------------------------------------------------------------------|
| `effect`     | `grant` or `deny`. `grant` is allowed only for `readRecord` and `readProperty`                            |
| `action`     | `createRecord`, `readRecord`, `updateRecord`, `deleteRecord`, `readProperty`, `updateProperty`            |
| `properties` | names (`"*"` for all); required for the two property actions, forbidden for the others                  |
| `where`      | optional, `readRecord` and `readProperty` only: `{property, operator, value}`                            |

`where` operators: `=`, `<>`, `<`, `<=`, `>`, `>=`, `in`, `notIn` (array `value`), `isNull`, `isNotNull` (no `value`). A condition
names one property and compares it with a literal, with the comparison rules of SQL `WHERE`.

## Semantics

* Privileges are collected from the same `types.<T>` entries the `access` array is: for each group of the user, the entry of the
  type, else the group's `types."*"`. There is no inheritance from supertypes.
* **Record actions.** An action is allowed when `access` grants it and no unconditional `deny` of it exists. A record is readable
  when `access` grants `readRecord` (or an unconditional `grant readRecord` exists, or a conditional one matches) and no
  conditional `deny readRecord` matches.
* A condition has three outcomes: match, no match, unknown (the property is missing or null, or its value cannot be compared with
  the literal). Unknown never satisfies a `grant` and always satisfies a `deny`: a rule that cannot be evaluated fails closed.
  This differs from Neo4j, where such a `DENY` does not apply.
* A record the user may not read behaves as if it did not exist: lookups by RID, scans, SQL, Cypher and Gremlin queries, index
  fetches, counts and graph traversals all skip it, and an update or delete of it reports it as not found.
* An edge is readable when its own type's rules pass **and** both of its endpoints are readable. A vertex delete removes every
  edge of the vertex, including the ones the user cannot read.
* **Properties.** Without any `grant readProperty`, every property is readable except those a `deny readProperty` names (when its
  `where` is absent, matches or is unknown). With at least one `grant readProperty`, only the granted properties are readable
  (a whitelist), minus the denied ones. A hidden property is absent from every accessor, so `SELECT ssn` answers null and
  `WHERE ssn = '1'` matches nothing. The conditions are evaluated on the stored values.
* A record saved by a user who cannot read some of its properties keeps them: `UPDATE ... SET name = 'x'` leaves `ssn` as it was.
  Setting or removing a hidden property, or creating or changing a property under `deny updateProperty`, throws `SecurityException`.
  A hidden property is refused whether or not the record holds it and whatever the value written, so a write never tells the user
  whether a guess was right; `UPDATE ... CONTENT` may not name a hidden property and leaves the stored ones as they are.
* A new record may not carry a property its creator could not read on it (the read rules are evaluated on the new record's own
  values, an unknown condition hiding as on a read), nor one under `deny updateProperty`: `INSERT`, `CREATE` and the Java API refuse
  it with `SecurityException` whatever the value, so a collision with a unique index over the property cannot answer a guess. The
  rule is asked before anything else is done with the record: before the duplicate probe of `ON DUPLICATE KEY SKIP`, before
  schema defaults are applied and before the before-create listeners and triggers run, so it judges the values the caller
  supplied (a default or a trigger fills in a property the caller did not name, and that is not refused).
* What is assigned to a record after its `save()` and before the commit is judged by the same rules when the transaction
  commits: a refused property is as refused when the assignment comes after the save, and the transaction is rolled back with
  `SecurityException`.
* Moving an edge to another vertex (`SET @in` / `@out` on the edge) replaces the edge record. Everything the user's rules could
  refuse (a destination vertex the user cannot read, a property of the edge the user may not set on a new record) is asked
  before the original edge is touched, so a refused move leaves the edge, its adjacency and its index entries as they were.
* A graph algorithm (`algo.wcc`, `algo.bridges`, ...) builds its adjacency for the user: an edge the user's rules hide does not
  connect anything, as it does not connect what a traversal walks.
* A TimeSeries type owns no bucket to attach record or property rules to. A user whose entry for it carries a record or property
  read rule cannot read it (so the rule is never silently ignored), and one whose entry carries a `deny updateProperty` cannot
  append samples to it; both are logged once per configuration.
* A record hidden by a rule raises exactly the exception a missing record does (same class and message on every protocol),
  `existsRecord` answers false for it, and validation messages and `@this.size()` do not reveal its hidden values (`size()` of a
  masked record is the count of the properties the user can read).
* Operations that rebuild a vertex or node (`MOVE VERTEX`, `SET n:Label`, `apoc.refactor.mergeNodes`) and a Cypher `DELETE` without
  `DETACH` are refused with `SecurityException` when the node has edges or properties the user may not read, instead of silently
  destroying them.
* An index over a property the user may not read cannot be used by that user: the query fails with `SecurityException`, since an
  index answers from the stored keys. Filtering on an unindexed hidden property scans and matches nothing.
* Counts and aggregates for such a user go through the read path, and the plans of these users are cached apart from the others,
  so a shortcut that answers without reading the records (an index count, a precomputed edge count, a graph analytical view) is
  never run for them.

## Limits

* Enforcement exists wherever a user is bound to the database, as the per-type grants do: embedded use with no user is
  unrestricted.
* A record the open transaction itself created or loaded is served from the transaction's cache without the record rule being
  evaluated again; it already passed the rule when it was loaded, or was written by this user. A record the user modified keeps
  its property mask while it is cached, so a later read, a `RETURN AFTER` or a second `UPDATE` in the same transaction does not see
  a hidden value either. A record the user writes so that a rule now hides it (it sets `secret = true` on a record the rule hides
  when `secret = true`) stays readable to the writer until the transaction ends, and is hidden once it commits. A record the
  engine itself writes with the rules lifted (`SecurityHelper.suspendReadPolicy`) is the opposite case: it is judged when it is
  served back from the cache, by a lookup, a scan or an iterator, so it is as hidden as it was. No engine operation does this to a
  whole record today (a delete cascade rewrites edge lists, not the neighbour's record); the judgment is there so one that starts to
  cannot leak.
* `database.async()` (parallel `scanType`, the async browse iterator) and the `com.arcadedb.query.select` parallel iterator run on
  worker threads that carry no bound user, so they read without the rules. They are embedded Java APIs and no command, wire
  protocol or HTTP endpoint reaches them.
* A unique index answers a write that collides with a record the user cannot read with `DuplicatedKeyException`, which names that
  record: an `INSERT`, `MERGE`, `UPSERT` or `ON DUPLICATE KEY SKIP` therefore tells the user the key exists (Neo4j behaves the same).
  This holds for a key made of properties the user may write: a key that includes a property the user may not read or update is
  refused before the index is consulted, so it answers nothing about the hidden value.
* A user who may not read an edge type is refused when a walk meets an edge of it (a pattern predicate over an untyped relationship is
  one). Without read rules only an edge whose other end the pattern accepts counts; with a read rule every edge of the type the walk
  meets does, because the edge is loaded and its type judged before the endpoints are. So the refusal does not depend on whether the
  neighbour at the other end is hidden by a rule, and it tells the user that the vertex has an edge of that type. Grant `readRecord` on
  an edge type whose edges users may meet, and hide edges with a rule on the type instead of by denying the type.
* A rule whose condition reads a property the user may update can be lifted by the user (`deny readProperty [ssn] where vip = true`
  lets the user set `vip = false`): pair it with `deny updateProperty` on the condition property.
* Materialized views and graph analytical views are built without a user and hold what their sources hold: grant the view type
  accordingly.
* Planner statistics (EXPLAIN estimates, BM25 scores, graph statistics) are computed on the whole data. A search or a top-k query
  answers fewer rows than asked when hidden records are among its matches.
* Edge change events of the WebSocket change stream are not delivered to a subscriber when an endpoint type carries a record read
  rule for that subscriber.
* The permissions of an API token are one synthetic group, so a token's `permissions.types.<T>.privileges` take the same format and
  are validated when the token is created.
* There are no `GRANT`/`DENY` statements: the group document is the administration surface.
* On a Raft cluster a group edit is replicated as one document. While a peer is unreachable (a node that is down, or one that has not
  advertised the `security-groups-entry` capability during a rolling upgrade) the edit is refused with `409`
  `ClusterCapabilityNotReadyException` and nothing is submitted, so no node changes; reissue it once the peer is back. An edit that
  was acknowledged before the leader failed is kept by the new leader and by the restarted node.
* **Rolling upgrade.** A node older than this feature decodes a group or API-token document and ignores `privileges`: it would enforce
  the `access` arrays only and show its users what every other node hides. Each node therefore advertises the `fine-grained-privileges`
  capability, and a write that INTRODUCES a privilege (a rule the document in force does not already hold at that place: a new rule, a
  changed one, or an existing rule given to or moved to another type, group or token) is refused (`409` `ClusterCapabilityNotReadyException`, nothing submitted) while any
  peer has not advertised the capability, a peer that is down included. Everything that brings no privilege goes through whatever the
  peers are: revoking a token, deleting a group, removing a privilege, narrowing an `access` array, or editing anything else, so an
  incident never waits for a peer. When it is urgent to restrict access while a peer is away, do it through those. Unlike the
  interlock of the other security entries, `arcadedb.ha.securityEntryCapabilityGate=false` does not lift the refusal, since what it
  would unlock is a node enforcing less than the others without a sound: upgrade the peer, bring it back, or remove it from the Raft
  configuration. The membership seed, which gives the whole document to a peer that holds none of it, is held to the same check
  against an empty document.
* A user with any record or property read rule cannot build or rebuild an index: `CREATE INDEX`, `REBUILD INDEX` (named, `*`,
  `statsOnly`), `CHECK DATABASE FIX` and the Java index builders refuse with `SecurityException` before anything changes. An index
  is shared by every user and its build reads the records through the caller's rules, so it would miss what they hide. Run index
  maintenance as a user without read rules. Attaching records to an indexed type (`ALTER TYPE B SUPERTYPE +A` when `B` holds
  records, or adding a bucket that holds records) builds index entries from them and is refused the same way; creating a subtype
  or adding a new, empty bucket stays allowed, as there is no record a rule could leave out. Searches and the refresh of an index
  they trigger are not affected.
* The change stream judges every subscriber on the stored record, not on what the writer may read: a subscriber denied records
  where `ssn isNotNull` gets no event for a record with a populated `ssn`, even when the writer cannot see `ssn`.
* Cost: `count(*)`, `countType` and `countBucket` read every record of the type for these users (O(n) instead of a stored
  counter), and every edge they read loads both endpoints to evaluate the endpoint rule. Users without rules pay nothing.
* A record carries its mask as an interned id. The ids are bounded by the combinations of the configured rules; past 65,534
  distinct masks the overflow id hides every property (fail closed, never a wrap-around), the masks beyond the bound are not
  retained, and the first overflow is logged. `HiddenProperties.maskCount()` and `overflowCount()` report the figures.
