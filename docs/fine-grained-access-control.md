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
  a hidden value either.
* The permissions of an API token are one synthetic group, so a token's `permissions.types.<T>.privileges` take the same format and
  are validated when the token is created.
* There are no `GRANT`/`DENY` statements: the group document is the administration surface.
