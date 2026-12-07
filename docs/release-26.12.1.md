# ArcadeDB v.26.12.1 Release Highlights

This is a living document: fixes, improvements, new features, and breaking changes are collected here as
they land during the 26.12.1 development cycle, so the release notes are ready at tag time.

## Breaking Changes (migration notes)

### openCypher: a query cannot conclude with a reading clause (#12354)

A query has to end with a `RETURN`, a `FINISH`, an update clause (`CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`,
`FOREACH`), a unit `CALL { }` (one whose body returns nothing) or a procedure `CALL`, as Neo4j and Memgraph require. A query
that ends with `MATCH`, `OPTIONAL MATCH`, `UNWIND`, `WITH`, `LOAD CSV` or a returning `CALL { }` used to be accepted and
answered the variables in scope; it is now refused before it runs with Neo4j's error:

```
InvalidClauseComposition: Query cannot conclude with UNWIND (must be a RETURN clause, a FINISH clause, an update clause,
a unit subquery call, or a procedure call with no YIELD)
```

The body of a `CALL { }` concludes the same way: with a `RETURN`, or with an update clause. The bodies of `EXISTS { }` and
`COUNT { }` may still end with a pattern.

**Who sees a different answer.** A query written without its `RETURN`, such as `MATCH (n:Person)` or
`MATCH (n) WITH n.name AS name`, which answered the bound variables: add the `RETURN` that says what to answer
(`MATCH (n:Person) RETURN n`).

### SQL: `DELETE VERTEX` deletes only vertices (#11620)

The `VERTEX` keyword of `DELETE VERTEX FROM ...` was accepted and then discarded, so the statement behaved, and rendered in
`EXPLAIN`, as a plain `DELETE FROM`. It is now kept and does what it says:

- a target type that is not a vertex type (a document or an edge type, a TIMESERIES type) is refused before anything runs,
  whether or not it holds records, and so is an `INDEX:` target;
- a record that is not a vertex, reached through a RID, a bucket or a subquery, is not deleted: the statement fails on it,
  and the vertices it deleted before are rolled back with the statement (its implicit transaction, or its savepoint inside
  an explicit one). With `BATCH`, the batches already committed before the failure stay deleted;
- `EXPLAIN` shows `+ DELETE VERTEX`, and the statement renders back as `DELETE VERTEX FROM ...`.

**Who sees a different answer.** A `DELETE VERTEX FROM` aimed at documents or edges, which used to delete them: write
`DELETE FROM` instead. `DELETE FROM` on a vertex type keeps removing the vertices with their edges, as before.

### HTTP, gRPC and MCP: a standalone `BEGIN`, `COMMIT` or `ROLLBACK` is refused (#12202, #12232)

A SQL `BEGIN`, `COMMIT` or `ROLLBACK`, or an openCypher `START TRANSACTION`, `COMMIT` or `ROLLBACK`, sent as a command of its own
outside a session (`POST /api/v1/command/{db}` without `arcadedb-session-id`, `RemoteDatabase.command(...)`,
`RemoteGrpcDatabase.command(...)` outside `begin()`, the MCP `execute_command` tool) ran in the transaction the server opens
around that one request. It was answered OK, the `BEGIN` opened nothing the next command joined, and a later `ROLLBACK` undid
nothing: the writes in between were already durable. It is now refused with a client error (HTTP 400, gRPC `INVALID_ARGUMENT`,
`CommandSemanticException`) that names the alternatives:

- the transaction API of the client: `begin()`, `commit()`, `rollback()` or `transaction()`;
- the `/begin`, `/commit` and `/rollback` endpoints with the `arcadedb-session-id` header;
- in SQL, one `sqlscript` command that holds the whole block.

Unchanged: a `sqlscript` with `BEGIN ... COMMIT/ROLLBACK`, a statement inside an HTTP session or a gRPC transaction, the embedded
API, and Bolt, where `START TRANSACTION` opens a real transaction on the connection. A `BEGIN` of an isolation level the engine
cannot provide keeps its own error (#10386), and a SQL `EXPLAIN BEGIN`, which only plans, is still answered.

**Who sees a different answer.** A client that sent a standalone `BEGIN`, `COMMIT` or `ROLLBACK` and relied on the OK, for
instance a Studio user who types `BEGIN` alone in the SQL editor: use the transaction API of the client instead.

### openCypher: the second argument of `node.relationship.types()` is APOC's relationship pattern (#12103)

`node.relationship.types(node, [relTypes], [direction])` (and `apoc.node.relationship.types`) takes APOC's relationship
pattern as its second argument, as APOC does: `(n, 'KNOWS>|<LIKES')` answers the types of that list the node has a
relationship of, in the pattern's order. The second argument used to be the direction, which is now the third one,
narrowing the pattern to that direction: an alternative without a marker is followed in it, and a marked one that points the
other way names no relationship. `(n, null, 'IN')` is every incoming type, `(n, 'KNOWS>', 'IN')` answers `[]`.

A call written for the old signature keeps its answer: a second argument that is a direction word (`IN`, `INCOMING`, `OUT`,
`OUTGOING`, `BOTH`, in any case) with no third argument is still read as the direction.

**Who sees a different answer.** A database with an edge type named exactly like that word (an edge type `OUT`): there
`(n, 'OUT')` is the pattern naming that type, as in APOC, and answers `['OUT']` or `[]`. Write `(n, null, 'OUT')` for the
direction. A call that passed a type name, `(n, 'KNOWS')`, used to fail as an unknown direction and now answers.

### Security: a group's `resultSetLimit` caps the rows a query answers, not the records it reads (#12888)

The `resultSetLimit` of a security group was applied to every bucket scan, so a member under a quota of N read the first N
records of each bucket only, without any error: a `WHERE` missed the records past them, and `sum`, `max`, `count` over rows
and `ORDER BY` ran over those records (in openCypher over the first N of the whole type). The quota now caps the rows a query
answers and nothing else:

- SQL applies it as the statement's `LIMIT` where it is tighter than the statement's own, as it already did on top of the
  scan cap. A script statement now does the same: a `LIMIT` below the quota stays in force, where the quota used to replace it;
- openCypher caps the rows of the whole statement, a `UNION` included (each branch used to get an allowance of its own), and
  a `LIMIT` below the quota stays in force. The subqueries a statement reads its answer from (`COUNT { }`, `COLLECT { }`,
  `EXISTS { }`) are not capped, nor is a query a procedure or a user-defined function runs for the statement, in openCypher
  or SQL. The quota does not limit writes: a `SET`, `DELETE` or `MERGE` applies to every row it matches, and only the rows it
  answers are capped;
- the record API (`Database.iterateType()`, `iterateBucket()`) reads every record. The `readTimeout` still interrupts it.

**Who sees a different answer.** A member of a group with a `resultSetLimit`: a filter, an aggregate or an `ORDER BY` now
answers from every record the member may read.

**Gremlin and the MongoDB wire protocol (#13087).** They never applied the quota as a row cap and were bounded only by the
scan truncation. They now cap the rows they answer, as SQL and openCypher do:

- a Gremlin traversal answers at most the quota of rows, whatever sends it: the `gremlin` language of the HTTP API and of the
  drivers, a script or a bytecode request to the Gremlin Server, the fluent Java API. The cap is on the root traversal, so a
  `union()` answers the quota as a whole and a child traversal (`map()`, `where()`, `project().by()`) reads every row it
  matches. `withoutStrategies()` cannot remove it. A traversal that writes (`property()`, `addV()`, `drop()`...) is applied
  to every record it reaches, and only the rows it answers are capped. A traversal a script runs to build another one
  (`g.V(g.V().has('name', 'a').id().next())`) is a traversal of its own and is capped as one;
- a MongoDB `find` (and the legacy query, and the `mongo` query language) answers at most the quota of documents, after its
  filter, sort and skip, and a `limit` below the quota stays in force. An `aggregate` runs its pipeline over every document
  and answers at most the quota. A `count` counts every document that matches, and an `update` or a `delete` of many
  documents reaches every one: under a quota a filtered `find` could miss documents, a sort ordered the first N candidates,
  a `count` answered at most N and a `deleteMany` stopped after N.

A value that holds many records in one row (`fold()`, `toList()` in a script, a `$group` with `$push`) is one row, as
`collect()` is in openCypher.

**The record API is not a query.** Embedded code that reads through `Database.iterateType()` or `iterateBucket()` was capped
only by the scan truncation and now reads every record: `resultSetLimit` does not bound it, by design.

**Resource use.** A member under a quota who runs a `WHERE`, an aggregate or an `ORDER BY` now makes the engine read every
record of the type, where the scan cap used to stop it early. Only the group's `readTimeout` bounds that work: a group with a
`resultSetLimit` and no `readTimeout` has no protection against a long scan, so set both.

### openCypher: `map.groupBy` answers one element per key, as APOC does (#12107)

`map.groupBy(list, key)` (and `apoc.map.groupBy`) maps each value of the key to the LAST element that holds it, as APOC does.
It used to map each value to the list of every element holding it, and grouped the elements without the key under `"null"`.
Those elements are now skipped, a null key answers `{}` instead of failing, and a node or a relationship is grouped by its
property (it used to be ignored). The list-per-key form is the new `map.groupByMulti(list, key)` (and
`apoc.map.groupByMulti`), APOC's function for it.

Four more `map.*` functions answer as APOC does:

- `map.sortedProperties(map, ignoreCase = true)` sorts the keys case-insensitively unless the new second argument is
  `false`, and a null value stays null instead of becoming the string `"null"`;
- `map.values(map, keys = [], addNullsForMissing = false)` skips a key the map does not hold unless the new third argument
  is `true` (it used to answer null for it), and a null map holds no key;
- `map.clean(map, keys, values)` also drops the null values and the values whose string form is listed
  (`map.clean({a: 2, b: true}, [], ['2', 'true'])` is `{}`);
- `map.fromPairs(pairs)` maps a pair holding only a key to null instead of skipping it.

Every `map.*` function that takes a map also takes a node or a relationship, as the map of its properties.

**Who sees a different answer.** A query that reads lists out of `map.groupBy`: call `map.groupByMulti` instead, which answers
the same lists without the `"null"` group. A query that expects `map.values` to keep one slot per key: pass `true` as the third
argument. A query that relied on the case-sensitive order of `map.sortedProperties`: pass `false` as the second argument.

### IMPORT DATABASE and LOAD CSV: local files for users other than root

`IMPORT DATABASE` and `LOAD CSV` now apply one rule to a path on the disk of the server (`file://` or a plain path), taken from
`arcadedb.server.security.importAllowedLocalPaths`:

- with directories listed, a path outside them is refused to every user, root included (`LOAD CSV` used not to read the list);
- with the list empty, which is the default, a path is available to root and to an embedded application with no user, and
  every other user of a server is refused with an error that names the setting. It used to be available to every user holding
  the `updateSecurity` permission of the database.

`http(s)://` sources and `classpath://` resources of `IMPORT DATABASE` are not affected.

**Who sees a different answer.** A user other than root that reads local files with these two statements: list the
directories it may read in `arcadedb.server.security.importAllowedLocalPaths` (a list holding `/` restores every path).

### openCypher: `INT` is the 64-bit `INTEGER` in a type predicate and a property type constraint (#14314)

`x IS :: INT`, `x IS TYPED INT` and `LIST<INT>` read the unsuffixed `INT` as a synonym of `INTEGER`, the 64-bit integer, as Neo4j
5.26 and 2025.10 do. `INT` was read as `INT32`, so `1 IS :: INT` answered `false` for every integer an expression produces
(they are all 64-bit), `WHERE n.age IS :: INT` matched nothing and `IS NOT :: INT` matched everything. `INT32` and `INTEGER32`
still name the 32-bit integer, and so does the coordinate type of a vector: `VECTOR<INT>(n)` and `vector(list, n, INT)` stay the
32-bit `INT32` vector.

A property type constraint follows: `REQUIRE n.age IS :: INT` declares a LONG property and `LIST<INT>` a list of LONG, where
they declared an INTEGER (32-bit) one.

**Who sees a different answer.** A query that filtered on `IS :: INT` and relied on it being false for every integer: write
`IS :: INT32` for the 32-bit integer. A schema created by an earlier release with `IS :: INT` holds a 32-bit INTEGER property
and is not migrated; a constraint written with `IS :: INT32` declares that width explicitly in every release.

### Bolt: a UNIQUE key is checked at each write of a transaction opened with `BEGIN` (#13573)

In a transaction opened with a Bolt `BEGIN`, a write of a key that a committed node holds in a UNIQUE index is refused by the
statement that writes it (`Neo.ClientError.Schema.ConstraintValidationFailed`), as Neo4j does, instead of by `COMMIT`, whose
failure a driver cannot map to a constraint error. The key is checked at each write, in the order of the writes: a key freed
first and taken next is accepted.

**Who sees a different answer.** This is a breaking change for a Bolt transaction that takes a key while its committed holder
still has it and frees it with a later write of the same statement or transaction: two nodes swapping their keys, the taker
written first. It used to succeed at `COMMIT` and is now refused at the write. Write the node that gives the key up first.
A duplicate that used to fail `COMMIT` now fails the statement that writes it.

Each write of a non-null UNIQUE key in such a transaction costs one more lookup of the index. HTTP, gRPC, the Postgres wire
and embedded transactions are unchanged: they check at commit.

## Fixes

- **#11956** A DATE parameter reaches the engine as the `LocalDate` it names, as a Bolt date does, over gRPC (a
  `timestamp_value` tagged `date`, in a parameter, a `CreateRecord` or `UpdateRecord` value, or inside a list or map) and over
  the Postgres wire (`date`, OID 1082, in text and binary format, and the elements of a `date[]`). It used to arrive as an
  `Instant` or as a `java.util.Date` at UTC midnight, which the engine reads as a datetime: an openCypher equality on a DATE
  property (`WHERE n.da = $p`) matched no row, an undeclared property stored the value as a DATETIME, and `RETURN $p` over gRPC
  came back tagged `datetime`. SQL comparisons, `datetime` and untagged gRPC timestamps (still an `Instant`, with its
  nanoseconds) and the Postgres `timestamp` are unchanged. A date-tagged timestamp written as a time series tag, or converted
  to a STRING property, is now the text `2024-02-29` and no longer an ISO instant.
- **#12023** `vector.dotProduct`, `vector.l2Distance`, `vector.l1Distance` / `vector.manhattanDistance`, `vector.l1Norm`,
  `vector.multiScore` (`AVG`, `WEIGHTED`), `vector.sparseDot`, the sparse magnitude and the openCypher
  `vector_distance(..., EUCLIDEAN_SQUARED)` widen each component to double before multiplying or subtracting and sum in double,
  as the cosine already did (#4583): a pair of vectors with large components whose true answer is an ordinary float no longer
  answers `NaN` or `Infinity`, and a long sum no longer stops growing at the float precision of its running total. The SIMD
  paths of the dot product (4096 components and more) and of the L2 distance are kept, and an answer they return non-finite is
  recomputed in double.
- **#12103** The `node.*` functions and the `algo.*` path finders read APOC's relationship pattern syntax (`'KNOWS>|<LIKES'`,
  `'>'`, `'<KNOWS'`, a blank one for every relationship), as `path.*` already did: `apoc.node.degree(n, 'KNOWS>')` answered 0,
  and `apoc.algo.dijkstra(a, b, 'ROAD>', 'w')`, `apoc.algo.aStar` and `apoc.algo.allSimplePaths` refused `'ROAD>'` as a type
  that does not exist. `node.degree.in` and `node.degree.out` read the pattern with their direction fixed (an alternative
  marked the other way counts 0), and `node.degree` sums per alternative as APOC does. A pattern whose alternatives mix
  directions is walked as written, each alternative in its own direction. The fifth argument of `algo.dijkstra` is APOC's
  `defaultWeight` when it is a number (the weight of a relationship without a numeric weight), the direction ArcadeDB took
  there before when it is a string, and refused otherwise. An edge type whose name contains `|`, `<` or `>` (or `,` in the
  `algo.*` finders) can no longer be named in these arguments, as in `path.*` since #10025: the character reads as the
  separator or the direction marker.
- **#12160, #12233** An `LSM_TREE` index on a property no schema declares, written by an older build, keeps finding, removing
  and refusing duplicates of the list and number values that build keyed by their Java text (`[1.5, 2.0]`, `1.0`, `-0.0`,
  `1.0E300`) instead of the canonical text written today (`[1.5, 2]`, `1`, `0`). A STRING spelled like such an old key is still
  a different value. **Upgrade note:** every `LSM_TREE` index created before this release (26.11.x and earlier) is treated as
  possibly holding old keys, and its seeks, removals and unique checks on such values pay an extra read. A STRING key that
  reads as a number or a list (`1.0`, `2.500`, `[1.5, 2.0]`) also loads the record behind each entry a seek finds, and a
  unique STRING key that reads as a number or a list (`12345`, `2.5`, `[1.5, 2]`) loads one record at commit; a version, an
  address, a date or any other text pays nothing. Run `REBUILD INDEX <name>` (or `REBUILD INDEX *`) once after upgrading to
  write every entry under its canonical key and drop that cost: an index this build creates or rebuilds pays nothing.
- **#12162** A multi-property `FULL_TEXT` index no longer mixes its field-qualified keys (`title:java`) with its unqualified
  ones. An unqualified prefix, wildcard, fuzzy or regexp clause (`ti*`) also matched the `title:...` and `body:...` keys of
  every field whose name starts with the prefix, so it returned every record with a non-empty `title` and scored each such key
  as an extra term. A token that itself reads `<property>:...` (the StandardTokenizer keeps `title:java` as one token) was
  stored under the very key of the `title` posting of `java`, so `title:java` also matched a record holding that text in
  `body`. Such a token is now stored behind one `:` escape, and a qualified clause reads only its own `field:` keys. A
  one-property index, which has no qualified keys, keeps every key and now also matches its tokens that hold a colon
  (`note:this`) by wildcard, regexp and fuzzy clauses, which it used to skip. **Upgrade note:** an index written before this
  release keeps those few tokens (a token that reads `<property>:...`) unescaped until `REBUILD INDEX <name>`: until then
  `title:java` can still match a record that holds that text in another field, and an unqualified search for that literal
  token misses it. The wrong prefix, wildcard, fuzzy and regexp answers are fixed at once, with no rebuild.
- **#14038** openCypher: a node or relationship pattern of a read clause (`MATCH`, `OPTIONAL MATCH`, a pattern predicate or a
  pattern comprehension) whose property map repeats a key reads every entry as a predicate, as Neo4j does, instead of keeping
  the last one: `MATCH (b:B {id: 1, id: 2})` matches nothing, where it answered the node with `id = 2`. `CREATE` and `MERGE` keep
  the last value of a repeated key, as before.
- **#14476** openCypher: a `FOREACH` whose body only runs `SET` and `REMOVE`, followed by a clause that writes and with no clause
  after it reading what it writes, runs the rows in order, as a `SET` does since #13120. The first `FOREACH` of a later row no
  longer runs before the second `FOREACH` of an earlier row, and the same holds with a `WITH` or an `UNWIND` between the two
  clauses, or between a `SET` and the `FOREACH` after it.
