# Converge the openCypher paths, step 3f: properties and `WHERE` on a fixed-length relationship

**Goal:** `MATCH (a)-[r:R {w: 1}]->(b)` and `MATCH (a)-[r:R WHERE r.w < 5]->(b)` run on the optimizer: same rows, and no slower. Tier 1 item 3 of `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`. Base: `main` at `f0e3e008d9` or later.

## Scope
- **In:** the route `FIXED_LENGTH_RELATIONSHIP_FILTER`, wherever a `MATCH` already reaches the optimizer: a statement that reads or writes, a `MATCH` with input rows, the body of a subquery. Directed and undirected hops, named and anonymous relationships.
- **Stays on the steps, under the routes that exist:** a property map given as a parameter, `-[r $props]->` (`RELATIONSHIP_PROPERTIES_PARAMETER`), and disconnected patterns of one clause with such a filter (`DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE`). Also what the earlier steps leave there.
- **Not here:** the filter written in the `WHERE` of the clause, `MATCH (a)-[r:R]->(b) WHERE r.w = 1`. It is on the optimizer already and is slow over several hops (below). It gets an issue of its own if we want it.

## What was measured
The same filter written inline (steps today) and in the `WHERE` (optimizer today), on 5,000 nodes and 65,000 relationships, on a busy machine, so only the large differences count:

| Shape | Inline, steps | `WHERE`, optimizer |
|---|---|---|
| One node, one hop | 0.055 ms | 0.017 ms |
| All nodes, `WHERE r.w < 5` | 64 ms | 19 ms |
| Two hops, each with a filter | 8.0 ms | 19.5 ms |
| A key with a relationship index | 0.021 ms | 0.028 ms |

Rows were the same in every shape tried, also for `null`, a text key and a float key. The two hops are slower because the optimizer applies the `WHERE` after the last hop. So turning the inline filter into a `WHERE` is not enough.

## Design
1. **The hop applies the filter.** `ExpandAll` and `ExpandInto` get the relationship pattern and test each relationship as `MatchRelationshipStep` does, with the same code: `InlineProperties` for the map, `RelationshipPattern.buildInlineWherePredicate` for the `WHERE`. This keeps the comparison rules of the steps. The test comes before the far node is loaded.
2. **A hop with a filter is never read from a graph view**, as on the steps: a view holds no relationship properties. The other hops of the pattern may still be.
3. **Starting from the relationship.** `EdgeIndexSeek` and `EdgeTypeScan` skip a pattern with a filter today. The inline map becomes a key they can seek or scan by, and the filter is still tested on what they return. This replaces `MatchEdgeByIndexStep` and `MatchEdgeByTypeScanStep` for these shapes.
4. **Estimates.** The filter lowers the row estimate of its hop, so the hop order takes it into account.
5. **Rewrites that drop the relationship** (distinct far ends, count push-downs, fused view hops, seek or walk) decline a hop with a filter, or apply it. Each is checked by name.

## Main risks
- **A silently ignored filter:** an operator that takes the hop and does not test it returns too many rows. A test walks every operator that can carry a hop.
- **A name not bound yet:** the optimizer may reorder hops. In `MATCH (a:A) MATCH (b)-[r:R {w: a.x}]->(c)` the filter reads `a`, which must be bound before that hop. The filter waits for the names it reads, or the shape keeps a named route.
- **Errors:** a filter that fails to evaluate must fail the statement, on every relationship the plan reads. Which it reads depends on where the plan starts, as for a condition in the clause `WHERE`.
- **Rows without `ORDER BY`** may come in another order, as the design accepts.

## Commits, one PR
1. This plan.
2. Tests on today's code: both paths over one, two and three hops, both ends bound, undirected with a self-loop, parallel relationships, several types, lightweight edges, `null`, text, float, date and list values, parameters, input rows, bodies, and writes. Benchmark shapes with and without a relationship index.
3. The filter in `ExpandAll` and `ExpandInto`, with the gate open for those hops only.
4. Seek and scan from the relationship.
5. Design doc: "Done in step 3f". The route is deleted, or renamed to what is left.

The steps themselves are not deleted yet: `MatchRelationshipStep` still serves `OPTIONAL MATCH` and the other routes.

## Checks
- **Suites:** engine unit tests (openCypher, TCK, graph views, SQL), all of `census`, `integration` and Gremlin, on the final commit. Server modules are left to CI.
- **Shadow census:** 0 differences on the moved shape. It was the third largest route when measured on 2026-12-19: 26,388 statements in the engine tests, 3 in the TCK.
- **Benchmark** before and after, 4 alternating runs each. A shape more than 5% slower is fixed, or listed in the PR.
- **Each fix undone once** to prove that a test catches it, then one independent review of the branch.
