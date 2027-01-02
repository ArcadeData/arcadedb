# Step 5f of #15593: `shortestPath` and `allShortestPaths`

**Goal:** a `MATCH` with a `shortestPath()` or an `allShortestPaths()` pattern runs on the optimizer: same rows but for the bugs listed below, and no slower.

**Spec:** `docs/superpowers/specs/2026-12-19-converge-opencypher-paths-design.md`, item 10.

## What it gains
Measured on `main` after step 5e, 20,000 nodes and 40,000 relationships, best of 3:

| Statement | ms |
|---|---|
| `MATCH (c:C {id: 5})-[:K]->(a), p = shortestPath((a)-[:R*]-(b:A {id: 500})) RETURN length(p)` | 0.23 |
| the same, the shortest path written first | 2,520 |
| `MATCH p = shortestPath((a:A {id: 10})-[:R*]-(b:A {id: 500})) RETURN length(p)` | 1.78 |
| `MATCH p = shortestPath((a:A)-[:R*..2]-(b:A {id: 500})) RETURN count(p)` | 62.74 |
| the same, written from `b` | 26.21 |

The steps find both ends in the order the pattern writes them, before any other pattern. Where both ends are found by an index there is nothing to gain, and the plan must not lose.

## Wrong today, on the steps
1. **The labels and the property map of an end that is bound already are ignored.** `MATCH (a:A {id: 10}), (b:A {id: 500}) MATCH p = shortestPath((a:B)-[:R*]-(b)) RETURN p` gives a row although `a` is no `B`. The same for `(a {id: 11})`, for the right end, in one clause, in an `OPTIONAL MATCH`, in an `EXISTS { }` and with `allShortestPaths`. An inline `WHERE` of the end is honoured.
2. **Only the first relationship of the pattern is read.** `shortestPath((a)-[:R]->()-[:K]->(b))` answers paths of one `R`, and no `K`. Neo4j refuses more than one relationship.
3. **The variable of a relationship with no `*` is null.** In `shortestPath((a)-[r:R]->(b))`, `r` has no value.

All three are fixed on both paths, tests first. For 2 the fix is to refuse the statement with a syntax error, as Neo4j does.

## Design
1. **One search.** The search leaves `ShortestPathStep` for `traversal/ShortestPathSearch`, as `QuantifiedPathWalk` left its step in 5e. The step and a new operator, `ShortestPathJoin`, call it. The expression form (`RETURN shortestPath(...)`) keeps its entry points.
2. **The pattern is two nodes and a search, not a hop.** `LogicalPlan` takes its ends as nodes, with their labels, properties and `WHERE` merged with the other places that name them, which fixes bug 1 on the plan. The search itself is a `LogicalShortestPath` beside the relationships: no anchor is chosen from it and no chain walks through it.
3. **Its ends join nothing.** For `patternRoute`, `MatchSegment` and the join planner the two ends are apart unless another pattern connects them. Several parts of a first clause go through `planFreeParts` from one empty row, as since 5e, so each end is found from its own index or by a hop from another part.
4. **Where the search is placed.** Above the operator that binds the second end and the filters that can be judged there. A hop that only multiplies the rows comes after it, so a pair of ends is not searched once per row of that hop.
5. **The `WHERE` that reads the path limits the search**, as on the steps (`FilterPushdown.extractShortestPathPredicate`), and stays in the filter above. A search whose `WHERE` also reads another part of the pattern comes after that part.
6. **It always searches from the left end to the right one**, whichever was found first, so it picks the same path as the steps among several of one length.
7. **No relationship uniqueness** between the path and the rest of its clause (#14996): its names stay out of the uniqueness scope.
8. **The route `SHORTEST_PATH` goes away.** `ShortestPathStep` stays until the last step, as `QuantifiedPathStep` does.

## Where the plan will differ from the steps
`MATCH p = shortestPath((a)-[:R*]-(b)), (c:C) WHERE length(p) > c.x` : the steps find the shortest path first and then reject it, so they give no row when that one is too short. The plan knows `c` by then and answers the shortest path that passes, as Neo4j does and as the steps do with the two patterns in the other order. The steps are changed to match: patterns the `WHERE` of a path reads go first.

## Risks
- **A search per row.** A wrong placement repeats an expensive search. The benchmark has a hop before, after and on both sides of the path, and a pair of ends that many rows share.
- **Statements that write.** What a `WHERE` on the path may read twice is decided by the rules of `extractShortestPathPredicate`. A `SET`, `DELETE` or `MERGE` behind a path is compared on the graph it leaves, not only on its rows.
- **Graph analytical views.** The search reads through one when it can (`SQLFunctionShortestPath`). Both paths are compared with a view present.
- **Linked databases, unidirectional types, lightweight edges**: the search is moved and not changed, and each gets a shape in the tests.

## Commits, one PR
1. This plan, then tests on today's code for both paths.
2. The three bugs, on the steps.
3. `ShortestPathSearch` out of the step, no change in behaviour.
4. `LogicalShortestPath`, `ShortestPathJoin` and its placement, and the route removed.
5. The order of patterns on the steps where a `WHERE` on the path reads a later one.
6. Benchmark, and the design doc: "Done in step 5f".

## Checks
- `CypherMatchShortestPathTest` (new): each shape on the plan and on the steps, ends bound before and not, predicates on the path, `OPTIONAL MATCH`, subquery bodies, writes. The existing shortest path tests unchanged, but for statements with more than one relationship.
- Each condition of a path against a `MATCH` of variable length ordered by length, which shares no code with the search.
- All engine test classes, TCK, `census`, `integration`, Gremlin, GraphQL and Bolt on the final commit.
- Random statements with one or two paths among other patterns in any order, under a command timeout, plan against steps. It is run on a build with a known bug too, to see that it finds one.
- Benchmark before and after: a shape more than 5% slower is fixed or listed in the PR.
- One independent review before the PR, and CodeRabbit's review of the last commit before the PR is called ready.

## After
5g, the routes no other step takes. Then the last step, which deletes the old path.
