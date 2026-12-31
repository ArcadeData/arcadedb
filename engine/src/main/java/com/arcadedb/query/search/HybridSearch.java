/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.search;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.sql.vector.SQLFunctionVectorFuse;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.RIDFilter;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Fuses a vector retrieval leg, a full-text retrieval leg, and a depth-limited graph expansion leg
 * into one ranked result list.
 * <p>
 * The expansion leg is seeded from the union of the retrieval legs and carries no score of its own:
 * its breadth-first discovery order is its rank. Fusion scoring is performed by the engine's
 * {@code vector.fuse}, never re-implemented here.
 * <p>
 * A request naming only the vector leg cannot be fused, because fusion needs at least two sources.
 * Such a response reports {@code fused=false} and returns the leg's native distance or score rather
 * than a fabricated fused score.
 * <p>
 * Two opt-in arguments change what a request is about rather than how it is ranked. {@code scope} ({@link SearchScope}) restricts every
 * leg to the records a walk from a starting vertex reaches, so the ranking is of the account's own records and not of the global top
 * results filtered afterwards. {@code evidence} ({@link SearchEvidence}) numbers the passages the hits let an answer cite, which
 * {@link CitationChecker} then checks a draft against. Neither is part of fusion: both are applied around it.
 * <p>
 * Protocol-independent on purpose: the HTTP {@code POST /api/v1/vector/{database}/hybrid} route, the gRPC
 * {@code HybridSearch} RPC and the MCP {@code hybrid_search} tool all resolve their own database and their own
 * principal and then call {@link #search(Database, JSONObject)}, so the caps below are the only ones any of
 * them enforces.
 */
public final class HybridSearch {
  public static final int LEG_OVERFETCH      = 4;
  public static final int MAX_LEG_CANDIDATES = 1_000;
  public static final int MAX_SEEDS          = 256;
  public static final int MAX_EXPANSION      = 2_000;
  public static final int MAX_DEPTH          = 3;

  // The closed value sets this class enforces, named here rather than spelled out at each call site. Public for
  // the same reason the bounds above are: the OpenAPI document, the MCP tool schemas and the gRPC RPCs all have
  // to advertise exactly what strategyOf() and validateExpand() accept, and a value set written out in a
  // description is a value set that drifts from the check the moment one of them gains a member (issue #7579).
  public static final String       STRATEGY_RRF       = "RRF";
  public static final String       STRATEGY_DBSF      = "DBSF";
  public static final String       STRATEGY_LINEAR    = "LINEAR";
  /**
   * Every accepted {@code fusionStrategy}. Read from {@link SQLFunctionVectorFuse#STRATEGIES} rather than
   * written out, because that function is where fusion scoring happens and therefore where the vocabulary is
   * decided: a strategy this class accepted and {@code vector.fuse} did not would be refused by the statement
   * rather than by the argument check, naming the SQL function instead of the request field.
   */
  public static final List<String> FUSION_STRATEGIES  = SQLFunctionVectorFuse.STRATEGIES;

  public static final String       DIRECTION_OUT      = "out";
  public static final String       DIRECTION_IN       = "in";
  public static final String       DIRECTION_BOTH     = "both";
  /** Every accepted {@code expand.direction}. Each is also the name of the SQL TRAVERSE projection it builds. */
  public static final List<String> EXPAND_DIRECTIONS  = List.of(DIRECTION_OUT, DIRECTION_IN, DIRECTION_BOTH);

  public static final String       LEG_VECTOR         = "vector";
  public static final String       LEG_FULLTEXT       = "fulltext";
  public static final String       LEG_EXPAND         = "expand";
  /**
   * The three legs: the only accepted {@code weights} keys, the keys of the per-leg accounting, and the only
   * values a fused hit's {@code sources} array can carry.
   */
  public static final List<String> LEG_NAMES          = List.of(LEG_VECTOR, LEG_FULLTEXT, LEG_EXPAND);

  private HybridSearch() {
  }

  /**
   * One row of one retrieval leg. A null score marks a rank-only leg, whose position in the list is
   * its only ranking signal.
   */
  public record LegRow(RID rid, Double score) {
  }

  /**
   * One fusion source: its display name, its rows in rank order, the weight applied to every rank
   * contribution it makes, and the key its score must be emitted under. The engine reads a value
   * under 'score' as a similarity and only sign-flips one read under 'distance', so a leg whose
   * native value is a distance must say so or its ranking inverts under the score-normalizing
   * strategies.
   */
  public record Leg(String name, List<LegRow> rows, float weight, String scoreKey) {
  }

  /**
   * Provenance for a row the expansion leg contributed: how many hops from its seed, and the RID
   * path back to that seed including the seed itself.
   */
  public record ExpansionInfo(int depth, List<RID> path) {
  }

  /** The full-text leg's ranked rows together with the type its index is declared on. */
  private record FullTextLeg(List<LegRow> rows, String typeName) {
  }

  /**
   * The records a {@code scope} lets the legs rank, and the types the vector index is declared on. The records of a subtype of those
   * are in the index, so they can be in the scope, but the subtype is not a type the index is declared on.
   */
  private record ScopedRecords(Set<RID> rids, Set<String> indexedTypes) {
  }

  private static ScopedRecords scopeOf(final Database database, final JSONObject args, final VectorLeg.VectorLegQuery vectorQuery) {
    final Set<String> indexedTypes = new HashSet<>();
    final Set<String> membershipTypes = new HashSet<>();
    for (final TypeIndex member : vectorQuery.index().members()) {
      indexedTypes.add(member.getTypeName());
      addWithSubTypes(database.getSchema().getType(member.getTypeName()), membershipTypes);
    }
    return new ScopedRecords(SearchScope.resolve(database, args, membershipTypes), indexedTypes);
  }

  private static void addWithSubTypes(final DocumentType type, final Set<String> names) {
    if (names.add(type.getName()))
      for (final DocumentType subType : type.getSubTypes())
        addWithSubTypes(subType, names);
  }

  /**
   * Checks every argument that needs no schema access. Kept separate from {@link #search} so a caller can run it
   * before resolving the database - the order the protocol surfaces use, so an argument fault is reported as an
   * argument fault regardless of whether the database also resolves, and a rejected request does no I/O.
   *
   * @throws IllegalArgumentException when an argument is missing, malformed or outside its bound
   */
  public static void validateArguments(final JSONObject args) {
    final int k = args.getInt("k", VectorLeg.DEFAULT_K);
    if (k < 1 || k > VectorLeg.MAX_K)
      throw new IllegalArgumentException("'k' must be between 1 and " + VectorLeg.MAX_K);

    VectorLeg.validateArguments(args, "vectorIndexName");

    final String strategy = strategyOf(args);
    final JSONObject expandArgs = requireExpandObject(args);
    // The expansion leg ranks by traversal order and carries no score, which the score-normalizing
    // strategies cannot consume. Rejecting here names the conflict; letting it through would surface
    // as a parse-level complaint about a source the caller never wrote.
    if (expandArgs != null && !STRATEGY_RRF.equals(strategy))
      throw new IllegalArgumentException("fusionStrategy " + strategy + " needs a score on every row, but the graph "
          + "expansion leg is ranked by traversal order and has none. Use RRF, or drop 'expand'.");
    // The remaining expand and weights checks need no schema, so they are reported here too, before
    // the vector leg spends a search on a request that was going to be rejected anyway.
    if (expandArgs != null)
      validateExpand(expandArgs);
    validateWeights(args);
    validateFullTextLeg(args);
    SearchScope.validateArguments(args);
    SearchEvidence.validateArguments(args);
  }

  /**
   * The shape of the full-text leg, read only when the search runs ({@link #runFullTextLeg}): both members are text, and given
   * together or not at all. A member of another JSON shape reached {@code getString} there, after the database resolved, and
   * raised a {@code JSONException} no protocol surface answers as the caller's mistake (issue #11622).
   */
  private static void validateFullTextLeg(final JSONObject args) {
    final boolean hasIndex = !textMember(args, "fulltextIndexName").isBlank();
    final boolean hasQuery = !textMember(args, "fulltextQuery").isBlank();
    // Half a leg is always a mistake, and silently dropping it would return a plausible-looking result
    // set that quietly ignored what the caller asked for.
    if (hasIndex != hasQuery)
      throw new IllegalArgumentException(
          "'fulltextIndexName' and 'fulltextQuery' must be supplied together. Give both to add the full-text leg, "
              + "or neither to search without it.");
  }

  /** The text of an optional string member, empty when it is absent or null. */
  private static String textMember(final JSONObject args, final String name) {
    final Object value = args.opt(name);
    if (value == null)
      return "";
    if (!(value instanceof String text))
      throw new IllegalArgumentException("'" + name + "' must be a string");
    return text;
  }

  /**
   * Runs the fused search described by {@code args} against an already-resolved, already-authorized database.
   *
   * @param args {@code vectorIndexName}, {@code queryVector} and {@code k} are required; the full-text leg
   *             ({@code fulltextQuery} plus {@code fulltextIndexName}), the graph {@code expand} leg, the
   *             per-leg {@code weights} and {@code fusionStrategy} are optional. Note {@code fulltextQuery},
   *             not {@code queryText}: the latter is what the standalone {@link FullTextQuery} surface calls
   *             the same value, and passing it here leaves the full-text leg off with no error
   *
   * @throws IllegalArgumentException when any argument is missing, malformed or outside its bound
   */
  public static JSONObject search(final Database database, final JSONObject args) {
    return search(database, args, null);
  }

  /**
   * {@link #search(Database, JSONObject)}, the properties of its hits counted against {@code budget} while they are serialized: the
   * search stops when they do not fit the heap it charges.
   */
  public static JSONObject search(final Database database, final JSONObject args, final JsonEncodingBudget budget) {
    validateArguments(args);

    final int k = args.getInt("k", VectorLeg.DEFAULT_K);
    final String strategy = strategyOf(args);
    final JSONObject expandArgs = requireExpandObject(args);

    final VectorLeg.VectorLegQuery vectorQuery = VectorLeg.build(database, args, "vectorIndexName", legLimit(k));

    // Both "is this index on a vertex type?" checks belong here, with the other configuration checks, and not
    // after the legs have run. Whether an index is declared on a vertex type is a property of the schema, not
    // of what the query matched, so a request that cannot be served must be refused before it spends a search
    // (issue #7394). The full-text half is checked inside runFullTextLeg, as soon as that index resolves.
    final boolean expanding = expandArgs != null;
    if (expanding)
      for (final TypeIndex member : vectorQuery.index().members())
        requireVertexType(database, member.getTypeName());

    // The scope is walked after the argument checks above and before any leg runs, so a scope that is too large, or names a type
    // or edge type the caller cannot see, is refused before a search is spent on it
    final ScopedRecords scope = SearchScope.isRequested(args) ? scopeOf(database, args, vectorQuery) : null;
    final boolean emptyScope = scope != null && scope.rids().isEmpty();
    // Checked against the schema now, not after the legs: a mapping that cannot work must not cost a search
    final SearchEvidence.Mapping evidence = SearchEvidence.isRequested(args) ? SearchEvidence.prepare(database, args) : null;

    // The allow-list goes to the index itself, which tests it on every candidate it meets: the answer is the nearest records of
    // the scope, not the nearest records overall with the scope applied to them afterwards
    final List<LegRow> vectorLeg = emptyScope ? List.of()
        : runVectorLeg(database, scope == null ? vectorQuery : vectorQuery.restrictedTo(scope.rids()));

    final JSONObject legs = new JSONObject()
        .put(LEG_VECTOR, new JSONObject().put("count", vectorLeg.size()));

    final FullTextLeg fullTextLeg = runFullTextLeg(database, args, legLimit(k), legs, expanding, scope);

    final JsonSerializer serializer = JsonSerializer.createJsonSerializer()
        .setIncludeVertexEdges(false)
        .setUseCollectionSize(false)
        .setUseCollectionSizeForEdges(false);

    final List<Leg> legList = new ArrayList<>(3);
    legList.add(new Leg(LEG_VECTOR, vectorLeg, weightOf(args, LEG_VECTOR, 1.0f), vectorQuery.sparse() ? "score" : "distance"));
    if (!fullTextLeg.rows().isEmpty())
      legList.add(new Leg(LEG_FULLTEXT, fullTextLeg.rows(), weightOf(args, LEG_FULLTEXT, 1.0f), "score"));

    Map<RID, ExpansionInfo> expansionInfo = Map.of();
    if (expanding) {
      final List<RID> seeds = collectSeeds(vectorLeg, fullTextLeg.rows());
      final Expansion expansion = runExpansionLeg(database, expandArgs, seeds, scope == null ? null : scope.rids());
      expansionInfo = expansion.info();
      legs.put(LEG_EXPAND, new JSONObject()
          .put("direction", expandArgs.getString("direction", DIRECTION_OUT))
          .put("edgeTypes", expandArgs.getJSONArray("edgeTypes", new JSONArray()))
          .put("maxDepth", expandArgs.getInt("maxDepth", 1))
          .put("truncated", expansion.truncated())
          // The seed budget is reported alongside the fan-out budget. A thin neighborhood otherwise
          // reads the same whether the graph was sparse or the retrieval legs simply out-ran the cap.
          .put("seedCount", seeds.size())
          .put("seedsTruncated", seeds.size() >= MAX_SEEDS)
          .put("count", expansion.rows().size()));
      if (!expansion.rows().isEmpty())
        legList.add(new Leg(LEG_EXPAND, expansion.rows(), weightOf(args, LEG_EXPAND, 0.5f), "score"));
    }

    final JSONObject response = new JSONObject()
        .put("vectorIndexName", vectorQuery.index().name())
        .put("sparse", vectorQuery.sparse())
        .put("scoring", vectorQuery.index().scoring())
        .put("legs", legs);
    // not in `legs`: the scope ranks nothing, so it is not a fusion source, a `weights` key or a value of a hit's `sources`
    if (scope != null)
      response.put("scope", new JSONObject().put("count", scope.rids().size()));

    final JSONArray results;
    if (legList.size() < 2) {
      // Fusion needs at least two sources. Rather than fabricate a fused score from one leg, report the
      // leg's own score under its native key and say plainly that no fusion happened.
      results = new JSONArray();
      for (final LegRow row : vectorLeg) {
        if (results.length() >= k)
          break;
        final Document document = lookup(database, row.rid());
        if (document == null)
          continue;
        results.put(new JSONObject()
            .put("rid", row.rid().toString())
            .put(vectorQuery.sparse() ? "score" : "distance", row.score())
            .put("sources", new JSONArray().put(LEG_VECTOR))
            .put("properties", serializer.serializeDocument(document, budget)));
      }
      response.put("fused", false);
    } else {
      results = fuse(database, legList, strategy, k, serializer, expansionInfo, budget);
      response.put("fused", true).put("fusionStrategy", strategy);
    }

    // The index name is reported whenever the full-text leg ran, including when it matched nothing and
    // so could not become a fusion source. A caller comparing a fused and an unfused response would
    // otherwise see the field appear and disappear for a reason unrelated to which index was searched.
    if (legs.has(LEG_FULLTEXT))
      response.put("fulltextIndexName", legs.getJSONObject(LEG_FULLTEXT).getString("indexName"));

    response.put("truncated", results.length() >= k)
        .put("count", results.length())
        .put("results", results);
    if (evidence != null)
      SearchEvidence.attach(database, evidence, response);
    return response;
  }

  /**
   * Rows each retrieval leg fetches before fusion. Fusing lists that are only as long as the requested
   * result count would leave fusion nothing to reorder, so each leg over-fetches.
   */
  public static int legLimit(final int k) {
    return (int) Math.min((long) k * LEG_OVERFETCH, MAX_LEG_CANDIDATES);
  }

  /**
   * Result of the graph expansion leg: the ranked rows in breadth-first discovery order, the depth
   * and path for each of them, and whether the fan-out cap cut the walk short.
   */
  public record Expansion(List<LegRow> rows, Map<RID, ExpansionInfo> info, boolean truncated) {
  }

  /**
   * Reads 'expand' as a JSON object, or null when the caller omitted it. A present but non-object
   * value (e.g. an array) would otherwise reach the underlying JSON library as an unguarded cast and
   * surface as an opaque parser error instead of naming the argument that is wrong.
   */
  private static JSONObject requireExpandObject(final JSONObject args) {
    final Object raw = args.opt("expand");
    if (raw == null)
      return null;
    if (!(raw instanceof final JSONObject expand))
      throw new IllegalArgumentException("'expand' must be an object with optional edgeTypes, direction, and maxDepth");
    return expand;
  }

  /**
   * Validates the expand fields that need no schema access: maxDepth within the server cap and a
   * recognized direction. The single source both the early, pre-database check and the leg itself
   * call, so the rule can never drift between the two call sites.
   */
  private static void validateExpand(final JSONObject expandArgs) {
    final int maxDepth = expandArgs.getInt("maxDepth", 1);
    if (maxDepth < 1 || maxDepth > MAX_DEPTH)
      throw new IllegalArgumentException(
          "expand.maxDepth must be between 1 and " + MAX_DEPTH + ", got " + maxDepth);

    final String direction = expandArgs.getString("direction", DIRECTION_OUT);
    if (!EXPAND_DIRECTIONS.contains(direction))
      throw new IllegalArgumentException(
          "expand.direction must be one of " + String.join(", ", EXPAND_DIRECTIONS) + ", got '" + direction + "'");

    // read with getJSONArray when the search runs, after the database resolved: a member of another shape raised a JSONException
    // there, which no protocol surface answers as the caller's mistake (issue #11622). The names are checked here too, as far as
    // that needs no schema
    final Object edgeTypes = expandArgs.opt("edgeTypes");
    if (edgeTypes != null && !(edgeTypes instanceof JSONArray))
      throw new IllegalArgumentException("expand.edgeTypes must be an array of edge type names");
    edgeTypeNames((JSONArray) edgeTypes);
  }

  /**
   * Validates the weights map before any I/O: every key must name one of the three legs, and every
   * supplied value must be finite and not negative. An unrecognized key would otherwise be silently
   * ignored and the request would run at default weights with no sign the caller's override never
   * took effect.
   */
  private static void validateWeights(final JSONObject args) {
    final JSONObject weights = args.getJSONObject("weights", null);
    if (weights == null)
      return;
    for (final String key : weights.keySet())
      if (!LEG_NAMES.contains(key))
        throw new IllegalArgumentException(
            "Unknown weights key '" + key + "'. Allowed: " + String.join(", ", LEG_NAMES));

    // A weight for a leg the request never asks for is rejected rather than ignored. It is read only
    // when its leg becomes a fusion source, so accepting it would leave the caller believing an
    // override took effect that nothing ever consumed - the same silent no-op an unknown key would be.
    // The full-text leg counts as requested when either of its arguments is present, so an incomplete
    // leg still reports the more specific error naming both fields.
    if (weights.has(LEG_FULLTEXT) && !args.has("fulltextIndexName") && !args.has("fulltextQuery"))
      throw new IllegalArgumentException(
          "weights.fulltext was supplied but the request has no full-text leg. Add 'fulltextIndexName' and "
              + "'fulltextQuery', or drop the weight.");
    if (weights.has(LEG_EXPAND) && !args.has("expand"))
      throw new IllegalArgumentException(
          "weights.expand was supplied but the request has no graph expansion leg. Add 'expand', or drop the weight.");
    for (final String legName : LEG_NAMES) {
      if (!weights.has(legName))
        continue;
      // The type is checked before the value is read: reading a non-numeric weight straight through
      // surfaces the JSON layer's own parse failure, which names neither the argument nor the rule.
      if (!(weights.opt(legName) instanceof final Number number) || !Double.isFinite(number.doubleValue())
          || number.doubleValue() < 0.0)
        throw new IllegalArgumentException("weights." + legName + " must be a finite number that is not negative");
    }
  }

  /**
   * Walks outward from the seeds and returns the nodes found, ranked by breadth-first discovery order.
   * <p>
   * The rows carry no score. Breadth-first order already encodes "closer to a retrieved record ranks
   * higher", which is the only ranking signal a traversal produces, and inventing a numeric score for
   * it would put a second scoring model next to the engine's.
   * <p>
   * Seeds are dropped from the result: each is already ranked by the leg that found it, and letting it
   * rank again here would count its own presence twice.
   */
  private static Expansion runExpansionLeg(final Database database, final JSONObject expandArgs,
      final List<RID> seeds, final Set<RID> scope) {
    validateExpand(expandArgs);
    final int maxDepth = expandArgs.getInt("maxDepth", 1);
    final String direction = expandArgs.getString("direction", DIRECTION_OUT);
    final List<String> edgeTypes = validatedEdgeTypes(database, expandArgs.getJSONArray("edgeTypes", null));

    if (seeds.isEmpty())
      return new Expansion(List.of(), Map.of(), false);

    final StringBuilder sql = new StringBuilder(
        "SELECT @rid AS rid, $depth AS depth, $path AS path FROM (TRAVERSE ");
    sql.append(direction).append('(');
    // TRUST BOUNDARY: these names are the only caller-supplied text in this statement, and they are
    // safe to inline solely because validatedEdgeTypes rejected anything that is not an existing edge
    // type or that carries a quote or backslash. Weakening that method reopens injection here.
    for (int i = 0; i < edgeTypes.size(); i++) {
      if (i > 0)
        sql.append(", ");
      sql.append('\'').append(edgeTypes.get(i)).append('\'');
    }
    sql.append(") FROM [");
    // Seed RIDs are engine-derived, never caller text: they come from the retrieval legs' own result
    // rows via VectorLeg.toRID, and RID.toString renders only #<bucket>:<position>.
    for (int i = 0; i < seeds.size(); i++) {
      if (i > 0)
        sql.append(',');
      sql.append(seeds.get(i).toString());
    }
    // The LIMIT applies inside the traversal, before the outer depth filter removes the seeds, so the
    // budget must cover the seeds that filter discards or the last expanded rows are lost.
    sql.append("] MAXDEPTH ").append(maxDepth)
        .append(" LIMIT ").append(seeds.size() + MAX_EXPANSION)
        .append(" STRATEGY BREADTH_FIRST) WHERE $depth > 0");

    final QueryEngine.AnalyzedQuery analyzed;
    try {
      analyzed = database.getQueryEngine("sql").analyze(sql.toString());
    } catch (final RuntimeException e) {
      throw invalidExpression("expansion leg", e);
    }
    if (!analyzed.isIdempotent())
      throw new SecurityException("Generated graph expansion is not read-only");

    final List<LegRow> rows = new ArrayList<>();
    final Map<RID, ExpansionInfo> info = new HashMap<>();
    final Set<RID> seedSet = new HashSet<>(seeds);
    try {
      final ResultSet analyzedResultSet = analyzed.execute(Map.of());
      try (final ResultSet resultSet = analyzedResultSet != null
          ? analyzedResultSet
          : database.query("sql", sql.toString())) {
        while (resultSet.hasNext() && rows.size() < MAX_EXPANSION) {
          final Result row = resultSet.next();
          final RID rid = VectorLeg.toRID(row.getProperty("rid"));
          if (rid == null || seedSet.contains(rid) || info.containsKey(rid))
            continue;
          if (!(row.getProperty("depth") instanceof final Number depth))
            continue;
          final List<RID> path = readPath(row.getProperty("path"), rid);
          // Inside the scope means the neighbor AND every record on the way to it: a path that leaves the scope and comes back is
          // a path through records the caller was not given
          if (scope != null && !(scope.contains(rid) && scope.containsAll(path)))
            continue;
          rows.add(new LegRow(rid, null));
          info.put(rid, new ExpansionInfo(depth.intValue(), path));
        }
        // Truncation reports a filled window, not a probe of what lies beyond it: rows the loop skips
        // as duplicates or seeds still consume the stream, so asking whether anything remains can
        // report false at the boundary. A filled window is the only state in which more neighbors may
        // exist, which is the same convention the top-level flag and vector_search already use.
        return new Expansion(rows, info, rows.size() >= MAX_EXPANSION);
      }
    } catch (final SecurityException e) {
      throw e;
    } catch (final RuntimeException e) {
      throw invalidExpression("expansion leg", e);
    }
  }

  /**
   * Reads the traversal's path metadata. Falls back to the row's own RID when the path is missing, so
   * a row always reports where it is even if the engine did not carry how it was reached.
   */
  private static List<RID> readPath(final Object raw, final RID rid) {
    if (!(raw instanceof final List<?> steps))
      return List.of(rid);
    final List<RID> path = new ArrayList<>(steps.size());
    for (final Object step : steps) {
      final RID stepRid = VectorLeg.toRID(step);
      if (stepRid != null)
        path.add(stepRid);
    }
    return path.isEmpty() ? List.of(rid) : path;
  }

  /**
   * Validates every requested edge type against the schema. An unknown name is rejected rather than
   * passed through, because a traversal over a name that matches nothing returns an empty neighborhood
   * and raises no error: an unvalidated typo would silently downgrade the search with no way for the
   * caller to notice.
   */
  static List<String> validatedEdgeTypes(final Database database, final JSONArray requested) {
    final List<String> names = edgeTypeNames(requested);
    for (final String name : names)
      // a type the caller may not read is answered as one that does not exist (issue #11197)
      if (!(database.getSchema().getTypeOrNull(name) instanceof final EdgeType edgeType) || !SecurityHelper.isReadable(database, edgeType))
        throw new SchemaException("Edge type '" + name + "' does not exist. " + describeAvailableEdgeTypes(database));
    return names;
  }

  /** The names of {@code expand.edgeTypes}, checked as far as that needs no schema: non-blank text an SQL literal can hold. */
  private static List<String> edgeTypeNames(final JSONArray requested) {
    if (requested == null || requested.length() == 0)
      return List.of();

    final List<String> names = new ArrayList<>(requested.length());
    for (int i = 0; i < requested.length(); i++) {
      final Object raw = requested.get(i);
      if (!(raw instanceof final String name) || name.isBlank())
        throw new IllegalArgumentException("expand.edgeTypes must contain only non-blank type names");
      if (name.indexOf('\'') >= 0 || name.indexOf('`') >= 0 || name.indexOf('\\') >= 0)
        throw new IllegalArgumentException(
            "expand.edgeTypes entry '" + name + "' contains a quote or backslash, which is not supported");
      names.add(name);
    }
    return names;
  }

  private static String describeAvailableEdgeTypes(final Database database) {
    final Set<String> names = new TreeSet<>();
    // only the edge types the caller may read (issue #11197)
    for (final DocumentType type : SecurityHelper.readableTypes(database))
      if (type instanceof EdgeType)
        names.add(type.getName());
    return "Available edge types: " + names;
  }

  /**
   * Picks the records the expansion walks out from. The two retrieval legs are interleaved rather
   * than concatenated: at a large enough k the vector leg alone would otherwise fill the seed cap
   * and the full-text leg would never seed a traversal at all.
   */
  public static List<RID> collectSeeds(final List<LegRow> vectorLeg, final List<LegRow> fullTextLeg) {
    final Set<RID> seeds = new LinkedHashSet<>();
    final int longest = Math.max(vectorLeg.size(), fullTextLeg.size());
    for (int i = 0; i < longest && seeds.size() < MAX_SEEDS; i++) {
      if (i < vectorLeg.size())
        seeds.add(vectorLeg.get(i).rid());
      if (seeds.size() < MAX_SEEDS && i < fullTextLeg.size())
        seeds.add(fullTextLeg.get(i).rid());
    }
    return new ArrayList<>(seeds);
  }

  /**
   * Graph expansion is only meaningful over vertices. Checking the index's type once gives one clear
   * error instead of a silently empty neighborhood.
   */
  private static void requireVertexType(final Database database, final String typeName) {
    if (!database.getSchema().existsType(typeName)
        || !(database.getSchema().getType(typeName) instanceof VertexType))
      throw new IllegalArgumentException("Graph expansion requires a vertex type, but '" + typeName
          + "' is not one. Drop 'expand', or search an index declared on a vertex type.");
  }

  private static List<LegRow> runVectorLeg(final Database database, final VectorLeg.VectorLegQuery query) {
    final QueryEngine.AnalyzedQuery analyzed;
    try {
      analyzed = database.getQueryEngine("sql").analyze(query.sql());
    } catch (final RuntimeException e) {
      throw invalidExpression("vector leg", e);
    }
    if (!analyzed.isIdempotent())
      throw new SecurityException("Generated vector leg is not read-only");

    final List<LegRow> rows = new ArrayList<>();
    final Set<RID> seen = new LinkedHashSet<>();
    try {
      final ResultSet analyzedResultSet = analyzed.execute(query.parameters());
      try (final ResultSet resultSet = analyzedResultSet != null
          ? analyzedResultSet
          : database.query("sql", query.sql(), query.parameters())) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          RID rid = VectorLeg.toRID(row.getProperty("@rid"));
          if (rid == null)
            rid = row.getIdentity().orElse(null);
          if (rid == null || !seen.add(rid))
            continue;
          final Object raw = row.getProperty(query.sparse() ? "score" : "distance");
          if (!(raw instanceof final Number score))
            continue;
          rows.add(new LegRow(rid, score.doubleValue()));
        }
      }
    } catch (final SecurityException e) {
      throw e;
    } catch (final RuntimeException e) {
      throw invalidExpression("vector leg", e);
    }
    return rows;
  }

  private static FullTextLeg runFullTextLeg(final Database database, final JSONObject args, final int limit,
      final JSONObject legs, final boolean expanding, final ScopedRecords scope) {
    final String indexName = args.getString("fulltextIndexName", null);
    final String queryText = args.getString("fulltextQuery", null);
    final boolean hasIndex = indexName != null && !indexName.isBlank();
    final boolean hasQuery = queryText != null && !queryText.isBlank();

    // the shape of the leg, half a leg included, was checked by validateArguments, which search() runs first
    if (!hasIndex || !hasQuery)
      return new FullTextLeg(List.of(), null);

    // a name that is a full-text index over several types designates the per-type indexes it spans (issue #11137)
    final List<TypeIndex> typeIndexes;
    try {
      typeIndexes = FullTextSearch.resolveReadableFullTextIndexes(database, indexName);
    } catch (final SchemaException e) {
      // still a schema refusal, with the indexes the caller can pick from (issue #11633: it was re-wrapped as a generic one);
      // no cause: a SchemaException carrying one is answered as a server fault (HTTP 500), and this one is the same refusal
      throw new SchemaException("Full-text index '" + indexName + "' does not exist. Available full-text "
          + "indexes in '" + database.getName() + "': " + FullTextSearch.listFullTextIndexes(database));
    } catch (final CommandExecutionException e) {
      throw new IllegalArgumentException("Index '" + indexName + "' is not a full-text index. Available full-text "
          + "indexes in '" + database.getName() + "': " + FullTextSearch.listFullTextIndexes(database), e);
    }

    // Before the search, not after it: whether this index can seed a graph expansion is decided by the type it
    // is declared on. Checking it once the hits are in made the same invalid configuration pass or fail
    // depending on whether the corpus happened to contain a match (issue #7394).
    final TypeIndex typeIndex = typeIndexes.getFirst();
    if (expanding)
      for (final TypeIndex member : typeIndexes)
        requireVertexType(database, member.getTypeName());

    // The scope names records of one type, and each leg ranks inside it: a full-text index on another type would rank records
    // the vector index does not hold, so the two legs would be ranking different populations
    if (scope != null) {
      final Set<String> fullTextTypes = new HashSet<>();
      for (final TypeIndex member : typeIndexes)
        fullTextTypes.add(member.getTypeName());
      if (!fullTextTypes.equals(scope.indexedTypes()))
        throw new IllegalArgumentException("A scoped search needs the vector index and the full-text index on the same type, but the "
            + "vector index is on " + new TreeSet<>(scope.indexedTypes()) + " and the full-text index on " + new TreeSet<>(fullTextTypes));
    }

    // The parser's complaint about the caller's own query text is a client error, like every other stage's bad
    // input; left unwrapped it reached the protocol surfaces as an internal error with a logged stack trace
    // (issue #7393). Only the parser's own exception is re-typed: an execution-time IndexException - a tokenizer,
    // analyzer or search-engine fault - is a server fault and stays a 500 with its stack trace.
    final Map<RID, Float> hits;
    try {
      if (scope == null)
        hits = FullTextSearch.search(typeIndexes, queryText, limit);
      else if (scope.rids().isEmpty())
        hits = Map.of();
      else {
        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);
        // an exact allow-list: the matches outside it are dropped before they are scored and before the limit picks the best
        hits = FullTextSearch.search(typeIndexes, queryText, limit, WorkGuard.forCommandDeadline(null), null,
            RIDFilter.resolve(List.of(), scope.rids(), context), null);
      }
    } catch (final FullTextQueryParseException e) {
      throw invalidExpression("full-text leg", e);
    }
    final List<Map.Entry<RID, Float>> ranked = new ArrayList<>(hits.entrySet());
    // Score descending, tie-broken by RID so tied hits rank deterministically rather than by hash order.
    ranked.sort(Map.Entry.<RID, Float>comparingByValue().reversed().thenComparing(Map.Entry::getKey));

    // Cut to the leg's window, as the vector leg is: off the top-k path (a prohibited term, a phrase, a prefix, ...) and over a
    // logical index of several types, the search answers the union of each bucket's or each type's best 'limit', so without the
    // cut the fused answer and the expansion seeds changed with the bucket count and with how the query was written (#14926)
    final int size = Math.min(ranked.size(), limit);
    final List<LegRow> rows = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      final Map.Entry<RID, Float> hit = ranked.get(i);
      rows.add(new LegRow(hit.getKey(), hit.getValue().doubleValue()));
    }

    legs.put(LEG_FULLTEXT, new JSONObject()
        .put("indexName", typeIndexes.size() == 1 ? typeIndex.getName() : indexName)
        .put("similarity", FullTextSearch.getSimilarity(typeIndex))
        .put("count", rows.size()));
    return new FullTextLeg(rows, typeIndex.getTypeName());
  }

  /**
   * Reads a leg's weight. {@link #validateWeights} has already rejected an unknown key or an invalid
   * value by the time this runs, so this is a plain lookup.
   */
  private static float weightOf(final JSONObject args, final String legName, final float fallback) {
    final JSONObject weights = args.getJSONObject("weights", null);
    if (weights == null)
      return fallback;
    return (float) weights.getDouble(legName, fallback);
  }

  /**
   * Hands the materialized legs to the engine's fusion function and shapes its output. Fusion scoring
   * lives entirely in {@code vector.fuse}; nothing here re-derives a rank contribution.
   */
  private static JSONArray fuse(final Database database, final List<Leg> legList, final String strategy, final int k,
      final JsonSerializer serializer, final Map<RID, ExpansionInfo> expansion, final JsonEncodingBudget budget) {
    final Map<String, Object> parameters = new LinkedHashMap<>();
    final StringBuilder sql = new StringBuilder("SELECT expand(`vector.fuse`(");
    final List<Float> weights = new ArrayList<>(legList.size());

    for (int i = 0; i < legList.size(); i++) {
      final Leg leg = legList.get(i);
      final List<Map<String, Object>> rows = new ArrayList<>(leg.rows().size());
      for (final LegRow row : leg.rows()) {
        final Map<String, Object> entry = new LinkedHashMap<>(2);
        // The RID must go in as a RID: the fusion function reads @rid as a RID or a record reference
        // and silently drops any row whose @rid is a string.
        entry.put("@rid", row.rid());
        if (row.score() != null)
          entry.put(leg.scoreKey(), row.score());
        rows.add(entry);
      }
      final String name = "l" + i;
      parameters.put(name, rows);
      weights.add(leg.weight());
      if (i > 0)
        sql.append(", ");
      sql.append(':').append(name);
    }

    final Map<String, Object> options = new LinkedHashMap<>();
    options.put("fusion", strategy);
    options.put("weights", weights);
    options.put("limit", k);
    parameters.put("opts", options);
    sql.append(", :opts))");

    final Map<RID, Set<String>> sources = new HashMap<>();
    for (final Leg leg : legList)
      for (final LegRow row : leg.rows())
        sources.computeIfAbsent(row.rid(), r -> new LinkedHashSet<>()).add(leg.name());

    final QueryEngine.AnalyzedQuery analyzed;
    try {
      analyzed = database.getQueryEngine("sql").analyze(sql.toString());
    } catch (final RuntimeException e) {
      throw invalidExpression("fusion", e);
    }
    if (!analyzed.isIdempotent())
      throw new SecurityException("Generated hybrid fusion is not read-only");

    final JSONArray results = new JSONArray();
    try {
      final ResultSet analyzedResultSet = analyzed.execute(parameters);
      try (final ResultSet resultSet = analyzedResultSet != null
          ? analyzedResultSet
          : database.query("sql", sql.toString(), parameters)) {
        while (resultSet.hasNext() && results.length() < k) {
          final Result row = resultSet.next();
          final RID rid = VectorLeg.toRID(row.getProperty("@rid"));
          if (rid == null)
            continue;
          if (!(row.getProperty("score") instanceof final Number score))
            continue;
          final Object record = row.getProperty("record");
          final Document document = record instanceof final Document candidate ? candidate : lookup(database, rid);
          if (document == null)
            continue;

          final JSONArray sourceNames = new JSONArray();
          for (final String name : sources.getOrDefault(rid, Set.of()))
            sourceNames.put(name);

          final JSONObject result = new JSONObject()
              .put("rid", rid.toString())
              .put("fusedScore", score)
              .put("sources", sourceNames)
              .put("properties", serializer.serializeDocument(document, budget));

          final ExpansionInfo info = expansion.get(rid);
          if (info != null) {
            result.put("depth", info.depth());
            final JSONArray path = new JSONArray();
            for (final RID step : info.path())
              path.put(step.toString());
            result.put("path", path);
          }
          results.put(result);
        }
      }
    } catch (final SecurityException | HeapLimitExceededException | QueryHeapBudgetExceededException | TimeoutException
                   | QueryTerminatedException e) {
      // a search that does not fit, or was stopped, is not a wrong argument
      throw e;
    } catch (final RuntimeException e) {
      throw invalidExpression("fusion", e);
    }
    return results;
  }

  private static String strategyOf(final JSONObject args) {
    final String raw = args.getString("fusionStrategy", STRATEGY_RRF);
    final String strategy = raw.toUpperCase(Locale.ROOT);
    if (!FUSION_STRATEGIES.contains(strategy))
      throw new IllegalArgumentException(
          "Unknown fusionStrategy '" + raw + "'. Allowed: " + String.join(", ", FUSION_STRATEGIES));
    return strategy;
  }

  private static Document lookup(final Database database, final RID rid) {
    try {
      return database.lookupByRID(rid, true) instanceof final Document document ? document : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private static IllegalArgumentException invalidExpression(final String stage, final RuntimeException cause) {
    final String detail = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
    return new IllegalArgumentException("Invalid hybrid search " + stage + ": " + detail, cause);
  }
}
