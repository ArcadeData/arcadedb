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
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The records a hybrid search may rank: the vertices a bounded walk from a starting vertex reaches, intersected with what the
 * caller may read.
 * <p>
 * A search that takes the global top results and filters them afterwards can return nothing for an account whose own records are
 * not among them, and returns another account's records whenever the filter is forgotten. The scope turns that around: membership
 * is decided first, exactly, and every leg of the search ranks only inside it ({@link HybridSearch}). Membership is exact; the
 * ranking of a large scope by an approximate index is not, and nothing here makes it so.
 * <pre>
 * "scope": {
 *   "from": { "type": "Account", "key": { "name": "Northstar" } },        // or { "rid": "#12:0" }
 *   "path": [ { "edgeType": "HAS_POLICY", "direction": "out" },
 *             { "edgeType": "HAS_CHUNK",  "direction": "out" } ],
 *   "maxRecords": 5000                                                      // optional, never above {@link #MAX_RECORDS}
 * }
 * </pre>
 * The scope is the set of vertices at the end of {@code path}. It is bounded three ways, and a walk that exceeds a bound is
 * refused rather than cut short, because a silently narrowed scope would read as a complete one: {@link #MAX_STEPS} steps,
 * {@code maxRecords} vertices in any step, and {@link #MAX_EDGE_VISITS} edges walked.
 * <p>
 * A start record that does not exist, or is of a type the caller may not read, gives an empty scope, which the search answers with no
 * hits: the two are not told apart, so the scope cannot be used to probe for a record the caller may not see. A start named by type
 * and key is the same for a key that matches nothing, while a type that does not exist or may not be read is refused as one that does not
 * exist, as every other search refuses it.
 */
public final class SearchScope {
  public static final int MAX_RECORDS     = 10_000;
  public static final int MAX_STEPS       = 3;
  public static final int MAX_EDGE_VISITS = 200_000;

  private static final String OBJECT_SHAPE = "'scope' must be an object with 'from' and 'path'";

  /** One hop of {@code scope.path}. */
  private record Step(String edgeType, Vertex.DIRECTION direction) {
  }

  /** {@code scope.from}: a record id, or a type and the key of an index on it. Exactly one of the two. */
  private record Start(String rid, String type, String[] keyNames, Object[] keyValues) {
  }

  private record Plan(Start start, List<Step> steps, int maxRecords) {
  }

  private SearchScope() {
  }

  /** Whether the request carries a scope. */
  public static boolean isRequested(final JSONObject args) {
    return args.opt("scope") != null;
  }

  /**
   * Checks the shape of {@code scope}, which needs no schema: an argument fault is reported before the database resolves and
   * before any leg runs.
   *
   * @throws IllegalArgumentException when {@code scope} is malformed or outside a bound
   */
  public static void validateArguments(final JSONObject args) {
    final Object raw = args.opt("scope");
    if (raw != null)
      parse(raw);
  }

  /**
   * Walks the scope. {@code typeNames} are the types the search's indexes are declared on: the scope is the vertices of those
   * types at the end of the path, so a leg never sees a candidate its index does not hold.
   *
   * @return the vertices in scope, possibly none
   *
   * @throws IllegalArgumentException when the walk reaches more than its bounds, or the start key has no index
   * @throws SchemaException          when a type or an edge type of the scope does not exist or may not be read
   */
  public static Set<RID> resolve(final Database database, final JSONObject args, final Set<String> typeNames) {
    final Plan plan = parse(args.opt("scope"));
    final Readable readable = new Readable(database);

    Set<RID> frontier = start(database, plan, readable);
    final int[] visits = { 0 };
    for (final Step step : plan.steps()) {
      requireReadableEdgeType(database, step.edgeType());
      final Set<RID> next = new HashSet<>();
      for (final RID rid : frontier) {
        final Vertex vertex = vertexOf(database, rid);
        if (vertex == null)
          continue;
        for (final RID neighbor : vertex.getConnectedVertexRIDs(step.direction(), step.edgeType())) {
          if (++visits[0] > MAX_EDGE_VISITS)
            throw new IllegalArgumentException("The scope walks more than " + MAX_EDGE_VISITS
                + " edges. Narrow 'scope.path' or start from a more specific record.");
          if (readable.test(neighbor) && next.add(neighbor) && next.size() > plan.maxRecords())
            throw tooLarge(plan.maxRecords());
        }
      }
      frontier = next;
      if (frontier.isEmpty())
        break;
    }

    final Set<RID> inScope = new HashSet<>(frontier.size());
    for (final RID rid : frontier)
      if (typeNames.contains(database.getSchema().getTypeNameByBucketId(rid.getBucketId())))
        inScope.add(rid);
    return inScope;
  }

  private static Set<RID> start(final Database database, final Plan plan, final Readable readable) {
    final Start start = plan.start();
    final Set<RID> found = new HashSet<>();
    if (start.rid() != null) {
      final RID rid = database.newRID(start.rid());
      if (readable.test(rid) && vertexOf(database, rid) != null)
        found.add(rid);
      return found;
    }

    if (!(database.getSchema().getTypeOrNull(start.type()) instanceof final VertexType type) || !SecurityHelper.isReadable(database, type))
      throw new SchemaException("Vertex type '" + start.type() + "' does not exist");
    final IndexCursor cursor;
    try {
      cursor = database.lookupByKey(start.type(), start.keyNames(), start.keyValues());
    } catch (final IllegalArgumentException e) {
      // no cause: the engine's own text names the lookup, and this refusal is the caller's to read
      throw new IllegalArgumentException("'scope.from.key' needs an index on " + start.type() + "(" + String.join(", ", start.keyNames())
          + "). Create one, or start from 'scope.from.rid'.");
    }
    while (cursor.hasNext()) {
      final RID rid = cursor.next().getIdentity();
      if (readable.test(rid) && found.add(rid) && found.size() > plan.maxRecords())
        throw tooLarge(plan.maxRecords());
    }
    return found;
  }

  private static Vertex vertexOf(final Database database, final RID rid) {
    try {
      final Record record = database.lookupByRID(rid, true);
      return record instanceof final Vertex vertex ? vertex : null;
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private static void requireReadableEdgeType(final Database database, final String name) {
    // a type the caller may not read is answered as one that does not exist, as the expansion leg answers it (issue #11197)
    if (!(database.getSchema().getTypeOrNull(name) instanceof final EdgeType edgeType) || !SecurityHelper.isReadable(database, edgeType))
      throw new SchemaException("Edge type '" + name + "' does not exist");
  }

  private static IllegalArgumentException tooLarge(final int maxRecords) {
    return new IllegalArgumentException("The scope reaches more than " + maxRecords + " records ('scope.maxRecords'; the most it "
        + "accepts is " + MAX_RECORDS + "). Narrow 'scope.path' or start from a more specific record: a scope is never cut short.");
  }

  /** Whether the caller may read a record's type, asked once per bucket. */
  private static final class Readable {
    private final Database               database;
    private final Map<Integer, Boolean> byBucket = new HashMap<>();

    private Readable(final Database database) {
      this.database = database;
    }

    boolean test(final RID rid) {
      return byBucket.computeIfAbsent(rid.getBucketId(), bucket -> {
        final DocumentType type = database.getSchema().getTypeByBucketId(bucket);
        return type != null && SecurityHelper.isReadable(database, type);
      });
    }
  }

  // ---- parsing: every read of the request is type-checked, so a member of another JSON shape is an argument fault ----

  private static Plan parse(final Object raw) {
    if (!(raw instanceof final JSONObject scope))
      throw new IllegalArgumentException(OBJECT_SHAPE);

    final Start start = parseStart(scope.opt("from"));

    final Object rawPath = scope.opt("path");
    if (!(rawPath instanceof final JSONArray path) || path.length() == 0)
      throw new IllegalArgumentException("'scope.path' must be a non-empty array of {edgeType, direction} steps");
    if (path.length() > MAX_STEPS)
      throw new IllegalArgumentException("'scope.path' has " + path.length() + " steps, and at most " + MAX_STEPS + " are walked");
    final List<Step> steps = new ArrayList<>(path.length());
    for (int i = 0; i < path.length(); i++)
      steps.add(parseStep(path.get(i), i));

    final Object rawMax = scope.opt("maxRecords");
    int maxRecords = MAX_RECORDS;
    if (rawMax != null) {
      if (!(rawMax instanceof final Number number) || number.doubleValue() != Math.rint(number.doubleValue())
          || number.doubleValue() < 1 || number.doubleValue() > MAX_RECORDS)
        throw new IllegalArgumentException("'scope.maxRecords' must be an integer between 1 and " + MAX_RECORDS);
      maxRecords = number.intValue();
    }
    return new Plan(start, steps, maxRecords);
  }

  private static Start parseStart(final Object raw) {
    if (!(raw instanceof final JSONObject from))
      throw new IllegalArgumentException("'scope.from' must be an object: {rid} or {type, key}");

    final Object rid = from.opt("rid");
    final boolean byKey = from.opt("type") != null || from.opt("key") != null;
    if (rid != null == byKey)
      throw new IllegalArgumentException("'scope.from' must give either 'rid', or 'type' with 'key', and not both");

    if (rid != null) {
      if (!(rid instanceof final String text) || !RID.is(text))
        throw new IllegalArgumentException("'scope.from.rid' must be a record id such as #12:0");
      return new Start(text, null, null, null);
    }

    if (!(from.opt("type") instanceof final String type) || type.isBlank())
      throw new IllegalArgumentException("'scope.from.type' must be a non-blank type name");
    if (!(from.opt("key") instanceof final JSONObject key) || key.length() == 0)
      throw new IllegalArgumentException("'scope.from.key' must be an object of property:value pairs, with at least one");
    final String[] names = new String[key.length()];
    final Object[] values = new Object[key.length()];
    int i = 0;
    for (final String name : key.keySet().stream().sorted().toList()) {
      final Object value = key.opt(name);
      if (name.isBlank() || !(value instanceof String || value instanceof Number || value instanceof Boolean))
        throw new IllegalArgumentException("'scope.from.key' must map each property name to a string, number or boolean");
      names[i] = name;
      values[i++] = value;
    }
    return new Start(null, type, names, values);
  }

  private static Step parseStep(final Object raw, final int index) {
    if (!(raw instanceof final JSONObject step))
      throw new IllegalArgumentException("'scope.path[" + index + "]' must be an object with 'edgeType' and optional 'direction'");
    if (!(step.opt("edgeType") instanceof final String edgeType) || edgeType.isBlank())
      throw new IllegalArgumentException("'scope.path[" + index + "].edgeType' must be a non-blank edge type name");

    final Object rawDirection = step.opt("direction");
    if (rawDirection != null && !(rawDirection instanceof String))
      throw new IllegalArgumentException("'scope.path[" + index + "].direction' must be one of " + String.join(", ",
          HybridSearch.EXPAND_DIRECTIONS));
    final String direction = rawDirection == null ? HybridSearch.DIRECTION_OUT : ((String) rawDirection).toLowerCase(Locale.ROOT);
    if (!HybridSearch.EXPAND_DIRECTIONS.contains(direction))
      throw new IllegalArgumentException("'scope.path[" + index + "].direction' must be one of " + String.join(", ",
          HybridSearch.EXPAND_DIRECTIONS) + ", got '" + rawDirection + "'");
    return new Step(edgeType, Vertex.DIRECTION.valueOf(direction.toUpperCase(Locale.ROOT)));
  }
}
