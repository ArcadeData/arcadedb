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
package com.arcadedb.query.opencypher.procedures.schema;

import com.arcadedb.database.Database;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: schema.assert(indexes, constraints[, dropExisting]) - APOC's {@code apoc.schema.assert}, which langchain-neo4j's
 * integration tests call as {@code CALL apoc.schema.assert({}, {})} to remove the schema before they import data.
 * <p>
 * {@code indexes} and {@code constraints} are maps of a label to a list of property names, a composite one given as a list of names
 * ({@code {Person: ['name', ['first', 'last']]}}); {@code null} is an empty map. The schema is made to match them: an index or a
 * UNIQUE constraint that is wanted and there is KEPT, one that is wanted and not there is CREATED, and, unless {@code dropExisting}
 * is false (the default is true), every RANGE, TEXT, FULLTEXT and POINT index and every UNIQUE constraint that is not wanted is
 * DROPPED. VECTOR and LOOKUP indexes, the index a constraint owns and the constraints of any other kind (existence, type, key) are
 * left alone, as they are by APOC on a Neo4j community server, which has none of those constraints. With {@code dropExisting} false
 * what exists and is not wanted is KEPT and listed as such.
 * <p>
 * One row per object: {@code label} (the node label or the relationship type), {@code key} (the property, null for a composite one),
 * {@code keys} (the list of properties), {@code unique} and {@code action} ({@code CREATED}, {@code KEPT} or {@code DROPPED}).
 * <p>
 * Example Cypher usage:
 * <pre>
 * CALL apoc.schema.assert({Person: ['name']}, {Person: ['id']}) YIELD label, key, unique, action
 * </pre>
 */
public class SchemaAssert implements CypherProcedure {
  public static final String NAME = "schema.assert";

  /** An index or a constraint, as the SHOW commands list it. */
  private record Existing(String name, String label, List<String> keys, boolean unique, boolean constraint) {
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Makes the indexes and the UNIQUE constraints match the two maps of label to property names, and drops the others unless dropExisting is false";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("label", "key", "keys", "unique", "action");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  /** Creates and drops indexes and constraints, as their DDL statements do. */
  @Override
  public boolean isSchemaProcedure() {
    return true;
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    final Database database = context.getDatabase();
    final Map<String, List<List<String>>> wantedIndexes = wanted(args[0], "indexes");
    final Map<String, List<List<String>>> wantedConstraints = wanted(args[1], "constraints");
    final Object dropArgument = argOrDefault(args, 2, null);
    if (dropArgument != null && !(dropArgument instanceof Boolean))
      throw new IllegalArgumentException(getName() + "(): dropExisting must be a boolean, got " + dropArgument.getClass().getSimpleName());
    final boolean dropExisting = !Boolean.FALSE.equals(dropArgument);

    final List<Existing> existing = existing(database);
    final List<Result> rows = new ArrayList<>();

    for (final Existing found : existing) {
      final boolean wanted = contains(found.constraint() ? wantedConstraints : wantedIndexes, found);
      if (wanted)
        continue;
      if (dropExisting) {
        database.command("opencypher", (found.constraint() ? "DROP CONSTRAINT " : "DROP INDEX ") + quote(found.name())).close();
        rows.add(row(found.label(), found.keys(), found.unique(), "DROPPED"));
      } else
        rows.add(row(found.label(), found.keys(), found.unique(), "KEPT"));
    }

    for (final Map.Entry<String, List<List<String>>> label : wantedConstraints.entrySet())
      for (final List<String> keys : label.getValue()) {
        if (existing.stream().anyMatch(e -> e.constraint() && e.label().equals(label.getKey()) && e.keys().equals(keys)))
          rows.add(row(label.getKey(), keys, true, "KEPT"));
        else {
          database.command("opencypher", "CREATE CONSTRAINT IF NOT EXISTS FOR (n:" + quote(label.getKey()) + ") REQUIRE " + properties(keys)
              + " IS UNIQUE").close();
          rows.add(row(label.getKey(), keys, true, "CREATED"));
        }
      }

    for (final Map.Entry<String, List<List<String>>> label : wantedIndexes.entrySet())
      for (final List<String> keys : label.getValue()) {
        if (existing.stream().anyMatch(e -> !e.constraint() && e.label().equals(label.getKey()) && e.keys().equals(keys)))
          rows.add(row(label.getKey(), keys, false, "KEPT"));
        else {
          database.command("opencypher", "CREATE INDEX IF NOT EXISTS FOR (n:" + quote(label.getKey()) + ") ON (" + propertyList(keys) + ")")
              .close();
          rows.add(row(label.getKey(), keys, false, "CREATED"));
        }
      }
    return rows.stream();
  }

  /** The UNIQUE constraints and the indexes {@code dropExisting} may drop, with the label (or relationship type) and properties of each. */
  private static List<Existing> existing(final Database database) {
    final List<Existing> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "SHOW INDEXES YIELD name, type, labelsOrTypes, properties, owningConstraint RETURN name, type, labelsOrTypes, properties, owningConstraint")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final String type = r.getProperty("type");
        if (!List.of("RANGE", "TEXT", "FULLTEXT", "POINT").contains(type) || r.getProperty("owningConstraint") != null)
          continue;
        final List<String> labels = r.getProperty("labelsOrTypes");
        if (labels == null || labels.isEmpty())
          continue;
        found.add(new Existing(r.getProperty("name"), labels.getFirst(), strings(r.getProperty("properties")), false, false));
      }
    }
    try (final ResultSet rs = database.query("opencypher",
        "SHOW CONSTRAINTS YIELD name, type, labelsOrTypes, properties RETURN name, type, labelsOrTypes, properties")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final List<String> labels = r.getProperty("labelsOrTypes");
        if (!"UNIQUENESS".equals(r.getProperty("type")) || labels == null || labels.isEmpty())
          continue;
        found.add(new Existing(r.getProperty("name"), labels.getFirst(), strings(r.getProperty("properties")), true, true));
      }
    }
    return found;
  }

  private static boolean contains(final Map<String, List<List<String>>> wanted, final Existing existing) {
    final List<List<String>> keys = wanted.get(existing.label());
    return keys != null && keys.contains(existing.keys());
  }

  /** A map of label to property names, a composite one a list of names; {@code null} and the empty map want nothing. */
  private Map<String, List<List<String>>> wanted(final Object argument, final String name) {
    final Map<String, List<List<String>>> wanted = new LinkedHashMap<>();
    if (argument == null)
      return wanted;
    if (!(argument instanceof Map<?, ?> map))
      throw new IllegalArgumentException(getName() + "(): " + name + " must be a map of label to a list of property names, got "
          + argument.getClass().getSimpleName());
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      if (!(entry.getValue() instanceof List<?> list))
        throw new IllegalArgumentException(getName() + "(): " + name + "['" + entry.getKey() + "'] must be a list of property names, got "
            + (entry.getValue() == null ? "null" : entry.getValue().getClass().getSimpleName()));
      final List<List<String>> keys = new ArrayList<>(list.size());
      for (final Object item : list) {
        if (item instanceof String key)
          keys.add(List.of(key));
        else if (item instanceof List<?> composite && !composite.isEmpty() && composite.stream().allMatch(String.class::isInstance))
          keys.add(strings(composite));
        else
          throw new IllegalArgumentException(getName() + "(): " + name + "['" + entry.getKey()
              + "'] holds a property name or a list of property names, got " + item);
      }
      wanted.put(String.valueOf(entry.getKey()), keys);
    }
    return wanted;
  }

  private static ResultInternal row(final String label, final List<String> keys, final boolean unique, final String action) {
    final ResultInternal row = new ResultInternal();
    row.setProperty("label", label);
    row.setProperty("key", keys.size() == 1 ? keys.getFirst() : null);
    row.setProperty("keys", keys);
    row.setProperty("unique", unique);
    row.setProperty("action", action);
    return row;
  }

  private static List<String> strings(final Object value) {
    final List<String> strings = new ArrayList<>();
    if (value instanceof Iterable<?> iterable)
      for (final Object item : iterable)
        strings.add(String.valueOf(item));
    return strings;
  }

  private static String properties(final List<String> keys) {
    return keys.size() == 1 ? "n." + quote(keys.getFirst()) : "(" + propertyList(keys) + ")";
  }

  private static String propertyList(final List<String> keys) {
    final StringBuilder buffer = new StringBuilder();
    for (final String key : keys) {
      if (!buffer.isEmpty())
        buffer.append(", ");
      buffer.append("n.").append(quote(key));
    }
    return buffer.toString();
  }

  /** A name as a quoted Cypher identifier. */
  private static String quote(final String name) {
    return "`" + name.replace("`", "``") + "`";
  }
}
