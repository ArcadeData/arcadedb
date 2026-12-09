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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Procedure: merge.node(labels, matchProps, createProps = {}, onMatchProps = {})
 * <p>
 * Merges a node with the specified labels. If a node with the given labels
 * and matching properties exists, it returns the existing node - applying
 * {@code onMatchProps} to it. Otherwise, it creates a new node with both
 * matchProps and createProps.
 * </p>
 * <p>
 * Both {@code createProps} and {@code onMatchProps} are optional and default to an empty map, matching APOC's
 * {@code apoc.merge.node(labels :: LIST<STRING>, identProps :: MAP, onCreateProps = {} :: MAP, onMatchProps = {} ::
 * MAP)} - a call that omits either is the shape APOC's own documentation example uses (issue #8102).
 * </p>
 * <p>
 * Example:
 * <pre>
 * CALL merge.node(['Person'], {name: 'John'}, {age: 30}) YIELD node
 * RETURN node
 *
 * CALL merge.node(['Person'], {name: 'John'}) YIELD node
 * RETURN node
 * </pre>
 * </p>
 * <p>
 * {@code onMatchProps} mirrors APOC's {@code apoc.merge.node(labels, identProps, onCreateProps, onMatchProps)}:
 * a fourth, optional map applied to the node only when it already existed, exactly as {@code createProps} is
 * applied only when the node is newly created (issue #8117).
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class MergeNode implements CypherProcedure {
  public static final String NAME = "merge.node";

  @Override
  public String getName() {
    return NAME;
  }

  /**
   * Two, not three: APOC declares {@code onCreateProps} with a default, so a call that omits it is a call this
   * procedure has to accept (issue #8102), exactly as {@code refactor.mergeNodes} had to for its own trailing
   * {@code config} (issue #7427). {@link #optionalMapArg} supplies the absent map in its place.
   */
  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Merges a node with specified labels. Creates the node if it doesn't exist.";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("node");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    // Extract arguments
    final List<String> labels = extractLabels(args[0]);
    final Map<String, Object> rawMatchProps = extractMap(args[1], "matchProps");
    final Map<String, Object> matchProps = MergeProperties.identifying(rawMatchProps, getName(), "node");
    final Map<String, Object> rawCreateProps = optionalMapArg(args, 2, "createProps");
    final Map<String, Object> rawOnMatchProps = optionalMapArg(args, 3, "onMatchProps");

    if (labels.isEmpty()) {
      throw new IllegalArgumentException(getName() + "(): at least one label is required");
    }

    final Database database = context.getDatabase();

    // Get or create the composite type name
    final String typeName = Labels.getCompositeTypeName(labels);

    // Ensure vertex type exists (also creates base types if needed)
    Labels.ensureCompositeType(database.getSchema(), labels);

    // Try to find existing node matching the criteria
    final Vertex existingNode = findMatchingNode(database, typeName, labels, matchProps, rawMatchProps);

    if (existingNode != null) {
      // Each map is brought to stored values on the branch that uses it only, as ON CREATE SET and ON MATCH SET are
      final Map<String, Object> onMatchProps = MergeProperties.toMatch(rawOnMatchProps);
      // Apply onMatchProps to the existing node, mirroring how createProps is applied on the create branch
      if (onMatchProps != null && !onMatchProps.isEmpty()) {
        final MutableVertex mutableNode = existingNode.modify();
        // onMatchProps are constants, not computed from the node read above: nothing for the stale-read refusal (#8610)
        mutableNode.clearBasedOnStaleRead();
        for (final Map.Entry<String, Object> entry : onMatchProps.entrySet()) {
          // SET n += {k: null} removes the property
          if (entry.getValue() == null)
            mutableNode.remove(entry.getKey());
          else
            mutableNode.set(entry.getKey(), entry.getValue());
        }
        mutableNode.save();
        return createResultStream(mutableNode);
      }
      // Return existing node
      return createResultStream(existingNode);
    }

    // Create new node with both matchProps and createProps
    final Map<String, Object> createProps = MergeProperties.toCreate(rawCreateProps);
    final MutableVertex newNode = database.newVertex(typeName);

    // Apply matchProps
    if (matchProps != null) {
      for (final Map.Entry<String, Object> entry : matchProps.entrySet()) {
        newNode.set(entry.getKey(), entry.getValue());
      }
    }

    // Apply createProps
    if (createProps != null) {
      for (final Map.Entry<String, Object> entry : createProps.entrySet()) {
        newNode.set(entry.getKey(), entry.getValue());
      }
    }

    newNode.save();

    return createResultStream(newNode);
  }

  /**
   * Finds an existing vertex that carries every label and matches all the specified properties, the way the MERGE clause
   * finds one.
   * <p>
   * A node carrying more labels than asked is a match too: {@code (:X:Y:Z)} for {@code ['X','Y']}. Its type {@code X~Y~Z}
   * has the supertypes {@code X}, {@code Y} and {@code Z}, not {@code X~Y}, so a lookup in the composite type of the
   * requested labels alone missed it and a duplicate was created (issue #14798). The lookup therefore runs in every type
   * that carries all the labels ({@link Labels#matchingVertexTypes}, the set MATCH and MERGE scan), and not in the first
   * label polymorphically: that would read every {@code X} node to find the few that are also {@code Y}, reach types the
   * call does not name, and use only the indexes of whichever label was written first. Each query is polymorphic, so only
   * the types with no ancestor in the set are queried and no record is read twice. The composite type of the requested
   * labels goes first: a node with exactly those labels is found by the one query the lookup always ran.
   * <p>
   * The type name and every match-property key are caller-supplied - {@code merge.node(labels, matchProps, ...)}
   * takes them straight from the procedure arguments - so both are emitted through {@link Identifier#quote}
   * rather than spliced between raw back-ticks. Inside a back-tick quoted identifier a backslash escapes the
   * character after it, so a raw splice of {@code a\b} named the property {@code ab} (a lookup that matches
   * nothing, hence a duplicate node) and a raw splice of {@code a\} swallowed the closing back-tick and ran the
   * rest of the statement into the identifier. Same defect and same helper as the Postgres COPY path in #7858
   * (issue #8072).
   */
  private Vertex findMatchingNode(final Database database, final String typeName,
                                  final List<String> labels, final Map<String, Object> matchProps,
                                  final Map<String, Object> rawMatchProps) {
    // Build the condition of the query to find the matching node, the same for every type it runs in
    final StringBuilder where = new StringBuilder();
    final Object[] queryParams;

    if (matchProps != null && !matchProps.isEmpty()) {
      queryParams = new Object[matchProps.size()];
      int i = 0;
      for (final Map.Entry<String, Object> entry : matchProps.entrySet()) {
        where.append(i == 0 ? " WHERE " : " AND ");
        where.append(Identifier.quote(entry.getKey())).append(" = ?");
        queryParams[i++] = entry.getValue();
      }
    } else
      queryParams = new Object[0];

    // A single label names one type, and its polymorphic query reaches every node that carries it
    if (labels.size() == 1)
      return findMatchingNodeInType(database, typeName, where, queryParams, rawMatchProps);

    final List<DocumentType> types = Labels.matchingVertexTypes(database.getSchema(), labels, false);

    boolean compositeTypeIsQueried = false;
    for (int i = 0; i < types.size(); i++) {
      final DocumentType type = types.get(i);
      if (typeName.equals(type.getName())) {
        compositeTypeIsQueried = hasNoAncestorIn(type, types);
        break;
      }
    }

    if (compositeTypeIsQueried) {
      final Vertex found = findMatchingNodeInType(database, typeName, where, queryParams, rawMatchProps);
      if (found != null)
        return found;
    }

    for (int i = 0; i < types.size(); i++) {
      final DocumentType type = types.get(i);
      if (typeName.equals(type.getName()) || !hasNoAncestorIn(type, types))
        continue;
      final Vertex found = findMatchingNodeInType(database, type.getName(), where, queryParams, rawMatchProps);
      if (found != null)
        return found;
    }

    return null;
  }

  /**
   * Whether no other type of {@code types} is an ancestor of {@code type}: a polymorphic query of that ancestor already
   * returns the records of {@code type}.
   */
  private static boolean hasNoAncestorIn(final DocumentType type, final List<DocumentType> types) {
    for (int i = 0; i < types.size(); i++) {
      final DocumentType other = types.get(i);
      if (other != type && type.instanceOf(other.getName()))
        return false;
    }
    return true;
  }

  private static Vertex findMatchingNodeInType(final Database database, final String typeName, final CharSequence where,
      final Object[] queryParams, final Map<String, Object> rawMatchProps) {
    final String query = "SELECT FROM " + Identifier.quote(typeName) + where;

    // No LIMIT: the SQL = compares a stored number with a temporal as epoch milliseconds, so a candidate is checked the way a MATCH compares an
    // inline property (a number is not a temporal) and the first one that passes is the match. The result set is read lazily: the walk
    // stops at it, as LIMIT 1 did
    try (final ResultSet resultSet = database.query("sql", query, queryParams)) {
      while (resultSet.hasNext()) {
        final Result result = resultSet.next();
        if (result.isVertex()) {
          final Vertex candidate = result.getVertex().get();
          if (matchesIdentifyingProperties(candidate, rawMatchProps))
            return candidate;
        }
      }
    }

    return null;
  }

  private static boolean matchesIdentifyingProperties(final Vertex candidate, final Map<String, Object> rawMatchProps) {
    if (rawMatchProps == null)
      return true;
    for (final Map.Entry<String, Object> entry : rawMatchProps.entrySet())
      if (!InlineProperties.matchesProperty(candidate, entry.getKey(), entry.getValue()))
        return false;
    return true;
  }

  private Stream<Result> createResultStream(final Vertex node) {
    final ResultInternal result = new ResultInternal();
    result.setProperty("node", node);
    return Stream.of(result);
  }

  /**
   * Reads the {@code labels} argument, validating every entry as a name a vertex type can actually be created
   * under.
   * <p>
   * The entries are caller-supplied, and the procedure turns them into a type name, so they get the same check the
   * other openCypher write paths apply - {@code toString()}-ing whatever arrived used to make a number a label and,
   * worse, let a label carrying {@link Labels#LABEL_SEPARATOR} through: the separator is how a composite type name
   * encodes the boundary between its labels, so {@code ['A~B', 'C']} and {@code ['A', 'B~C']} both named the type
   * {@code A~B~C} and the second call merged onto the node the first one had created (issue #8100).
   * <p>
   * The refusal is a {@link CommandSemanticException} rather than this class's usual
   * {@link IllegalArgumentException} so it keeps its identity through {@code CallStep}, which turns any other
   * exception into a {@code null} row under {@code OPTIONAL CALL} - a malformed argument is a malformed argument
   * inside {@code OPTIONAL CALL} too.
   */
  private List<String> extractLabels(final Object arg) {
    switch (arg) {
      case null -> {
        return List.of();
      }
      case List<?> list -> {
        final List<String> result = new ArrayList<>();
        for (final Object item : list) {
          if (item != null) {
            result.add(requireUsableLabel(item));
          }
        }
        return result;
      }
      case String s -> {
        return List.of(requireUsableLabel(s));
      }
      default -> {
      }
    }

    throw new IllegalArgumentException(
        getName() + "(): labels must be a list or string, got " + arg.getClass().getSimpleName());
  }

  private String requireUsableLabel(final Object item) {
    if (!(item instanceof String label))
      throw new CommandSemanticException(getName() + "(): every label must be a string, but got "
          + item.getClass().getSimpleName() + " (" + item + ")");
    return Labels.requireUsableLabelName(label, "a label passed to " + getName() + "()");
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> extractMap(final Object arg, final String paramName) {
    if (arg == null)
      return null;

    if (!(arg instanceof Map)) {
      throw new IllegalArgumentException(
          getName() + "(): " + paramName + " must be a map, got " + arg.getClass().getSimpleName());
    }
    return (Map<String, Object>) arg;
  }
}
