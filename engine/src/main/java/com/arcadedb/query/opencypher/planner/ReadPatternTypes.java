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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityHelper;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The types the patterns a statement reads name, and the one place that asks whether its user may read them.
 * <p>
 * The user must be granted the read of every type named, the types under it included, whatever the plan reads: the answer does not
 * depend on the path that runs the statement, on the node the pattern starts from, or on the plan coming from the plan cache, which
 * every user of the database shares. The patterns are those {@link CypherExpressionWalker} reaches: {@code MATCH} and
 * {@code OPTIONAL MATCH}, pattern predicates and comprehensions, and the bodies of {@code CALL}, {@code EXISTS}, {@code COUNT} and
 * {@code COLLECT} and of each {@code UNION} branch.
 * <p>
 * The pattern of a {@code CREATE} is written and not read. The one of a {@code MERGE} is looked up by its step, which asks for what
 * it reads. A dynamic label is known per row only, and is asked for by the step that resolves it. A label check written as an
 * expression ({@code WHERE NOT n:A}, {@code RETURN n:A}) is no pattern. Neither is there one in what the parser drops because its
 * value is known, as in {@code WHERE true OR EXISTS { ... }}: nothing of it runs.
 */
public final class ReadPatternTypes {
  private static final String[] NONE = new String[0];

  private ReadPatternTypes() {
    // utility class
  }

  /** The names written in the patterns {@code statement} reads, each once. They need not exist in the schema. */
  public static String[] of(final CypherStatement statement) {
    final Collector collector = new Collector();
    CypherExpressionWalker.walk(statement, collector);
    return collector.names.isEmpty() ? NONE : collector.names.toArray(NONE);
  }

  /**
   * @throws SecurityException when the user bound to the database's context may not read one of the types
   */
  public static void checkReadable(final DatabaseInternal database, final String[] typeNames) {
    if (typeNames.length == 0 || SecurityHelper.currentUser(database) == null)
      return;
    final Schema schema = database.getSchema();
    for (final String typeName : typeNames)
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(typeName));
    DatabaseLinks.checkReadableElsewhere(database, typeNames);
  }

  private static final class Collector implements CypherExpressionWalker.Visitor {
    private final Set<String>      names   = new LinkedHashSet<>();
    // The patterns of CREATE and MERGE: what an expression inside one of them reads is a pattern of its own
    private final Set<PathPattern> written = Collections.newSetFromMap(new IdentityHashMap<>());

    @Override
    public void visit(final Expression expression) {
      // only the patterns name types to read
    }

    /** What a pattern names and its label list does not carry: {@code (n:(A&B)|C)}, {@code (n:!A)}, {@code (n:A|$(expr))}. */
    @Override
    public void visitPredicate(final BooleanExpression predicate) {
      if (predicate instanceof LabelCheckExpression labelCheck && labelCheck.isOfPattern())
        labelCheck.collectNames(names);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.CREATE) {
        final CreateClause create = entry.getTypedClause();
        if (create.getPathPatterns() != null)
          written.addAll(create.getPathPatterns());
      } else if (entry.getType() == ClauseEntry.ClauseType.MERGE)
        written.add(((MergeClause) entry.getTypedClause()).getPathPattern());
      return this;
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      if (written.contains(pattern))
        return;
      final List<NodePattern> nodes = pattern.getNodes();
      if (nodes != null)
        for (final NodePattern node : nodes)
          if (node != null && node.getLabels() != null)
            names.addAll(node.getLabels());
      final List<RelationshipPattern> relationships = pattern.getRelationships();
      if (relationships != null)
        for (final RelationshipPattern relationship : relationships)
          if (relationship != null && relationship.getTypes() != null)
            names.addAll(relationship.getTypes());
    }
  }
}
