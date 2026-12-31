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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.ast.*;
import java.util.*;

/**
 * The binding phase of the semantic validation: a variable a pattern introduces must not already be bound to something
 * else, a CREATE or a MERGE must not redeclare one, and a LET must declare names that are new.
 * <p>
 * Split out of {@link CypherSemanticValidator}, which runs the phases of the validation in order.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class VariableBindingValidator {
  private VariableBindingValidator() {
  }

  static void validateVariableBinding(final CypherStatement statement) {
    final Set<String> boundVars = new HashSet<>();
    // What a LET can see: boundVars, except that WITH * passes the incoming names through instead of dropping them
    final Set<String> visibleVars = new HashSet<>();

    final List<ClauseEntry> clausesInOrder = statement.getClausesInOrder();
    if (clausesInOrder != null && !clausesInOrder.isEmpty()) {
      for (final ClauseEntry entry : clausesInOrder) {
        switch (entry.getType()) {
          case MATCH:
            final MatchClause matchClause = entry.getTypedClause();
            if (matchClause.hasPathPatterns())
              for (final PathPattern path : matchClause.getPathPatterns())
                addBoundVarsFromPattern(path, boundVars);
            break;

          case CREATE:
            final CreateClause createClause = entry.getTypedClause();
            if (createClause != null && !createClause.isEmpty())
              for (final PathPattern path : createClause.getPathPatterns())
                checkCreateBinding(path, boundVars);
            break;
          case MERGE:
            final MergeClause mergeClause = entry.getTypedClause();
            if (mergeClause != null)
              checkMergeBinding(mergeClause.getPathPattern(), boundVars);
            break;
          case WITH:
            // WITH resets scope to only the projected aliases
            final WithClause withClause = entry.getTypedClause();
            if (withClause.isLetBinding())
              checkLetDeclaresNewVariables(withClause, visibleVars, boundVars);
            boundVars.clear();
            boolean star = false;
            for (final ReturnClause.ReturnItem item : withClause.getItems()) {
              if (item.isStar())
                star = true;
              final String alias = item.getAlias();
              if (alias != null)
                boundVars.add(alias);
              else if (item.getExpression() instanceof VariableExpression)
                boundVars.add(((VariableExpression) item.getExpression()).getVariableName());
            }
            if (!star)
              visibleVars.clear();
            visibleVars.addAll(boundVars);
            break;
          case UNWIND:
            final UnwindClause unwindClause = entry.getTypedClause();
            boundVars.add(unwindClause.getVariable());
            break;
          case LOAD_CSV:
            final LoadCSVClause loadCSVClause2 = entry.getTypedClause();
            boundVars.add(loadCSVClause2.getVariable());
            break;
          default:
            break;
        }
        visibleVars.addAll(boundVars);
      }
    } else {
      // Fallback: walk match then create
      for (final MatchClause matchClause : statement.getMatchClauses())
        if (matchClause.hasPathPatterns())
          for (final PathPattern path : matchClause.getPathPatterns())
            addBoundVarsFromPattern(path, boundVars);

      if (statement.getCreateClause() != null && !statement.getCreateClause().isEmpty())
        for (final PathPattern path : statement.getCreateClause().getPathPatterns())
          checkCreateBinding(path, boundVars);
    }
  }

  /**
   * A GQL {@code LET} declares new variables (issue #9940): naming one already in scope is refused, as Neo4j does, instead
   * of silently shadowing it the way the {@code WITH *, expr AS x} it is rewritten to would.
   */
  private static void checkLetDeclaresNewVariables(final WithClause letClause, final Set<String> visibleVars,
      final Set<String> boundVars) {
    for (final ReturnClause.ReturnItem item : letClause.getItems()) {
      final String alias = item.isStar() ? null : item.getAlias();
      if (alias != null && (visibleVars.contains(alias) || boundVars.contains(alias)))
        throw new CommandParsingException("VariableAlreadyBound: Variable '" + alias + "' already declared, LET cannot redeclare it");
    }
  }

  static void addBoundVarsFromPattern(final PathPattern path, final Set<String> boundVars) {
    if (path.hasPathVariable())
      boundVars.add(path.getPathVariable());
    for (final NodePattern node : path.getNodes())
      if (node.getVariable() != null)
        boundVars.add(node.getVariable());
    for (final RelationshipPattern rel : path.getRelationships()) {
      if (rel.getVariable() != null)
        boundVars.add(rel.getVariable());
      // Group variables of a quantified path pattern are bound by the MATCH too (issue #4531)
      if (rel instanceof QuantifiedPathPattern quantified)
        boundVars.addAll(quantified.getGroupVariables());
    }
  }

  private static void checkCreateBinding(final PathPattern path, final Set<String> boundVars) {
    checkCreateRebinding(path, boundVars);
    // After checking, add the new bindings from this CREATE
    addBoundVarsFromPattern(path, boundVars);
  }

  private static void checkMergeBinding(final PathPattern path, final Set<String> boundVars) {
    checkMergeRebinding(path, boundVars);
    // MERGE binds variables similarly to CREATE — add them
    addBoundVarsFromPattern(path, boundVars);
  }

  /**
   * Refuses a {@code CREATE} pattern that declares again a variable of {@code boundVars}, the names in scope where the clause is
   * written: a node given labels or properties, or written alone; a relationship or a path variable, which a pattern can only
   * declare. A bound node that is only an endpoint of a relationship is the way to attach to it, and stays valid. Visible to the
   * scope validator, which holds a clause to the names it tracks across {@code WITH *}, a {@code CALL { }} subquery and a
   * {@code YIELD}, which this phase's own set does not follow (issue #14161).
   */
  static void checkCreateRebinding(final PathPattern path, final Set<String> boundVars) {
    for (final NodePattern node : path.getNodes()) {
      final String var = node.getVariable();
      if (var != null && boundVars.contains(var)) {
        // It's a rebinding error if CREATE defines a new entity for an already-bound var:
        // 1. Node has labels (static or dynamic) or properties, even an explicit empty map (n {}): it redefines the entity
        // 2. Node is standalone (single node in path, no relationships) - tries to create new node
        if (redefinesNode(node) || path.isSingleNode())
          throw new CommandParsingException("VariableAlreadyBound: Variable '" + var + "' already defined, cannot " +
              "rebind in CREATE");
      }
    }
    checkRelationshipAndPathVariablesAreNew(path, boundVars, "CREATE");
  }

  /** The {@code MERGE} counterpart of {@link #checkCreateRebinding}. */
  static void checkMergeRebinding(final PathPattern path, final Set<String> boundVars) {
    // Check if MERGE rebinds node variables with new labels/properties
    for (final NodePattern node : path.getNodes()) {
      final String var = node.getVariable();
      if (var != null && boundVars.contains(var) && (redefinesNode(node) || path.isSingleNode()))
        throw new CommandParsingException(
            "VariableAlreadyBound: Variable '" + var + "' already defined, cannot rebind in MERGE");
    }
    checkRelationshipAndPathVariablesAreNew(path, boundVars, "MERGE");
  }

  /**
   * A relationship or a path variable written in a pattern that writes always declares it, there is no way to refer to a bound one
   * from there: the pattern would create (or merge) a new relationship or path under the old name (issue #14161).
   */
  private static void checkRelationshipAndPathVariablesAreNew(final PathPattern path, final Set<String> boundVars,
      final String clause) {
    if (path.hasPathVariable() && boundVars.contains(path.getPathVariable()))
      throw new CommandParsingException(
          "VariableAlreadyBound: Variable '" + path.getPathVariable() + "' already defined, cannot rebind in " + clause);
    for (final RelationshipPattern rel : path.getRelationships()) {
      final String var = rel.getVariable();
      if (var != null && boundVars.contains(var))
        throw new CommandParsingException("VariableAlreadyBound: Variable '" + var + "' already defined, cannot rebind in " + clause);
    }
  }

  /**
   * Whether a node of a CREATE or MERGE pattern defines the node rather than referring to it: it carries labels, static or
   * {@code $(expr)} ones, or a property map, even an explicit empty one ({@code n {}}). Written that way against a variable that
   * is already bound, the labels and properties were silently dropped (issue #14824), so it is refused as Neo4j refuses it.
   */
  private static boolean redefinesNode(final NodePattern node) {
    return node.hasLabels() || node.hasDynamicLabels() || node.hasProperties() || node.hasExplicitProperties();
  }

  /**
   * A node variable one CREATE or MERGE path names twice is one node: a bare repeat closes a loop ({@code (n)-[:T]->(n)}), but a
   * repeat with labels or properties defines it again, which Neo4j refuses (issue #14824). The rebinding checks above compare a
   * node only with the variables bound before the pattern, so the second labels and properties of {@code (n:A)-[:T]->(n:B)} were
   * dropped. It depends on the pattern alone, not on the scope, so the scope validator runs it on every CREATE and MERGE pattern
   * it reaches, a {@code FOREACH} body and a {@code CALL { }} body included.
   */
  static void checkNoRepeatRedefinedInPath(final PathPattern path, final String clause) {
    if (path == null)
      return;
    final List<NodePattern> nodes = path.getNodes();
    final int size = nodes.size();
    if (size < 2)
      return;
    if (size == 2) {
      // The common one-hop pattern: no set needed
      final String var = nodes.get(1).getVariable();
      if (var != null && var.equals(nodes.get(0).getVariable()) && redefinesNode(nodes.get(1)))
        throw new CommandParsingException("VariableAlreadyBound: Variable '" + var + "' already defined, cannot rebind in " + clause);
      return;
    }
    final Set<String> seen = new HashSet<>();
    for (final NodePattern node : nodes) {
      final String var = node.getVariable();
      if (var != null && !seen.add(var) && redefinesNode(node))
        throw new CommandParsingException("VariableAlreadyBound: Variable '" + var + "' already defined, cannot rebind in " + clause);
    }
  }
}
