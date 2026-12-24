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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.OperationType;
import com.arcadedb.utility.CollectionUtils;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * AST node for Cypher DDL statements (constraints and indexes).
 * These are schema-modifying commands that bypass the normal query execution pipeline.
 */
public class CypherDDLStatement implements CypherStatement {

  public enum Kind {
    CREATE_CONSTRAINT, DROP_CONSTRAINT, CREATE_INDEX, DROP_INDEX
  }

  public enum ConstraintKind {
    UNIQUE, NOT_NULL, KEY, TYPED
  }

  /**
   * The kind of index a {@code CREATE ... INDEX} asks for: {@code RANGE} for the plain and RANGE forms (an LSM_TREE),
   * {@code VECTOR} for {@code CREATE VECTOR INDEX} (an LSM_VECTOR) and {@code FULLTEXT} for
   * {@code CREATE FULLTEXT INDEX} (a FULL_TEXT index), issue #10678. {@code TEXT} is {@code CREATE TEXT INDEX}, a FULL_TEXT
   * index that splits the value into trigrams (issue #13472). {@code POINT} is {@code CREATE POINT INDEX}, an LSM_TREE the
   * schema reports as a point index (issue #14107).
   */
  public enum IndexKind {
    RANGE, VECTOR, FULLTEXT, TEXT, POINT
  }

  private final Kind kind;
  private final ConstraintKind constraintKind;
  private final String constraintName;
  private final String labelName;
  private final List<String> propertyNames;
  private final boolean ifNotExists;
  private final boolean ifExists;
  private final boolean forRelationship;
  private final CypherTypeName typedName;
  private final IndexKind indexKind;
  private final Expression options;
  private final List<String> labelNames;
  private final String nameParameter;

  public CypherDDLStatement(final Kind kind, final ConstraintKind constraintKind, final String constraintName,
      final String labelName, final List<String> propertyNames, final boolean ifNotExists, final boolean ifExists,
      final boolean forRelationship) {
    this(kind, constraintKind, constraintName, labelName, propertyNames, ifNotExists, ifExists, forRelationship, null);
  }

  public CypherDDLStatement(final Kind kind, final ConstraintKind constraintKind, final String constraintName,
      final String labelName, final List<String> propertyNames, final boolean ifNotExists, final boolean ifExists,
      final boolean forRelationship, final CypherTypeName typedName) {
    this(kind, constraintKind, constraintName, labelName, propertyNames, ifNotExists, ifExists, forRelationship, typedName, null,
        null);
  }

  /**
   * @param indexKind the kind of index a {@code CREATE INDEX} asks for, null for any other statement (read as {@code RANGE})
   * @param options   the {@code OPTIONS} map of a {@code CREATE INDEX}, a map literal or a parameter, evaluated when the
   *                  statement runs; null when the statement has none
   */
  public CypherDDLStatement(final Kind kind, final ConstraintKind constraintKind, final String constraintName,
      final String labelName, final List<String> propertyNames, final boolean ifNotExists, final boolean ifExists,
      final boolean forRelationship, final CypherTypeName typedName, final IndexKind indexKind, final Expression options) {
    this(kind, constraintKind, constraintName, labelName == null ? null : List.of(labelName), propertyNames, ifNotExists, ifExists,
        forRelationship, typedName, indexKind, options);
  }

  /**
   * @param labelNames the labels or relationship types of the pattern: more than one for a vector or full-text index over
   *                   {@code (n:A|B)} (issue #10914); the first is {@link #getLabelName()}
   */
  public CypherDDLStatement(final Kind kind, final ConstraintKind constraintKind, final String constraintName,
      final List<String> labelNames, final List<String> propertyNames, final boolean ifNotExists, final boolean ifExists,
      final boolean forRelationship, final CypherTypeName typedName, final IndexKind indexKind, final Expression options) {
    this(kind, constraintKind, constraintName, null, labelNames, propertyNames, ifNotExists, ifExists, forRelationship, typedName,
        indexKind, options);
  }

  private CypherDDLStatement(final Kind kind, final ConstraintKind constraintKind, final String constraintName,
      final String nameParameter, final List<String> labelNames, final List<String> propertyNames, final boolean ifNotExists,
      final boolean ifExists, final boolean forRelationship, final CypherTypeName typedName, final IndexKind indexKind,
      final Expression options) {
    final String labelName = labelNames == null ? null : labelNames.getFirst();
    this.nameParameter = nameParameter;
    this.labelNames = labelNames;
    this.kind = kind;
    this.constraintKind = constraintKind;
    this.constraintName = constraintName;
    this.labelName = labelName;
    this.propertyNames = propertyNames;
    this.ifNotExists = ifNotExists;
    this.ifExists = ifExists;
    this.forRelationship = forRelationship;
    this.typedName = typedName;
    this.indexKind = indexKind != null ? indexKind : IndexKind.RANGE;
    this.options = options;
  }

  /**
   * The same statement named by the parameter {@code parameterName} (Neo4j's {@code CREATE INDEX $name ...},
   * {@code DROP INDEX $name}, {@code CREATE CONSTRAINT $name ...}, {@code DROP CONSTRAINT $name}), whose value is read when the
   * statement runs: {@link #resolveName} gives the statement to execute. The statement is shared by every execution of the same
   * text, so it stays immutable.
   */
  public CypherDDLStatement withNameParameter(final String parameterName) {
    return new CypherDDLStatement(kind, constraintKind, null, parameterName, labelNames, propertyNames, ifNotExists, ifExists,
        forRelationship, typedName, indexKind, options);
  }

  /** The name parameter ({@code $name} without the dollar sign) of the statement, or null when it is named by a literal or not at all. */
  public String getNameParameter() {
    return nameParameter;
  }

  /**
   * The statement to execute with {@code parameters}: this one, or, when it is named by a parameter, a copy named by the
   * parameter's value. Neo4j types the name as a string: a null value is Neo.ClientError.Statement.TypeError {@code Expected
   * String, but got: NO_VALUE}, any other kind of value {@code Expected String, but got: Long}.
   *
   * @throws TypeMismatchException if the parameter does not hold a string: the caller's error, which Bolt reports as
   *                               Neo.ClientError.Statement.TypeError and HTTP as 400
   */
  public CypherDDLStatement resolveName(final Map<String, Object> parameters) {
    if (nameParameter == null)
      return this;
    final Object value = parameters == null ? null : parameters.get(nameParameter);
    if (!(value instanceof String name))
      throw new TypeMismatchException(
          "Expected String, but got: " + valueTypeName(value) + " (the name of the schema command is the parameter $"
              + nameParameter + ")");
    return new CypherDDLStatement(kind, constraintKind, name, null, labelNames, propertyNames, ifNotExists, ifExists, forRelationship,
        typedName, indexKind, options);
  }

  /**
   * The type of a value that is not a string, as Neo4j names it in the error: every integral value is a Long and every
   * floating point one a Double whatever Java type the driver or the embedded caller passed, and null is NO_VALUE.
   */
  private static String valueTypeName(final Object value) {
    return switch (value) {
      case null -> "NO_VALUE";
      case Integer ignored -> "Long";
      case Short ignored -> "Long";
      case Byte ignored -> "Long";
      case Float ignored -> "Double";
      default -> value.getClass().getSimpleName();
    };
  }

  public Kind getKind() {
    return kind;
  }

  public ConstraintKind getConstraintKind() {
    return constraintKind;
  }

  public String getConstraintName() {
    return constraintName;
  }

  public String getLabelName() {
    return labelName;
  }

  /** Every label or relationship type of the pattern, the first of them {@link #getLabelName()}; null when there is none. */
  public List<String> getLabelNames() {
    return labelNames;
  }

  public List<String> getPropertyNames() {
    return propertyNames;
  }

  public boolean isIfNotExists() {
    return ifNotExists;
  }

  public boolean isIfExists() {
    return ifExists;
  }

  public boolean isForRelationship() {
    return forRelationship;
  }

  public CypherTypeName getTypedName() {
    return typedName;
  }

  public IndexKind getIndexKind() {
    return indexKind;
  }

  /** The {@code OPTIONS} of a {@code CREATE INDEX}, to evaluate against the statement's parameters, or null. */
  public Expression getOptions() {
    return options;
  }

  @Override
  public boolean isReadOnly() {
    return false;
  }

  @Override
  public Set<OperationType> getOperationTypes() {
    return CollectionUtils.singletonSet(OperationType.SCHEMA);
  }

  // All structural query accessors (getMatchClauses, getReturnClause, hasCreate, ...) inherit the
  // empty/neutral defaults from CypherStatement: a DDL (constraint/index) statement carries no clauses.
}
