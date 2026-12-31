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
import com.arcadedb.query.opencypher.ast.CypherAdminStatement;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement;
import com.arcadedb.query.opencypher.ast.CypherSessionStatement;
import com.arcadedb.query.opencypher.ast.CypherShowRoutinesStatement;
import com.arcadedb.query.opencypher.ast.CypherShowSchemaStatement;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.CypherTransactionStatement;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.grammar.Cypher25Parser;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Builds the statements that are commands rather than queries: CREATE and DROP of an index or a constraint, SHOW of
 * the schema and of the running transactions, TERMINATE TRANSACTIONS, the user commands and the session settings.
 * <p>
 * Split out of {@link CypherASTBuilder}, the visitor that builds a statement from its parse tree.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class CypherCommandBuilder {
  private final CypherExpressionBuilder expressionBuilder;

  CypherCommandBuilder(final CypherExpressionBuilder expressionBuilder) {
    this.expressionBuilder = expressionBuilder;
  }

  CypherStatement handleCommand(final Cypher25Parser.CommandContext ctx) {
    if (ctx.createCommand() != null)
      return handleCreateCommand(ctx.createCommand());
    if (ctx.dropCommand() != null)
      return handleDropCommand(ctx.dropCommand());
    if (ctx.showCommand() != null)
      return handleShowCommand(ctx.showCommand());
    if (ctx.terminateCommand() != null)
      return handleTerminateTransactions(ctx.terminateCommand().terminateTransactions());
    if (ctx.alterCommand() != null)
      return handleAlterCommand(ctx.alterCommand());
    if (ctx.transactionCommand() != null)
      return handleTransactionCommand(ctx.transactionCommand());
    if (ctx.sessionCommand() != null)
      return handleSessionCommand(ctx.sessionCommand());
    throw new CommandParsingException("Unsupported command type");
  }

  private CypherSessionStatement handleSessionCommand(final Cypher25Parser.SessionCommandContext ctx) {
    if (ctx.SET() != null) {
      final String parameterName = CypherASTBuilder.stripBackticks(ctx.parameter().parameterName().getText());
      // An anonymous pattern needs no row to be evaluated, so the value is checked as the expression of a clause is (issue #12657)
      BooleanExpressionBuilder.rejectNonBooleanPatternExpressions(ctx.expression());
      final Expression value = expressionBuilder.parseExpression(ctx.expression());
      return new CypherSessionStatement(CypherSessionStatement.Kind.SET, parameterName, value);
    }
    if (ctx.RESET() != null)
      return new CypherSessionStatement(CypherSessionStatement.Kind.RESET);
    if (ctx.CLOSE() != null)
      return new CypherSessionStatement(CypherSessionStatement.Kind.CLOSE);
    throw new CommandParsingException("Unsupported session command");
  }

  private CypherTransactionStatement handleTransactionCommand(final Cypher25Parser.TransactionCommandContext ctx) {
    if (ctx.START() != null) {
      final String isolationLevel = ctx.symbolicNameString() != null ?
          CypherASTBuilder.stripBackticks(ctx.symbolicNameString().getText()) : null;
      return new CypherTransactionStatement(CypherTransactionStatement.Kind.BEGIN, isolationLevel);
    }
    if (ctx.COMMIT() != null)
      return new CypherTransactionStatement(CypherTransactionStatement.Kind.COMMIT);
    if (ctx.ROLLBACK() != null)
      return new CypherTransactionStatement(CypherTransactionStatement.Kind.ROLLBACK);
    throw new CommandParsingException("Unsupported transaction command");
  }

  private CypherStatement handleCreateCommand(final Cypher25Parser.CreateCommandContext ctx) {
    if (ctx.createConstraint() != null)
      return handleCreateConstraint(ctx.createConstraint());
    if (ctx.createIndex() != null)
      return handleCreateIndex(ctx.createIndex());
    if (ctx.createUser() != null)
      return handleCreateUser(ctx.createUser(), ctx.REPLACE() != null);
    throw new CommandParsingException("Only CREATE CONSTRAINT, CREATE INDEX and CREATE USER are currently supported");
  }

  private CypherStatement handleDropCommand(final Cypher25Parser.DropCommandContext ctx) {
    if (ctx.dropConstraint() != null)
      return handleDropConstraint(ctx.dropConstraint());
    if (ctx.dropIndex() != null)
      return handleDropIndex(ctx.dropIndex());
    if (ctx.dropUser() != null)
      return handleDropUser(ctx.dropUser());
    throw new CommandParsingException("Only DROP CONSTRAINT, DROP INDEX and DROP USER are currently supported");
  }

  private CypherStatement handleShowCommand(final Cypher25Parser.ShowCommandContext ctx) {
    if (ctx.showConstraintCommand() != null)
      return handleShowConstraints(ctx.showConstraintCommand());
    if (ctx.showIndexCommand() != null)
      return handleShowIndexes(ctx.showIndexCommand());
    if (ctx.showUsers() != null)
      return new CypherAdminStatement(CypherAdminStatement.Kind.SHOW_USERS, null, null, false, false);
    if (ctx.showCurrentUser() != null)
      return new CypherAdminStatement(CypherAdminStatement.Kind.SHOW_CURRENT_USER, null, null, false, false);
    if (ctx.showTransactions() != null)
      return handleShowTransactions(ctx.showTransactions());
    if (ctx.showProcedures() != null) {
      if (ctx.showProcedures().composableCommandClauses() != null)
        throw new CommandParsingException("SHOW PROCEDURES cannot be followed by another command");
      return new CypherShowRoutinesStatement(CypherShowRoutinesStatement.Kind.PROCEDURES, null);
    }
    if (ctx.showFunctions() != null)
      return handleShowFunctions(ctx.showFunctions());
    throw new CommandParsingException("Only SHOW USERS, SHOW CURRENT USER, SHOW TRANSACTIONS, SHOW CONSTRAINTS, SHOW INDEXES, "
        + "SHOW PROCEDURES and SHOW FUNCTIONS are currently supported");
  }

  /** {@code SHOW [ALL | BUILT IN | USER DEFINED] FUNCTIONS} (#13541). */
  private CypherShowRoutinesStatement handleShowFunctions(final Cypher25Parser.ShowFunctionsContext ctx) {
    if (ctx.composableCommandClauses() != null)
      throw new CommandParsingException("SHOW FUNCTIONS cannot be followed by another command");
    final Cypher25Parser.ShowFunctionsTypeContext type = ctx.showFunctionsType();
    final CypherShowRoutinesStatement.FunctionFilter filter = type == null || type.ALL() != null ?
        CypherShowRoutinesStatement.FunctionFilter.ALL :
        type.BUILT() != null ?
            CypherShowRoutinesStatement.FunctionFilter.BUILT_IN :
            CypherShowRoutinesStatement.FunctionFilter.USER_DEFINED;
    return new CypherShowRoutinesStatement(CypherShowRoutinesStatement.Kind.FUNCTIONS, filter);
  }

  /** {@code SHOW [ALL | [NODE | RELATIONSHIP] (UNIQUE | EXIST | KEY | PROPERTY TYPE)] CONSTRAINTS} (#9706). */
  private CypherShowSchemaStatement handleShowConstraints(final Cypher25Parser.ShowConstraintCommandContext ctx) {
    final CypherShowSchemaStatement.ConstraintFilter filter;
    Cypher25Parser.ShowConstraintEntityContext entity = null;
    final Cypher25Parser.ShowConstraintsEndContext end;
    switch (ctx) {
    case Cypher25Parser.ShowConstraintUniqueContext unique -> {
      filter = CypherShowSchemaStatement.ConstraintFilter.UNIQUENESS;
      entity = unique.showConstraintEntity();
      end = unique.showConstraintsEnd();
    }
    case Cypher25Parser.ShowConstraintExistContext exist -> {
      filter = CypherShowSchemaStatement.ConstraintFilter.EXISTENCE;
      entity = exist.showConstraintEntity();
      end = exist.showConstraintsEnd();
    }
    case Cypher25Parser.ShowConstraintKeyContext key -> {
      filter = CypherShowSchemaStatement.ConstraintFilter.KEY;
      entity = key.showConstraintEntity();
      end = key.showConstraintsEnd();
    }
    case Cypher25Parser.ShowConstraintPropTypeContext propType -> {
      filter = CypherShowSchemaStatement.ConstraintFilter.PROPERTY_TYPE;
      entity = propType.showConstraintEntity();
      end = propType.showConstraintsEnd();
    }
    case Cypher25Parser.ShowConstraintAllContext all -> {
      filter = CypherShowSchemaStatement.ConstraintFilter.ALL;
      end = all.showConstraintsEnd();
    }
    default -> throw new CommandParsingException("Unsupported SHOW CONSTRAINTS form: " + ctx.getText());
    }
    if (end.composableCommandClauses() != null)
      throw new CommandParsingException("SHOW CONSTRAINTS cannot be followed by another command");

    final CypherShowSchemaStatement.EntityFilter entityFilter = entity == null ?
        CypherShowSchemaStatement.EntityFilter.ALL :
        entity instanceof Cypher25Parser.NodeEntityContext ?
            CypherShowSchemaStatement.EntityFilter.NODE :
            CypherShowSchemaStatement.EntityFilter.RELATIONSHIP;
    return new CypherShowSchemaStatement(CypherShowSchemaStatement.Kind.CONSTRAINTS, filter, entityFilter, null);
  }

  /** {@code SHOW [ALL | RANGE | TEXT | POINT | VECTOR | FULLTEXT | LOOKUP] INDEXES} (#9706). */
  private CypherShowSchemaStatement handleShowIndexes(final Cypher25Parser.ShowIndexCommandContext ctx) {
    if (ctx.showIndexesEnd().composableCommandClauses() != null)
      throw new CommandParsingException("SHOW INDEXES cannot be followed by another command");
    final Cypher25Parser.ShowIndexTypeContext type = ctx.showIndexType();
    final String indexType = type == null || type.ALL() != null ? null : type.getText().toUpperCase(Locale.ROOT);
    return new CypherShowSchemaStatement(CypherShowSchemaStatement.Kind.INDEXES, CypherShowSchemaStatement.ConstraintFilter.ALL,
        CypherShowSchemaStatement.EntityFilter.ALL, indexType);
  }

  /**
   * {@code SHOW TRANSACTIONS [ids] [YIELD ...|WHERE ...] [TERMINATE TRANSACTIONS ...]} (issue #9689). The tail is applied
   * to the rows at execution, from the statement text, as on every other {@code SHOW}.
   */
  private CypherAdminStatement handleShowTransactions(final Cypher25Parser.ShowTransactionsContext ctx) {
    final Cypher25Parser.NamesAndClausesContext clauses = ctx.namesAndClauses();
    CypherAdminStatement composedTerminate = null;
    if (clauses.composableCommandClauses() != null) {
      if (clauses.composableCommandClauses().terminateCommand() == null)
        throw new CommandParsingException("SHOW TRANSACTIONS can only be followed by TERMINATE TRANSACTIONS");
      composedTerminate = handleTerminateTransactions(clauses.composableCommandClauses().terminateCommand().terminateTransactions());
    }
    final Cypher25Parser.StringsOrExpressionContext ids = clauses.stringsOrExpression();
    return new CypherAdminStatement(CypherAdminStatement.Kind.SHOW_TRANSACTIONS, ids != null ? transactionIdLiterals(ids) : null,
        ids != null ? transactionIdExpression(ids) : null, composedTerminate);
  }

  /** {@code TERMINATE TRANSACTIONS ids [YIELD ...|WHERE ...]} (issue #9689). */
  private CypherAdminStatement handleTerminateTransactions(final Cypher25Parser.TerminateTransactionsContext ctx) {
    if (ctx.composableCommandClauses() != null)
      throw new CommandParsingException("TERMINATE TRANSACTIONS cannot be followed by another command");
    return new CypherAdminStatement(CypherAdminStatement.Kind.TERMINATE_TRANSACTIONS, transactionIdLiterals(ctx.stringsOrExpression()),
        transactionIdExpression(ctx.stringsOrExpression()), null);
  }

  private List<String> transactionIdLiterals(final Cypher25Parser.StringsOrExpressionContext ctx) {
    if (ctx.stringList() == null)
      return null;
    final List<String> ids = new ArrayList<>();
    for (final Cypher25Parser.StringLiteralContext literal : ctx.stringList().stringLiteral()) {
      final String raw = literal.getText();
      ids.add(CypherASTBuilder.decodeStringLiteral(raw.substring(1, raw.length() - 1)));
    }
    return ids;
  }

  private Expression transactionIdExpression(final Cypher25Parser.StringsOrExpressionContext ctx) {
    if (ctx.expression() == null)
      return null;
    // No row here either, and an anonymous pattern needs none: refused as in the expression of a clause (issue #12657)
    BooleanExpressionBuilder.rejectNonBooleanPatternExpressions(ctx.expression());
    return expressionBuilder.parseExpression(ctx.expression());
  }

  private CypherAdminStatement handleAlterCommand(final Cypher25Parser.AlterCommandContext ctx) {
    if (ctx.alterUser() != null)
      return handleAlterUser(ctx.alterUser());
    throw new CommandParsingException("Only ALTER USER is currently supported");
  }

  private CypherAdminStatement handleCreateUser(final Cypher25Parser.CreateUserContext ctx, final boolean orReplace) {
    final String userName = CypherASTBuilder.stripBackticks(ctx.commandNameExpression().getText());
    final boolean ifNotExists = ctx.IF() != null && ctx.NOT() != null && ctx.EXISTS() != null;
    // Neo4j refuses the pair: a statement cannot both replace an existing user and leave it alone
    if (orReplace && ifNotExists)
      throw new CommandParsingException(
          "Failed to create the specified user '" + userName + "': cannot have both `OR REPLACE` and `IF NOT EXISTS`.");

    String password = null;
    String passwordParameter = null;
    if (ctx.password() != null && !ctx.password().isEmpty()) {
      final Cypher25Parser.PasswordExpressionContext pwdCtx = ctx.password(0).passwordExpression();
      password = extractPasswordLiteral(pwdCtx);
      passwordParameter = extractPasswordParameter(pwdCtx);
    }
    if (password == null && passwordParameter == null)
      throw new CommandParsingException("CREATE USER requires SET PASSWORD");

    return new CypherAdminStatement(CypherAdminStatement.Kind.CREATE_USER, userName, password, passwordParameter, ifNotExists,
        orReplace, false);
  }

  private CypherAdminStatement handleDropUser(final Cypher25Parser.DropUserContext ctx) {
    final String userName = CypherASTBuilder.stripBackticks(ctx.commandNameExpression().getText());
    final boolean ifExists = ctx.IF() != null && ctx.EXISTS() != null;
    return new CypherAdminStatement(CypherAdminStatement.Kind.DROP_USER, userName, null, false, ifExists);
  }

  private CypherAdminStatement handleAlterUser(final Cypher25Parser.AlterUserContext ctx) {
    final String userName = CypherASTBuilder.stripBackticks(ctx.commandNameExpression().getText());

    String password = null;
    String passwordParameter = null;
    if (ctx.password() != null && !ctx.password().isEmpty()) {
      final Cypher25Parser.PasswordExpressionContext pwdCtx = ctx.password(0).passwordExpression();
      password = extractPasswordLiteral(pwdCtx);
      passwordParameter = extractPasswordParameter(pwdCtx);
    }
    if (password == null && passwordParameter == null)
      throw new CommandParsingException("ALTER USER requires SET PASSWORD");

    return new CypherAdminStatement(CypherAdminStatement.Kind.ALTER_USER, userName, password, passwordParameter, false, false,
        false);
  }

  /** The password when it is written in the statement, null when it is a parameter. */
  private String extractPasswordLiteral(final Cypher25Parser.PasswordExpressionContext ctx) {
    if (ctx.stringLiteral() == null)
      return null;
    final String raw = ctx.stringLiteral().getText();
    return CypherASTBuilder.decodeStringLiteral(raw.substring(1, raw.length() - 1));
  }

  /** The name of the parameter the password is read from when the statement runs, null when it is a literal. */
  private String extractPasswordParameter(final Cypher25Parser.PasswordExpressionContext ctx) {
    return ctx.parameter() != null ? CypherASTBuilder.stripBackticks(ctx.parameter().parameterName().getText()) : null;
  }

  /** The literal name of a {@code symbolicNameOrStringParameter}, or null when it is a parameter or absent. */
  private static String literalName(final Cypher25Parser.SymbolicNameOrStringParameterContext ctx) {
    return ctx != null && ctx.symbolicNameString() != null ? CypherASTBuilder.stripBackticks(ctx.symbolicNameString().getText()) : null;
  }

  /** The name of the parameter that names a schema command ({@code CREATE INDEX $name ...}), or null for a literal or no name. */
  private static String nameParameterOf(final Cypher25Parser.SymbolicNameOrStringParameterContext ctx) {
    return ctx != null && ctx.parameter() != null ? CypherASTBuilder.stripBackticks(ctx.parameter().parameterName().getText()) : null;
  }

  /** {@code ddl} named by the parameter of {@code nameCtx} when it is one. */
  private static CypherDDLStatement named(final CypherDDLStatement ddl, final Cypher25Parser.SymbolicNameOrStringParameterContext nameCtx) {
    final String parameter = nameParameterOf(nameCtx);
    return parameter == null ? ddl : ddl.withNameParameter(parameter);
  }

  private CypherDDLStatement handleCreateConstraint(final Cypher25Parser.CreateConstraintContext ctx) {
    // Extract optional constraint name
    final String constraintName = literalName(ctx.symbolicNameOrStringParameter());

    // IF NOT EXISTS
    final boolean ifNotExists = ctx.IF() != null && ctx.NOT() != null && ctx.EXISTS() != null;

    // Extract label name and determine if it's a node or relationship constraint
    final boolean forRelationship;
    final String labelName;
    final String variable;
    if (ctx.commandNodePattern() != null) {
      forRelationship = false;
      labelName = CypherASTBuilder.stripBackticks(ctx.commandNodePattern().labelType().symbolicNameString().getText());
      variable = ctx.commandNodePattern().variable().getText();
    } else if (ctx.commandRelPattern() != null) {
      forRelationship = true;
      labelName = CypherASTBuilder.stripBackticks(ctx.commandRelPattern().relType().symbolicNameString().getText());
      variable = ctx.commandRelPattern().variable().getText();
    } else {
      throw new CommandParsingException("CREATE CONSTRAINT requires a node or relationship pattern");
    }

    // Extract property names from constraintType
    final Cypher25Parser.ConstraintTypeContext constraintType = ctx.constraintType();
    final List<String> propertyNames = extractPropertyNames(constraintType, variable);

    // Determine constraint kind
    final CypherDDLStatement.ConstraintKind constraintKind;
    CypherTypeName typedName = null;
    if (constraintType instanceof Cypher25Parser.ConstraintIsUniqueContext)
      constraintKind = CypherDDLStatement.ConstraintKind.UNIQUE;
    else if (constraintType instanceof Cypher25Parser.ConstraintIsNotNullContext)
      constraintKind = CypherDDLStatement.ConstraintKind.NOT_NULL;
    else if (constraintType instanceof Cypher25Parser.ConstraintKeyContext)
      constraintKind = CypherDDLStatement.ConstraintKind.KEY;
    else if (constraintType instanceof Cypher25Parser.ConstraintTypedContext) {
      constraintKind = CypherDDLStatement.ConstraintKind.TYPED;
      typedName = TypePredicateBuilder.parseTypeName(((Cypher25Parser.ConstraintTypedContext) constraintType).type(), "a property type constraint");
    } else
      throw new CommandParsingException("Unsupported constraint type: " + constraintType.getText());

    return named(new CypherDDLStatement(CypherDDLStatement.Kind.CREATE_CONSTRAINT, constraintKind,
        constraintName, labelName, propertyNames, ifNotExists, false, forRelationship, typedName), ctx.symbolicNameOrStringParameter());
  }

  private CypherDDLStatement handleDropConstraint(final Cypher25Parser.DropConstraintContext ctx) {
    final String constraintName = literalName(ctx.symbolicNameOrStringParameter());
    final boolean ifExists = ctx.IF() != null && ctx.EXISTS() != null;
    return named(new CypherDDLStatement(CypherDDLStatement.Kind.DROP_CONSTRAINT, null,
        constraintName, null, null, false, ifExists, false), ctx.symbolicNameOrStringParameter());
  }

  private CypherDDLStatement handleCreateIndex(final Cypher25Parser.CreateIndexContext ctx) {
    // The grammar supports: INDEX, RANGE INDEX, TEXT INDEX, POINT INDEX, VECTOR INDEX, LOOKUP INDEX, FULLTEXT INDEX.
    // ArcadeDB maps the standard and RANGE indexes to LSM_TREE, VECTOR to LSM_VECTOR, FULLTEXT to FULL_TEXT and TEXT to a
    // FULL_TEXT index over trigrams (issue #13472). A POINT index is an LSM_TREE the schema reports as a point index, the
    // kind the statement asked for being recorded on the type (issue #14107)
    if (ctx.createVectorIndex() != null)
      return handleCreateVectorIndex(ctx.createVectorIndex());
    if (ctx.createFulltextIndex() != null)
      return handleCreateFulltextIndex(ctx.createFulltextIndex());

    final Cypher25Parser.CreateIndex_Context indexCtx;
    if (ctx.createIndex_() != null)
      indexCtx = ctx.createIndex_();
    else
      throw new CommandParsingException("Only standard, RANGE, TEXT, POINT, VECTOR and FULLTEXT index types are supported");

    // Extract optional index name
    final String indexName = literalName(indexCtx.symbolicNameOrStringParameter());

    // IF NOT EXISTS
    final boolean ifNotExists = indexCtx.IF() != null && indexCtx.NOT() != null && indexCtx.EXISTS() != null;

    // Extract label name and determine if it's for a node or relationship
    final boolean forRelationship;
    final String labelName;
    final String variable;
    if (indexCtx.commandNodePattern() != null) {
      forRelationship = false;
      labelName = CypherASTBuilder.stripBackticks(indexCtx.commandNodePattern().labelType().symbolicNameString().getText());
      variable = indexCtx.commandNodePattern().variable().getText();
    } else if (indexCtx.commandRelPattern() != null) {
      forRelationship = true;
      labelName = CypherASTBuilder.stripBackticks(indexCtx.commandRelPattern().relType().symbolicNameString().getText());
      variable = indexCtx.commandRelPattern().variable().getText();
    } else {
      throw new CommandParsingException("CREATE INDEX requires a node or relationship pattern");
    }

    // Extract property names from propertyList
    final List<String> propertyNames = propertyNames(indexCtx.propertyList(), variable);

    // A TEXT index is on one property, as in Neo4j, whose TEXT index has no composite form
    if (ctx.TEXT() != null) {
      if (propertyNames.size() != 1)
        throw new CommandParsingException("A TEXT index is on exactly one property, found " + propertyNames.size());
      return named(new CypherDDLStatement(CypherDDLStatement.Kind.CREATE_INDEX, null, indexName, labelName, propertyNames,
          ifNotExists, false, forRelationship, null, CypherDDLStatement.IndexKind.TEXT, null), indexCtx.symbolicNameOrStringParameter());
    }

    // A POINT index is on one property, as in Neo4j, whose POINT index has no composite form
    if (ctx.POINT() != null) {
      if (propertyNames.size() != 1)
        throw new CommandParsingException("A POINT index is on exactly one property, found " + propertyNames.size());
      return named(new CypherDDLStatement(CypherDDLStatement.Kind.CREATE_INDEX, null, indexName, labelName, propertyNames,
          ifNotExists, false, forRelationship, null, CypherDDLStatement.IndexKind.POINT, null), indexCtx.symbolicNameOrStringParameter());
    }

    return named(new CypherDDLStatement(CypherDDLStatement.Kind.CREATE_INDEX, null,
        indexName, labelName, propertyNames, ifNotExists, false, forRelationship), indexCtx.symbolicNameOrStringParameter());
  }

  /**
   * {@code CREATE VECTOR INDEX [name] [IF NOT EXISTS] FOR (n:Label) ON n.prop [OPTIONS {...}]}, Neo4j 5 syntax, issue #10678.
   * The {@code indexConfig} in the options is read when the statement runs, so it may be a parameter.
   * <p>
   * {@code WITH [n.a, n.b]}, the additional filtering properties of Neo4j 2025's vector index, is accepted and builds the same
   * index as without it (issue #10863). Neo4j stores those properties in the index so that the {@code WHERE} of a Cypher 25
   * {@code SEARCH} clause can filter on them, and refuses a {@code WHERE} on any other property. ArcadeDB's {@code SEARCH}
   * filters on the record itself while the index is searched (issue #10782), so its {@code WHERE} may read every property
   * with or without the declaration: the statements a Neo4j script runs against the index answer the same.
   */
  private CypherDDLStatement handleCreateVectorIndex(final Cypher25Parser.CreateVectorIndexContext ctx) {
    final List<String> propertyNames = propertyNames(ctx.propertyList(),
        patternVariable(ctx.multiLabelNodePattern(), ctx.multiRelTypeRelPattern()));
    if (propertyNames.size() != 1)
      throw new CommandParsingException("A vector index is on exactly one property, found " + propertyNames.size());

    return createIndexStatement(CypherDDLStatement.IndexKind.VECTOR, "CREATE VECTOR INDEX", ctx.symbolicNameOrStringParameter(),
        ctx.IF() != null && ctx.NOT() != null && ctx.EXISTS() != null, ctx.multiLabelNodePattern(), ctx.multiRelTypeRelPattern(),
        propertyNames, ctx.commandOptions());
  }

  /**
   * {@code CREATE FULLTEXT INDEX [name] [IF NOT EXISTS] FOR (n:Label) ON EACH [n.a, n.b] [OPTIONS {...}]}, Neo4j 5 syntax, issue
   * #10678.
   */
  private CypherDDLStatement handleCreateFulltextIndex(final Cypher25Parser.CreateFulltextIndexContext ctx) {
    final List<String> propertyNames = new ArrayList<>();
    addPropertyNames(propertyNames, ctx.enclosedPropertyList(),
        patternVariable(ctx.multiLabelNodePattern(), ctx.multiRelTypeRelPattern()));

    return createIndexStatement(CypherDDLStatement.IndexKind.FULLTEXT, "CREATE FULLTEXT INDEX", ctx.symbolicNameOrStringParameter(),
        ctx.IF() != null && ctx.NOT() != null && ctx.EXISTS() != null, ctx.multiLabelNodePattern(), ctx.multiRelTypeRelPattern(),
        propertyNames, ctx.commandOptions());
  }

  /**
   * The statement of a {@code CREATE VECTOR INDEX} or {@code CREATE FULLTEXT INDEX}. Neo4j lets either span several labels
   * ({@code (n:A|B)}); an ArcadeDB index belongs to one type, so the statement builds one index per label and records the name
   * that ties them together (issue #10914).
   */
  private CypherDDLStatement createIndexStatement(final CypherDDLStatement.IndexKind indexKind, final String statement,
      final Cypher25Parser.SymbolicNameOrStringParameterContext nameCtx, final boolean ifNotExists,
      final Cypher25Parser.MultiLabelNodePatternContext nodePattern, final Cypher25Parser.MultiRelTypeRelPatternContext relPattern,
      final List<String> propertyNames, final Cypher25Parser.CommandOptionsContext optionsCtx) {
    final String indexName = literalName(nameCtx);

    final boolean forRelationship = relPattern != null;
    final List<Cypher25Parser.SymbolicNameStringContext> labels = forRelationship ?
        relPattern.symbolicNameString() :
        nodePattern.symbolicNameString();
    final List<String> labelNames = new ArrayList<>(labels.size());
    // Kept as written, repeats included: a label listed twice is refused when the statement runs, as Neo4j refuses it (#13952)
    for (final Cypher25Parser.SymbolicNameStringContext label : labels)
      labelNames.add(CypherASTBuilder.stripBackticks(label.getText()));

    Expression options = null;
    if (optionsCtx != null) {
      final Cypher25Parser.MapOrParameterContext mapOrParam = optionsCtx.mapOrParameter();
      if (mapOrParam.map() != null)
        options = expressionBuilder.parseMapLiteralExpression(mapOrParam.map());
      else
        options = new ParameterExpression(CypherASTBuilder.stripBackticks(mapOrParam.parameter().parameterName().getText()),
            mapOrParam.parameter().getText());
    }

    return named(new CypherDDLStatement(CypherDDLStatement.Kind.CREATE_INDEX, null, indexName, labelNames, propertyNames, ifNotExists,
        false, forRelationship, null, indexKind, options), nameCtx);
  }

  private CypherDDLStatement handleDropIndex(final Cypher25Parser.DropIndexContext ctx) {
    final String indexName = literalName(ctx.symbolicNameOrStringParameter());
    final boolean ifExists = ctx.IF() != null && ctx.EXISTS() != null;
    return named(new CypherDDLStatement(CypherDDLStatement.Kind.DROP_INDEX, null,
        indexName, null, null, false, ifExists, false), ctx.symbolicNameOrStringParameter());
  }

  /** The variable the FOR pattern of a vector or fulltext index declares. */
  private static String patternVariable(final Cypher25Parser.MultiLabelNodePatternContext nodePattern,
      final Cypher25Parser.MultiRelTypeRelPatternContext relPattern) {
    return (nodePattern != null ? nodePattern.variable() : relPattern.variable()).getText();
  }

  /** A property of the list is read from the variable the FOR pattern declares, as Neo4j requires: another one is not defined (issue #14042). */
  private static void requireVariable(final String declared, final Cypher25Parser.VariableContext used) {
    if (!CypherASTBuilder.stripBackticks(used.getText()).equals(CypherASTBuilder.stripBackticks(declared)))
      throw new CommandParsingException("Variable `" + CypherASTBuilder.stripBackticks(used.getText()) + "` not defined");
  }

  /**
   * The property key names of a {@code propertyList}, each read from {@code variable}: a single property ({@code n.id}) or a
   * parenthesized list ({@code (n.first, n.last)}).
   */
  private static List<String> propertyNames(final Cypher25Parser.PropertyListContext propList, final String variable) {
    final List<String> names = new ArrayList<>();
    if (propList.enclosedPropertyList() != null)
      addPropertyNames(names, propList.enclosedPropertyList(), variable);
    else {
      requireVariable(variable, propList.variable());
      names.add(CypherASTBuilder.stripBackticks(propList.property().propertyKeyName().getText()));
    }
    return names;
  }

  /** Adds the property key names of an {@code enclosedPropertyList}, each read from {@code variable}, to {@code names}. */
  private static void addPropertyNames(final List<String> names, final Cypher25Parser.EnclosedPropertyListContext enclosed,
      final String variable) {
    for (final Cypher25Parser.VariableContext used : enclosed.variable())
      requireVariable(variable, used);
    for (final Cypher25Parser.PropertyContext prop : enclosed.property())
      names.add(CypherASTBuilder.stripBackticks(prop.propertyKeyName().getText()));
  }

  /**
   * Extracts property names from a constraintType context.
   * Handles both single property (p.id) and property list ((p.first, p.last)).
   */
  private List<String> extractPropertyNames(final Cypher25Parser.ConstraintTypeContext ctx, final String variable) {
    // propertyList() is defined on each specific subclass, not on the base ConstraintTypeContext
    final Cypher25Parser.PropertyListContext propList;
    if (ctx instanceof Cypher25Parser.ConstraintIsUniqueContext)
      propList = ((Cypher25Parser.ConstraintIsUniqueContext) ctx).propertyList();
    else if (ctx instanceof Cypher25Parser.ConstraintIsNotNullContext)
      propList = ((Cypher25Parser.ConstraintIsNotNullContext) ctx).propertyList();
    else if (ctx instanceof Cypher25Parser.ConstraintKeyContext)
      propList = ((Cypher25Parser.ConstraintKeyContext) ctx).propertyList();
    else if (ctx instanceof Cypher25Parser.ConstraintTypedContext)
      propList = ((Cypher25Parser.ConstraintTypedContext) ctx).propertyList();
    else
      throw new CommandParsingException("Unsupported constraint type for property extraction");

    return propertyNames(propList, variable);
  }
}
