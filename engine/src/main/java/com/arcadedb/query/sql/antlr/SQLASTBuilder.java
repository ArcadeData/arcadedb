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
package com.arcadedb.query.sql.antlr;

import com.arcadedb.database.RID;
import com.arcadedb.engine.timeseries.ColumnDefinition;
import com.arcadedb.engine.timeseries.DownsamplingTier;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.SqlAstInspector;
import com.arcadedb.query.sql.grammar.SQLParser;
import com.arcadedb.query.sql.grammar.SQLParserBaseVisitor;
import com.arcadedb.query.sql.parser.AlignDatabaseStatement;
import com.arcadedb.query.sql.parser.AlterDatabaseStatement;
import com.arcadedb.query.sql.parser.AlterGraphAnalyticalViewStatement;
import com.arcadedb.query.sql.parser.AlterMaterializedViewStatement;
import com.arcadedb.query.sql.parser.AlterPropertyStatement;
import com.arcadedb.query.sql.parser.AlterTimeSeriesTypeStatement;
import com.arcadedb.query.sql.parser.AlterTypeStatement;
import com.arcadedb.query.sql.parser.CastExpression;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.ArrayConcatExpression;
import com.arcadedb.query.sql.parser.ArrayConcatExpressionElement;
import com.arcadedb.query.sql.parser.ArrayLiteralExpression;
import com.arcadedb.query.sql.parser.ArrayNumberSelector;
import com.arcadedb.query.sql.parser.ArrayRangeSelector;
import com.arcadedb.query.sql.parser.ArraySelector;
import com.arcadedb.query.sql.parser.ArraySingleValuesSelector;
import com.arcadedb.query.sql.parser.BackupDatabaseStatement;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.query.sql.parser.BaseIdentifier;
import com.arcadedb.query.sql.parser.Batch;
import com.arcadedb.query.sql.parser.BeginStatement;
import com.arcadedb.query.sql.parser.BetweenCondition;
import com.arcadedb.query.sql.parser.BinaryCompareOperator;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.BreakStatement;
import com.arcadedb.query.sql.parser.Bucket;
import com.arcadedb.query.sql.parser.BucketIdentifier;
import com.arcadedb.query.sql.parser.BucketList;
import com.arcadedb.query.sql.parser.CaseAlternative;
import com.arcadedb.query.sql.parser.CaseExpression;
import com.arcadedb.query.sql.parser.CheckDatabaseStatement;
import com.arcadedb.query.sql.parser.CommitStatement;
import com.arcadedb.query.sql.parser.CompactIndexStatement;
import com.arcadedb.query.sql.parser.CompactTimeSeriesTypeStatement;
import com.arcadedb.query.sql.parser.ConsoleStatement;
import com.arcadedb.query.sql.parser.ContainsAllCondition;
import com.arcadedb.query.sql.parser.ContainsAnyCondition;
import com.arcadedb.query.sql.parser.ContainsCondition;
import com.arcadedb.query.sql.parser.ContainsKeyOperator;
import com.arcadedb.query.sql.parser.ContainsTextCondition;
import com.arcadedb.query.sql.parser.ContainsValueCondition;
import com.arcadedb.query.sql.parser.CreateBucketStatement;
import com.arcadedb.query.sql.parser.CreateContinuousAggregateStatement;
import com.arcadedb.query.sql.parser.CreateDatabaseLinkStatement;
import com.arcadedb.query.sql.parser.CreateDocumentTypeStatement;
import com.arcadedb.query.sql.parser.CreateEdgeStatement;
import com.arcadedb.query.sql.parser.CreateEdgeTypeStatement;
import com.arcadedb.query.sql.parser.CreateGraphAnalyticalViewStatement;
import com.arcadedb.query.sql.parser.CreateIndexStatement;
import com.arcadedb.query.sql.parser.CreateMaterializedViewStatement;
import com.arcadedb.query.sql.parser.CreatePropertyAttributeStatement;
import com.arcadedb.query.sql.parser.CreatePropertyStatement;
import com.arcadedb.query.sql.parser.CreateTimeSeriesTypeStatement;
import com.arcadedb.query.sql.parser.CreateTriggerStatement;
import com.arcadedb.query.sql.parser.CreateVertexStatement;
import com.arcadedb.query.sql.parser.CreateVertexTypeStatement;
import com.arcadedb.query.sql.parser.DefineFunctionStatement;
import com.arcadedb.query.sql.parser.DeleteFunctionStatement;
import com.arcadedb.query.sql.parser.DeleteStatement;
import com.arcadedb.query.sql.parser.DropBucketStatement;
import com.arcadedb.query.sql.parser.DropContinuousAggregateStatement;
import com.arcadedb.query.sql.parser.DropDatabaseLinkStatement;
import com.arcadedb.query.sql.parser.DropGraphAnalyticalViewStatement;
import com.arcadedb.query.sql.parser.DropIndexStatement;
import com.arcadedb.query.sql.parser.DropMaterializedViewStatement;
import com.arcadedb.query.sql.parser.DropPropertyStatement;
import com.arcadedb.query.sql.parser.DropTriggerStatement;
import com.arcadedb.query.sql.parser.DropTypeStatement;
import com.arcadedb.query.sql.parser.EmptyStatement;
import com.arcadedb.query.sql.parser.EqualsCompareOperator;
import com.arcadedb.query.sql.parser.ExplainStatement;
import com.arcadedb.query.sql.parser.ExportDatabaseStatement;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.ExpressionStatement;
import com.arcadedb.query.sql.parser.FacetItem;
import com.arcadedb.query.sql.parser.FacetRangeItem;
import com.arcadedb.query.sql.parser.FacetsClause;
import com.arcadedb.query.sql.parser.FieldMatchPathItem;
import com.arcadedb.query.sql.parser.FindReferencesStatement;
import com.arcadedb.query.sql.parser.ForEachBlock;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.FromItem;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GroupBy;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.ILikeOperator;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.IfStatement;
import com.arcadedb.query.sql.parser.ImportDatabaseStatement;
import com.arcadedb.query.sql.parser.InCondition;
import com.arcadedb.query.sql.parser.InOperator;
import com.arcadedb.query.sql.parser.IndexIdentifier;
import com.arcadedb.query.sql.parser.InputParameter;
import com.arcadedb.query.sql.parser.InsertBody;
import com.arcadedb.query.sql.parser.InsertSetExpression;
import com.arcadedb.query.sql.parser.InsertStatement;
import com.arcadedb.query.sql.parser.InstanceofCondition;
import com.arcadedb.query.sql.parser.IsDefinedCondition;
import com.arcadedb.query.sql.parser.IsNotDefinedCondition;
import com.arcadedb.query.sql.parser.IsNotNullCondition;
import com.arcadedb.query.sql.parser.IsNullCondition;
import com.arcadedb.query.sql.parser.Json;
import com.arcadedb.query.sql.parser.JsonArray;
import com.arcadedb.query.sql.parser.JsonItem;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LetClause;
import com.arcadedb.query.sql.parser.LetItem;
import com.arcadedb.query.sql.parser.LetStatement;
import com.arcadedb.query.sql.parser.LevelZeroIdentifier;
import com.arcadedb.query.sql.parser.LikeOperator;
import com.arcadedb.query.sql.parser.Limit;
import com.arcadedb.query.sql.parser.LockStatement;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.query.sql.parser.MatchExpression;
import com.arcadedb.query.sql.parser.MatchFilter;
import com.arcadedb.query.sql.parser.MatchFilterItem;
import com.arcadedb.query.sql.parser.MatchPathItem;
import com.arcadedb.query.sql.parser.MatchPathItemFirst;
import com.arcadedb.query.sql.parser.MatchStatement;
import com.arcadedb.query.sql.parser.MatchesCondition;
import com.arcadedb.query.sql.parser.MathExpression;
import com.arcadedb.query.sql.parser.MethodCall;
import com.arcadedb.query.sql.parser.Modifier;
import com.arcadedb.query.sql.parser.MoveVertexStatement;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;
import com.arcadedb.query.sql.parser.NamedParameter;
import com.arcadedb.query.sql.parser.NeOperator;
import com.arcadedb.query.sql.parser.NearOperator;
import com.arcadedb.query.sql.parser.NeqOperator;
import com.arcadedb.query.sql.parser.NestedProjection;
import com.arcadedb.query.sql.parser.NestedProjectionItem;
import com.arcadedb.query.sql.parser.NotBlock;
import com.arcadedb.query.sql.parser.NullSafeEqualsCompareOperator;
import com.arcadedb.query.sql.parser.OrBlock;
import com.arcadedb.query.sql.parser.OrderBy;
import com.arcadedb.query.sql.parser.OrderByItem;
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.PNumber;
import com.arcadedb.query.sql.parser.ParenthesisExpression;
import com.arcadedb.query.sql.parser.PositionalParameter;
import com.arcadedb.query.sql.parser.ProfileStatement;
import com.arcadedb.query.sql.parser.Projection;
import com.arcadedb.query.sql.parser.ProjectionItem;
import com.arcadedb.query.sql.parser.RebuildGraphAnalyticalViewStatement;
import com.arcadedb.query.sql.parser.RebuildIndexStatement;
import com.arcadedb.query.sql.parser.RebuildTypeStatement;
import com.arcadedb.query.sql.parser.RecordAttribute;
import com.arcadedb.query.sql.parser.RefreshContinuousAggregateStatement;
import com.arcadedb.query.sql.parser.RefreshMaterializedViewStatement;
import com.arcadedb.query.sql.parser.RestoreDocumentStatement;
import com.arcadedb.query.sql.parser.RestoreEdgeStatement;
import com.arcadedb.query.sql.parser.RestoreVertexStatement;
import com.arcadedb.query.sql.parser.ReturnStatement;
import com.arcadedb.query.sql.parser.Rid;
import com.arcadedb.query.sql.parser.RightBinaryCondition;
import com.arcadedb.query.sql.parser.RollbackStatement;
import com.arcadedb.query.sql.parser.SchemaIdentifier;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.SetGlobalStatement;
import com.arcadedb.query.sql.parser.Skip;
import com.arcadedb.query.sql.parser.SleepStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.SuffixIdentifier;
import com.arcadedb.query.sql.parser.Timeout;
import com.arcadedb.query.sql.parser.TraverseProjectionItem;
import com.arcadedb.query.sql.parser.TraverseStatement;
import com.arcadedb.query.sql.parser.TruncateBucketStatement;
import com.arcadedb.query.sql.parser.TruncateTypeStatement;
import com.arcadedb.query.sql.parser.Unwind;
import com.arcadedb.query.sql.parser.UpdateIncrementItem;
import com.arcadedb.query.sql.parser.UpdateItem;
import com.arcadedb.query.sql.parser.UpdateOperations;
import com.arcadedb.query.sql.parser.UpdatePutItem;
import com.arcadedb.query.sql.parser.UpdateRemoveItem;
import com.arcadedb.query.sql.parser.UpdateStatement;
import com.arcadedb.query.sql.parser.Url;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.query.sql.parser.WhileBlock;
import com.arcadedb.query.sql.parser.WithinOperator;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.CollectionUtils;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * ANTLR4 visitor that builds ArcadeDB's internal AST from the SQL parse tree.
 * Transforms ANTLR's parse tree into Statement objects that are compatible
 * with the existing execution engine.
 * <p>
 * This visitor produces identical AST structures to the JavaCC parser,
 * ensuring 100% backward compatibility with existing execution planners
 * and executor steps.
 */
public class SQLASTBuilder extends SQLParserBaseVisitor<Object> {

  /**
   * Namespaces whose dotted call is ALWAYS read as a function call: {@code geo.point(x, y)} is the function {@code geo.point}
   * even when the function does not exist, so a typo ({@code ts.frist(...)}) is reported as an unknown function and not read as a
   * method call on a property called {@code ts}.
   * <p>
   * It is NOT the list of what is callable that way. Any other {@code <id>.<method>(...)} is a function call as well exactly when
   * {@code <id>.<method>} is a registered function ({@link #isNamespacedFunctionCall}), which is the question the planner needs
   * answered while it still has only the AST: an aggregate that stays an identifier carrying a method call builds no aggregation
   * step and answers one NULL per row (issue #9768). A property named like a namespace keeps its own methods ({@code
   * vector.size()}) for as long as no function is registered under that name: a registered name ({@code vector.max()}) wins
   * over the method of a property called {@code vector}, as the run-time lookup this replaced already did, and back-ticking the
   * property ({@code `vector`.max()}) makes it a property again (issue #9076).
   * <p>
   * The set is read for a single identifier before the call only. A longer chain ({@code node.relationship.exists(n)},
   * {@code apoc.text.indexOf(s, t)}) is a function call when it spells a registered function, or always when it starts with
   * {@code apoc.}; any other ({@code map.a.size()}) stays a property chain (issue #12086).
   */
  private static final Set<String> FUNCTION_NAMESPACES = Set.of("ts", "geo", "text", "math", "convert", "date", "util", "coll",
      "map", "agg", "node", "rel", "path", "create");

  /**
   * Whether the text being built holds more literals than a shape records: every statement built from it whose plans can reach
   * the execution plan cache is then kept out of it as it is built (see {@link #planned}, issue #12605).
   */
  private final boolean keepPlansOutOfTheCache;

  public SQLASTBuilder() {
    this(false);
  }

  /**
   * @param keepPlansOutOfTheCache true for a text with more literals than a shape records
   *                               ({@link LiteralParameterizer#MAX_LITERALS}), which the parser counts
   *                               on the tokens it read
   */
  public SQLASTBuilder(final boolean keepPlansOutOfTheCache) {
    this.keepPlansOutOfTheCache = keepPlansOutOfTheCache;
  }

  /**
   * Hands back a statement this builder just created, kept out of the execution plan cache when the text is a bulk one. Every
   * SELECT, UPDATE and DELETE the builder creates goes through here, at any nesting depth (a LET, a FROM subquery, the source of
   * an INSERT, the body of a script block): those are the statements a plan is cached for, and the literals can be in any of
   * them. Marking them here costs nothing for a text under the limit and needs no walk of the finished tree for one above it.
   */
  private <S extends Statement> S planned(final S statement) {
    if (keepPlansOutOfTheCache)
      statement.excludeFromPlanCache();
    return statement;
  }

  /**
   * Token indexes of every parameter that takes a sequential number ({@code ?}, {@code :name}, {@code bucket:?},
   * {@code bucket::name}), in source order. A parameter's number is its position in this array, so it follows where
   * the placeholder is WRITTEN, not the order in which the clauses happen to be visited: SKIP is built before LIMIT
   * and FROM before the projection, which numbered {@code LIMIT ? SKIP ?} backwards (issue #8434). Built on the first
   * parameter met; statements without parameters never pay for it. A builder visits exactly one parse tree (see
   * {@link SQLAntlrParser}), so the array is never stale.
   */
  private int[] sequentialParamTokenIndexes;

  /**
   * Returns the sequential number of the parameter written at {@code token}: how many sequentially numbered
   * parameters precede it in the whole parse tree (a script numbers its parameters across all its statements).
   */
  private int sequentialParamNumber(final ParserRuleContext owner, final Token token) {
    if (sequentialParamTokenIndexes == null) {
      ParseTree root = owner;
      while (root.getParent() != null)
        root = root.getParent();

      final int[][] holder = { new int[8] };
      final int count = collectSequentialParamTokens(root, holder, 0);
      sequentialParamTokenIndexes = Arrays.copyOf(holder[0], count);
    }

    // The array is sorted, as binarySearch requires: the collector is a left-to-right depth-first walk, and ANTLR adds
    // a node's children in the order their tokens were consumed, so the token indexes it meets strictly increase.
    final int number = Arrays.binarySearch(sequentialParamTokenIndexes, token.getTokenIndex());
    if (number < 0)
      throw new CommandSQLParsingException("Cannot number the parameter at '" + token.getText() + "'");
    return number;
  }

  private static int collectSequentialParamTokens(final ParseTree node, final int[][] holder, int count) {
    if (node instanceof TerminalNode terminal) {
      if (isSequentialParamToken(terminal)) {
        if (count == holder[0].length)
          holder[0] = Arrays.copyOf(holder[0], count * 2);
        holder[0][count++] = terminal.getSymbol().getTokenIndex();
      }
      return count;
    }
    for (int i = 0; i < node.getChildCount(); i++)
      count = collectSequentialParamTokens(node.getChild(i), holder, count);
    return count;
  }

  private static boolean isSequentialParamToken(final TerminalNode terminal) {
    return switch (terminal.getSymbol().getType()) {
      case SQLParser.BUCKET_NAMED_PARAM, SQLParser.BUCKET_POSITIONAL_PARAM -> true;
      // ? and :name are sequentially numbered only as an inputParameter; $1 carries its own number
      case SQLParser.HOOK -> terminal.getParent() instanceof SQLParser.InputParameterContext;
      // a literal the statement cache extracted (issue #8307) is not one the caller wrote, so it takes no number: the
      // caller's own ? and :name keep the numbers their text gives them
      case SQLParser.COLON -> terminal.getParent() instanceof SQLParser.InputParameterContext parameter
          && !isExtractedLiteral(parameter);
      default -> false;
    };
  }

  /** True for a {@code :name} parameter generated by {@link SQLLiteralParameterizer}. */
  private static boolean isExtractedLiteral(final SQLParser.InputParameterContext parameter) {
    return parameter.identifier() != null && parameter.identifier().getText().startsWith(LiteralParameterizer.PARAMETER_PREFIX);
  }

  /**
   * Pushed for a statement whose target carries no alias. {@link ArrayDeque} rejects nulls, and a marker is needed
   * rather than simply pushing nothing: a nested statement must NOT inherit the enclosing statement's alias, because
   * inside it that name still refers to the OUTER record and stripping it would silently re-point the reference at
   * the inner one.
   */
  private static final String NO_TARGET_ALIAS = "";
  /** significant digits a double can carry: a literal with no more than this stays a double (issue #8872) */
  private static final int MAX_DOUBLE_DIGITS = 17;
  /** bound on the decimal places or exponent (scale) of a literal kept as an exact BigDecimal rather than a double (issue #8872) */
  private static final int MAX_EXACT_DECIMAL_SCALE = 400;

  /** Name of the meta member of the facets JSON, which no facet may take. */
  private static final String RESERVED_FACET_ALIAS = "meta";
  /** The facet FILTERs form an int bit mask per row. */
  private static final int    MAX_FACET_FILTERS    = 31;

  /** The message of a FACETS clause written after SKIP or LIMIT; the HTTP auto-limit recognizes it so it does not append a second LIMIT. */
  public static final String FACETS_AFTER_LIMIT_MESSAGE = "FACETS must come before SKIP and LIMIT";

  /** The refusal of ALTER BUCKET, a statement the engine does not implement (issue #11796). */
  public static final String ALTER_BUCKET_NOT_SUPPORTED =
      "ALTER BUCKET is not supported: a bucket has no attribute that can be altered, and a bucket cannot be renamed. To move the "
          + "records of a bucket to another one, create the bucket and copy them with MOVE VERTEX or INSERT ... SELECT. A record "
          + "copied this way gets a new RID: rewrite the links to the old RIDs before DROP BUCKET, which deletes the source records";

  /** The refusal of TRUNCATE RECORD, a statement the engine does not implement (issue #11796). */
  public static final String TRUNCATE_RECORD_NOT_SUPPORTED =
      "TRUNCATE RECORD is not supported: use DELETE FROM <rid> to remove a record together with its index entries and edges, or "
          + "CHECK DATABASE FIX to remove a record that cannot be read and rebuild the indexes of its bucket";

  /** Target aliases of the statements currently being built, innermost first. See {@link #resolveTargetAlias}. */
  private final Deque<String> targetAliases = new ArrayDeque<>();

  /**
   * The output column names of the SELECT whose ORDER BY or GROUP BY is being built, or {@code null} everywhere
   * else. A name that appears in this set outranks the target alias for the duration - see
   * {@link #resolveTargetAlias}.
   */
  private Set<String> outputColumnNames;

  /**
   * Opens the alias scope of a statement whose target has just been built. Every {@link #pushTargetAlias} must be
   * paired with a {@link #popTargetAlias} in a finally block, so that a parse error inside one statement cannot
   * leave a stale alias in scope for the next.
   */
  private void pushTargetAlias(final FromClause target) {
    final Identifier alias = target != null && target.getItem() != null ? target.getItem().getAlias() : null;
    targetAliases.push(alias == null ? NO_TARGET_ALIAS : alias.getStringValue());
  }

  private void popTargetAlias() {
    targetAliases.pop();
  }

  /**
   * The names the projection gives its columns - the explicit {@code AS} aliases, and the expression's own text
   * where it has none. {@code null} when there is nothing to shadow the target alias with, so the common case costs
   * no set at all.
   */
  private static Set<String> outputColumnNames(final Projection projection) {
    if (projection == null || projection.getItems() == null || projection.getItems().isEmpty())
      return null;

    final Set<String> names = new HashSet<>(projection.getItems().size());
    for (final ProjectionItem item : projection.getItems()) {
      final String name = item.getProjectionAliasAsString();
      if (name != null)
        names.add(name);
    }

    return names.isEmpty() ? null : names;
  }

  /**
   * Resolves a reference qualified by the target alias of the statement being built: given {@code SELECT FROM Main m},
   * rewrites {@code m.code} into {@code code} and a bare {@code m} into {@code @this}.
   * <p>
   * The rewrite happens here, at parse time, rather than in the planner, for two reasons. It is done once per
   * statement text and then cached with the statement, so no execution pays for it; and, more importantly, the
   * planner matches index conditions syntactically, so an alias left in place does not merely cost the index - the
   * plan reads {@code m.code} as a property named {@code m} and answers the query with no rows at all (issue #7153).
   *
   * <p>
   * One shape is deliberately out of reach: the {@link #FUNCTION_NAMESPACES} fast path earlier in
   * {@link #visitIdentifierChain} matches on the literal base identifier before this runs, so aliasing a target with
   * a namespace name and then calling a method of that namespace on it ({@code SELECT FROM Foo map WHERE
   * map.get('x') = 1}) still parses as the namespaced function {@code map.get}. That ambiguity predates aliases -
   * it applies to any property named {@code map}, {@code ts}, {@code geo}, ... - and is left as is; backtick-quote
   * the alias (or the property, as in {@code `map`.values()}), or pick another name, to address the record instead.
   * The same holds for an alias called {@code apoc} followed by a longer chain: {@code SELECT FROM Foo apoc WHERE
   * apoc.name.toUpperCase() = 'X'} parses as the function {@code apoc.name.toUpperCase}, since every multi-part name that
   * starts with {@code apoc.} is a function call (issue #12086). The same back-ticks address the record.
   *
   * @return {@code expr}, rewritten in place when it was alias-qualified
   */
  private BaseExpression resolveTargetAlias(final BaseExpression expr) {
    final String alias = targetAliases.peek();
    if (alias == null || alias.isEmpty())
      return expr;

    final BaseIdentifier baseId = expr.identifier;
    if (baseId == null || baseId.suffix == null || baseId.suffix.identifier == null)
      return expr;
    if (!alias.equals(baseId.suffix.identifier.getStringValue()))
      return expr;

    final Modifier first = expr.modifier;

    // ORDER BY and GROUP BY name output columns before they name anything else, which is what SQL says and what
    // the ORDER BY step does: it resolves a bare name against the projected row. So in
    // "SELECT code AS m FROM Main m ORDER BY m" the trailing m is the column, not the target - rewriting it to
    // @this would have sorted by the whole record, silently and in no useful order. Only a bare name is claimed
    // this way: "ORDER BY m.code" still reads m as the target alias, since a column reference does not need one.
    if (first == null && outputColumnNames != null && outputColumnNames.contains(alias))
      return expr;

    if (first != null && first.suffix != null && !first.suffix.star && !first.squareBrackets && first.methodCall == null) {
      // "m.code": the qualifier adds nothing, so drop it and let the property address the record directly. This is
      // the shape the index matcher has to see.
      baseId.suffix = first.suffix;
      expr.modifier = first.next;
    } else {
      // A bare "m", or one followed by a method call, an array selector or ".*": the alias IS the record, and
      // whatever follows applies to the record itself.
      final RecordAttribute self = new RecordAttribute();
      self.setName(Property.THIS_PROPERTY);
      baseId.suffix = new SuffixIdentifier(self);
    }
    return expr;
  }

  // ENTRY POINTS

  /**
   * Main entry point for parsing a single SQL statement.
   */
  @Override
  public Statement visitParse(final SQLParser.ParseContext ctx) {
    // A text with no statement in it (empty, ';' or only comments) is an empty statement, which answers no rows
    return ctx.statement() == null ? new EmptyStatement() : (Statement) visit(ctx.statement());
  }

  /**
   * Entry point for parsing multiple SQL statements (script).
   */
  @Override
  public List<Statement> visitParseScript(final SQLParser.ParseScriptContext ctx) {
    final List<Statement> statements = new ArrayList<>();
    for (final SQLParser.ScriptStatementContext stmtCtx : ctx.scriptStatement()) {
      statements.add((Statement) visit(stmtCtx));
    }
    return statements;
  }

  /**
   * Entry point for parsing an expression.
   */
  @Override
  public Expression visitParseExpression(final SQLParser.ParseExpressionContext ctx) {
    return (Expression) visit(ctx.expression());
  }

  /**
   * Entry point for parsing a WHERE condition.
   */
  @Override
  public WhereClause visitParseCondition(final SQLParser.ParseConditionContext ctx) {
    return (WhereClause) visit(ctx.whereClause());
  }

  // QUERY STATEMENTS

  /**
   * SELECT statement rule visitor (for selectStatement grammar rule).
   * This is called when visiting a selectStatement rule directly (e.g., from INSERT...SELECT).
   */
  @Override
  public SelectStatement visitSelectStatement(final SQLParser.SelectStatementContext ctx) {
    final SelectStatement stmt = planned(new SelectStatement());

    // FROM clause. Visited before every other clause even though it is not written first: the target may declare an
    // alias, and the clauses below are the ones that reference it (issue #7153).
    if (ctx.fromClause() != null) {
      stmt.target = (FromClause) visit(ctx.fromClause());
    }

    pushTargetAlias(stmt.target);
    try {
      buildSelectClauses(stmt, ctx);
    } finally {
      popTargetAlias();
    }

    return stmt;
  }

  /**
   * Builds every SELECT clause but the target, which the two {@code selectStatement} visitors have already built and
   * whose alias is in scope for the duration of this call.
   */
  private void buildSelectClauses(final SelectStatement stmt, final SQLParser.SelectStatementContext ctx) {
    // A statement resolves names against ITS OWN output columns, never an enclosing statement's, and the enclosing
    // scope has to come back afterwards: a nested SELECT can sit inside the very ORDER BY whose scope it would
    // otherwise clear, leaving the items after it - "ORDER BY (SELECT ...), m" - to read m as the target again.
    final Set<String> enclosingOutputColumnNames = outputColumnNames;
    outputColumnNames = null;
    try {
      buildSelectClausesInScope(stmt, ctx);
    } finally {
      outputColumnNames = enclosingOutputColumnNames;
    }
  }

  private void buildSelectClausesInScope(final SelectStatement stmt, final SQLParser.SelectStatementContext ctx) {
    // Projection
    if (ctx.projection() != null) {
      stmt.projection = (Projection) visit(ctx.projection());
    }

    // LET clause
    if (ctx.letClause() != null) {
      stmt.letClause = (LetClause) visit(ctx.letClause());
    }

    // WHERE clause
    if (ctx.whereClause() != null) {
      stmt.whereClause = (WhereClause) visit(ctx.whereClause());
    }

    // GROUP BY and ORDER BY, built with the output column names in scope so that they outrank the target alias
    outputColumnNames = outputColumnNames(stmt.projection);
    try {
      if (ctx.groupBy() != null) {
        stmt.groupBy = (GroupBy) visit(ctx.groupBy());
      }

      if (ctx.orderBy() != null) {
        stmt.orderBy = (OrderBy) visit(ctx.orderBy());
      }
    } finally {
      outputColumnNames = null; // no other clause resolves against the output columns
    }

    // UNWIND clause
    if (ctx.unwind() != null) {
      stmt.unwind = (Unwind) visit(ctx.unwind());
    }

    // FACETS clause: before SKIP and LIMIT, and only on the outermost SELECT
    if (ctx.lateFacets != null)
      throw new CommandSQLParsingException(FACETS_AFTER_LIMIT_MESSAGE);
    if (ctx.facets != null) {
      requireOutermost(ctx);
      stmt.facets = visitFacetsClause(ctx.facets);
    }

    // SKIP and LIMIT clauses
    if (ctx.skip() != null) {
      stmt.skip = (Skip) visit(ctx.skip());
    }
    if (ctx.limit() != null) {
      stmt.limit = (Limit) visit(ctx.limit());
      // the order they were written in, which the rendering keeps: positional parameters are numbered by it (issue #11383)
      stmt.limitBeforeSkip = ctx.skip() != null && ctx.limit().getStart().getTokenIndex() < ctx.skip().getStart().getTokenIndex();
    }

    // TIMEOUT clause
    if (ctx.timeout() != null) {
      stmt.timeout = (Timeout) visit(ctx.timeout());
    }
  }

  /**
   * Refuses a FACETS clause on a SELECT that is not the outermost statement: a subquery, a LET, an INSERT ... SELECT or a view
   * definition. Their facets could reach no result set. The SELECT may sit under EXPLAIN, PROFILE, a script and the blocks of
   * IF, WHILE and FOREACH, which all run it as a statement of its own.
   */
  private static void requireOutermost(final SQLParser.SelectStatementContext ctx) {
    for (ParserRuleContext node = ctx.getParent(); node != null; node = node.getParent()) {
      if (node instanceof SQLParser.ParseContext || node instanceof SQLParser.ParseScriptContext)
        return;
      if (!(node instanceof SQLParser.StatementContext || node instanceof SQLParser.ScriptStatementContext
          || node instanceof SQLParser.ExplainStatementContext || node instanceof SQLParser.ProfileStatementContext
          || node instanceof SQLParser.IfStatementContext || node instanceof SQLParser.WhileStatementContext
          || node instanceof SQLParser.ForeachStatementContext))
        throw new CommandSQLParsingException("FACETS is only allowed on the outermost SELECT");
    }
  }

  @Override
  public FacetsClause visitFacetsClause(final SQLParser.FacetsClauseContext ctx) {
    final FacetsClause clause = new FacetsClause();
    final Set<String> names = new HashSet<>();
    int filters = 0;
    for (final SQLParser.FacetItemContext itemCtx : ctx.facetItem()) {
      final FacetItem item = visitFacetItem(itemCtx);
      final String name = item.getName();
      if (RESERVED_FACET_ALIAS.equals(name))
        throw new CommandSQLParsingException("facet alias '" + RESERVED_FACET_ALIAS + "' is reserved");
      if (!names.add(name))
        throw new CommandSQLParsingException("duplicate facet alias '" + name + "': give each facet its own alias");
      if (item.filter != null && ++filters > MAX_FACET_FILTERS)
        throw new CommandSQLParsingException("at most " + MAX_FACET_FILTERS + " facets may carry a FILTER");
      clause.items.add(item);
    }
    return clause;
  }

  @Override
  public FacetItem visitFacetItem(final SQLParser.FacetItemContext ctx) {
    final FacetItem item = new FacetItem();
    if (ctx.identifier() != null)
      item.alias = visitIdentifier(ctx.identifier());
    item.expression = (Expression) visit(ctx.expression());

    switch (ctx.facetBody()) {
    case SQLParser.TermsFacetContext terms -> {
      item.kind = FacetItem.Kind.TERMS;
      for (final SQLParser.FacetTermsOptionContext option : terms.facetTermsOption())
        buildFacetTermsOption(item, option);
    }
    case SQLParser.RangesFacetContext ranges -> {
      item.kind = FacetItem.Kind.RANGES;
      item.ranges = new ArrayList<>(ranges.facetRange().size());
      for (final SQLParser.FacetRangeContext rangeCtx : ranges.facetRange()) {
        final FacetRangeItem range = new FacetRangeItem();
        range.from = facetBound(rangeCtx.facetBound(0));
        range.to = facetBound(rangeCtx.facetBound(1));
        if (rangeCtx.STRING_LITERAL() != null)
          range.label = decodeStringLiteral(rangeCtx.STRING_LITERAL().getText());
        item.ranges.add(range);
      }
      if (ranges.STRING_LITERAL() != null)
        item.defaultLabel = decodeStringLiteral(ranges.STRING_LITERAL().getText());
      if (ranges.facetFilter() != null)
        item.filter = (WhereClause) visit(ranges.facetFilter().whereClause());
    }
    case SQLParser.HistogramFacetContext histogram -> {
      item.kind = FacetItem.Kind.HISTOGRAM;
      item.calendar = histogram.CALENDAR() != null;
      final SQLParser.FacetIntervalContext interval = histogram.facetInterval();
      if (interval.STRING_LITERAL() != null)
        item.interval = decodeStringLiteral(interval.STRING_LITERAL().getText());
      else if (interval.INTEGER_LITERAL() != null)
        item.interval = parseIntegerLiteral(interval.INTEGER_LITERAL().getText());
      else
        item.interval = parseFloatingPointLiteral(interval.FLOATING_POINT_LITERAL().getText());
      // BOUNDS [*, *] leaves both bounds null, so a repeated BOUNDS is told by the option, not by the fields
      boolean bounds = false;
      for (final SQLParser.FacetHistogramOptionContext option : histogram.facetHistogramOption()) {
        if (option.BOUNDS() != null) {
          checkFacetOptionOnce(item, bounds ? Boolean.TRUE : null, "BOUNDS");
          bounds = true;
        }
        buildFacetHistogramOption(item, option);
      }
    }
    case SQLParser.HierarchyFacetContext hierarchy -> {
      item.kind = FacetItem.Kind.HIERARCHY;
      for (final SQLParser.FacetHierarchyOptionContext option : hierarchy.facetHierarchyOption())
        buildFacetHierarchyOption(item, option);
    }
    case SQLParser.DistinctFacetContext distinct -> {
      item.kind = FacetItem.Kind.DISTINCT;
      if (distinct.INTEGER_LITERAL() != null)
        item.precision = parseIntegerLiteral(distinct.INTEGER_LITERAL().getText()).longValue();
      if (distinct.facetFilter() != null)
        buildFacetFilter(item, distinct.facetFilter());
    }
    case SQLParser.StatsFacetContext stats -> {
      item.kind = FacetItem.Kind.STATS;
      if (stats.facetFilter() != null)
        buildFacetFilter(item, stats.facetFilter());
    }
    default -> throw new CommandSQLParsingException("Unsupported facet: " + ctx.facetBody().getText());
    }
    return item;
  }

  private void buildFacetTermsOption(final FacetItem item, final SQLParser.FacetTermsOptionContext option) {
    if (option.TOP() != null || option.MIN_COUNT() != null) {
      buildFacetTopOrMinCount(item, option.TOP(), option.pInteger());
    } else if (option.ORDER_BY() != null) {
      checkFacetOptionOnce(item, item.orderByCount, "ORDER BY");
      item.orderByCount = option.COUNT() != null;
      if (option.ASC() != null)
        item.ascending = Boolean.TRUE;
      else if (option.DESC() != null)
        item.ascending = Boolean.FALSE;
    } else if (option.INCLUDE() != null) {
      checkFacetOptionOnce(item, item.include, "INCLUDE");
      final List<SQLParser.ExpressionContext> values = option.arrayLiteral().expression();
      item.include = new ArrayList<>(values.size());
      for (final SQLParser.ExpressionContext value : values) {
        final Expression include = (Expression) visit(value);
        // evaluated when the facets are planned (EXPLAIN included) and again per execution: a value, never a statement that runs
        if (!SqlAstInspector.allNodesMatch(include,
            node -> !(node instanceof Statement || node instanceof StatementExpression || node instanceof SubqueryExpression)))
          throw new CommandSQLParsingException(
              "FACETS INCLUDE accepts literals, input parameters and expressions without a nested statement or subquery, found: "
                  + value.getText());
        item.include.add(include);
      }
    } else if (option.MISSING() != null) {
      checkFacetOptionOnce(item, item.missing ? Boolean.TRUE : null, "MISSING");
      item.missing = true;
    } else if (option.AFTER() != null) {
      checkFacetOptionOnce(item, item.after, "AFTER");
      final Expression after = (Expression) visit(option.expression());
      // the cursor is read once per execution, before any record: a value, never something that needs a record or runs a statement
      if (!after.isLiteral(true))
        throw new CommandSQLParsingException("AFTER takes a literal or a parameter, found: " + option.expression().getText());
      item.after = after;
    } else
      buildFacetFilter(item, option.facetFilter());
  }

  private void buildFacetHierarchyOption(final FacetItem item, final SQLParser.FacetHierarchyOptionContext option) {
    if (option.TOP() != null || option.MIN_COUNT() != null)
      buildFacetTopOrMinCount(item, option.TOP(), option.pInteger());
    else
      buildFacetFilter(item, option.facetFilter());
  }

  /** Sets the TOP (when the token is given) or the MIN_COUNT of a facet option. */
  private void buildFacetTopOrMinCount(final FacetItem item, final TerminalNode top, final SQLParser.PIntegerContext value) {
    if (top != null) {
      checkFacetOptionOnce(item, item.top, "TOP");
      item.top = visitPInteger(value);
    } else {
      checkFacetOptionOnce(item, item.minCount, "MIN_COUNT");
      item.minCount = visitPInteger(value);
    }
  }

  private void buildFacetHistogramOption(final FacetItem item, final SQLParser.FacetHistogramOptionContext option) {
    if (option.TIMEZONE() != null) {
      checkFacetOptionOnce(item, item.timezone, "TIMEZONE");
      item.timezone = decodeStringLiteral(option.STRING_LITERAL().getText());
    } else if (option.OFFSET() != null) {
      checkFacetOptionOnce(item, item.offset, "OFFSET");
      item.offset = decodeStringLiteral(option.STRING_LITERAL().getText());
    } else if (option.MIN_COUNT() != null) {
      checkFacetOptionOnce(item, item.minCount, "MIN_COUNT");
      item.minCount = visitPInteger(option.pInteger());
    } else if (option.BOUNDS() != null) {
      item.boundsFrom = facetBound(option.facetBound(0));
      item.boundsTo = facetBound(option.facetBound(1));
    } else
      buildFacetFilter(item, option.facetFilter());
  }

  private void buildFacetFilter(final FacetItem item, final SQLParser.FacetFilterContext filter) {
    checkFacetOptionOnce(item, item.filter, "FILTER");
    item.filter = (WhereClause) visit(filter.whereClause());
  }

  private static void checkFacetOptionOnce(final FacetItem item, final Object current, final String option) {
    if (current != null)
      throw new CommandSQLParsingException(option + " given twice in facet '" + item.getName() + "'");
  }

  /**
   * A range or BOUNDS bound: null for {@code *}, the number or the string as written, or the input parameter.
   */
  private Object facetBound(final SQLParser.FacetBoundContext ctx) {
    if (ctx.STAR() != null)
      return null;
    if (ctx.STRING_LITERAL() != null)
      return decodeStringLiteral(ctx.STRING_LITERAL().getText());
    if (ctx.inputParameter() != null)
      return visitInputParameter(ctx.inputParameter());

    final boolean negative = ctx.MINUS() != null;
    if (ctx.FLOATING_POINT_LITERAL() != null) {
      final Number magnitude = parseFloatingPointLiteral(ctx.FLOATING_POINT_LITERAL().getText());
      return negative ? negateLiteral(magnitude) : magnitude;
    }
    final String text = ctx.INTEGER_LITERAL().getText();
    try {
      final Number magnitude = parseIntegerLiteral(text);
      return negative ? negateLiteral(magnitude) : magnitude;
    } catch (final NumberFormatException e) {
      // -9223372036854775808: only the negated literal fits a long
      if (negative)
        try {
          return parseNegatedLongLiteral(text);
        } catch (final NumberFormatException ignored) {
          // reported below
        }
      throw new CommandSQLParsingException("Invalid number in FACETS: " + (negative ? "-" : "") + text);
    }
  }

  /** The value of a quoted string literal token, without its quotes and un-escaped. */
  private static String decodeStringLiteral(final String token) {
    return BaseExpression.decode(token.substring(1, token.length() - 1));
  }

  /**
   * SELECT statement visitor (for selectStmt labeled alternative).
   * Maps to SelectStatement AST class.
   */
  @Override
  public SelectStatement visitSelectStmt(final SQLParser.SelectStmtContext ctx) {
    final SelectStatement stmt = planned(new SelectStatement());

    // Get the selectStatement context from the labeled alternative
    final SQLParser.SelectStatementContext selectCtx = ctx.selectStatement();

    // FROM clause, built first so that a target alias is in scope for every clause that can reference it (#7153)
    if (selectCtx.fromClause() != null) {
      stmt.target = (FromClause) visit(selectCtx.fromClause());
    }

    pushTargetAlias(stmt.target);
    try {
      buildSelectClauses(stmt, selectCtx);
    } finally {
      popTargetAlias();
    }

    return stmt;
  }

  /**
   * Splits the patterns of a MATCH statement into the positive ones and those a {@code NOT} keyword precedes, by walking
   * the parse tree in order and letting a {@code NOT} token flag the pattern that follows it.
   * <p>
   * The grammar is {@code MATCH matchExpression (COMMA NOT? matchExpression)*}, so the {@code NOT} tokens form a
   * sparse list: the i-th {@code NOT} is not the one that precedes the i-th pattern unless every negative pattern
   * comes last. Indexing {@code NOT(i - 1)} flagged the wrong pattern as soon as a negative pattern was followed by a
   * positive one ({@code MATCH {as:a}, NOT {as:a}-X->{}, {as:a}-Y->{as:b} RETURN a} negated the Y hop instead of the X
   * hop), and made the rendered text (issue #6999) a different statement from the one that was parsed.
   */
  private void collectMatchExpressions(final SQLParser.MatchStatementContext ctx, final List<MatchExpression> matchExpressions,
      final List<MatchExpression> notMatchExpressions) {
    if (ctx.children == null)
      return;

    boolean negated = false;
    for (final ParseTree child : ctx.children) {
      if (child instanceof TerminalNode terminal) {
        if (terminal.getSymbol().getType() == SQLParser.NOT)
          negated = true;
      } else if (child instanceof SQLParser.MatchExpressionContext exprCtx) {
        (negated ? notMatchExpressions : matchExpressions).add((MatchExpression) visit(exprCtx));
        negated = false;
      }
    }
  }

  /**
   * MATCH statement rule visitor (for matchStatement grammar rule).
   * This is called when visiting a matchStatement rule directly (e.g., from subqueries).
   */
  @Override
  public MatchStatement visitMatchStatement(final SQLParser.MatchStatementContext ctx) {
    // MATCH has no FROM target: its patterns declare their own aliases ({as: a}) and RETURN addresses them as
    // "a.property". Shadow any enclosing SELECT's target alias so it cannot rewrite those (issue #7153).
    pushTargetAlias(null);
    try {
      return buildMatchStatement(ctx);
    } finally {
      popTargetAlias();
    }
  }

  private MatchStatement buildMatchStatement(final SQLParser.MatchStatementContext ctx) {
    final MatchStatement stmt = new MatchStatement();

    // Parse match expressions (both positive and negative patterns)
    final List<MatchExpression> matchExpressions = new ArrayList<>();
    final List<MatchExpression> notMatchExpressions = new ArrayList<>();
    collectMatchExpressions(ctx, matchExpressions, notMatchExpressions);

    stmt.setMatchExpressions(matchExpressions);
    stmt.setNotMatchExpressions(notMatchExpressions);

    // Parse RETURN clause
    stmt.setReturnDistinct(ctx.DISTINCT() != null);

    // Parse return items (expressions with optional aliases and nested projections)
    final List<Expression> returnItems = new ArrayList<>();
    final List<Identifier> returnAliases = new ArrayList<>();
    final List<NestedProjection> returnNestedProjections = new ArrayList<>();

    if (CollectionUtils.isNotEmpty(ctx.matchReturnItem())) {
      for (final SQLParser.MatchReturnItemContext itemCtx : ctx.matchReturnItem()) {
        // Extract expression
        final Expression expr = (Expression) visit(itemCtx.expression());
        returnItems.add(expr);

        // Extract optional alias
        if (itemCtx.identifier() != null) {
          returnAliases.add((Identifier) visit(itemCtx.identifier()));
        } else {
          returnAliases.add(null);
        }

        // Extract optional nested projection
        if (itemCtx.nestedProjection() != null) {
          returnNestedProjections.add((NestedProjection) visit(itemCtx.nestedProjection()));
        } else {
          returnNestedProjections.add(null);
        }
      }
    }

    stmt.setReturnItems(returnItems);
    stmt.setReturnAliases(returnAliases);
    stmt.setReturnNestedProjections(returnNestedProjections);

    // Parse GROUP BY clause
    if (ctx.groupBy() != null) {
      stmt.setGroupBy((GroupBy) visit(ctx.groupBy()));
    }

    // Parse ORDER BY clause
    if (ctx.orderBy() != null) {
      stmt.setOrderBy((OrderBy) visit(ctx.orderBy()));
    }

    // Parse UNWIND clause
    if (ctx.unwind() != null) {
      stmt.setUnwind((Unwind) visit(ctx.unwind()));
    }

    // Parse SKIP clause
    if (ctx.skip() != null) {
      stmt.setSkip((Skip) visit(ctx.skip()));
    }

    // Parse LIMIT clause
    if (ctx.limit() != null) {
      stmt.setLimit((Limit) visit(ctx.limit()));
    }

    // Parse TIMEOUT clause
    if (ctx.timeout() != null) {
      stmt.timeout = (Timeout) visit(ctx.timeout());
    }

    return stmt;
  }

  /**
   * MATCH statement visitor (for matchStmt labeled alternative).
   * Maps to MatchStatement AST class.
   */
  @Override
  public MatchStatement visitMatchStmt(final SQLParser.MatchStmtContext ctx) {
    // see visitMatchStatement. Not delegated to buildMatchStatement(): that one applies LIMIT through
    // Statement.setLimit(), which drops a negative bound, while this one assigns it - a difference this change is
    // not the place to settle.
    pushTargetAlias(null);
    try {
      return buildTopLevelMatchStatement(ctx);
    } finally {
      popTargetAlias();
    }
  }

  private MatchStatement buildTopLevelMatchStatement(final SQLParser.MatchStmtContext ctx) {
    final MatchStatement stmt = new MatchStatement();

    // Get the matchStatement context from the labeled alternative
    final SQLParser.MatchStatementContext matchCtx = ctx.matchStatement();

    // Parse match expressions (both positive and negative patterns)
    final List<MatchExpression> matchExpressions = new ArrayList<>();
    final List<MatchExpression> notMatchExpressions = new ArrayList<>();
    collectMatchExpressions(matchCtx, matchExpressions, notMatchExpressions);

    stmt.setMatchExpressions(matchExpressions);
    stmt.setNotMatchExpressions(notMatchExpressions);

    // Parse RETURN clause
    stmt.setReturnDistinct(matchCtx.DISTINCT() != null);

    // Parse return items (expressions with optional aliases and nested projections)
    final List<Expression> returnItems = new ArrayList<>();
    final List<Identifier> returnAliases = new ArrayList<>();
    final List<NestedProjection> returnNestedProjections = new ArrayList<>();

    if (CollectionUtils.isNotEmpty(matchCtx.matchReturnItem())) {
      for (final SQLParser.MatchReturnItemContext itemCtx : matchCtx.matchReturnItem()) {
        // Extract expression
        final Expression expr = (Expression) visit(itemCtx.expression());
        returnItems.add(expr);

        // Extract optional alias
        if (itemCtx.identifier() != null) {
          returnAliases.add((Identifier) visit(itemCtx.identifier()));
        } else {
          returnAliases.add(null);
        }

        // Extract optional nested projection
        if (itemCtx.nestedProjection() != null) {
          returnNestedProjections.add((NestedProjection) visit(itemCtx.nestedProjection()));
        } else {
          returnNestedProjections.add(null);
        }
      }
    }

    stmt.setReturnItems(returnItems);
    stmt.setReturnAliases(returnAliases);
    stmt.setReturnNestedProjections(returnNestedProjections);

    // GROUP BY clause
    if (matchCtx.groupBy() != null) {
      stmt.setGroupBy((GroupBy) visit(matchCtx.groupBy()));
    }

    // ORDER BY clause
    if (matchCtx.orderBy() != null) {
      stmt.setOrderBy((OrderBy) visit(matchCtx.orderBy()));
    }

    // UNWIND clause
    if (matchCtx.unwind() != null) {
      stmt.setUnwind((Unwind) visit(matchCtx.unwind()));
    }

    // SKIP clause
    if (matchCtx.skip() != null) {
      stmt.setSkip((Skip) visit(matchCtx.skip()));
    }

    // LIMIT clause
    if (matchCtx.limit() != null) {
      stmt.limit = (Limit) visit(matchCtx.limit());
    }

    if (matchCtx.timeout() != null) {
      stmt.timeout = (Timeout) visit(matchCtx.timeout());
    }

    return stmt;
  }

  /**
   * Match expression visitor.
   * Handles pattern expressions like: {type:Person, as: p}.out('Friend').in('Knows'){as: f}
   * Also handles arrow syntax: {type:Person}-Friend->{as: f}<-Knows-{as: k}
   */
  @Override
  public MatchExpression visitMatchExpression(final SQLParser.MatchExpressionContext ctx) {
    final MatchExpression matchExpr = new MatchExpression();
    final List<MatchPathItem> items = new ArrayList<>();

    // Parse match path items
    if (CollectionUtils.isNotEmpty(ctx.matchPathItem())) {
      // First item becomes the origin
      if (ctx.matchPathItem().size() > 0) {
        final SQLParser.MatchPathItemContext firstItemCtx = ctx.matchPathItem(0);

        // Set origin from the first filter (if present)
        if (firstItemCtx.matchFilter() != null) {
          matchExpr.setOrigin((MatchFilter) visit(firstItemCtx.matchFilter()));
        }

        // Process methods in the first item
        if (CollectionUtils.isNotEmpty(firstItemCtx.matchMethod())) {
          for (final SQLParser.MatchMethodContext methodCtx : firstItemCtx.matchMethod()) {
            final MatchPathItem pathItem = (MatchPathItem) visit(methodCtx);
            if (pathItem != null) {
              // If this is a MultiMatchPathItem from chained method calls (not nested syntax), flatten it
              if (pathItem instanceof final MultiMatchPathItem multiItem && !((MultiMatchPathItem) pathItem).isNestedPath()) {
                // Add each sub-item as a separate path item
                if (multiItem.getItems() != null) {
                  for (final MatchPathItem subItem : multiItem.getItems()) {
                    // For MatchPathItemFirst, convert to regular MatchPathItem
                    if (subItem instanceof final MatchPathItemFirst firstSubItem) {
                      final MatchPathItem regularItem = new MatchPathItem();
                      // Convert function to method
                      if (firstSubItem.getFunction() != null) {
                        final MethodCall method = new MethodCall();
                        method.methodName = firstSubItem.getFunction().name;
                        method.params = new ArrayList<>(firstSubItem.getFunction().params);
                        regularItem.setMethod(method);
                      }
                      regularItem.setFilter(firstSubItem.getFilter());
                      items.add(regularItem);
                    } else {
                      items.add(subItem);
                    }
                  }
                  // The filter on the MultiMatchPathItem should go on the LAST item
                  if (multiItem.getFilter() != null && !items.isEmpty()) {
                    items.get(items.size() - 1).setFilter(multiItem.getFilter());
                  }
                }
              } else {
                items.add(pathItem);
              }
            }
          }
        }
      }

      // Process remaining path items
      for (int i = 1; i < ctx.matchPathItem().size(); i++) {
        final SQLParser.MatchPathItemContext itemCtx = ctx.matchPathItem(i);

        // A node written after a dot that no method leads to ({as: a}.out('E').{as: b}) joins nothing: the item it would make has no method, and
        // planning it failed with a NullPointerException
        if (itemCtx.matchFilter() != null)
          throw new CommandSQLParsingException(
              "A MATCH path item has to be a method ('.out()', '-E->', ...) followed by a node: a node written after a dot has nothing to follow: "
                  + itemCtx.getText());

        // Process methods
        if (CollectionUtils.isNotEmpty(itemCtx.matchMethod())) {
          for (final SQLParser.MatchMethodContext methodCtx : itemCtx.matchMethod()) {
            final MatchPathItem pathItem = (MatchPathItem) visit(methodCtx);
            if (pathItem != null) {
              // If this is a MultiMatchPathItem from chained method calls (not nested syntax), flatten it
              if (pathItem instanceof final MultiMatchPathItem multiItem && !((MultiMatchPathItem) pathItem).isNestedPath()) {
                // Add each sub-item as a separate path item
                if (multiItem.getItems() != null) {
                  for (final MatchPathItem subItem : multiItem.getItems()) {
                    // For MatchPathItemFirst, convert to regular MatchPathItem
                    if (subItem instanceof final MatchPathItemFirst firstSubItem) {
                      final MatchPathItem regularItem = new MatchPathItem();
                      // Convert function to method
                      if (firstSubItem.getFunction() != null) {
                        final MethodCall method = new MethodCall();
                        method.methodName = firstSubItem.getFunction().name;
                        method.params = new ArrayList<>(firstSubItem.getFunction().params);
                        regularItem.setMethod(method);
                      }
                      regularItem.setFilter(firstSubItem.getFilter());
                      items.add(regularItem);
                    } else {
                      items.add(subItem);
                    }
                  }
                  // The filter on the MultiMatchPathItem should go on the LAST item
                  if (multiItem.getFilter() != null && !items.isEmpty()) {
                    items.get(items.size() - 1).setFilter(multiItem.getFilter());
                  }
                }
              } else {
                items.add(pathItem);
              }
            }
          }
        }
      }
    }

    // The origin is what every later step of the planner starts from: a path that begins with a method or an arrow ('-E->{as: a}') has none
    if (matchExpr.getOrigin() == null)
      throw new CommandSQLParsingException("A MATCH path has to start with a node, like {as: a}: " + ctx.getText());

    matchExpr.setItems(items);
    return matchExpr;
  }

  /**
   * Match method visitor.
   * Handles: .out('Friend') or -Friend-> or <-Friend- or -Friend-
   */
  @Override
  public MatchPathItem visitMatchMethod(final SQLParser.MatchMethodContext ctx) {
    // Check if this is DOT method syntax: .out('Friend'){as:x} or .(chain){as:x}
    if (ctx.DOT() != null) {
      // Check for .(method().method(){...}) syntax - nested match path
      if (ctx.nestedMatchPath() != null) {
        // This is .(methodChain) - a nested sequence of match methods
        // Create a MultiMatchPathItem to hold the nested method chain
        final MultiMatchPathItem multiPathItem = new MultiMatchPathItem();
        multiPathItem.setNestedPath(true); // Mark as nested path - should NOT be flattened
        final SQLParser.NestedMatchPathContext nestedCtx = ctx.nestedMatchPath();

        // nestedMatchPath : nestedMatchMethod+
        // Process all nestedMatchMethod elements in the nested path
        final List<SQLParser.NestedMatchMethodContext> pathItems = nestedCtx.nestedMatchMethod();

        for (int i = 0; i < pathItems.size(); i++) {
          final MatchPathItem pathItem = (MatchPathItem) visit(pathItems.get(i));
          if (pathItem != null) {
            if (i == 0) {
              // First item should be MatchPathItemFirst
              final MatchPathItemFirst firstItem = new MatchPathItemFirst();
              // Copy method and filter from the pathItem
              firstItem.setFilter(pathItem.getFilter());
              if (pathItem.getMethod() != null) {
                // Convert MethodCall to FunctionCall for first item
                final FunctionCall funcCall = new FunctionCall();
                funcCall.name = pathItem.getMethod().methodName;
                if (pathItem.getMethod().params != null) {
                  funcCall.params = new ArrayList<>(pathItem.getMethod().params);
                }
                firstItem.setFunction(funcCall);
              }
              multiPathItem.getItems().add(firstItem);
            } else {
              // Subsequent items are regular MatchPathItem
              multiPathItem.getItems().add(pathItem);
            }
          }
        }

        // Add properties if present at the end (matchProperties for the whole nested path): {as:x, where:...}
        if (ctx.matchProperties() != null) {
          multiPathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
        }
        return multiPathItem;
      }

      // Standard .methodCall() syntax
      final Object methodObj = visit(ctx.matchMethodCall());

      // Check if the matchMethodCall is a functionCall with chained methodCalls
      // Grammar: functionCall : identifier LPAREN ... RPAREN methodCall* ...
      // If we have .out('Friend').out('Friend'), the second .out() is a methodCall chain
      if (ctx.matchMethodCall().functionCall() != null) {
        final SQLParser.FunctionCallContext funcCtx = ctx.matchMethodCall().functionCall();
        if (CollectionUtils.isNotEmpty(funcCtx.methodCall())) {
          // We have chained method calls - create MultiMatchPathItem
          final MultiMatchPathItem multiPathItem = new MultiMatchPathItem();

          // First item from the function call
          final MatchPathItemFirst firstItem = new MatchPathItemFirst();
          if (methodObj instanceof FunctionCall) {
            firstItem.setFunction((FunctionCall) methodObj);
          }
          multiPathItem.getItems().add(firstItem);

          // Additional items from methodCall chains
          for (final SQLParser.MethodCallContext methodCallCtx : funcCtx.methodCall()) {
            final MatchPathItem item = new MatchPathItem();

            // Extract method name and params from methodCall
            // methodCall: DOT identifier LPAREN (expression (COMMA expression)*)? RPAREN
            final Identifier methodName = (Identifier) visit(methodCallCtx.identifier());
            final MethodCall method = new MethodCall();
            method.methodName = methodName;

            if (CollectionUtils.isNotEmpty(methodCallCtx.expression())) {
              for (final SQLParser.ExpressionContext exprCtx : methodCallCtx.expression()) {
                method.params.add((Expression) visit(exprCtx));
              }
            }

            item.setMethod(method);
            multiPathItem.getItems().add(item);
          }

          // Add properties if present at the end
          if (ctx.matchProperties() != null) {
            multiPathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
          }
          return multiPathItem;
        }
      }

      // Check if this is a field access (.identifier) or a method call (.method())
      if (methodObj instanceof Identifier) {
        // This is .identifier (field access) - create FieldMatchPathItem
        final FieldMatchPathItem fieldPathItem = new FieldMatchPathItem();
        fieldPathItem.field = (Identifier) methodObj;

        // Add properties if present: {as:x, where:...}
        if (ctx.matchProperties() != null) {
          fieldPathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
        }
        return fieldPathItem;
      }

      // This is a method call (.method() or .function(...))
      final MatchPathItem pathItem = new MatchPathItem();
      final MethodCall method;

      if (methodObj instanceof MethodCall) {
        method = (MethodCall) methodObj;
      } else if (methodObj instanceof final FunctionCall funcCall) {
        // Convert FunctionCall to MethodCall (they have the same structure)
        method = new MethodCall();
        method.methodName = funcCall.name;
        method.params.addAll(funcCall.params);
      } else {
        throw new IllegalStateException("Unexpected method call type: " +
            (methodObj != null ? methodObj.getClass().getName() : "null"));
      }

      pathItem.setMethod(method);

      // Add properties if present: {as:x, where:...}
      if (ctx.matchProperties() != null) {
        pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
      }
      return pathItem;
    }

    // Handle anonymous arrow syntax: --> <-- --
    if (ctx.DECR() != null || (ctx.ARROW_LEFT() != null && ctx.identifier() == null)) {
      final MatchPathItem pathItem = new MatchPathItem();
      String methodName;
      // MINUS() is the list of the rule's MINUS tokens, never null: testing it for null took every -- for a --> (issue #11598)
      if (ctx.GT() != null) {
        // DECR GT = --> = outgoing
        methodName = "out";
      } else if (ctx.ARROW_LEFT() != null) {
        // ARROW_LEFT MINUS = <-- = incoming
        methodName = "in";
      } else {
        // DECR = -- = bidirectional
        methodName = "both";
      }

      final MethodCall method = new MethodCall();
      method.methodName = new Identifier(methodName);
      pathItem.setMethod(method);

      // Add properties if present: {as:x, where:...}
      if (ctx.matchProperties() != null) {
        pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
      }

      return pathItem;
    }

    // Arrow syntax with identifier: -EdgeType-> <-EdgeType- -EdgeType-
    // Determine direction based on arrow combination
    final MatchPathItem pathItem = new MatchPathItem();
    // Create a MethodCall with the edge type as parameter
    final MethodCall method = new MethodCall();
    method.methodName = new Identifier(typedArrowDirection(ctx.ARROW_LEFT() != null, ctx.ARROW_RIGHT() != null));

    // Edge type becomes the parameter (as a string literal Expression)
    final Identifier edgeLabel = (Identifier) visit(ctx.identifier());
    final BaseExpression baseExpr = new BaseExpression();
    baseExpr.string = "'" + edgeLabel.getStringValue() + "'";

    final Expression edgeTypeParam = new Expression();
    edgeTypeParam.mathExpression = baseExpr;
    method.params.add(edgeTypeParam);

    pathItem.setMethod(method);

    // Add properties if present: {as:x, where:...}
    if (ctx.matchProperties() != null) {
      pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
    }

    return pathItem;
  }

  /**
   * Direction of a typed arrow step, {@code (MINUS | ARROW_LEFT) identifier (MINUS | ARROW_RIGHT)}, which the grammar accepts in
   * both {@code matchMethod} and {@code nestedMatchMethod}: the one decision both visitors take, so a spelling cannot answer
   * different rows at the top level of a path and inside {@code .( )} (issue #11780). A head on one side only is that direction;
   * no head, or a head on both sides ({@code <-E->}, as openCypher reads {@code <-[:E]->}), is a hop in either direction.
   */
  private static String typedArrowDirection(final boolean leftArrow, final boolean rightArrow) {
    if (leftArrow == rightArrow)
      return "both";
    return leftArrow ? "in" : "out";
  }

  /**
   * Nested match method visitor.
   * Handles methods within .(chain) syntax including arrow notation.
   * Grammar alternatives:
   * - identifier LPAREN ... RPAREN matchProperties? (function call without chains)
   * - DOT identifier LPAREN ... RPAREN matchProperties? (explicit dot prefix)
   * - identifier matchProperties? (simple method name)
   * - (MINUS | ARROW_LEFT) identifier (MINUS | ARROW_RIGHT) matchProperties?
   * - DECR GT matchProperties?
   * - ARROW_LEFT MINUS matchProperties?
   * - DECR matchProperties?
   */
  @Override
  public MatchPathItem visitNestedMatchMethod(final SQLParser.NestedMatchMethodContext ctx) {
    final MatchPathItem pathItem = new MatchPathItem();

    // Check for function call syntax: identifier(...) or .identifier(...)
    if (ctx.LPAREN() != null) {
      final Identifier methodName = (Identifier) visit(ctx.identifier());
      final MethodCall method = new MethodCall();
      method.methodName = methodName;

      // Add parameters if present
      if (CollectionUtils.isNotEmpty(ctx.expression())) {
        for (final SQLParser.ExpressionContext exprCtx : ctx.expression()) {
          method.params.add((Expression) visit(exprCtx));
        }
      }

      pathItem.setMethod(method);

      // Add matchProperties if present
      if (ctx.matchProperties() != null) {
        pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
      }

      return pathItem;
    }

    // Check for arrow syntax alternatives
    // MINUS() is the list of the rule's MINUS tokens, never null: testing it for null sent the simple methodName{...} form
    // down this branch as an edge type (issue #11598)
    if (!ctx.MINUS().isEmpty() || ctx.ARROW_LEFT() != null || ctx.DECR() != null) {
      // Determine method name based on arrow direction
      String methodName;
      if (ctx.ARROW_LEFT() != null && !ctx.MINUS().isEmpty() && ctx.identifier() == null) {
        // <-- : anonymous incoming edge
        methodName = "in";
      } else if (ctx.DECR() != null && ctx.GT() != null) {
        // --> : anonymous outgoing edge
        methodName = "out";
      } else if (ctx.DECR() != null && ctx.GT() == null) {
        // -- : anonymous bidirectional edge
        methodName = "both";
      } else {
        // -EdgeType->, <-EdgeType-, -EdgeType- or <-EdgeType->: the same decision as the top level of a path (issue #11780)
        methodName = typedArrowDirection(ctx.ARROW_LEFT() != null, ctx.ARROW_RIGHT() != null);
      }

      // Create a MethodCall
      final MethodCall method = new MethodCall();
      method.methodName = new Identifier(methodName);

      // Edge type becomes the parameter if identifier is present
      if (ctx.identifier() != null) {
        final Identifier edgeLabel = (Identifier) visit(ctx.identifier());
        final BaseExpression baseExpr = new BaseExpression();
        baseExpr.string = "'" + edgeLabel.getStringValue() + "'";

        final Expression edgeTypeParam = new Expression();
        edgeTypeParam.mathExpression = baseExpr;
        method.params.add(edgeTypeParam);
      }

      pathItem.setMethod(method);

      // Add properties if present
      if (ctx.matchProperties() != null) {
        pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
      }
    } else if (ctx.identifier() != null) {
      // Simple identifier without parentheses: methodName{...}
      final Identifier methodName = (Identifier) visit(ctx.identifier());
      final MethodCall method = new MethodCall();
      method.methodName = methodName;
      pathItem.setMethod(method);

      // Add matchProperties if present
      if (ctx.matchProperties() != null) {
        pathItem.setFilter((MatchFilter) visit(ctx.matchProperties()));
      }
    }

    return pathItem;
  }

  /**
   * Match method call visitor.
   * Handles: functionCall | identifier (method name part of .out('Friend'))
   */
  @Override
  public Object visitMatchMethodCall(final SQLParser.MatchMethodCallContext ctx) {
    if (ctx.functionCall() != null) {
      return visit(ctx.functionCall());
    }
    if (ctx.identifier() != null) {
      return visit(ctx.identifier());
    }
    return null;
  }

  /**
   * Match properties visitor.
   * Handles: {type: Person, as: p, where: (name='John')}
   */
  @Override
  public MatchFilter visitMatchProperties(final SQLParser.MatchPropertiesContext ctx) {
    final MatchFilter filter = new MatchFilter();

    // Handle filter items in braces: {type: Person, as: p, where: (name='John')}
    if (CollectionUtils.isNotEmpty(ctx.matchFilterItem())) {
      for (final SQLParser.MatchFilterItemContext itemCtx : ctx.matchFilterItem()) {
        final MatchFilterItem item = (MatchFilterItem) visit(itemCtx);
        filter.items.add(item);
      }
    }

    return filter;
  }

  /**
   * Match filter visitor.
   * Handles: identifier | functionCall | {type: Person, as: p}
   */
  @Override
  public MatchFilter visitMatchFilter(final SQLParser.MatchFilterContext ctx) {
    final MatchFilter filter = new MatchFilter();

    // Handle function call (e.g., out(), in(), both())
    if (ctx.functionCall() != null) {
      // For function calls in MATCH, we don't store them in filter items
      // They will be handled by execution planner
      // Just return an empty filter for now
      return filter;
    }

    // Handle identifier (e.g., edge type name)
    if (ctx.identifier() != null) {
      // For simple identifiers, create a filter item
      // This represents an edge type or pattern name
      return filter;
    }

    // Handle properties: {type: Person, as: p, where: (name='John')}
    if (ctx.matchProperties() != null) {
      return (MatchFilter) visit(ctx.matchProperties());
    }

    return filter;
  }

  /**
   * Match filter item key visitor.
   * Handles property names in match filter items (including keywords).
   */
  @Override
  public Identifier visitMatchFilterItemKey(final SQLParser.MatchFilterItemKeyContext ctx) {
    // Handle keyword tokens as identifiers
    final String keywordText;
    if (ctx.TYPE() != null) {
      keywordText = "type";
    } else if (ctx.TYPES() != null) {
      keywordText = "types";
    } else if (ctx.BUCKET() != null) {
      keywordText = "bucket";
    } else if (ctx.AS() != null) {
      keywordText = "as";
    } else if (ctx.WHERE() != null) {
      keywordText = "where";
    } else if (ctx.WHILE() != null) {
      keywordText = "while";
    } else if (ctx.MAXDEPTH() != null) {
      keywordText = "maxdepth";
    } else if (ctx.OPTIONAL() != null) {
      keywordText = "optional";
    } else if (ctx.RID() != null) {
      keywordText = "rid";
    } else if (ctx.PATH_ALIAS() != null) {
      keywordText = "pathAlias";
    } else if (ctx.DEPTH_ALIAS() != null) {
      keywordText = "depthAlias";
    } else {
      throw new IllegalStateException("Unexpected matchFilterItemKey token");
    }

    return new Identifier(keywordText);
  }

  /**
   * Match filter item visitor.
   * Handles individual filter properties: identifier COLON expression
   * Examples: type: Person, as: p, where: (name='John'), maxdepth: 3
   */
  @Override
  public MatchFilterItem visitMatchFilterItem(final SQLParser.MatchFilterItemContext ctx) {
    final MatchFilterItem item = new MatchFilterItem();

    // Handle special case for BUCKET_IDENTIFIER (bucket:name) and BUCKET_NUMBER_IDENTIFIER (bucket:123)
    if (ctx.BUCKET_IDENTIFIER() != null) {
      // Extract the bucket name from the token (after the colon)
      final String tokenText = ctx.BUCKET_IDENTIFIER().getText();
      final String bucketName = tokenText.substring(7); // Remove "bucket:" prefix
      item.bucketName = new Identifier(bucketName);

      // Expression is optional for these special tokens
      if (ctx.expression() != null) {
        // This shouldn't normally happen for bucket identifier, but handle it
      }
      return item;
    }

    if (ctx.BUCKET_NUMBER_IDENTIFIER() != null) {
      // Extract the bucket number from the token (after the colon)
      final String tokenText = ctx.BUCKET_NUMBER_IDENTIFIER().getText();
      final String bucketNumStr = tokenText.substring(7); // Remove "bucket:" prefix
      item.bucketId = new PInteger().setValue(parseIntegerClause(bucketNumStr));
      return item;
    }

    // Get the key (could be identifier or keyword token)
    final Identifier key;
    final Object keyObj = visit(ctx.matchFilterItemKey());
    if (keyObj instanceof Identifier) {
      key = (Identifier) keyObj;
    } else {
      // Shouldn't happen with current grammar, but handle gracefully
      throw new IllegalStateException("Unexpected matchFilterItemKey type: " +
          (keyObj != null ? keyObj.getClass().getName() : "null"));
    }

    final Object valueObj = visit(ctx.expression());

    final String keyName = key.getStringValue().toLowerCase(Locale.ROOT);

    // Map the key to the appropriate field
    switch (keyName) {
    case "type":
      item.typeName = (Expression) valueObj;
      break;
    case "types":
      item.typeNames = (Expression) valueObj;
      break;
    case "bucket":
      // Could be bucket name (identifier) or bucket id (integer)
      if (valueObj instanceof PInteger) {
        item.bucketId = (PInteger) valueObj;
      } else if (valueObj instanceof final Expression expr) {
        if (expr.mathExpression instanceof final BaseExpression baseExpr) {
          if (baseExpr.number instanceof PInteger) {
            item.bucketId = (PInteger) baseExpr.number;
          } else if (baseExpr.identifier != null) {
            // Extract the Identifier directly to avoid backtick escaping via toString()
            final Object suffix = baseExpr.identifier.suffix;
            if (suffix instanceof final SuffixIdentifier si && si.identifier != null) {
              item.bucketName = si.identifier;
            }
          }
        }
      }
      if (item.bucketId == null && item.bucketName == null) {
        throw new CommandSQLParsingException("MATCH bucket filter must be an integer ID or an identifier, got: " + valueObj);
      }
      break;
    case "rid":
      if (valueObj instanceof Rid) {
        item.rid = (Rid) valueObj;
      } else if (valueObj instanceof final Expression expr) {
        if (expr.rid != null) {
          // Literal RID such as #13:32960 - visitRidLiteral wraps the Rid in an Expression
          item.rid = expr.rid;
        } else {
          // Parameterized or computed RID such as :rid - keep the expression and resolve it against
          // the command context at plan time (Rid.toRecordId)
          final Rid computed = new Rid();
          computed.expression = expr;
          item.rid = computed;
        }
      } else {
        throw new CommandSQLParsingException(
            "MATCH rid filter must be a RID or an expression evaluating to a RID, got: " + valueObj);
      }
      break;
    case "as":
      // Extract identifier name from the expression
      if (valueObj instanceof BaseIdentifier) {
        // Create Identifier from the string representation
        final StringBuilder sb = new StringBuilder();
        ((BaseIdentifier) valueObj).toString(Collections.emptyMap(), sb);
        item.alias = new Identifier(sb.toString());
      } else if (valueObj instanceof final BaseExpression baseExpr) {
        if (baseExpr.identifier != null) {
          final StringBuilder sb = new StringBuilder();
          baseExpr.identifier.toString(Collections.emptyMap(), sb);
          item.alias = new Identifier(sb.toString());
        } else {
          item.alias = new Identifier(valueObj.toString().replace("'", ""));
        }
      } else {
        // If value is a string literal, extract the alias name
        item.alias = new Identifier(valueObj.toString().replace("'", ""));
      }
      break;
    case "where":
      item.filter = toMatchCondition(valueObj, "where");
      break;
    case "while":
      item.whileCondition = toMatchCondition(valueObj, "while");
      break;
    case "maxdepth":
      if (valueObj instanceof PInteger) {
        item.maxDepth = (PInteger) valueObj;
      } else if (valueObj instanceof final BaseExpression baseExpr) {
        if (baseExpr.number instanceof PInteger) {
          item.maxDepth = (PInteger) baseExpr.number;
        }
      } else if (valueObj instanceof final Expression expr) {
        if (expr.mathExpression instanceof final BaseExpression baseExpr) {
          if (baseExpr.number instanceof PInteger) {
            item.maxDepth = (PInteger) baseExpr.number;
          }
        }
      }
      break;
    case "depth":
      // depth can be an ArrayRangeSelector like depth: [0..3]
      if (valueObj instanceof ArrayRangeSelector) {
        item.depth = (ArrayRangeSelector) valueObj;
      } else if (valueObj instanceof BaseExpression) {
        // Try to extract range from expression
        // For now, just skip if it's not already an ArrayRangeSelector
      }
      break;
    case "optional":
      item.optional = true;
      break;
    case "depthalias":
      // Extract identifier name from the expression
      if (valueObj instanceof BaseIdentifier) {
        final StringBuilder sb = new StringBuilder();
        ((BaseIdentifier) valueObj).toString(Collections.emptyMap(), sb);
        item.depthAlias = new Identifier(sb.toString());
      } else if (valueObj instanceof final BaseExpression baseExpr) {
        if (baseExpr.identifier != null) {
          final StringBuilder sb = new StringBuilder();
          baseExpr.identifier.toString(Collections.emptyMap(), sb);
          item.depthAlias = new Identifier(sb.toString());
        }
      } else if (valueObj instanceof final Expression expr) {
        if (expr.mathExpression instanceof final BaseExpression baseExpr) {
          if (baseExpr.identifier != null) {
            final StringBuilder sb = new StringBuilder();
            baseExpr.identifier.toString(Collections.emptyMap(), sb);
            item.depthAlias = new Identifier(sb.toString());
          }
        }
      }
      break;
    case "pathalias":
      // Extract identifier name from the expression
      if (valueObj instanceof BaseIdentifier) {
        final StringBuilder sb = new StringBuilder();
        ((BaseIdentifier) valueObj).toString(Collections.emptyMap(), sb);
        item.pathAlias = new Identifier(sb.toString());
      } else if (valueObj instanceof final BaseExpression baseExpr) {
        if (baseExpr.identifier != null) {
          final StringBuilder sb = new StringBuilder();
          baseExpr.identifier.toString(Collections.emptyMap(), sb);
          item.pathAlias = new Identifier(sb.toString());
        }
      } else if (valueObj instanceof final Expression expr) {
        if (expr.mathExpression instanceof final BaseExpression baseExpr) {
          if (baseExpr.identifier != null) {
            final StringBuilder sb = new StringBuilder();
            baseExpr.identifier.toString(Collections.emptyMap(), sb);
            item.pathAlias = new Identifier(sb.toString());
          }
        }
      }
      break;
    default:
      // Unknown key - ignore or log warning
      break;
    }

    return item;
  }

  /**
   * TRAVERSE statement visitor.
   * Maps to TraverseStatement AST class.
   */
  @Override
  public TraverseStatement visitTraverseStmt(final SQLParser.TraverseStmtContext ctx) {
    final TraverseStatement stmt = new TraverseStatement();

    // Get the traverseStatement context from the labeled alternative
    final SQLParser.TraverseStatementContext traverseCtx = ctx.traverseStatement();

    // FROM clause (required), built first so that its alias - and only its alias - is in scope for the projections
    // and the WHILE clause below. A TRAVERSE nested in an aliased SELECT must not inherit that SELECT's alias: the
    // name would still refer to the outer record (issue #7153).
    if (traverseCtx.fromClause() != null) {
      stmt.setTarget((FromClause) visit(traverseCtx.fromClause()));
    }

    pushTargetAlias(stmt.getTarget());
    try {
      buildTraverseClauses(stmt, traverseCtx);
    } finally {
      popTargetAlias();
    }

    return stmt;
  }

  /**
   * Builds every TRAVERSE clause but the target, whose alias is in scope for the duration of this call.
   */
  private void buildTraverseClauses(final TraverseStatement stmt, final SQLParser.TraverseStatementContext traverseCtx) {
    // Parse projection items (optional)
    final List<TraverseProjectionItem> projections = new ArrayList<>();
    if (CollectionUtils.isNotEmpty(traverseCtx.traverseProjectionItem())) {
      for (final SQLParser.TraverseProjectionItemContext itemCtx : traverseCtx.traverseProjectionItem()) {
        final TraverseProjectionItem item = (TraverseProjectionItem) visit(itemCtx);
        projections.add(item);
      }
    }
    stmt.setProjections(projections);

    // MAXDEPTH clause (optional)
    if (traverseCtx.pInteger() != null) {
      stmt.setMaxDepth((PInteger) visit(traverseCtx.pInteger()));
    }

    // WHILE clause (optional)
    if (traverseCtx.whereClause() != null) {
      stmt.setWhileClause((WhereClause) visit(traverseCtx.whereClause()));
    }

    // LIMIT clause (optional)
    if (traverseCtx.limit() != null) {
      stmt.limit = (Limit) visit(traverseCtx.limit());
    }

    // STRATEGY clause (optional)
    if (traverseCtx.DEPTH_FIRST() != null) {
      stmt.setStrategy(TraverseStatement.Strategy.DEPTH_FIRST);
    } else if (traverseCtx.BREADTH_FIRST() != null) {
      stmt.setStrategy(TraverseStatement.Strategy.BREADTH_FIRST);
    }

    // TIMEOUT clause (optional)
    if (traverseCtx.timeout() != null) {
      stmt.timeout = (Timeout) visit(traverseCtx.timeout());
    }
  }

  /**
   * Traverse projection item visitor.
   * Handles individual projection items in TRAVERSE statement.
   */
  @Override
  public TraverseProjectionItem visitTraverseProjectionItem(final SQLParser.TraverseProjectionItemContext ctx) {
    final TraverseProjectionItem item = new TraverseProjectionItem();

    // Expression (required) - convert to BaseIdentifier
    if (ctx.expression() != null) {
      final Object exprObj = visit(ctx.expression());
      // TraverseProjectionItem expects a BaseIdentifier
      if (exprObj instanceof BaseIdentifier) {
        item.base = (BaseIdentifier) exprObj;
      } else if (exprObj instanceof Expression expr) {
        // Expression.mathExpression contains the actual expression data
        if (expr.mathExpression instanceof BaseExpression baseExpr) {
          if (baseExpr.identifier != null) {
            item.base = baseExpr.identifier;
            // Also carry over any modifier from the BaseExpression
            item.modifier = baseExpr.modifier;
          }
        }
      } else if (exprObj instanceof BaseExpression baseExpr) {
        // Direct BaseExpression (shouldn't happen, but handle it)
        if (baseExpr.identifier != null) {
          item.base = baseExpr.identifier;
          item.modifier = baseExpr.modifier;
        }
      }
      // If we still don't have a base, create a simple one
      if (item.base == null) {
        item.base = new BaseIdentifier();
      }
    }

    // Optional alias is handled by the modifier system in TraverseProjectionItem
    // For now, we'll let the execution planner handle alias mapping

    return item;
  }

  public Projection visitProjection(final SQLParser.ProjectionContext ctx) {
    final Projection projection = new Projection();

    // DISTINCT flag
    final boolean distinct = ctx.DISTINCT() != null;

    // Projection items
    final List<ProjectionItem> items = new ArrayList<>();

    // * wildcards, at any position of the list (issue #11570), go first: Projection.toString renders them first and
    // calculateSingle applies the items in order, so an explicit item overwrites a same-named column of the record whether the
    // * was written before or after it, and the statement means the same as its rendering
    for (int i = 0; i < ctx.STAR().size(); i++) {
      final ProjectionItem item = new ProjectionItem();
      item.setAll(true);
      items.add(item);
    }

    // Handle projection item list
    if (CollectionUtils.isNotEmpty(ctx.projectionItem())) {
      for (final SQLParser.ProjectionItemContext itemCtx : ctx.projectionItem()) {
        items.add((ProjectionItem) visit(itemCtx));
      }
    }

    // Set items and distinct flag directly
    projection.items = items;
    projection.distinct = distinct;

    return projection;
  }

  /**
   * Projection item visitor.
   * Handles individual projection items with optional aliases.
   */
  @Override
  public ProjectionItem visitProjectionItem(final SQLParser.ProjectionItemContext ctx) {
    final ProjectionItem item = new ProjectionItem();

    // BANG (exclude flag) - e.g., !surname
    if (ctx.BANG() != null)
      item.exclude = true;

    // Expression
    item.expression = (Expression) visit(ctx.expression());

    // Nested projection (e.g., {field1, field2})
    if (ctx.nestedProjection() != null) {
      item.nestedProjection = (NestedProjection) visit(ctx.nestedProjection());
    } else {
      // The nested projection might have been parsed as a modifier on the expression
      // (e.g., elem1:{*} where :{*} becomes a modifier). Extract it and remove from
      // the modifier chain so it doesn't appear in the expression's toString().
      item.nestedProjection = extractNestedProjectionFromExpression(item.expression);
    }
    // Note: For array concat expressions (||), nested projections are handled directly
    // on the ArrayConcatExpressionElement objects in visitArrayConcat, not here.

    // Alias (AS? identifier)
    if (ctx.identifier() != null)
      item.alias = optionalAsAlias(ctx.identifier(), ctx.AS());

    return item;
  }

  /**
   * Extracts nested projection from expression's modifier chain if present.
   * Nested projections can be parsed as modifiers when they appear after function calls,
   * e.g., list({'x':1}):{x} where :{x} becomes a modifier instead of a separate nested projection.
   * Also handles binary operations like list({'x':1}):{x} || [] where the nested projection
   * is on the left operand.
   */
  private NestedProjection extractNestedProjectionFromExpression(final Expression expression) {
    if (expression == null) {
      return null;
    }

    // Try to extract from mathExpression if it's a BaseExpression
    if (expression.mathExpression instanceof BaseExpression baseExpr) {
      final NestedProjection result = extractNestedProjectionFromBaseExpression(baseExpr);
      if (result != null) {
        return result;
      }
    }

    // Try to extract from arrayConcatExpression (|| operator)
    if (expression.arrayConcatExpression != null) {
      final ArrayConcatExpression arrayConcat = expression.arrayConcatExpression;
      final List<ArrayConcatExpressionElement> children = arrayConcat.getChildExpressions();
      if (children != null && !children.isEmpty()) {
        // Check the first child expression
        final ArrayConcatExpressionElement firstElement = children.get(0);
        // Recursively extract from the first element
        final NestedProjection result = extractNestedProjectionFromExpression(firstElement);
        return result;
      }
    }

    return null;
  }

  /**
   * Extracts nested projection from an Expression's modifier chain.
   * Overloaded version that handles Expression wrappers.
   */
  private NestedProjection extractNestedProjectionFromBaseExpression(final Expression expression) {
    if (expression == null || expression.mathExpression == null) {
      return null;
    }

    if (expression.mathExpression instanceof BaseExpression baseExpr) {
      return extractNestedProjectionFromBaseExpression(baseExpr);
    }

    return null;
  }

  /**
   * Extracts nested projection from a BaseExpression's modifier chain.
   */
  private NestedProjection extractNestedProjectionFromBaseExpression(final BaseExpression baseExpr) {
    if (baseExpr == null || baseExpr.modifier == null) {
      return null;
    }

    // Find the last modifier with nestedProjection
    Modifier prev = null;
    Modifier current = baseExpr.modifier;
    Modifier lastNested = null;
    Modifier prevNested = null;

    while (current != null) {
      if (current.nestedProjection != null) {
        lastNested = current;
        prevNested = prev;
      }
      prev = current;
      current = current.next;
    }

    // If we found a nested projection modifier, extract it
    if (lastNested != null) {
      // Remove it from the chain
      if (prevNested != null) {
        prevNested.next = lastNested.next;
      } else {
        // It's the first modifier
        baseExpr.modifier = lastNested.next;
      }

      return lastNested.nestedProjection;
    }

    return null;
  }

  /**
   * Nested projection visitor (e.g., :{field1, field2}).
   */
  @Override
  public NestedProjection visitNestedProjection(final SQLParser.NestedProjectionContext ctx) {
    final NestedProjection nestedProjection = new NestedProjection();

    @SuppressWarnings("unchecked")
    final List<NestedProjectionItem> includeItems =
        nestedProjection.includeItems;
    @SuppressWarnings("unchecked")
    final List<NestedProjectionItem> excludeItems =
        nestedProjection.excludeItems;

    for (final SQLParser.NestedProjectionItemContext itemCtx : ctx.nestedProjectionItem()) {
      final NestedProjectionItem item = (NestedProjectionItem) visit(itemCtx);
      final boolean isExclude = item.exclude;
      final boolean isStar = item.star;

      if (isStar)
        nestedProjection.starItem = item;
      else if (isExclude)
        excludeItems.add(item);
      else
        includeItems.add(item);
    }

    return nestedProjection;
  }

  /**
   * Nested projection item visitor.
   */
  @Override
  public NestedProjectionItem visitNestedProjectionItem(final SQLParser.NestedProjectionItemContext ctx) {
    final NestedProjectionItem item = new NestedProjectionItem();

    // STAR
    if (ctx.STAR() != null && ctx.expression() == null)
      item.star = true;

    // BANG (exclude)
    if (ctx.BANG() != null)
      item.exclude = true;

    // Expression
    if (ctx.expression() != null)
      item.expression = (Expression) visit(ctx.expression());

    // Right wildcard (expression followed by *)
    if (ctx.expression() != null && ctx.STAR() != null) {
      // The wildcard is a prefix of property NAMES (NestedProjectionItem.matches): on anything but a plain property name,
      // such as `a.b*` or `f()*`, no property can ever match it
      if (!item.expression.isBaseIdentifier())
        throw new CommandSQLParsingException(
            "The wildcard projection item '" + ctx.expression().getText() + "*' is not valid: a wildcard must follow a plain property name prefix");
      item.rightWildcard = true;
    }

    // Nested expansion
    if (ctx.nestedProjection() != null)
      item.expansion = (NestedProjection) visit(ctx.nestedProjection());

    // Alias
    if (ctx.identifier() != null) {
      // A prefix wildcard names any number of properties, each projected under its own name: one alias cannot name them all
      if (item.rightWildcard && !item.exclude)
        throw new CommandSQLParsingException(
            "Alias '" + ctx.identifier().getText() + "' is not allowed on the wildcard projection item '" + ctx.expression().getText()
                + "*': the wildcard can match several properties, each projected under its own name");
      item.alias = (Identifier) visit(ctx.identifier());
    }

    return item;
  }

  /**
   * FROM clause visitor.
   */
  @Override
  public FromClause visitFromClause(final SQLParser.FromClauseContext ctx) {
    final FromClause fromClause = new FromClause();

    // FROM item - get the first one (JavaCC uses single item)
    if (ctx.fromItem() != null) {
      fromClause.item = (FromItem) visit(ctx.fromItem());
    }

    return fromClause;
  }

  /**
   * FROM identifier visitor (e.g., FROM User or FROM User AS u).
   */
  @Override
  public FromItem visitFromIdentifier(final SQLParser.FromIdentifierContext ctx) {
    final FromItem fromItem = new FromItem();

    // The first identifier is the FROM target; a second one is the target alias (FROM User u / FROM User AS u).
    // The alias is consumed by resolveTargetAlias(), which rewrites every "u.property" reference in the rest of
    // the statement into a plain "property" so that it addresses the record the target yields (issue #7153).
    if (ctx.identifier() != null && !ctx.identifier().isEmpty()) {
      fromItem.identifier = (Identifier) visit(ctx.identifier(0));
      if (ctx.identifier().size() > 1)
        fromItem.alias = optionalAsAlias(ctx.identifier(1), ctx.AS());
    }

    // Handle modifiers if present - chain them using modifier.next
    fromItem.modifier = buildModifierChain(ctx.modifier());

    return fromItem;
  }

  /**
   * Builds the alias of an {@code AS? identifier} position (a FROM target, a projection item, an UNWIND item), refusing a
   * clause keyword written without {@code AS} (issue #13439).
   * <p>
   * The {@code identifier} rule accepts WHERE, LIMIT, SKIP, OFFSET, FETCH, WHILE, RETURNING and AS as names, and a lone ORDER or GROUP
   * is a plain identifier because only "ORDER BY" and "GROUP BY" are tokens. So a clause that lost its body was read as the
   * alias of what precedes it and the statement ran without the clause: {@code DELETE FROM person WHERE} deleted every record,
   * {@code DELETE FROM person WHERE LIMIT 1} an arbitrary one, {@code UPDATE person SET a = 1 RETURN AFTER a WHERE} updated
   * them all. Refused here, before anything executes, those statements are the syntax error they are in standard SQL, where
   * these words are reserved. With AS, or quoted with backticks, they are aliases as before; the price is the statement that
   * really meant one as a bare alias ({@code SELECT FROM person where WHERE age = 20}), which now needs either.
   */
  private Identifier optionalAsAlias(final SQLParser.IdentifierContext alias, final TerminalNode as) {
    if (as == null && isBareClauseKeyword(alias.getStart()))
      throw new CommandSQLParsingException(
          "Syntax error: '" + alias.getText() + "' is a clause keyword, so written without AS it is read as an alias of what precedes it and the clause it stands for is lost. "
              + "Complete the clause, or to use it as an alias write AS " + alias.getText() + " or quote it with backticks");
    return (Identifier) visit(alias);
  }

  /**
   * Refuses a projection item of an UPDATE or DELETE RETURN or RETURNING that is a clause keyword written without {@code AS}
   * (issue #13439). The RETURN BEFORE|AFTER|COUNT projection is optional and the clauses come right after it, and RETURNING is
   * the last clause of the statement, so in {@code UPDATE person SET a = 1 RETURN AFTER WHERE} or {@code DELETE FROM person
   * RETURNING WHERE} the dangling WHERE is not an alias: it is read as the property to return, and the statement runs on every
   * record. The same reading wins over the clause when the condition is a bare property, {@code RETURN AFTER WHERE active}: the
   * item is the property WHERE aliased {@code active}, and the clause is dropped. With AS, with backticks, or as part of a longer
   * expression, the word is a property as before.
   */
  private static void refuseBareClauseKeywordAsReturnItem(final SQLParser.ProjectionContext projection) {
    for (final SQLParser.ProjectionItemContext item : projection.projectionItem()) {
      final SQLParser.ExpressionContext expression = item.expression();
      if (item.BANG() != null || item.AS() != null || item.nestedProjection() != null || expression.getStart() != expression.getStop()
          || !isBareClauseKeyword(expression.getStart()))
        continue;

      final String keyword = expression.getText();
      if (item.identifier() == null)
        throw new CommandSQLParsingException("Syntax error: '" + keyword
            + "' is a clause keyword and nothing valid follows it, so it would be read as the property to return and the clause ignored. "
            + "Complete the clause, or to return a property with that name quote it with backticks");

      final String name = item.identifier().getText();
      throw new CommandSQLParsingException("Syntax error: '" + keyword + "' is a clause keyword followed by '" + name
          + "', so it would be read as the property to return under the name '" + name + "' and the clause ignored. "
          + "If it starts a clause, write a condition that is more than a bare name (for example " + keyword + " " + name
          + " = true); to return a property with that name quote it with backticks or write AS");
    }
  }

  /**
   * The words that start a clause after a FROM target or a projection and that the {@code identifier} rule accepts as a name too.
   * Every such clause start of the grammar belongs here: FETCH is the LIMIT spelling of issue #13772.
   */
  private static boolean isBareClauseKeyword(final Token token) {
    return switch (token.getType()) {
      case SQLParser.WHERE, SQLParser.LIMIT, SQLParser.SKIP_KW, SQLParser.OFFSET, SQLParser.FETCH, SQLParser.WHILE, SQLParser.RETURNING,
           SQLParser.AS -> true;
      // ORDER and GROUP are keywords only together with BY (ORDER_BY, GROUP_BY): alone they are plain identifiers. A quoted
      // one is a QUOTED_IDENTIFIER and never gets here
      case SQLParser.IDENTIFIER -> "ORDER".equalsIgnoreCase(token.getText()) || "GROUP".equalsIgnoreCase(token.getText());
      default -> false;
    };
  }

  /**
   * FROM RIDs visitor (e.g., FROM #12:1, #12:2).
   */
  @Override
  public FromItem visitFromRids(final SQLParser.FromRidsContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.rids = ridsOf(ctx);
    return fromItem;
  }

  /**
   * FROM RID array visitor (e.g., FROM [#12:1, #12:2]).
   */
  @Override
  public FromItem visitFromRidArray(final SQLParser.FromRidArrayContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.rids = ridsOf(ctx);
    return fromItem;
  }

  /**
   * The RIDs of a FROM list, in order. The list is one pass over the children of the rule, in a list of the size the RIDs and their
   * commas leave: it is the target of statements with thousands of them, parsed on every execution (issue #13239).
   */
  private List<Rid> ridsOf(final ParserRuleContext list) {
    final int children = list.getChildCount();
    final List<Rid> rids = new ArrayList<>(children / 2 + 1);
    for (int i = 0; i < children; i++)
      if (list.getChild(i) instanceof SQLParser.RidContext rid)
        rids.add(visitRid(rid));
    return rids;
  }

  /**
   * FROM empty array visitor (e.g., FROM [] or TO []).
   * Returns a FromItem with an empty rids list, which produces zero results.
   */
  @Override
  public FromItem visitFromEmptyArray(final SQLParser.FromEmptyArrayContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.rids = new ArrayList<>();
    return fromItem;
  }

  /**
   * FROM parameter array visitor (e.g., FROM [:param1, :param2]).
   */
  @Override
  public FromItem visitFromParamArray(final SQLParser.FromParamArrayContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.inputParams = new ArrayList<>();

    for (final SQLParser.InputParameterContext paramCtx : ctx.inputParameter()) {
      fromItem.inputParams.add((InputParameter) visit(paramCtx));
    }

    return fromItem;
  }

  /**
   * FROM single parameter visitor (e.g., FROM :rid or FROM ?).
   */
  @Override
  public FromItem visitFromParam(final SQLParser.FromParamContext ctx) {
    final FromItem fromItem = new FromItem();
    // Use inputParam (singular) for single parameter - this is what TraverseExecutionPlanner expects
    fromItem.inputParam = (InputParameter) visit(ctx.inputParameter());
    return fromItem;
  }

  /**
   * FROM bucket visitor (e.g., FROM bucket:users or bucket:123).
   * Grammar: BUCKET_IDENTIFIER | BUCKET_NUMBER_IDENTIFIER
   */
  @Override
  public FromItem visitFromBucket(final SQLParser.FromBucketContext ctx) {
    final FromItem fromItem = new FromItem();
    final Bucket bucket = new Bucket();

    if (ctx.BUCKET_IDENTIFIER() != null) {
      // BUCKET:name format
      final String text = ctx.BUCKET_IDENTIFIER().getText();
      bucket.bucketName = text.substring("bucket:".length());
    } else if (ctx.BUCKET_NUMBER_IDENTIFIER() != null) {
      // BUCKET:123 format
      final String text = ctx.BUCKET_NUMBER_IDENTIFIER().getText();
      final String bucketNumberStr = text.substring("bucket:".length());
      bucket.bucketNumber = parseIntegerClause(bucketNumberStr);
    }

    fromItem.bucket = bucket;
    return fromItem;
  }

  /**
   * FROM bucket parameter visitor (e.g., FROM bucket::paramName, FROM bucket:?).
   * Grammar: BUCKET_NAMED_PARAM | BUCKET_POSITIONAL_PARAM
   */
  @Override
  public FromItem visitFromBucketParameter(final SQLParser.FromBucketParameterContext ctx) {
    final FromItem fromItem = new FromItem();
    final Bucket bucket = new Bucket();

    // Extract the parameter from the token
    if (ctx.BUCKET_NAMED_PARAM() != null) {
      // bucket::paramName - extract the parameter name after "bucket::"
      final String text = ctx.BUCKET_NAMED_PARAM().getText();
      final String paramName = text.substring("bucket::".length());
      final NamedParameter param = new NamedParameter();
      param.paramName = paramName;
      param.paramNumber = sequentialParamNumber(ctx, ctx.BUCKET_NAMED_PARAM().getSymbol());
      bucket.inputParam = param;
    } else if (ctx.BUCKET_POSITIONAL_PARAM() != null) {
      // bucket:? - create a positional parameter
      final PositionalParameter param = new PositionalParameter();
      param.paramNumber = sequentialParamNumber(ctx, ctx.BUCKET_POSITIONAL_PARAM().getSymbol());
      bucket.inputParam = param;
    }

    fromItem.bucket = bucket;
    return fromItem;
  }

  /**
   * FROM bucket list visitor (e.g., FROM bucket:[users, admins]).
   */
  @Override
  public FromItem visitFromBucketList(final SQLParser.FromBucketListContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.bucketList = (BucketList) visit(ctx.bucketList());
    return fromItem;
  }

  /**
   * FROM index visitor (e.g., FROM index:User.name).
   */
  @Override
  public FromItem visitFromIndex(final SQLParser.FromIndexContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.index = (IndexIdentifier) visit(ctx.indexIdentifier());
    return fromItem;
  }

  /**
   * FROM schema visitor (e.g., FROM schema:User).
   */
  @Override
  public FromItem visitFromSchema(final SQLParser.FromSchemaContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.schema = (SchemaIdentifier) visit(ctx.schemaIdentifier());
    return fromItem;
  }

  /**
   * FROM subquery visitor (e.g., FROM (SELECT * FROM User)).
   */
  @Override
  public FromItem visitFromSubquery(final SQLParser.FromSubqueryContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.statement = (Statement) visit(ctx.statement());

    // Handle modifiers if present - chain them using modifier.next
    fromItem.modifier = buildModifierChain(ctx.modifier());

    // Handle alias if present
    if (ctx.identifier() != null) {
      fromItem.alias = optionalAsAlias(ctx.identifier(), ctx.AS());
    }

    return fromItem;
  }

  /**
   * FROM target given as a function call, e.g. {@code SELECT FROM cypherRID(:id)}. The function is evaluated at execution time and its result (a record, RID, or
   * collection of them) is used as the source.
   */
  @Override
  public FromItem visitFromFunctionCall(final SQLParser.FromFunctionCallContext ctx) {
    final FromItem fromItem = new FromItem();
    fromItem.functionCall = (FunctionCall) visit(ctx.functionCall());

    if (ctx.identifier() != null)
      fromItem.alias = optionalAsAlias(ctx.identifier(), ctx.AS());

    return fromItem;
  }

  /**
   * WHERE clause visitor.
   * Maps to WhereClause which contains a BooleanExpression.
   */
  @Override
  public WhereClause visitWhereClause(final SQLParser.WhereClauseContext ctx) {
    final WhereClause whereClause = new WhereClause();

    // The orBlock is the root of the boolean expression tree
    whereClause.baseExpression = (BooleanExpression) visit(ctx.orBlock());

    return whereClause;
  }

  /**
   * OR block visitor (logical OR of AND blocks).
   */
  @Override
  public BooleanExpression visitOrBlock(final SQLParser.OrBlockContext ctx) {
    // orBlock: andBlock (OR andBlock)*
    final List<SQLParser.AndBlockContext> andBlocks = ctx.andBlock();

    if (andBlocks.size() == 1) {
      // Single AND block, no OR needed
      return (BooleanExpression) visit(andBlocks.get(0));
    }

    // Multiple AND blocks connected with OR
    final OrBlock orBlock = new OrBlock();
    final List<BooleanExpression> subBlocks = new ArrayList<>();
    for (final SQLParser.AndBlockContext andCtx : andBlocks) {
      subBlocks.add((BooleanExpression) visit(andCtx));
    }
    orBlock.subBlocks = subBlocks;

    return orBlock;
  }

  /**
   * AND block visitor (logical AND of NOT blocks).
   */
  @Override
  public BooleanExpression visitAndBlock(final SQLParser.AndBlockContext ctx) {
    // andBlock: notBlock (AND notBlock)*
    final List<SQLParser.NotBlockContext> notBlocks = ctx.notBlock();

    if (notBlocks.size() == 1) {
      // Single NOT block, no AND needed
      return (BooleanExpression) visit(notBlocks.get(0));
    }

    // Multiple NOT blocks connected with AND
    final AndBlock andBlock = new AndBlock();
    for (final SQLParser.NotBlockContext notCtx : notBlocks) {
      andBlock.subBlocks.add((BooleanExpression) visit(notCtx));
    }

    return andBlock;
  }

  /**
   * NOT block visitor (optional NOT prefix).
   */
  @Override
  public BooleanExpression visitNotBlock(final SQLParser.NotBlockContext ctx) {
    final BooleanExpression condition = (BooleanExpression) visit(ctx.conditionBlock());

    if (ctx.NOT() != null) {
      // Apply NOT operator
      final NotBlock notBlock = new NotBlock();
      notBlock.sub = condition;
      notBlock.negate = true;
      return notBlock;
    }

    return condition;
  }

  /**
   * Comparison condition (e.g., a = b, x < y).
   */
  @Override
  public BinaryCondition visitComparisonCondition(final SQLParser.ComparisonConditionContext ctx) {
    final BinaryCondition condition = new BinaryCondition();

    // Left expression
    condition.left = (Expression) visit(ctx.expression(0));

    // Operator
    condition.operator = mapComparisonOperator(ctx.comparisonOperator());

    // Right expression
    condition.right = (Expression) visit(ctx.expression(1));

    return condition;
  }

  /**
   * Bare function call as a boolean predicate in a WHERE clause
   * (e.g., {@code WHERE SEARCH_INDEX('idx','x')}).
   * <p>
   * The parsed call is wrapped into a synthetic {@code <call> = true} {@link BinaryCondition} so
   * that the existing indexable-function and per-row evaluation paths continue to work without
   * any change in the executor (issue #4023).
   */
  @Override
  public BinaryCondition visitFunctionCallCondition(final SQLParser.FunctionCallConditionContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    final FunctionCall funcCall = (FunctionCall) visit(ctx.functionCall());

    final LevelZeroIdentifier levelZero = new LevelZeroIdentifier();
    levelZero.functionCall = funcCall;

    final BaseIdentifier baseId = new BaseIdentifier();
    baseId.levelZero = levelZero;

    baseExpr.identifier = baseId;

    final Expression left = new Expression();
    left.mathExpression = baseExpr;

    final Expression right = new Expression();
    right.booleanValue = Boolean.TRUE;

    final BinaryCondition condition = new BinaryCondition();
    condition.left = left;
    condition.operator = new EqualsCompareOperator();
    condition.right = right;
    return condition;
  }

  /**
   * IS NULL / IS NOT NULL condition.
   * Grammar: expression IS NOT? NULL
   */
  @Override
  public BooleanExpression visitIsNullCondition(final SQLParser.IsNullConditionContext ctx) {
    final Expression expr = (Expression) visit(ctx.expression());

    try {
      if (ctx.NOT() != null) {
        // IS NOT NULL
        final IsNotNullCondition condition = new IsNotNullCondition();
        condition.expression = expr;
        return condition;
      } else {
        // IS NULL
        final IsNullCondition condition = new IsNullCondition();
        condition.expression = expr;
        return condition;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build IS NULL condition: " + e.getMessage(), e);
    }
  }

  /**
   * IN condition (e.g., x IN (1, 2, 3)).
   */
  @Override
  public BooleanExpression visitInCondition(final SQLParser.InConditionContext ctx) {
    final InCondition condition = new InCondition();

    // Check if left side is a parenthesized statement (subquery): (SELECT ...) IN tags
    final SQLParser.ExpressionContext leftExprCtx = ctx.expression(0);
    if (leftExprCtx instanceof SQLParser.MathExprContext) {
      final SQLParser.MathExpressionContext leftMathCtx = ((SQLParser.MathExprContext) leftExprCtx).mathExpression();
      if (leftMathCtx instanceof SQLParser.BaseContext) {
        final SQLParser.BaseExpressionContext leftBaseCtx = ((SQLParser.BaseContext) leftMathCtx).baseExpression();
        if (leftBaseCtx instanceof final SQLParser.ParenthesizedStmtContext leftParenCtx) {
          if (leftParenCtx.statement() != null) {
            // (SELECT ...) IN tags - create expression wrapper for subquery
            condition.left = createStatementExpression((SelectStatement) visit(leftParenCtx.statement()));
            condition.not = ctx.NOT() != null;

            // Process right side normally
            if (ctx.LPAREN() != null) {
              // ctx.expression() (no-arg) rescans the whole child list every call, and so does the indexed
              // ctx.expression(i) accessor it backs - calling either in a loop condition/body is O(n) per
              // iteration, O(n^2) overall for an N-item list (#6640). Fetch the list once and index into it.
              final List<SQLParser.ExpressionContext> exprCtxs = ctx.expression();
              final ArrayLiteralExpression arrayLiteral = new ArrayLiteralExpression();
              for (int i = 1; i < exprCtxs.size(); i++) {
                arrayLiteral.addItem((Expression) visit(exprCtxs.get(i)));
              }
              condition.rightMathExpression = arrayLiteral;
            } else {
              final Expression rightExpr = (Expression) visit(ctx.expression(1));
              if (rightExpr.mathExpression instanceof final BaseExpression baseExpr) {
                if (baseExpr.inputParam != null) {
                  condition.rightParam = baseExpr.inputParam;
                  return condition;
                }
              }
              if (rightExpr.mathExpression != null) {
                condition.rightMathExpression = rightExpr.mathExpression;
              } else {
                condition.right = rightExpr;
              }
            }

            return condition;
          }
        }
      }
    }

    // Normal case: left side is a regular expression
    condition.left = (Expression) visit(leftExprCtx);
    condition.not = ctx.NOT() != null;

    // Right side can be:
    // 1. IN (SELECT ...) - subquery
    // 2. IN (expr1, expr2, ...) - parenthesized list
    // 3. IN [expr1, expr2, ...] - array literal
    // 4. IN (?) or IN (:param) - single input parameter in parentheses
    // 5. IN ? or IN :param - input parameter (without parentheses)

    if (ctx.LPAREN() != null) {
      // Form: IN (expr1, expr2, ...) - explicit parentheses at IN level
      // ctx.expression() (no-arg) rescans the whole child list every call, and so does the indexed
      // ctx.expression(i) accessor it backs - calling either of them in a loop condition/body is O(n) per
      // iteration, O(n^2) overall for an N-item list (#6640). Fetch the list once and index into it.
      final List<SQLParser.ExpressionContext> exprCtxs = ctx.expression();

      // Check if it's a single parameter: IN (?)
      if (exprCtxs.size() == 2) {
        final Expression rightExpr = (Expression) visit(exprCtxs.get(1));

        // Check if this is an input parameter
        if (rightExpr.mathExpression instanceof final BaseExpression baseExpr) {
          if (baseExpr.inputParam != null) {
            // IN (?), IN (:name), or IN ($1)
            condition.rightParam = baseExpr.inputParam;
            return condition;
          }
        }
      }

      // Multiple expressions or non-parameter: IN (expr1, expr2, ...)
      // Wrapped as an ArrayLiteralExpression (same representation as the bracket syntax IN [...]) so a
      // literal parenthesized list is index-aware exactly like the other IN forms - see InCondition#isIndexAware.
      // Building the FetchFromIndexStep list from a table-scan-with-per-row-contains() (#6640) instead of a
      // single index probe per value made a 15,000-value IN() ~1000x slower than the same values as a bound
      // parameter, even on an indexed property.
      final ArrayLiteralExpression arrayLiteral = new ArrayLiteralExpression();
      for (int i = 1; i < exprCtxs.size(); i++) {
        arrayLiteral.addItem((Expression) visit(exprCtxs.get(i)));
      }
      condition.rightMathExpression = arrayLiteral;
    } else {
      // Form: IN expression (could be array literal, input parameter, subquery, etc.)
      final SQLParser.ExpressionContext exprCtx = ctx.expression(1);

      // Check if the expression is a parenthesized statement (subquery): IN (SELECT ...)
      if (exprCtx instanceof SQLParser.MathExprContext) {
        final SQLParser.MathExpressionContext mathCtx = ((SQLParser.MathExprContext) exprCtx).mathExpression();
        if (mathCtx instanceof SQLParser.BaseContext) {
          final SQLParser.BaseExpressionContext baseCtx = ((SQLParser.BaseContext) mathCtx).baseExpression();
          if (baseCtx instanceof final SQLParser.ParenthesizedStmtContext parenCtx) {
            if (parenCtx.statement() != null) {
              // IN (SELECT ...), IN (MATCH ...), IN (TRAVERSE ...) - extract the subquery
              final Object subquery = visit(parenCtx.statement());
              if (!(subquery instanceof SelectStatement) && !(subquery instanceof MatchStatement) && !(subquery instanceof TraverseStatement))
                throw new CommandSQLParsingException("The right side of IN takes a list or a SELECT, MATCH or TRAVERSE sub-query, got: " + subquery);
              condition.rightStatement = (Statement) subquery;
              return condition;
            }
          }
        }
      }

      // Not a subquery - process normally
      final Expression rightExpr = (Expression) visit(exprCtx);

      // Check if it's an input parameter
      if (rightExpr.mathExpression instanceof final BaseExpression baseExpr) {
        if (baseExpr.inputParam != null) {
          condition.rightParam = baseExpr.inputParam;
          return condition;
        }
      }

      // Check if it's a math expression (array literal would be ArrayLiteralExpression)
      if (rightExpr.mathExpression != null) {
        condition.rightMathExpression = rightExpr.mathExpression;
      } else {
        condition.right = rightExpr;
      }
    }

    return condition;
  }

  /**
   * TRUE condition literal - WHERE TRUE.
   */
  @Override
  public BooleanExpression visitTrueCondition(final SQLParser.TrueConditionContext ctx) {
    return BooleanExpression.TRUE;
  }

  /**
   * FALSE condition literal - WHERE FALSE.
   */
  @Override
  public BooleanExpression visitFalseCondition(final SQLParser.FalseConditionContext ctx) {
    return BooleanExpression.FALSE;
  }

  /**
   * NULL condition literal - WHERE NULL.
   * In SQL three-valued logic, NULL represents an unknown value.
   */
  @Override
  public BooleanExpression visitNullCondition(final SQLParser.NullConditionContext ctx) {
    // NULL in boolean context evaluates to NULL (unknown) - proper SQL three-valued logic
    return BooleanExpression.NULL;
  }

  /**
   * Parenthesized condition - critical for nested WHERE clauses.
   */
  @Override
  public BooleanExpression visitParenthesizedCondition(final SQLParser.ParenthesizedConditionContext ctx) {
    // Simply delegate to the inner whereClause
    final WhereClause inner = visitWhereClause(ctx.whereClause());
    return inner.baseExpression;
  }

  /**
   * BETWEEN condition (e.g., x BETWEEN 1 AND 10).
   * Grammar: expression NOT? BETWEEN expression AND expression
   */
  @Override
  public BooleanExpression visitBetweenCondition(final SQLParser.BetweenConditionContext ctx) {
    final Expression first = (Expression) visit(ctx.expression(0));
    final Expression second = (Expression) visit(ctx.expression(1));
    final Expression third = (Expression) visit(ctx.expression(2));

    try {
      final BetweenCondition condition = new BetweenCondition();
      condition.first = first;

      condition.second = second;

      condition.third = third;

      // Handle NOT BETWEEN
      if (ctx.NOT() != null) {
        final NotBlock notBlock = new NotBlock();
        notBlock.sub = condition;
        notBlock.negate = true;
        return notBlock;
      }

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build BETWEEN condition: " + e.getMessage(), e);
    }
  }

  /**
   * CONTAINS condition - checks if collection contains a value or satisfies a condition.
   * Grammar: expression CONTAINS (LPAREN whereClause RPAREN | expression)
   */
  @Override
  public BooleanExpression visitContainsCondition(final SQLParser.ContainsConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression(0));

    try {
      final ContainsCondition condition = new ContainsCondition();
      condition.left = left;

      if (ctx.whereClause() != null) {
        // Form: expression CONTAINS (whereClause)
        final WhereClause whereClause = (WhereClause) visit(ctx.whereClause());
        condition.condition = whereClause.baseExpression;
      } else {
        // Form: expression CONTAINS expression
        // Check if the expression is a parenthesized statement (subquery): CONTAINS (SELECT ...)
        final SQLParser.ExpressionContext exprCtx = ctx.expression(1);
        if (exprCtx instanceof SQLParser.MathExprContext) {
          final SQLParser.MathExpressionContext mathCtx = ((SQLParser.MathExprContext) exprCtx).mathExpression();
          if (mathCtx instanceof SQLParser.BaseContext) {
            final SQLParser.BaseExpressionContext baseCtx = ((SQLParser.BaseContext) mathCtx).baseExpression();
            if (baseCtx instanceof final SQLParser.ParenthesizedStmtContext parenCtx) {
              if (parenCtx.statement() != null) {
                // CONTAINS (SELECT ...) - need to handle as subquery
                // ContainsCondition doesn't have a rightStatement field, so wrap in expression
                final Expression right = createStatementExpression((SelectStatement) visit(parenCtx.statement()));
                condition.right = right;
                return condition;
              }
            }
          }
        }

        // Not a subquery - process normally
        final Expression right = (Expression) visit(exprCtx);

        // Check if the expression is a parenthesized where clause (e.g., (@this ILIKE "C"))
        // In this case, use the where condition as the CONTAINS condition
        if (right.whereCondition != null) {
          condition.condition = right.whereCondition.baseExpression;
        } else {
          condition.right = right;
        }
      }

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CONTAINS condition: " + e.getMessage(), e);
    }
  }

  /**
   * CONTAINSALL condition - checks if collection contains all specified values or satisfies condition.
   * Grammar: expression CONTAINSALL (LPAREN whereClause RPAREN | expression)
   */
  @Override
  public BooleanExpression visitContainsAllCondition(final SQLParser.ContainsAllConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression(0));

    try {
      final ContainsAllCondition condition = new ContainsAllCondition();
      condition.left = left;

      if (ctx.whereClause() != null) {
        // Form: expression CONTAINSALL (whereClause)
        final WhereClause whereClause = (WhereClause) visit(ctx.whereClause());
        condition.rightBlock = whereClause.baseExpression;
      } else {
        // Form: expression CONTAINSALL expression
        final Expression right = (Expression) visit(ctx.expression(1));
        condition.right = right;
      }

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CONTAINSALL condition: " + e.getMessage(), e);
    }
  }

  /**
   * CONTAINSANY condition - checks if collection contains any of the specified values or satisfies condition.
   * Grammar: expression CONTAINSANY (LPAREN whereClause RPAREN | expression)
   */
  @Override
  public BooleanExpression visitContainsAnyCondition(final SQLParser.ContainsAnyConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression(0));

    try {
      final ContainsAnyCondition condition = new ContainsAnyCondition();
      condition.left = left;

      if (ctx.whereClause() != null) {
        // Form: expression CONTAINSANY (whereClause)
        final WhereClause whereClause = (WhereClause) visit(ctx.whereClause());
        condition.rightBlock = whereClause.baseExpression;
      } else {
        // Form: expression CONTAINSANY expression
        final Expression right = (Expression) visit(ctx.expression(1));
        condition.right = right;
      }

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CONTAINSANY condition: " + e.getMessage(), e);
    }
  }

  /**
   * CONTAINSKEY condition - for map key checking.
   */
  @Override
  public BooleanExpression visitContainsKeyCondition(final SQLParser.ContainsKeyConditionContext ctx) {
    // Use CONTAINS operator for key checking
    final BinaryCondition condition = new BinaryCondition();
    condition.left = (Expression) visit(ctx.expression(0));
    condition.right = (Expression) visit(ctx.expression(1));
    condition.operator = new ContainsKeyOperator();
    return condition;
  }

  /**
   * CONTAINSVALUE condition - for map value checking.
   */
  @Override
  public BooleanExpression visitContainsValueCondition(final SQLParser.ContainsValueConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression(0));
    final Expression right = (Expression) visit(ctx.expression(1));

    try {
      final ContainsValueCondition condition = new ContainsValueCondition();
      condition.left = left;

      // A parenthesized where clause, (@this = 'x') or (name = 'x'), is the condition every map value is checked against
      if (right.whereCondition != null)
        condition.condition = right.whereCondition.baseExpression;
      else
        condition.expression = right;

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CONTAINSVALUE condition: " + e.getMessage(), e);
    }
  }

  /**
   * CONTAINSTEXT condition - for full-text search.
   */
  @Override
  public BooleanExpression visitContainsTextCondition(final SQLParser.ContainsTextConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression(0));
    final Expression right = (Expression) visit(ctx.expression(1));

    try {
      final ContainsTextCondition condition = new ContainsTextCondition();
      condition.left = left;

      condition.right = right;

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CONTAINSTEXT condition: " + e.getMessage(), e);
    }
  }

  /**
   * LIKE condition (e.g., name LIKE 'John%').
   * Grammar: expression NOT? LIKE expression
   * Supports PostgreSQL-style semantic negation: name NOT LIKE 'pattern'
   */
  @Override
  public BooleanExpression visitLikeCondition(final SQLParser.LikeConditionContext ctx) {
    final BinaryCondition condition = new BinaryCondition();
    condition.left = (Expression) visit(ctx.expression(0));
    condition.right = (Expression) visit(ctx.expression(1));
    condition.operator = new LikeOperator();

    // Handle NOT LIKE
    if (ctx.NOT() != null) {
      final NotBlock notBlock = new NotBlock();
      notBlock.sub = condition;
      notBlock.negate = true;
      return notBlock;
    }

    return condition;
  }

  /**
   * ILIKE condition (case-insensitive LIKE).
   * Grammar: expression NOT? ILIKE expression
   * Supports PostgreSQL-style semantic negation: name NOT ILIKE 'pattern'
   */
  @Override
  public BooleanExpression visitIlikeCondition(final SQLParser.IlikeConditionContext ctx) {
    final BinaryCondition condition = new BinaryCondition();
    condition.left = (Expression) visit(ctx.expression(0));
    condition.right = (Expression) visit(ctx.expression(1));
    condition.operator = new ILikeOperator();

    // Handle NOT ILIKE
    if (ctx.NOT() != null) {
      final NotBlock notBlock = new NotBlock();
      notBlock.sub = condition;
      notBlock.negate = true;
      return notBlock;
    }

    return condition;
  }

  /**
   * MATCHES condition (regex matching).
   * Grammar: expression MATCHES expression
   */
  @Override
  public BooleanExpression visitMatchesCondition(final SQLParser.MatchesConditionContext ctx) {
    final Expression leftExpr = (Expression) visit(ctx.expression(0));
    final Expression rightExpr = (Expression) visit(ctx.expression(1));

    try {
      final MatchesCondition condition = new MatchesCondition();
      condition.expression = leftExpr;

      // Set rightExpression (the regex pattern)
      condition.rightExpression = rightExpr;

      return condition;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build MATCHES condition: " + e.getMessage(), e);
    }
  }

  /**
   * INSTANCEOF condition.
   * Grammar: expression INSTANCEOF (identifier | STRING_LITERAL)
   */
  @Override
  public BooleanExpression visitInstanceofCondition(final SQLParser.InstanceofConditionContext ctx) {
    final Expression left = (Expression) visit(ctx.expression());
    final InstanceofCondition condition = new InstanceofCondition();

    try {
      condition.left = left;

      if (ctx.identifier() != null) {
        // Right side is an identifier
        final Identifier right = (Identifier) visit(ctx.identifier());
        condition.right = right;
      } else if (ctx.STRING_LITERAL() != null) {
        // Right side is a string literal
        final String rightString = ctx.STRING_LITERAL().getText();
        condition.rightString = rightString;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build INSTANCEOF condition: " + e.getMessage(), e);
    }

    return condition;
  }

  /**
   * IS DEFINED / IS NOT DEFINED condition.
   * Grammar: expression IS NOT? DEFINED
   */
  @Override
  public BooleanExpression visitIsDefinedCondition(final SQLParser.IsDefinedConditionContext ctx) {
    final Expression expr = (Expression) visit(ctx.expression());

    try {
      if (ctx.NOT() != null) {
        // IS NOT DEFINED
        final IsNotDefinedCondition condition = new IsNotDefinedCondition();
        condition.expression = expr;
        return condition;
      } else {
        // IS DEFINED
        final IsDefinedCondition condition = new IsDefinedCondition();
        condition.expression = expr;
        return condition;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build IS DEFINED condition: " + e.getMessage(), e);
    }
  }

  // EXPRESSION VISITORS

  /**
   * Expression visitor - delegates to labeled alternatives.
   * Each labeled alternative (arrayConcat, mathExpr, etc.) has its own visitor method.
   */
  public Expression visitExpression(final SQLParser.ExpressionContext ctx) {
    // This is just a dispatcher - actual work is done in labeled alternative visitors
    return (Expression) visitChildren(ctx);
  }

  /**
   * Array concatenation expression (||).
   * Grammar: expression SC_OR expression
   * Flattens chained concatenations (e.g. A || B || C) into a single ArrayConcatExpression with N children.
   */
  @Override
  public Expression visitArrayConcat(final SQLParser.ArrayConcatContext ctx) {
    final ArrayConcatExpression concatExpr = new ArrayConcatExpression();

    // Visit left side
    final Expression leftExpr = (Expression) visit(ctx.expression(0));
    // If the left side is itself an array concat, flatten its children
    if (leftExpr.arrayConcatExpression != null)
      concatExpr.getChildExpressions().addAll(leftExpr.arrayConcatExpression.getChildExpressions());
    else {
      final ArrayConcatExpressionElement leftElement = new ArrayConcatExpressionElement();
      leftElement.takeFieldsOf(leftExpr);
      leftElement.nestedProjection = extractNestedProjectionFromBaseExpression(leftExpr);
      concatExpr.getChildExpressions().add(leftElement);
    }

    // Visit right side
    final Expression rightExpr = (Expression) visit(ctx.expression(1));
    final ArrayConcatExpressionElement rightElement = new ArrayConcatExpressionElement();
    rightElement.takeFieldsOf(rightExpr);
    rightElement.nestedProjection = extractNestedProjectionFromBaseExpression(rightExpr);
    concatExpr.getChildExpressions().add(rightElement);

    // Wrap in Expression
    final Expression result = new Expression();
    result.arrayConcatExpression = concatExpr;
    return result;
  }

  /**
   * Null-coalescing expression ({@code ??}).
   * Grammar: expression NULL_COALESCING expression
   * <p>
   * Without this visitor ANTLR's default {@code visitChildren} returned the result of the LAST child, which dropped
   * the left operand from the tree altogether: {@code 'left' ?? 'right'} both rendered and evaluated as
   * {@code 'right'} (issue #6393). The node is built as a two-operand {@link MathExpression} carrying
   * {@link MathExpression.Operator#NULL_COALESCING}, whose {@code apply()} already implemented the semantics.
   * <p>
   * Unlike the sibling {@code ||} alternative next door, chains are NOT flattened: nesting {@code a ?? b ?? c} as
   * {@code (a ?? b) ?? c} is what makes the left-to-right short-circuit in {@link MathExpression#execute} possible,
   * and the operator is left-associative so the nesting matches how it parses.
   */
  @Override
  public Expression visitNullCoalescing(final SQLParser.NullCoalescingContext ctx) {
    final MathExpression coalesce = new MathExpression();
    coalesce.childExpressions.add(asMathExpression((Expression) visit(ctx.expression(0))));
    coalesce.childExpressions.add(asMathExpression((Expression) visit(ctx.expression(1))));
    coalesce.operators.add(MathExpression.Operator.NULL_COALESCING);

    final Expression result = new Expression();
    result.mathExpression = coalesce;
    return result;
  }

  /**
   * Adapts an {@link Expression} to the {@link MathExpression} an operator node takes as a child. An expression that
   * already IS a math expression is used as-is; anything the grammar parks outside that hierarchy (NULL, TRUE/FALSE,
   * a RID, a JSON literal, an array concatenation, a parenthesised WHERE block) is wrapped in the
   * {@link BaseExpression#expression} slot, which both {@code execute()} and {@code toString()} already delegate to.
   */
  private static MathExpression asMathExpression(final Expression expr) {
    if (expr.mathExpression != null)
      return expr.mathExpression;

    final BaseExpression wrapper = new BaseExpression();
    wrapper.expression = expr;
    return wrapper;
  }

  /**
   * Math expression alternative.
   */
  @Override
  public Expression visitMathExpr(final SQLParser.MathExprContext ctx) {
    final Expression expr = new Expression();
    expr.mathExpression = (MathExpression) visit(ctx.mathExpression());
    return expr;
  }

  /**
   * NULL literal alternative.
   */
  @Override
  public Expression visitNullLiteral(final SQLParser.NullLiteralContext ctx) {
    final Expression expr = new Expression();
    expr.isNull = true;
    return expr;
  }

  /**
   * TRUE literal alternative.
   */
  @Override
  public Expression visitTrueLiteral(final SQLParser.TrueLiteralContext ctx) {
    final Expression expr = new Expression();
    expr.booleanValue = Boolean.TRUE;
    return expr;
  }

  /**
   * FALSE literal alternative.
   */
  @Override
  public Expression visitFalseLiteral(final SQLParser.FalseLiteralContext ctx) {
    final Expression expr = new Expression();
    expr.booleanValue = Boolean.FALSE;
    return expr;
  }

  /**
   * RID literal alternative.
   */
  @Override
  public Expression visitRidLiteral(final SQLParser.RidLiteralContext ctx) {
    final Expression expr = new Expression();
    expr.rid = (Rid) visit(ctx.rid());
    return expr;
  }

  /**
   * Parenthesized WHERE clause alternative.
   * Handles conditions in parentheses like (1 > 0).
   */
  @Override
  public Expression visitParenthesizedWhereExpr(final SQLParser.ParenthesizedWhereExprContext ctx) {
    final Expression expr = new Expression();
    expr.whereCondition = (WhereClause) visit(ctx.whereClause());
    return expr;
  }

  /**
   * JSON literal alternative.
   */
  @Override
  public Expression visitJsonLiteral(final SQLParser.JsonLiteralContext ctx) {
    final Expression expr = new Expression();
    expr.json = (Json) visit(ctx.json());
    return expr;
  }

  /**
   * JSON visitor - handles mapLiteral.
   * Grammar: json : mapLiteral
   * NOTE: This is called from expression alternative, not from visitJsonLiteral.
   * It needs to return Json (not Expression) for use in INSERT CONTENT clauses.
   */
  @Override
  public Json visitJson(final SQLParser.JsonContext ctx) {
    return (Json) visit(ctx.mapLiteral());
  }

  /**
   * JSON array visitor - handles [json, json, ...].
   * Grammar: jsonArray : LBRACKET (json (COMMA json)*)? RBRACKET
   * Used in INSERT/CREATE VERTEX CONTENT clauses.
   */
  @Override
  public JsonArray visitJsonArray(final SQLParser.JsonArrayContext ctx) {
    final JsonArray jsonArray = new JsonArray();

    if (ctx.json() != null) {
      for (final SQLParser.JsonContext jsonCtx : ctx.json()) {
        jsonArray.items.add((Json) visit(jsonCtx));
      }
    }

    return jsonArray;
  }

  /**
   * Map literal as baseExpression alternative - handles {} in expressions.
   * Grammar: baseExpression : mapLiteral # mapLit
   */
  @Override
  public BaseExpression visitMapLit(final SQLParser.MapLitContext ctx) {
    // The BaseExpression WRAP around it is load-bearing beyond this method: it is how
    // BaseExpression#carriesItsOwnModifierTail() recognises this atom as one the grammar gives a modifier* tail,
    // and so how a redundant pair of written parentheses around it is kept out of an unaliased projection's name
    // (issue #7896). Attaching the node raw would slip past that and rename the column.
    final Json json = (Json) visit(ctx.mapLiteral());

    // Wrap in Expression
    final Expression expression = new Expression();
    expression.json = json;

    // Wrap in BaseExpression
    final BaseExpression baseExpr = new BaseExpression();
    try {
      baseExpr.expression = expression;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to wrap map literal in BaseExpression: " + e.getMessage(), e);
    }

    // Process modifiers (e.g., {"a": 1}.a)
    baseExpr.modifier = buildModifierChain(ctx.modifier());

    return baseExpr;
  }

  /**
   * Map literal visitor - handles {key: value, ...}.
   * Grammar: mapLiteral : LBRACE (mapEntry (COMMA mapEntryOrRid)*)? RBRACE
   *                     | LBRACE RID_STRING COLON expression (COMMA mapEntryOrRid)+ RBRACE
   * The entries are read off the children in order, so a leading "@rid" keeps its place among the others.
   */
  @Override
  public Json visitMapLiteral(final SQLParser.MapLiteralContext ctx) {
    try {
      final Json json = new Json();

      if (ctx.RID_STRING() != null)
        // THE LEADING "@rid" ENTRY OF THE SECOND ALTERNATIVE: ITS VALUE IS THE FIRST EXPRESSION CHILD
        json.items.add(ridKeyItem((Expression) visit(ctx.expression())));

      for (int i = 0; i < ctx.getChildCount(); i++) {
        final ParseTree child = ctx.getChild(i);
        if (child instanceof SQLParser.MapEntryContext || child instanceof SQLParser.MapEntryOrRidContext)
          json.items.add((JsonItem) visit(child));
      }

      return json;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build map literal: " + e.getMessage(), e);
    }
  }

  /**
   * Map entry visitor - handles key: value.
   * Grammar: mapEntry : (identifier | MAXDEPTH | STRING_LITERAL | mapKeyword) COLON expression | INDEX_COLON expression
   * | (BUCKET_NUMBER_IDENTIFIER | BUCKET_IDENTIFIER | SCHEMA_IDENTIFIER)
   */
  @Override
  public JsonItem visitMapEntry(final SQLParser.MapEntryContext ctx) {
    try {
      final JsonItem item = new JsonItem();

      // Left side (key) can be identifier or string literal
      if (ctx.identifier() != null) {
        item.leftIdentifier = (Identifier) visit(ctx.identifier());
      } else if (ctx.mapKeyword() != null) {
        // a keyword is a key as spelled, like the keywords the identifier rule takes (#10788)
        item.leftIdentifier = new Identifier(ctx.mapKeyword().getText());
      } else if (ctx.INDEX_COLON() != null) {
        final String token = ctx.INDEX_COLON().getText();
        item.leftIdentifier = new Identifier(token.substring(0, token.length() - 1));
      } else if (ctx.expression() == null) {
        // {bucket:1}, {bucket:x}, {schema:x}: the lexer took key, colon and value for one target token. The value is parsed as the
        // expression it would have been with a space after the colon
        final String token = ctx.getStart().getText();
        final int colon = token.indexOf(':');
        item.leftIdentifier = new Identifier(token.substring(0, colon));
        final String value = token.substring(colon + 1);
        // a part of a text accepted already, whatever the limit of the database it was accepted for
        item.right = StatementLengthLimit.allowing(value, () -> new SQLAntlrParser(null).parseExpression(value));
        return item;
      } else if (ctx.MAXDEPTH() != null) {
        // the keyword is case-insensitive but the option consumers look the key up as spelled: normalise it
        item.leftIdentifier = new Identifier("maxDepth");
      } else if (ctx.STRING_LITERAL() != null) {
        // Remove quotes from string literal
        String str = ctx.STRING_LITERAL().getText();
        if (str.length() >= 2 && str.startsWith("\"") && str.endsWith("\"")) {
          str = str.substring(1, str.length() - 1);
        } else if (str.length() >= 2 && str.startsWith("'") && str.endsWith("'")) {
          str = str.substring(1, str.length() - 1);
        }
        // Unescape string
        str = BaseExpression.decode(str);

        item.leftString = str;
      }

      // Right side (value) is an expression
      item.right = (Expression) visit(ctx.expression());

      return item;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build map entry: " + e.getMessage(), e);
    }
  }

  /**
   * A map entry after the first one, which may also be keyed "@rid" (#9971).
   * Grammar: mapEntryOrRid : mapEntry | RID_STRING COLON expression
   */
  @Override
  public JsonItem visitMapEntryOrRid(final SQLParser.MapEntryOrRidContext ctx) {
    if (ctx.mapEntry() != null)
      return visitMapEntry(ctx.mapEntry());
    return ridKeyItem((Expression) visit(ctx.expression()));
  }

  /** A map entry keyed "@rid", which the lexer takes as a token of its own (RID_STRING) rather than a string literal. */
  private static JsonItem ridKeyItem(final Expression value) {
    final JsonItem item = new JsonItem();
    item.leftString = Property.RID_PROPERTY;
    item.right = value;
    return item;
  }

  /**
   * Math expression visitor.
   * Handles arithmetic operations with proper precedence.
   * Delegates to labeled alternative visitors.
   */
  public MathExpression visitMathExpression(final SQLParser.MathExpressionContext ctx) {
    // Delegates to labeled alternative visitors (unary, multiplicative, additive, etc.)
    return (MathExpression) visitChildren(ctx);
  }

  /**
   * Base alternative - when mathExpression is just a baseExpression.
   */
  @Override
  public MathExpression visitBase(final SQLParser.BaseContext ctx) {
    return (MathExpression) visit(ctx.baseExpression());
  }

  /**
   * {@code x::type} (issue #13384): the operand is the whole math expression to the left, which binds looser than the cast.
   */
  @Override
  public MathExpression visitCastSuffix(final SQLParser.CastSuffixContext ctx) {
    final Expression operand = new Expression();
    operand.mathExpression = (MathExpression) visit(ctx.mathExpression());
    // one word, or two as in DOUBLE PRECISION
    final StringBuilder typeName = new StringBuilder();
    for (final SQLParser.IdentifierContext word : ctx.identifier()) {
      if (typeName.length() > 0)
        typeName.append(' ');
      typeName.append(word.getText());
    }
    return new CastExpression(operand, typeName.toString());
  }

  /**
   * {@code CAST(x AS type)}: the first identifier is the function name, the rest (one word, or two as in DOUBLE PRECISION) the type.
   */
  @Override
  public MathExpression visitCastFunction(final SQLParser.CastFunctionContext ctx) {
    final StringBuilder typeName = new StringBuilder();
    for (int i = 1; i < ctx.identifier().size(); i++) {
      if (typeName.length() > 0)
        typeName.append(' ');
      typeName.append(ctx.identifier(i).getText());
    }
    return new CastExpression((Expression) visit(ctx.expression()), typeName.toString());
  }

  /**
   * Unary +/- operator.
   */
  @Override
  public MathExpression visitUnary(final SQLParser.UnaryContext ctx) {
    if (ctx.MINUS() != null) {
      final BaseExpression longMinValue = tryFoldLongMinValueLiteral(ctx);
      if (longMinValue != null)
        return longMinValue;
    }

    final MathExpression innerExpr = (MathExpression) visit(ctx.mathExpression());

    if (ctx.PLUS() != null) {
      // Unary plus: just return the expression as-is
      return innerExpr;
    } else if (ctx.MINUS() != null) {
      // A minus applied to a plain numeric literal is folded INTO the literal, so `-1` is the number -1 and not the
      // subtraction `0 - 1` (issue #6359, item 2). Modelling it as a subtraction is what Expression.toString() then
      // rendered, and that rendering is read back as text by callers - REBUILD INDEX ... WITH batchSize = -1 reached
      // Integer.parseInt as the string "0 - 1" - as well as being what EXPLAIN prints and what a projection without
      // an alias is named after. It is also one evaluation cheaper on every read.
      final BaseExpression negatedLiteral = tryNegateNumericLiteral(innerExpr);
      if (negatedLiteral != null)
        return negatedLiteral;

      // Unary minus: create 0 - expression
      // Create a MathExpression with zero and the MINUS operator
      final MathExpression result = new MathExpression();

      // Create zero expression (BaseExpression with PInteger(0))
      final MathExpression zeroExpr = new MathExpression();
      final BaseExpression baseZero = new BaseExpression();
      final PInteger zero = new PInteger();
      zero.setValue(0);
      baseZero.number = zero;
      zeroExpr.childExpressions.add(baseZero);

      // Add children and operator
      result.childExpressions.add(zeroExpr);
      result.childExpressions.add(innerExpr);
      result.operators.add(MathExpression.Operator.MINUS);

      return result;
    }

    throw new CommandSQLParsingException("Unknown unary operator");
  }

  /**
   * Folds a unary minus into the numeric literal it applies to, returning the negative literal, or {@code null} when
   * the operand is anything else - in which case {@link #visitUnary} keeps modelling the negation as {@code 0 - X}.
   * <p>
   * Negates the ALREADY-PARSED value rather than re-parsing a {@code "-"}-prefixed text, so the folded literal keeps
   * exactly the numeric type {@code 0 - X} used to produce ({@code -2147483648} stays a {@code Long}, an
   * {@code L}-suffixed literal stays a {@code Long}, a suffix-less decimal stays a {@code Double} unless it needs a
   * {@code BigDecimal} to keep its digits) and the sign lands
   * correctly on every literal shape the visitors accept, not only on plain decimal.
   * <p>
   * A literal carrying a MODIFIER is left alone: a suffix binds tighter than the sign, so {@code -1.toString()} is
   * {@code -(1.toString())} and folding it would move the negation inside the call.
   */
  private static BaseExpression tryNegateNumericLiteral(final MathExpression expression) {
    if (!(expression instanceof final BaseExpression base) || base.number == null || base.modifier != null)
      return null;

    final Number negated = negateLiteral(base.number.getValue());
    if (negated == null)
      return null;

    final BaseExpression result = new BaseExpression();
    if (base.number instanceof PInteger)
      result.number = new PInteger().setValue(negated);
    else {
      final PNumber number = new PNumber();
      number.value = negated;
      result.number = number;
    }
    return result;
  }

  /**
   * The negation of a numeric literal's value, of the same type, or null when the value is none of the five types the literal
   * visitors produce: such a magnitude has no folded form that is certainly equivalent, so it is left to the arithmetic.
   */
  static Number negateLiteral(final Number value) {
    if (value instanceof final Integer i)
      return -i;
    if (value instanceof final Long l)
      return -l;
    if (value instanceof final Float f)
      return -f;
    if (value instanceof final Double d)
      return -d;
    if (value instanceof final BigDecimal bd)
      return bd.negate();
    return null;
  }

  /**
   * Folds a directly-negated integer literal (optionally {@code L}/{@code l}-suffixed) whose bare magnitude
   * overflows {@code long} on its own into a single {@code Long.MIN_VALUE} literal - the standard
   * two's-complement-minimum hazard, since {@link #visitIntegerLiteral} otherwise converts the magnitude before
   * the enclosing unary minus is applied. Returns {@code null} for every other shape, letting the ordinary
   * {@code 0 - X} handling in {@link #visitUnary} run instead.
   */
  private BaseExpression tryFoldLongMinValueLiteral(final SQLParser.UnaryContext ctx) {
    if (!(ctx.mathExpression() instanceof final SQLParser.BaseContext baseCtx))
      return null;
    if (!(baseCtx.baseExpression() instanceof final SQLParser.IntegerLiteralContext intCtx))
      return null;

    final String originalText = intCtx.INTEGER_LITERAL().getText();
    final String text = (originalText.endsWith("L") || originalText.endsWith("l"))
        ? originalText.substring(0, originalText.length() - 1) : originalText;

    for (int i = 0; i < text.length(); i++)
      if (!Character.isDigit(text.charAt(i)))
        return null; // hex-shaped: not the digits-only shape we fold here

    // a leading 0 makes the digits octal (#12082): the magnitude of Long.MIN_VALUE is 01000000000000000000000. `text` is the
    // digits without the L suffix, tested for fit here; the fold below takes `originalText` and strips the suffix itself
    final int radix = integerLiteralRadix(text);
    try {
      Long.parseLong(text, radix);
      return null; // magnitude fits on its own: let the existing 0 - X handling run as before
    } catch (final NumberFormatException magnitudeOverflow) {
      // only Long.MIN_VALUE's magnitude can still be represented once the sign is folded in;
      // anything larger is a genuine overflow and keeps raising the original error
      try {
        final BaseExpression baseExpr = new BaseExpression();
        baseExpr.number = new PInteger().setValue(parseNegatedLongLiteral(originalText));
        return baseExpr;
      } catch (final NumberFormatException stillInvalid) {
        throw new CommandSQLParsingException("Invalid integer: " + originalText);
      }
    }
  }

  /**
   * Multiplicative operations (*, /, %).
   */
  @Override
  public MathExpression visitMultiplicative(final SQLParser.MultiplicativeContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);

    if (ctx.STAR() != null) {
      result.operators.add(MathExpression.Operator.STAR);
    } else if (ctx.SLASH() != null) {
      result.operators.add(MathExpression.Operator.SLASH);
    } else if (ctx.REM() != null) {
      result.operators.add(MathExpression.Operator.REM);
    }

    return result;
  }

  /**
   * Additive operations (+, -).
   */
  @Override
  public MathExpression visitAdditive(final SQLParser.AdditiveContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);

    if (ctx.PLUS() != null) {
      result.operators.add(MathExpression.Operator.PLUS);
    } else if (ctx.MINUS() != null) {
      result.operators.add(MathExpression.Operator.MINUS);
    }

    return result;
  }

  /**
   * Shift operations (<<, >>, >>>).
   */
  @Override
  public MathExpression visitShift(final SQLParser.ShiftContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);

    if (ctx.LSHIFT() != null) {
      result.operators.add(MathExpression.Operator.LSHIFT);
    } else if (ctx.RSHIFT() != null) {
      result.operators.add(MathExpression.Operator.RSHIFT);
    } else if (ctx.RUNSIGNEDSHIFT() != null) {
      result.operators.add(MathExpression.Operator.RUNSIGNEDSHIFT);
    }

    return result;
  }

  /**
   * Bitwise AND operation.
   */
  @Override
  public MathExpression visitBitwiseAnd(final SQLParser.BitwiseAndContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);
    result.operators.add(MathExpression.Operator.BIT_AND);

    return result;
  }

  /**
   * Bitwise XOR operation.
   */
  @Override
  public MathExpression visitBitwiseXor(final SQLParser.BitwiseXorContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);
    result.operators.add(MathExpression.Operator.XOR);

    return result;
  }

  /**
   * Bitwise OR operation.
   */
  @Override
  public MathExpression visitBitwiseOr(final SQLParser.BitwiseOrContext ctx) {
    final MathExpression left = (MathExpression) visit(ctx.mathExpression(0));
    final MathExpression right = (MathExpression) visit(ctx.mathExpression(1));

    final MathExpression result = new MathExpression();
    result.childExpressions.add(left);
    result.childExpressions.add(right);
    result.operators.add(MathExpression.Operator.BIT_OR);

    return result;
  }

  /**
   * Base expression visitor.
   * Handles numbers, identifiers, strings, function calls, etc.
   * This delegates to labeled alternative visitors.
   */
  public BaseExpression visitBaseExpression(final SQLParser.BaseExpressionContext ctx) {
    // This should never be called directly since we have labeled alternatives
    // Let ANTLR dispatch to the correct alternative visitor
    return (BaseExpression) visitChildren(ctx);
  }

  /**
   * Parses the {@code INTEGER_LITERAL} token of a numeric literal: decimal, hexadecimal ({@code 0xFF}) or octal (a leading
   * {@code 0} followed by more digits: {@code 010} is 8, as the documentation and the lexer's {@code OCTAL_LITERAL} say, issue
   * #12082), with an optional {@code L} suffix. A value above {@code Integer.MAX_VALUE} (hexadecimal and octal included, so
   * {@code 0xFFFFFFFF} is 4294967295 and not -1) is a long.
   * <p>
   * Only the positions that read a numeric value come here. The positions that name something with a number (a bucket id, a
   * bucket or shard count, a page size, a retry count, a {@code $N} parameter, the parts of a RID) keep reading plain decimal
   * digits, as they always did: {@code bucket:010} is bucket 10, like {@code #10:0}.
   */
  static Number parseIntegerLiteral(final String text) {
    final boolean isLong = text.endsWith("L") || text.endsWith("l");
    final String digits = isLong ? text.substring(0, text.length() - 1) : text;
    final int radix = integerLiteralRadix(digits);
    final String body = radix == 16 ? digits.substring(2) : digits;
    if (isLong)
      return Long.parseLong(body, radix);
    try {
      return Integer.parseInt(body, radix);
    } catch (final NumberFormatException e) {
      // If it's too large for int, try long
      return Long.parseLong(body, radix);
    }
  }

  /**
   * The value of a directly negated {@code INTEGER_LITERAL} (optionally {@code L}-suffixed) whose magnitude does not fit a
   * long on its own: only the magnitude of {@code Long.MIN_VALUE} can still be represented once the sign is folded in, anything
   * larger raises {@link NumberFormatException}. The digits are read in the radix {@link #parseIntegerLiteral} reads them in,
   * except that a hexadecimal one is refused (the {@code x} of its prefix is no digit): folding the minimum of a hexadecimal
   * literal was never accepted.
   */
  static long parseNegatedLongLiteral(final String text) {
    final String digits = text.endsWith("L") || text.endsWith("l") ? text.substring(0, text.length() - 1) : text;
    return Long.parseLong("-" + digits, integerLiteralRadix(digits));
  }

  /**
   * The value of an integer token read by a clause that takes a count, an id or an interval (BUCKETS, PAGESIZE, COMMIT RETRY,
   * bucket:N, REFRESH EVERY, RETENTION ...). Those are plain decimal numbers, as
   * {@code Issue12082SqlOctalLiteralTest} pins: a leading 0 is not octal, and a hexadecimal literal or an {@code L} suffix, which the
   * lexer's {@code INTEGER_LITERAL} accepts for the expressions, are refused. They used to reach {@code Integer.parseInt} and came
   * out as "Error parsing SQL: For input string: "0x10"" (issue #14838). A value that does not fit is refused too, naming the
   * literal.
   */
  static int parseIntegerClause(final String text) {
    final long value = parseLongClause(text);
    if (value > Integer.MAX_VALUE)
      throw new CommandSQLParsingException("Integer out of range: " + text);
    return (int) value;
  }

  /**
   * As {@link #parseIntegerClause(String)}, for the clauses that take a long. The text is the one of an {@code INTEGER_LITERAL}
   * token, which carries no sign: digits, or {@code 0x} and hexadecimal digits, with an optional {@code L} suffix.
   */
  static long parseLongClause(final String text) {
    final int length = text.length();
    final char last = length == 0 ? 0 : text.charAt(length - 1);
    if ((length > 1 && (text.charAt(1) == 'x' || text.charAt(1) == 'X')) || last == 'L' || last == 'l')
      throw new CommandSQLParsingException(
          "A decimal number is expected here (neither hexadecimal nor with the L suffix), got: " + text);
    try {
      return Long.parseLong(text);
    } catch (final NumberFormatException e) {
      throw new CommandSQLParsingException("Integer out of range: " + text);
    }
  }

  /**
   * The radix of the digits of an {@code INTEGER_LITERAL} without its {@code L} suffix: 16 for {@code 0x}, 8 for a leading
   * {@code 0} followed by more digits, 10 otherwise ({@code 0} alone is 0).
   */
  private static int integerLiteralRadix(final String digits) {
    if (digits.length() > 1 && digits.charAt(0) == '0') {
      final char second = digits.charAt(1);
      return second == 'x' || second == 'X' ? 16 : 8;
    }
    return 10;
  }

  /**
   * Integer literal visitor.
   */
  @Override
  public BaseExpression visitIntegerLiteral(final SQLParser.IntegerLiteralContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    final PInteger number = new PInteger();
    final String text = ctx.INTEGER_LITERAL().getText();
    try {
      number.setValue(parseIntegerLiteral(text));
    } catch (final NumberFormatException e) {
      throw new CommandSQLParsingException("Invalid integer: " + text);
    }

    baseExpr.number = number;
    return baseExpr;
  }

  /**
   * Floating point literal visitor.
   */
  @Override
  public BaseExpression visitFloatLiteral(final SQLParser.FloatLiteralContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    final PNumber number = new PNumber();
    final String text = ctx.FLOATING_POINT_LITERAL().getText();
    try {
      number.value = parseFloatingPointLiteral(text);
    } catch (final NumberFormatException e) {
      throw new CommandSQLParsingException("Invalid floating point: " + text);
    }

    baseExpr.number = number;
    return baseExpr;
  }

  /**
   * Parses a {@code FLOATING_POINT_LITERAL} token into the value the literal stands for.
   *
   * @throws NumberFormatException when the text is not a number
   */
  static Number parseFloatingPointLiteral(final String text) {
    if (text.endsWith("F") || text.endsWith("f"))
      return Float.parseFloat(text.substring(0, text.length() - 1));
    if (text.endsWith("D") || text.endsWith("d"))
      // the D suffix asks for a double, so it never takes the exact BigDecimal path of a suffix-less literal
      return Double.parseDouble(text.substring(0, text.length() - 1));
    // A suffix-less literal is a double. Parsing it as a float made `0.05` mean 0.05000000074505806, which
    // silently dropped every record sitting exactly on the boundary of a comparison against a DOUBLE or DECIMAL
    // property, and turned any magnitude above Float.MAX_VALUE into infinity. The `F` suffix asks for single
    // precision (issue #7609).
    return parseSuffixlessDecimal(text);
  }

  /**
   * Parses a suffix-less decimal literal (issue #8872). It stays a {@link Double} when a double holds it: at most 17
   * significant digits (the {@code printf("%.17g"} round-trip form, which must keep matching the stored double), or a
   * value the double prints back as the same number. A literal with more digits than that, which a double would truncate,
   * is kept as an exact {@link BigDecimal} so a DECIMAL target or comparison sees what the user typed. Accepted
   * limitation: a 16 or 17 digit literal on a DECIMAL property still goes through the double.
   * <p>
   * Hex floats, values outside the double range and a scale beyond {@link #MAX_EXACT_DECIMAL_SCALE} stay doubles, so a
   * hostile exponent cannot become a BigDecimal whose arithmetic expands about a billion digits (the scale cap and the finite
   * double range together bound the precision). Text of 15 characters or fewer is always a double (cheap pre-filter).
   */
  private static Number parseSuffixlessDecimal(final String text) {
    final double d = Double.parseDouble(text);
    if (text.length() > 15 && !Double.isInfinite(d)) {
      try {
        final BigDecimal exact = new BigDecimal(text);
        final int precision = exact.precision();
        // up to 17 significant digits is what a double carries (the `printf("%.17g")` round-trip form): such a literal IS
        // the double, and turning it into a BigDecimal would stop it matching the stored double in an unindexed scan
        if (precision > MAX_DOUBLE_DIGITS && Math.abs(exact.scale()) <= MAX_EXACT_DECIMAL_SCALE
            && exact.compareTo(new BigDecimal(Double.toString(d))) != 0)
          return exact;
      } catch (final NumberFormatException ignore) {
        // a hex float (BigDecimal rejects it) or an exponent that does not fit an int (underflow to 0.0): the double is
        // what the literal always evaluated to
      }
    }
    return d;
  }

  /**
   * String literal visitor.
   */
  @Override
  public BaseExpression visitStringLiteral(final SQLParser.StringLiteralContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    // STRING_LITERAL or RID_STRING ("@rid") — store as-is including quotes
    // BaseExpression.execute() will handle unquoting and escape sequence decoding
    final String text = ctx.STRING_LITERAL() != null ? ctx.STRING_LITERAL().getText() : ctx.RID_STRING().getText();
    baseExpr.string = text;

    // Process modifiers (method calls like .prefix(), .toUpperCase(), etc.)
    baseExpr.modifier = buildModifierChain(ctx.modifier());

    return baseExpr;
  }

  /**
   * NULL literal visitor.
   */
  @Override
  public BaseExpression visitNullBaseExpr(final SQLParser.NullBaseExprContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();
    baseExpr.isNull = true;
    // The grammar accepts `NULL modifier*` (`null.ifNull('default')`, `null.asString()`) and this visitor used to
    // drop the modifiers on the floor, so the whole method/selector chain was silently discarded (issue #7774).
    baseExpr.modifier = buildModifierChain(ctx.modifier());
    return baseExpr;
  }

  /**
   * @this literal visitor.
   */
  @Override
  public BaseExpression visitThisLiteral(final SQLParser.ThisLiteralContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();
    final RecordAttribute attr = new RecordAttribute();
    attr.setName("@this");
    final BaseIdentifier baseId = new BaseIdentifier(attr);
    baseExpr.identifier = baseId;
    return baseExpr;
  }

  /**
   * Input parameter visitor.
   */
  @Override
  public BaseExpression visitInputParam(final SQLParser.InputParamContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();
    baseExpr.inputParam = (InputParameter) visit(ctx.inputParameter());
    // The grammar accepts `:param.method()` / `:param[0]` and this visitor used to drop the modifiers on the floor,
    // so `:list.join('-')` silently answered the bare parameter value (found while fixing issue #7027).
    baseExpr.modifier = buildModifierChain(ctx.modifier());
    return baseExpr;
  }

  /**
   * Links the modifiers of a base expression (method calls, suffixes, array selectors) into the singly linked chain
   * {@link BaseExpression#modifier} expects, in source order.
   *
   * @return the head of the chain, or {@code null} when there is no modifier
   */
  private Modifier buildModifierChain(final List<SQLParser.ModifierContext> modifierContexts) {
    Modifier firstModifier = null;
    Modifier currentModifier = null;
    if (modifierContexts != null)
      for (final SQLParser.ModifierContext modCtx : modifierContexts) {
        final Modifier modifier = (Modifier) visit(modCtx);
        if (firstModifier == null)
          firstModifier = modifier;
        else
          currentModifier.next = modifier;
        // A VISITED MODIFIER MAY ALREADY BE A CHAIN (A PARENTHESISED STATEMENT'S MODIFIERS ARE): APPEND AFTER ITS TAIL,
        // NOT AFTER ITS HEAD, OR THE NEXT ONE WOULD OVERWRITE THE REST OF IT
        currentModifier = modifier;
        while (currentModifier.next != null)
          currentModifier = currentModifier.next;
      }
    return firstModifier;
  }

  /**
   * Function call visitor (e.g., EXPAND(arr), SUM(price)).
   */
  @Override
  public BaseExpression visitFunctionCallExpr(final SQLParser.FunctionCallExprContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    try {
      // Create the AST structure: BaseExpression -> BaseIdentifier -> LevelZeroIdentifier -> FunctionCall
      final FunctionCall funcCall = (FunctionCall) visit(ctx.functionCall());

      final LevelZeroIdentifier levelZero = new LevelZeroIdentifier();
      levelZero.functionCall = funcCall;

      final BaseIdentifier baseId = new BaseIdentifier();
      baseId.levelZero = levelZero;

      baseExpr.identifier = baseId;

      // Handle nested projections, method calls, array selectors, and modifiers on function call
      // Grammar: functionCall: identifier LPAREN ... RPAREN nestedProjection* methodCall* arraySelector* modifier*
      final SQLParser.FunctionCallContext funcCtx = ctx.functionCall();

      Modifier firstModifier = null;
      Modifier currentModifier = null;

      // Process nested projections (:{x}, :{x,y}, etc.) - these come FIRST
      if (funcCtx.nestedProjection() != null) {
        for (final SQLParser.NestedProjectionContext projCtx : funcCtx.nestedProjection()) {
          final NestedProjection nestedProj = (NestedProjection) visit(projCtx);
          // Convert to a Modifier for the AST structure
          final Modifier modifier = new Modifier();
          modifier.nestedProjection = nestedProj;
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      // Process method calls (.out('Follows'), etc.)
      if (funcCtx.methodCall() != null) {
        for (final SQLParser.MethodCallContext methodCtx : funcCtx.methodCall()) {
          final Modifier modifier = createModifierForMethodCall(methodCtx);
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      // Process array selectors
      if (funcCtx.arraySelector() != null) {
        for (final SQLParser.ArraySelectorContext selectorCtx : funcCtx.arraySelector()) {
          final Modifier modifier = createModifierForArraySelector(selectorCtx);
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      // Process modifiers
      if (funcCtx.modifier() != null) {
        for (final SQLParser.ModifierContext modCtx : funcCtx.modifier()) {
          final Modifier modifier = (Modifier) visit(modCtx);
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      // Set the first modifier on the base expression
      if (firstModifier != null) {
        baseExpr.modifier = firstModifier;
      }

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build function call expression: " + e.getMessage(), e);
    }

    return baseExpr;
  }

  /**
   * Array literal visitor - handles [expr1, expr2, ...] syntax with optional modifiers.
   */
  @Override
  public BaseExpression visitArrayLit(final SQLParser.ArrayLitContext ctx) {
    // The BaseExpression WRAP around it is load-bearing beyond this method: it is how
    // BaseExpression#carriesItsOwnModifierTail() recognises this atom as one the grammar gives a modifier* tail,
    // and so how a redundant pair of written parentheses around it is kept out of an unaliased projection's name
    // (issue #7896). Attaching the node raw would slip past that and rename the column.
    final ArrayLiteralExpression arrayLiteral = new ArrayLiteralExpression();

    // Visit each expression in the array literal
    if (ctx.arrayLiteral().expression() != null) {
      for (final SQLParser.ExpressionContext exprCtx : ctx.arrayLiteral().expression()) {
        final Object visited = visit(exprCtx);

        // Handle case where visit returns Json instead of Expression (for JSON literals)
        final Expression expr;
        if (visited instanceof Json json) {
          // Wrap Json in Expression
          expr = new Expression();
          expr.json = json;
        } else {
          expr = (Expression) visited;
        }

        arrayLiteral.addItem(expr);
      }
    }

    // Wrap in BaseExpression with mathExpression set to our array literal
    final Expression expression = new Expression();
    expression.mathExpression = arrayLiteral;

    final BaseExpression baseExpr = new BaseExpression();
    baseExpr.expression = expression;

    // Process modifiers (method calls like .keys(), .values(), etc.)
    baseExpr.modifier = buildModifierChain(ctx.modifier());

    return baseExpr;
  }

  /**
   * Function call visitor - parses function name and parameters.
   * Grammar: identifier LPAREN (STAR | DISTINCT? expression (COMMA expression)*)? RPAREN
   */
  @Override
  public FunctionCall visitFunctionCall(final SQLParser.FunctionCallContext ctx) {
    final FunctionCall funcCall = new FunctionCall();

    try {
      // Function name
      final Identifier funcName = (Identifier) visit(ctx.identifier());
      funcCall.name = funcName;

      // Parameters (using reflection for protected field)
      if (ctx.STAR() != null) {
        // Handle COUNT(*), SUM(*), etc. - create a parameter representing *
        final List<Expression> params = new ArrayList<>();
        final Expression starExpr = new Expression();
        final BaseExpression baseExpr = new BaseExpression();

        // Create a special identifier for * using SuffixIdentifier with star flag
        final BaseIdentifier starId = new BaseIdentifier();
        final SuffixIdentifier suffix = new SuffixIdentifier();
        suffix.star = true;
        starId.suffix = suffix;

        baseExpr.identifier = starId;
        starExpr.mathExpression = baseExpr;
        params.add(starExpr);
        funcCall.params = params;
      } else if (CollectionUtils.isNotEmpty(ctx.expression())) {
        // Aggregate over the distinct values only: count(DISTINCT x), sum(DISTINCT x)... (issue #8889)
        funcCall.distinct = ctx.DISTINCT() != null;
        // Regular parameters
        final List<Expression> params = new ArrayList<>();
        for (final SQLParser.ExpressionContext exprCtx : ctx.expression()) {
          params.add((Expression) visit(exprCtx));
        }
        funcCall.params = params;
      }

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build function call: " + e.getMessage(), e);
    }

    return funcCall;
  }

  /**
   * Identifier chain visitor (foo.bar.baz with modifiers).
   */
  @Override
  public BaseExpression visitIdentifierChain(final SQLParser.IdentifierChainContext ctx) {
    final BaseExpression baseExpr = new BaseExpression();

    // Build identifier chain
    if (ctx.identifier() != null) {
      final SQLParser.IdentifierContext firstIdCtx = ctx.identifier();

      // Detect namespace-qualified function calls: geo.methodName(args), vector.sum(v), node.relationship.exists(n),
      // apoc.text.indexOf(s, t)
      // Pattern: a base identifier, any DOT-identifiers and at least one methodCall, where the dotted name up to and including
      // the first methodCall names a function → rewrite as FunctionCall("namespace.methodName", args) and chain whatever follows
      // it as modifiers. Done here, on the AST, because everything the planner decides about a call (whether it aggregates
      // above all) it decides by walking the AST.
      if (CollectionUtils.isNotEmpty(ctx.methodCall())
          && firstIdCtx.RID_ATTR() == null && firstIdCtx.TYPE_ATTR() == null
          && firstIdCtx.IN_ATTR() == null && firstIdCtx.OUT_ATTR() == null && firstIdCtx.THIS() == null
          && firstIdCtx.CAT_ATTR() == null) {
        final String qualifier = functionQualifier(firstIdCtx, ctx.propertyName());
        if (qualifier != null && isNamespacedFunctionCall(qualifier, !ctx.propertyName().isEmpty(), ctx.methodCall(0)))
          return buildNamespaceQualifiedFunctionCall(qualifier, ctx.methodCall(), ctx);
      }

      // Check if the first identifier is a record attribute (@rid, @type, @in, @out, @this),
      // including backtick-quoted variants like `@rid`
      final SuffixIdentifier firstSuffix = buildSuffixForIdentifier(firstIdCtx);
      final BaseIdentifier baseId = new BaseIdentifier();
      baseId.suffix = firstSuffix;
      baseExpr.identifier = baseId;

      // Build modifier chain from additional identifiers, methodCalls, arraySelectors and modifiers
      Modifier firstModifier = null;
      Modifier currentModifier = null;

      try {

        // Process additional property names (DOT propertyName)* - e.g., "custom.label"
        if (!ctx.propertyName().isEmpty()) {
          for (final SQLParser.PropertyNameContext propCtx : ctx.propertyName()) {
            final Modifier modifier = new Modifier();

            // Check if this identifier is a record attribute (@rid, @type, @in, @out, @this)
            modifier.suffix = buildSuffixForPropertyName(propCtx);

            if (firstModifier == null) {
              firstModifier = modifier;
              currentModifier = modifier;
            } else {
              currentModifier.next = modifier;
              currentModifier = modifier;
            }
          }
        }

        // Process method calls (.substring(0,1), etc.)
        if (ctx.methodCall() != null) {
          for (final SQLParser.MethodCallContext methodCtx : ctx.methodCall()) {
            final Modifier modifier = createModifierForMethodCall(methodCtx);
            if (firstModifier == null) {
              firstModifier = modifier;
              currentModifier = modifier;
            } else {
              currentModifier.next = modifier;
              currentModifier = modifier;
            }
          }
        }

        // Process array selectors
        if (ctx.arraySelector() != null) {
          for (final SQLParser.ArraySelectorContext selectorCtx : ctx.arraySelector()) {
            final Modifier modifier = createModifierForArraySelector(selectorCtx);
            if (firstModifier == null) {
              firstModifier = modifier;
              currentModifier = modifier;
            } else {
              currentModifier.next = modifier;
              currentModifier = modifier;
            }
          }
        }

        // Process modifiers (DOT identifier or more array selectors)
        if (ctx.modifier() != null) {
          for (final SQLParser.ModifierContext modCtx : ctx.modifier()) {
            final Modifier modifier = (Modifier) visit(modCtx);
            if (firstModifier == null) {
              firstModifier = modifier;
              currentModifier = modifier;
            } else {
              currentModifier.next = modifier;
              currentModifier = modifier;
            }
          }
        }
      } catch (final Exception e) {
        throw new CommandSQLParsingException("Failed to build modifier chain: " + e.getMessage(), e);
      }

      // Set the first modifier on the base expression
      if (firstModifier != null) {
        baseExpr.modifier = firstModifier;
      }
    }

    return resolveTargetAlias(baseExpr);
  }

  /**
   * The dotted name a call written as {@code <base>.<p1>...<pN>.<method>(...)} would be a function of: the base alone when the
   * chain has no property names, {@code base.p1...pN} otherwise. Null when a property name is back-ticked or a record attribute
   * ({@code @rid}...), since such a chain addresses a record and never spells a function name.
   */
  private static String functionQualifier(final SQLParser.IdentifierContext firstIdCtx,
      final List<SQLParser.PropertyNameContext> propertyNames) {
    final String baseIdText = firstIdCtx.getText();
    if (propertyNames.isEmpty())
      return baseIdText;
    if (!isPlainNameSegment(baseIdText))
      return null;

    final StringBuilder qualifier = new StringBuilder(baseIdText);
    for (final SQLParser.PropertyNameContext propCtx : propertyNames) {
      final String segment = propCtx.getText();
      if (!isPlainNameSegment(segment))
        return null;
      qualifier.append('.').append(segment);
    }
    return qualifier.toString();
  }

  private static boolean isPlainNameSegment(final String segment) {
    return !segment.isEmpty() && segment.charAt(0) != '`' && segment.charAt(0) != '@';
  }

  /**
   * Whether {@code <qualifier>.<methodCall>(...)} is a call of the function {@code <qualifier>.<methodCall>} rather than a
   * method call on the property chain {@code qualifier}: exactly when that function is registered (any letter case, with or
   * without the {@code apoc.} prefix, as {@link FunctionRegistry} resolves it for SQL and Cypher alike), and also, for an unknown
   * function, when a single-identifier qualifier is one of the {@link #FUNCTION_NAMESPACES} or a multi-part qualifier starts with
   * {@code apoc.}, so that a typo is reported as an unknown function and not answered as a method call on a missing property
   * (issue #12086). Any other multi-part qualifier ({@code a.b.size()}, {@code node.label.toUpperCase()}) stays a property chain
   * unless it spells a registered function. A back-ticked identifier is a property, never a namespace (issue #9076), and its
   * text keeps the back-ticks, so it matches neither.
   */
  private static boolean isNamespacedFunctionCall(final String qualifier, final boolean multipart,
      final SQLParser.MethodCallContext methodCtx) {
    if (multipart ? FunctionRegistry.hasApocPrefix(qualifier) : FUNCTION_NAMESPACES.contains(qualifier.toLowerCase(Locale.ROOT)))
      return true;
    return DefaultSQLFunctionFactory.getInstance().hasNamespacedFunction(qualifier + "." + methodCtx.identifier().getText());
  }

  /**
   * Builds a namespace-qualified FunctionCall BaseExpression from an identifierChain that looks like
   * "namespace.functionName(args)" — e.g. "geo.point(x, y)" or "geo.within(geom, geo.point(x, y))".
   * <p>
   * The identifierChain grammar rule captures "namespace" as the base identifier and ".functionName(args)"
   * as a methodCall. This helper recombines them into a proper FunctionCall AST node so that the
   * execution engine resolves "geo.point" as a registered SQL function rather than a field access.
   * <p>
   * Any further method calls, arraySelectors or modifiers that follow the first method call on the identifierChain are preserved
   * and chained onto the returned BaseExpression, in the order the generic path chains them: {@code vector.fuse(a, b).size()}.
   */
  private BaseExpression buildNamespaceQualifiedFunctionCall(final String namespace,
      final List<SQLParser.MethodCallContext> methodCalls, final SQLParser.IdentifierChainContext chainCtx) {
    final BaseExpression baseExpr = new BaseExpression();
    final SQLParser.MethodCallContext methodCtx = methodCalls.getFirst();

    try {
      // Build the combined function name: "geo.point", "geo.within", etc.
      final Identifier methodName = (Identifier) visit(methodCtx.identifier());
      final FunctionCall funcCall = new FunctionCall();
      funcCall.name = new Identifier(namespace + "." + methodName.getStringValue());

      // Collect arguments from the method call
      if (CollectionUtils.isNotEmpty(methodCtx.expression())) {
        final List<Expression> params = new ArrayList<>();
        for (final SQLParser.ExpressionContext exprCtx : methodCtx.expression()) {
          params.add((Expression) visit(exprCtx));
        }
        funcCall.params = params;
      }

      // Wrap the FunctionCall in the standard BaseExpression structure
      final LevelZeroIdentifier levelZero = new LevelZeroIdentifier();
      levelZero.functionCall = funcCall;
      final BaseIdentifier baseId = new BaseIdentifier();
      baseId.levelZero = levelZero;
      baseExpr.identifier = baseId;

      // Preserve any method calls, arraySelectors or modifiers that follow the function call
      Modifier firstModifier = null;
      Modifier currentModifier = null;

      for (int i = 1; i < methodCalls.size(); i++) {
        final Modifier modifier = createModifierForMethodCall(methodCalls.get(i));
        if (firstModifier == null) {
          firstModifier = modifier;
          currentModifier = modifier;
        } else {
          currentModifier.next = modifier;
          currentModifier = modifier;
        }
      }

      if (CollectionUtils.isNotEmpty(chainCtx.arraySelector())) {
        for (final SQLParser.ArraySelectorContext selectorCtx : chainCtx.arraySelector()) {
          final Modifier modifier = createModifierForArraySelector(selectorCtx);
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      if (CollectionUtils.isNotEmpty(chainCtx.modifier())) {
        for (final SQLParser.ModifierContext modCtx : chainCtx.modifier()) {
          final Modifier modifier = (Modifier) visit(modCtx);
          if (firstModifier == null) {
            firstModifier = modifier;
            currentModifier = modifier;
          } else {
            currentModifier.next = modifier;
            currentModifier = modifier;
          }
        }
      }

      if (firstModifier != null)
        baseExpr.modifier = firstModifier;

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build namespace-qualified function call: " + e.getMessage(), e);
    }

    return baseExpr;
  }

  /**
   * Create a Modifier for an array selector context.
   * <p>
   * Note: visitArraySingleSelector can return ArraySelector OR ArrayRangeSelector
   * (when the selector contains INTEGER_RANGE or ELLIPSIS_INTEGER_RANGE).
   */
  private Modifier createModifierForArraySelector(final SQLParser.ArraySelectorContext selectorCtx) {
    // Visit the selector to get the appropriate type
    final Object selector = visit(selectorCtx);

    // If visit() already returned a Modifier (e.g., from arrayFilterSelector), use it directly
    if (selector instanceof Modifier) {
      return (Modifier) selector;
    }

    // Otherwise, create a Modifier and wrap the selector
    final Modifier modifier = new Modifier();

    try {
      // Set squareBrackets flag
      modifier.squareBrackets = true;

      if (selector instanceof ArrayRangeSelector) {
        // Range selector [0..3] or [0...3] or INTEGER_RANGE from arraySingleSelector
        modifier.arrayRange = (ArrayRangeSelector) selector;
      } else if (selector instanceof ArraySingleValuesSelector) {
        // Multi-value selector [0, 1, 3] from arrayMultiSelector
        modifier.arraySingleValues = (ArraySingleValuesSelector) selector;
      } else if (selector instanceof ArraySelector) {
        // Single selector - wrap in ArraySingleValuesSelector
        final ArraySingleValuesSelector singleValues = new ArraySingleValuesSelector();
        singleValues.items.add((ArraySelector) selector);

        modifier.arraySingleValues = singleValues;
      } else if (selector instanceof OrBlock) {
        // Condition selector [whereClause]
        modifier.condition = (OrBlock) selector;
      }
      // arrayFilterSelector returns Modifier directly, handled above

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to create modifier for array selector: " + e.getMessage(), e);
    }

    return modifier;
  }

  /**
   * Create a Modifier for a method call context.
   * Grammar: methodCall: DOT identifier LPAREN (expression (COMMA expression)*)? RPAREN
   * <p>
   * Example: type.substring(0,1) creates a Modifier with a MethodCall
   */
  private Modifier createModifierForMethodCall(final SQLParser.MethodCallContext methodCtx) {
    final Modifier modifier = new Modifier();

    try {
      // Create MethodCall object
      final MethodCall methodCall = new MethodCall();

      // Set method name
      methodCall.methodName = (Identifier) visit(methodCtx.identifier());

      // Set parameters
      if (methodCtx.expression() != null) {
        for (final SQLParser.ExpressionContext exprCtx : methodCtx.expression()) {
          methodCall.params.add((Expression) visit(exprCtx));
        }
      }

      // Set methodCall field in Modifier
      modifier.methodCall = methodCall;

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to create modifier for method call: " + e.getMessage(), e);
    }

    return modifier;
  }

  /**
   * Builds a SuffixIdentifier for the given identifier context, recognising record attributes
   * ({@code @rid}, {@code @type}, {@code @in}, {@code @out}, {@code @cat}, {@code @this}, etc.)
   * whether they appear as unquoted tokens (e.g. {@code .@rid}) or as backtick-quoted identifiers
   * (e.g. {@code .`@rid`}).
   */
  private SuffixIdentifier buildSuffixForIdentifier(final SQLParser.IdentifierContext idCtx) {
    // Unquoted record attribute tokens (@rid, @type, @in, @out, @this, @rid_id, @rid_pos, @props, @cat)
    if (idCtx.RID_ATTR() != null || idCtx.TYPE_ATTR() != null ||
        idCtx.IN_ATTR() != null || idCtx.OUT_ATTR() != null ||
        idCtx.THIS() != null || idCtx.RID_ID_ATTR() != null ||
        idCtx.RID_POS_ATTR() != null || idCtx.PROPS_ATTR() != null || idCtx.CAT_ATTR() != null) {
      final RecordAttribute attr = new RecordAttribute();
      attr.setName(idCtx.getText());
      return new SuffixIdentifier(attr);
    }
    // Quoted identifiers (e.g. `@rid`) or plain identifiers whose value matches a record attribute
    final Identifier id = (Identifier) visit(idCtx);
    if (isRecordAttributeName(id.getStringValue())) {
      final RecordAttribute attr = new RecordAttribute();
      attr.setName(id.getStringValue());
      return new SuffixIdentifier(attr);
    }
    return new SuffixIdentifier(id);
  }

  /**
   * Builds a SuffixIdentifier for a propertyName context: either a regular identifier (delegated to
   * {@link #buildSuffixForIdentifier}) or the reserved keyword FROM used as a property name (issue #5092).
   */
  private SuffixIdentifier buildSuffixForPropertyName(final SQLParser.PropertyNameContext propCtx) {
    if (propCtx.identifier() != null)
      return buildSuffixForIdentifier(propCtx.identifier());
    // Reserved keyword (FROM) used as a property name: keep the text as written
    return new SuffixIdentifier(new Identifier(propCtx.getText()));
  }

  /**
   * Returns true if the given name matches a known internal record attribute
   * ({@code @rid}, {@code @type}, {@code @in}, {@code @out}, {@code @cat}, {@code @props}, {@code @this}).
   */
  private static boolean isRecordAttributeName(final String name) {
    if (name == null)
      return false;
    return Property.RID_PROPERTY.equalsIgnoreCase(name) ||
        Property.TYPE_PROPERTY.equalsIgnoreCase(name) ||
        Property.IN_PROPERTY.equalsIgnoreCase(name) ||
        Property.OUT_PROPERTY.equalsIgnoreCase(name) ||
        Property.CAT_PROPERTY.equalsIgnoreCase(name) ||
        Property.PROPERTY_TYPES_PROPERTY.equalsIgnoreCase(name) ||
        Property.THIS_PROPERTY.equalsIgnoreCase(name);
  }

  /**
   * Visit modifier (DOT identifier with optional parentheses or array selector).
   * Grammar: modifier: DOT identifier (LPAREN (expression (COMMA expression)*)? RPAREN)? | arraySelector
   * <p>
   * Handles both property access (.identifier) and method calls (.identifier(args))
   */
  @Override
  public Modifier visitModifier(final SQLParser.ModifierContext ctx) {
    final Modifier modifier = new Modifier();

    try {
      if (ctx.STAR() != null) {
        // Wildcard suffix: .*
        final SuffixIdentifier suffix = new SuffixIdentifier();
        suffix.star = true;
        modifier.suffix = suffix;
      } else if (ctx.propertyName() != null) {
        // Check if this is a method call (has parentheses) or property access (no parentheses)
        if (ctx.LPAREN() != null) {
          // Method call: .identifier(args)
          final MethodCall methodCall = new MethodCall();
          methodCall.methodName = (Identifier) visit(ctx.propertyName());

          // Add parameters if present
          if (ctx.expression() != null) {
            for (final SQLParser.ExpressionContext exprCtx : ctx.expression()) {
              methodCall.params.add((Expression) visit(exprCtx));
            }
          }

          modifier.methodCall = methodCall;
        } else {
          // Property access: .identifier — may be a record attribute like @rid
          modifier.suffix = buildSuffixForPropertyName(ctx.propertyName());
        }
      } else if (ctx.arraySelector() != null) {
        // Array selector modifier
        return createModifierForArraySelector(ctx.arraySelector());
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build modifier: " + e.getMessage(), e);
    }

    return modifier;
  }

  /**
   * Parenthesized statement visitor.
   * Handles (statement) - subqueries and nested statements.
   * Grammar: LPAREN statement RPAREN modifier*
   */
  @Override
  public BaseExpression visitParenthesizedStmt(final SQLParser.ParenthesizedStmtContext ctx) {
    final Statement stmt = (Statement) visit(ctx.statement());
    final BaseExpression result;
    if (stmt instanceof SelectStatement) {
      // Return a SubqueryExpression that wraps the SELECT statement
      result = new SubqueryExpression((SelectStatement) stmt);
    } else {
      // For other statements (INSERT, UPDATE, DELETE, etc.), wrap them in a StatementExpression
      // This allows statements like: INSERT INTO foo SET x = (INSERT INTO bar SET y = 1)
      result = new StatementExpression(stmt);
    }

    // Process modifiers if present (e.g., (SELECT ...).name or (SELECT ...)[0])
    result.setModifier(buildModifierChain(ctx.modifier()));

    return result;
  }

  /**
   * Parenthesized expression visitor.
   * Handles (expression) - pure expressions in parentheses.
   * Grammar: LPAREN expression RPAREN modifier*
   */
  @Override
  public BaseExpression visitParenthesizedExpr(final SQLParser.ParenthesizedExprContext ctx) {
    // Regular parenthesized expression
    final BaseExpression baseExpr = new BaseExpression();
    baseExpr.expression = (Expression) visit(ctx.expression());
    // Remember that the parentheses were WRITTEN, so the rendering can put them back - see
    // BaseExpression#parenthesized. Without it `(1 + 2) * 3` renders as `1 + 2 * 3` (issue #6359, item 2).
    baseExpr.parenthesized = true;

    // Process modifiers if present
    baseExpr.setModifier(buildModifierChain(ctx.modifier()));

    return baseExpr;
  }

  /**
   * Simple CASE expression visitor.
   * Grammar: caseExpression : CASE caseAlternative+ (ELSE expression)? END
   * Grammar: caseAlternative : WHEN whereClause THEN expression
   */
  public BaseExpression visitCaseExpr(final SQLParser.CaseExprContext ctx) {
    // The BaseExpression WRAP around it is load-bearing beyond this method: it is how
    // BaseExpression#carriesItsOwnModifierTail() recognises this atom as one the grammar gives a modifier* tail,
    // and so how a redundant pair of written parentheses around it is kept out of an unaliased projection's name
    // (issue #7896). Attaching the node raw would slip past that and rename the column.
    final SQLParser.CaseExpressionContext caseCtx = ctx.caseExpression();

    // Build list of alternatives
    final List<CaseAlternative> alternatives = new ArrayList<>();
    for (final SQLParser.CaseAlternativeContext altCtx : caseCtx.caseAlternative()) {
      // WHEN clause is a whereClause (boolean condition), THEN clause is an expression
      final WhereClause whereClause = (WhereClause) visit(altCtx.whereClause());
      final Expression thenExpression = (Expression) visit(altCtx.expression());

      alternatives.add(new CaseAlternative(whereClause, thenExpression));
    }

    // Handle ELSE clause (may be null)
    Expression elseExpression = null;
    if (caseCtx.ELSE() != null && caseCtx.expression() != null)
      elseExpression = (Expression) visit(caseCtx.expression());

    // Create CaseExpression (simple form - no case expression)
    final CaseExpression caseExpression = new CaseExpression(alternatives, elseExpression);

    // Wrap in Expression, then in BaseExpression
    final Expression wrapperExpression = new Expression();
    wrapperExpression.mathExpression = caseExpression;

    final BaseExpression result = new BaseExpression();
    result.expression = wrapperExpression;

    // Process modifiers if any
    result.modifier = buildModifierChain(ctx.modifier());

    return result;
  }

  /**
   * Extended CASE expression visitor.
   * Grammar: extendedCaseExpression : CASE expression extendedCaseAlternative+ (ELSE expression)? END
   * Grammar: extendedCaseAlternative : WHEN expression THEN expression
   */
  public BaseExpression visitExtendedCaseExpr(final SQLParser.ExtendedCaseExprContext ctx) {
    // The BaseExpression WRAP around it is load-bearing beyond this method: it is how
    // BaseExpression#carriesItsOwnModifierTail() recognises this atom as one the grammar gives a modifier* tail,
    // and so how a redundant pair of written parentheses around it is kept out of an unaliased projection's name
    // (issue #7896). Attaching the node raw would slip past that and rename the column.
    final SQLParser.ExtendedCaseExpressionContext caseCtx = ctx.extendedCaseExpression();

    // Get the case expression (the value being tested) - first expression in the list
    final List<SQLParser.ExpressionContext> exprList = caseCtx.expression();
    final Expression testExpression = (Expression) visit(exprList.get(0));

    // Build list of alternatives
    final List<CaseAlternative> alternatives = new ArrayList<>();
    for (final SQLParser.ExtendedCaseAlternativeContext altCtx : caseCtx.extendedCaseAlternative()) {
      // Each alternative has 2 expressions: WHEN expression THEN expression
      final List<SQLParser.ExpressionContext> exprs = altCtx.expression();
      final Expression whenExpression = (Expression) visit(exprs.get(0));
      final Expression thenExpression = (Expression) visit(exprs.get(1));
      alternatives.add(new CaseAlternative(whenExpression, thenExpression));
    }

    // Handle ELSE clause (may be null)
    // ELSE expression is the last expression in the list (if ELSE exists)
    Expression elseExpression = null;
    if (caseCtx.ELSE() != null && exprList.size() > 1)
      elseExpression = (Expression) visit(exprList.get(exprList.size() - 1));

    // Create CaseExpression (extended form - with case expression)
    final CaseExpression caseExpression = new CaseExpression(testExpression, alternatives, elseExpression);

    // Wrap in Expression, then in BaseExpression
    final Expression wrapperExpression = new Expression();
    wrapperExpression.mathExpression = caseExpression;

    final BaseExpression result = new BaseExpression();
    result.expression = wrapperExpression;

    // Process modifiers if any
    result.modifier = buildModifierChain(ctx.modifier());

    return result;
  }

  // HELPER METHODS

  /**
   * Create an Expression that wraps a SelectStatement for execution.
   * When the expression is evaluated, it executes the subquery and returns the result.
   * For (SELECT ...) IN collection, we need to extract values from Results and check if ANY match.
   */
  private Expression createStatementExpression(final SelectStatement statement) {
    final Expression expr = new Expression();
    expr.mathExpression = new SubqueryExpression(statement);
    return expr;
  }

  /**
   * Convert a SQL Expression to an OpenCypher Expression for use in CASE statements.
   * Creates a wrapper that delegates to the SQL Expression's execute method.
   */
  private com.arcadedb.query.opencypher.ast.Expression convertToOpenCypherExpression(final Expression sqlExpression) {
    return new SqlExpressionAsCypherExpression(sqlExpression);
  }

  /**
   * Convert a SQL WhereClause to an OpenCypher Expression that evaluates to boolean.
   * Creates a wrapper that delegates to the WhereClause's evaluateExpression method.
   */
  private com.arcadedb.query.opencypher.ast.Expression convertWhereClauseToExpression(final WhereClause whereClause) {
    return new WhereClauseAsCypherExpression(whereClause);
  }

  /**
   * A SQL {@link Expression} seen as an OpenCypher expression: evaluates through the SQL expression's execute method.
   * The OpenCypher interface is named in full because {@link Expression} here is the SQL parser's.
   */
  private static final class SqlExpressionAsCypherExpression implements com.arcadedb.query.opencypher.ast.Expression {
    private final Expression sqlExpression;

    private SqlExpressionAsCypherExpression(final Expression sqlExpression) {
      this.sqlExpression = sqlExpression;
    }

    @Override
    public Object evaluate(final Result result, final CommandContext context) {
      return sqlExpression.execute(result, context);
    }

    @Override
    public boolean isAggregation() {
      // Check if expression is aggregate - pass null context as it's typically not needed for this check
      return sqlExpression.isAggregate(null);
    }

    @Override
    public String getText() {
      return sqlExpression.toString();
    }
  }

  /**
   * A SQL {@link WhereClause} seen as an OpenCypher expression that evaluates to boolean.
   */
  private static final class WhereClauseAsCypherExpression implements com.arcadedb.query.opencypher.ast.Expression {
    private final WhereClause whereClause;

    private WhereClauseAsCypherExpression(final WhereClause whereClause) {
      this.whereClause = whereClause;
    }

    @Override
    public Object evaluate(final Result result, final CommandContext context) {
      return whereClause.evaluateExpression(result, context);
    }

    @Override
    public boolean isAggregation() {
      // WHERE clauses in CASE typically don't contain aggregate functions
      // If they did, it would be handled by the underlying OrBlock
      return false;
    }

    @Override
    public String getText() {
      return whereClause.toString();
    }
  }

  /**
   * Map ANTLR comparison operator to ArcadeDB BinaryCompareOperator.
   */
  private BinaryCompareOperator mapComparisonOperator(final SQLParser.ComparisonOperatorContext ctx) {
    if (ctx.EQ() != null || ctx.EQEQ() != null) {
      return new EqualsCompareOperator();
    } else if (ctx.NE() != null) {
      return new NeOperator();
    } else if (ctx.NEQ() != null) {
      return new NeqOperator();
    } else if (ctx.LT() != null) {
      return new LtOperator();
    } else if (ctx.GT() != null) {
      return new GtOperator();
    } else if (ctx.LE() != null) {
      return new LeOperator();
    } else if (ctx.GE() != null) {
      return new GeOperator();
    } else if (ctx.NSEQ() != null) {
      return new NullSafeEqualsCompareOperator();
    } else if (ctx.NEAR() != null) {
      return new NearOperator();
    } else if (ctx.WITHIN() != null) {
      return new WithinOperator();
    }

    throw new CommandSQLParsingException("Unknown comparison operator: " + ctx.getText());
  }

  /**
   * Visit propertyName (identifier or the reserved keyword FROM used as a property name, issue #5092)
   * and create the Identifier AST object.
   */
  @Override
  public Identifier visitPropertyName(final SQLParser.PropertyNameContext ctx) {
    if (ctx.identifier() != null)
      return (Identifier) visit(ctx.identifier());
    // Reserved keyword (FROM) used as a property name: keep the text as written
    return new Identifier(ctx.getText());
  }

  /**
   * Visit identifier and create Identifier AST object.
   */
  @Override
  public Identifier visitIdentifier(final SQLParser.IdentifierContext ctx) {
    if (ctx.IDENTIFIER() != null) {
      return new Identifier(ctx.IDENTIFIER().getText());
    } else if (ctx.QUOTED_IDENTIFIER() != null) {
      return Identifier.quoted(ctx.QUOTED_IDENTIFIER().getText());
    } else {
      // Handle keywords used as identifiers (NAME, VALUE, TYPE, etc.)
      // Note: Record attributes (@rid, @type, @in, @out) are handled in visitIdentifierChain
      return new Identifier(ctx.getText());
    }
  }

  /**
   * Visit rid (record ID).
   * Supports negative cluster IDs: #-1:-1
   */
  @Override
  public Rid visitRid(final SQLParser.RidContext ctx) {
    final Rid rid = new Rid();

    // Check if it's an expression-based RID: {rid: expr} or {"@rid": expr}
    if (ctx.expression() != null) {
      rid.expression = (Expression) visit(ctx.expression());
      rid.legacy = false;
    } else if (ctx.bucket != null && ctx.position != null) {
      // Legacy format: #bucket:position or bucket:position (supports negative numbers)
      rid.bucket = ridPart(ctx.bucketSign, ctx.bucket);
      if (ctx.link != null)
        // #link:bucket:position, A RECORD OF A LINKED DATABASE (ISSUE #15819)
        rid.bucket.setValue(RID.linkedBucketId(ridPart(null, ctx.link).getValue().longValue(), rid.bucket.getValue().longValue()));
      rid.position = ridPart(ctx.positionSign, ctx.position);
      rid.legacy = true;
    }

    return rid;
  }

  /**
   * One of the two numbers of a RID, with its sign if it has one. They are read in decimal, as the RID's own text form
   * ({@code #12:10}, {@code new RID("#12:010")}) is: a record address, not a numeric literal, so {@code #12:010} is
   * {@code #12:10} and not the octal {@code #12:8} (issue #12082). Read off the tokens of the RID, because a list of thousands of
   * them is the FROM target of a statement parsed on every execution (issue #13239).
   */
  private static PInteger ridPart(final Token sign, final Token digits) {
    final PInteger part = new PInteger();
    final String text = sign == null ? digits.getText() : "-" + digits.getText();

    try {
      part.setValue(Integer.parseInt(text));
    } catch (final NumberFormatException e) {
      // If it's too large for int, try long
      part.setValue(Long.parseLong(text));
    }

    return part;
  }

  /**
   * Visit input parameter (?, :name, $1).
   */
  @Override
  public InputParameter visitInputParameter(final SQLParser.InputParameterContext ctx) {
    if (ctx.HOOK() != null) {
      // Positional parameter: ?, numbered by where it is written (#8434)
      final PositionalParameter param = new PositionalParameter();
      param.paramNumber = sequentialParamNumber(ctx, ctx.HOOK().getSymbol());
      return param;
    } else if (ctx.COLON() != null && (ctx.identifier() != null || ctx.MAXDEPTH() != null || ctx.mapKeyword() != null)) {
      // Named parameter: :name, or a keyword used as the name (#12140), spelled as written like an identifier is. :from
      // keeps the lower case it was always bound under
      final String paramName;
      if (ctx.identifier() != null) {
        final Identifier id = (Identifier) visit(ctx.identifier());
        paramName = id.getValue();
      } else if (ctx.mapKeyword() != null && ctx.mapKeyword().FROM() != null)
        paramName = ctx.mapKeyword().getText().toLowerCase(Locale.ROOT);
      else
        paramName = ctx.MAXDEPTH() != null ? ctx.MAXDEPTH().getText() : ctx.mapKeyword().getText();
      final NamedParameter param = new NamedParameter();
      param.paramName = paramName;
      // an extracted literal is bound by name only: no number that could pick up a caller's positional value
      param.paramNumber = isExtractedLiteral(ctx) ? -1 : sequentialParamNumber(ctx, ctx.COLON().getSymbol());
      return param;
    } else if (ctx.INTEGER_LITERAL() != null) {
      // Positional parameter: $1, $2, etc.
      final int paramNum = parseIntegerClause(ctx.INTEGER_LITERAL().getText());
      final PositionalParameter param = new PositionalParameter();
      param.paramNumber = paramNum;
      return param;
    } else if (ctx.COLON() != null && ctx.INTEGER_LITERAL() != null) {
      // Named parameter: :1, :2, etc. (numeric named params)
      final int paramNum = parseIntegerClause(ctx.INTEGER_LITERAL().getText());
      final NamedParameter param = new NamedParameter();
      param.paramName = String.valueOf(paramNum);
      param.paramNumber = paramNum;
      return param;
    }

    throw new CommandSQLParsingException("Unknown input parameter format");
  }

  /**
   * Visit bucket list (bucket:[name1, name2, ...]).
   */
  @Override
  public BucketList visitBucketList(final SQLParser.BucketListContext ctx) {
    final BucketList bucketList = new BucketList();

    for (final SQLParser.IdentifierContext idCtx : ctx.identifier()) {
      final Identifier id = (Identifier) visit(idCtx);
      bucketList.buckets.add(id);
    }

    return bucketList;
  }

  /**
   * Visit index identifier (index:name or special index types).
   */
  @Override
  public IndexIdentifier visitIndexIdentifier(final SQLParser.IndexIdentifierContext ctx) {
    final IndexIdentifier indexId = new IndexIdentifier();

    if (ctx.identifier() != null) {
      // index:name format
      indexId.indexName = (Identifier) visit(ctx.identifier());
      indexId.type = IndexIdentifier.Type.INDEX;
    } else if (ctx.INDEXVALUES_IDENTIFIER() != null) {
      indexId.indexName = indexValuesName(ctx.INDEXVALUES_IDENTIFIER().getText());
      indexId.type = IndexIdentifier.Type.VALUES;
    } else if (ctx.INDEXVALUESASC_IDENTIFIER() != null) {
      indexId.indexName = indexValuesName(ctx.INDEXVALUESASC_IDENTIFIER().getText());
      indexId.type = IndexIdentifier.Type.VALUESASC;
    } else if (ctx.INDEXVALUESDESC_IDENTIFIER() != null) {
      indexId.indexName = indexValuesName(ctx.INDEXVALUESDESC_IDENTIFIER().getText());
      indexId.type = IndexIdentifier.Type.VALUESDESC;
    }

    return indexId;
  }

  /**
   * The index name of an {@code indexvalues:}, {@code indexvaluesasc:} or {@code indexvaluesdesc:} token, which the lexer reads as
   * one token with its prefix: the name is what follows the colon, so the index is looked up by its own name. A back-tick quoted
   * name is read as a quoted identifier is anywhere else, which is how an index named {@code Type[property]} is written.
   */
  private static Identifier indexValuesName(final String tokenText) {
    final String name = tokenText.substring(tokenText.indexOf(':') + 1);
    return name.charAt(0) == '`' ? Identifier.quoted(name) : new Identifier(name);
  }

  /**
   * Visit schema identifier ({@code schema:name} or {@code schema:<kind>:<name>}). The trailing name part addresses a bucket or an
   * index by its own name and may be back-tick quoted to carry characters that are not legal in a bare identifier (issue #5469):
   * the quotes are stripped here so the rest of the engine always sees the real name.
   */
  @Override
  public SchemaIdentifier visitSchemaIdentifier(final SQLParser.SchemaIdentifierContext ctx) {
    final SchemaIdentifier schemaId = new SchemaIdentifier();

    if (ctx.SCHEMA_IDENTIFIER() != null) {
      final String text = ctx.SCHEMA_IDENTIFIER().getText().substring("schema:".length());

      final int sep = text.indexOf(':');
      if (sep > -1)
        schemaId.name = text.substring(0, sep + 1) + SchemaIdentifier.unquoteName(text.substring(sep + 1));
      else
        schemaId.name = text;
    }

    return schemaId;
  }

  /**
   * Visit pInteger (positive integer).
   */
  @Override
  public PInteger visitPInteger(final SQLParser.PIntegerContext ctx) {
    final PInteger pInt = new PInteger();
    final String text = ctx.INTEGER_LITERAL().getText();

    try {
      pInt.setValue(parseIntegerLiteral(text));
    } catch (final NumberFormatException e) {
      throw new CommandSQLParsingException("Invalid integer: " + text);
    }

    return pInt;
  }

  /**
   * Visit LIMIT clause. {@code LIMIT ALL} is no limit, so it builds none: the statement reads exactly as if it had no LIMIT.
   * {@code FETCH FIRST|NEXT [n] ROW|ROWS ONLY} is {@code LIMIT n}, with {@code n} defaulting to 1 (issue #13772).
   */
  @Override
  public Limit visitLimit(final SQLParser.LimitContext ctx) {
    if (ctx.ALL() != null)
      return null;

    final Limit limit = new Limit();
    if (ctx.expression() == null)
      return limit.setValue(1);

    // The limit expression can be a number or an input parameter
    final Expression expr = (Expression) visit(ctx.expression());

    // Extract the number or parameter from the expression
    if (expr.mathExpression instanceof BaseExpression baseExpr) {
      if (baseExpr.number instanceof PInteger) {
        limit.num = (PInteger) baseExpr.number;
      } else if (baseExpr.inputParam != null) {
        limit.inputParam = baseExpr.inputParam;
      } else {
        // For other base expressions (like identifiers from LET variables), store the expression
        limit.expression = expr;
      }
    } else {
      // Handle other expressions like -1 (negative numbers)
      // Try to evaluate the expression as a constant
      try {
        final Object value = expr.execute((Result) null, null);
        if (value instanceof Number number) {
          limit.setValue(number.intValue());
        } else {
          // Can't evaluate as constant, store expression for runtime evaluation
          limit.expression = expr;
        }
      } catch (final Exception ignored) {
        // Expression needs runtime context, store expression for runtime evaluation
        limit.expression = expr;
      }
    }

    return limit;
  }

  /**
   * Visit SKIP clause.
   */
  @Override
  public Skip visitSkip(final SQLParser.SkipContext ctx) {
    final Skip skip = new Skip();

    // The skip expression can be a number or an input parameter
    final Expression expr = (Expression) visit(ctx.expression());

    // Extract the number or parameter from the expression
    try {
      if (expr.mathExpression instanceof BaseExpression baseExpr) {
        if (baseExpr.number instanceof PInteger) {
          skip.num = (PInteger) baseExpr.number;
        } else if (baseExpr.inputParam != null) {
          skip.inputParam = baseExpr.inputParam;
        } else {
          // For other base expressions (like identifiers from LET variables), store the expression
          skip.expression = expr;
        }
      } else {
        // Handle other expressions like negative numbers
        try {
          final Object value = expr.execute((Result) null, null);
          if (value instanceof Number number) {
            skip.num = new PInteger().setValue(number.intValue());
          } else {
            // Can't evaluate as constant, store expression for runtime evaluation
            skip.expression = expr;
          }
        } catch (final Exception ignored) {
          // Expression needs runtime context, store expression for runtime evaluation
          skip.expression = expr;
        }
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build SKIP clause: " + e.getMessage(), e);
    }

    return skip;
  }

  /**
   * Visit TIMEOUT clause.
   */
  @Override
  public Timeout visitTimeout(final SQLParser.TimeoutContext ctx) {
    final Timeout timeout = new Timeout();

    // The timeout expression can be a number or an input parameter
    final Expression expr = (Expression) visit(ctx.expression());

    // Extract the number from the expression
    try {
      if (expr.mathExpression instanceof final BaseExpression baseExpr) {

        if (baseExpr.number instanceof PInteger) {
          timeout.setValue(baseExpr.number.getValue().longValue());
        } else if (baseExpr.number instanceof PNumber) {
          timeout.setValue(baseExpr.number.getValue());
        }
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build TIMEOUT clause: " + e.getMessage(), e);
    }

    // The grammar accepts TIMEOUT <n> (EXCEPTION | RETURN), and the executor has always honoured RETURN by
    // returning the rows produced so far instead of raising - but the strategy token was never read here, so
    // every clause arrived with a null strategy and behaved as EXCEPTION. Reading it makes both branches of
    // TimeoutStep.stop() reachable, and tells StatementTimeouts which kind of bound to pin on the context so
    // the in-loop guards can stop a RETURN clause by yielding rather than by raising (issues #6266, #6304).
    if (ctx.RETURN() != null)
      timeout.setFailureStrategy(Timeout.RETURN);
    else if (ctx.EXCEPTION() != null)
      timeout.setFailureStrategy(Timeout.EXCEPTION);

    return timeout;
  }

  /**
   * Visit GROUP BY clause.
   */
  @Override
  public GroupBy visitGroupBy(final SQLParser.GroupByContext ctx) {
    final GroupBy groupBy = new GroupBy();

    // GROUP BY has a list of expressions
    try {
      for (final SQLParser.ExpressionContext exprCtx : ctx.expression()) {
        final Expression expr = (Expression) visit(exprCtx);
        groupBy.items.add(expr);
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build GROUP BY clause: " + e.getMessage(), e);
    }

    return groupBy;
  }

  /**
   * Visit ORDER BY clause.
   */
  @Override
  public OrderBy visitOrderBy(final SQLParser.OrderByContext ctx) {
    final OrderBy orderBy = new OrderBy();

    // ORDER BY has a list of orderByItem
    final List<OrderByItem> items = new ArrayList<>();
    for (final SQLParser.OrderByItemContext itemCtx : ctx.orderByItem()) {
      final OrderByItem item = (OrderByItem) visit(itemCtx);
      items.add(item);
    }
    orderBy.setItems(items);

    return orderBy;
  }

  /**
   * Visit ORDER BY item.
   */
  @Override
  public OrderByItem visitOrderByItem(final SQLParser.OrderByItemContext ctx) {
    final OrderByItem item = new OrderByItem();

    // Get the expression and convert it to the appropriate field
    final Expression expr = (Expression) visit(ctx.expression());

    try {
      // ORDER BY item can be an identifier or expression
      // Try to extract simple identifier case
      if (expr.mathExpression instanceof final BaseExpression baseExpr) {

        // Check if there's a modifier chain (like .num2 in a.num2)
        if (baseExpr.modifier != null) {
          // Complex expression with modifiers - set base alias and modifier chain
          // Extract base identifier
          if (baseExpr.identifier != null && baseExpr.identifier.suffix != null &&
              baseExpr.identifier.suffix.identifier != null) {
            item.setAlias(baseExpr.identifier.suffix.identifier.getValue());
            // Set the modifier chain
            item.modifier = baseExpr.modifier;
          }
          // else: a non-identifier base with modifiers (e.g. ORDER BY both().size()) - the alias/recordAttr/
          // modifier fields stay null and the tail below stores the FULL expression. Collapsing it to its
          // string representation as an alias made every sort key resolve to a non-existent property (null),
          // silently returning the rows unsorted.
        } else if (baseExpr.identifier != null) {
          // No modifiers - try simple identifier extraction
          final SuffixIdentifier suffix = baseExpr.identifier.suffix;

          if (suffix != null) {
            final Identifier id = suffix.identifier;

            if (id != null) {
              // Simple identifier case
              final String identifierValue = id.getValue();

              // For system attributes like @rid, @type, etc., use recordAttr instead of alias
              if (identifierValue != null && identifierValue.startsWith("@")) {
                item.recordAttr = identifierValue;
              } else {
                item.setAlias(identifierValue);
              }
            } else if (suffix.getRecordAttribute() != null) {
              // the attribute's NAME, not its rendering, which back-ticks a name the lexer has no token for (#11308)
              final String attributeName = suffix.getRecordAttribute().getName();
              if (attributeName != null && attributeName.startsWith("@"))
                item.recordAttr = attributeName;
            }
          }
        }
      }

      // If we couldn't extract a simple identifier, store the full expression for evaluation
      if (item.getAlias() == null && item.getRecordAttr() == null && item.modifier == null) {
        item.expression = expr;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build ORDER BY item: " + e.getMessage(), e);
    }

    // Set ASC or DESC based on orderDirection
    // Supports ASC/DESC keywords, TRUE/FALSE boolean alternatives, and input parameters
    // TRUE = ASC (ascending, default), FALSE = DESC (descending)
    // Parameters are evaluated at runtime (true/ASC = ascending, false/DESC = descending)
    final SQLParser.OrderDirectionContext dirCtx = ctx.orderDirection();
    if (dirCtx != null) {
      if (dirCtx.inputParameter() != null) {
        // Direction specified via parameter - will be resolved at runtime
        item.setDirectionParameter((InputParameter) visit(dirCtx.inputParameter()));
        // Default to ASC, will be overridden at compare time if parameter value is false/DESC
        item.setType(OrderByItem.ASC);
      } else if (dirCtx.DESC() != null || dirCtx.FALSE() != null) {
        item.setType(OrderByItem.DESC);
      } else {
        item.setType(OrderByItem.ASC);
      }
    } else {
      item.setType(OrderByItem.ASC);
    }

    return item;
  }

  /**
   * Visit UNWIND clause.
   * Grammar: UNWIND expression (AS? identifier)?
   * The expression is what to unwind, the identifier is an optional alias.
   */
  @Override
  public Unwind visitUnwind(final SQLParser.UnwindContext ctx) {
    final Unwind unwind = new Unwind();

    // UNWIND expr1 [AS] alias1, expr2 [AS] alias2, ...: walk the children in order, since an alias belongs to the expression
    // right before it and any of them may be missing
    Expression pendingOperand = null;
    TerminalNode pendingAs = null;
    for (final ParseTree child : ctx.children) {
      if (child instanceof final SQLParser.ExpressionContext exprCtx) {
        if (pendingOperand != null)
          addUnwindItem(unwind, pendingOperand, null);
        pendingOperand = (Expression) visit(exprCtx);
      } else if (child instanceof final SQLParser.IdentifierContext aliasCtx) {
        addUnwindItem(unwind, pendingOperand, optionalAsAlias(aliasCtx, pendingAs));
        pendingOperand = null;
        pendingAs = null;
      } else if (child instanceof final TerminalNode terminal && terminal.getSymbol().getType() == SQLParser.AS)
        pendingAs = terminal;
    }
    if (pendingOperand != null)
      addUnwindItem(unwind, pendingOperand, null);

    return unwind;
  }

  /**
   * Adds one UNWIND item. A bare field without an alias is unwound in place; any other operand needs an alias to write its
   * elements into, and is rejected without one rather than dropped (issue #11442).
   */
  private static void addUnwindItem(final Unwind unwind, final Expression operand, final Identifier alias) {
    if (alias != null) {
      unwind.addAliased(operand, alias);
      return;
    }
    final Identifier field = bareUnwindField(operand);
    if (field == null)
      throw new CommandSQLParsingException(
          "UNWIND of '" + operand + "' needs an alias to write its elements into: UNWIND " + operand + " AS <name>");
    unwind.addField(field);
  }

  /**
   * Returns the field an UNWIND operand names when it is a bare top-level field (no path, index, method or parameter),
   * otherwise null.
   */
  private static Identifier bareUnwindField(final Expression operand) {
    if (operand != null && operand.mathExpression instanceof final BaseExpression baseExpr && baseExpr.modifier == null
        && baseExpr.identifier != null && baseExpr.identifier.levelZero == null
        && baseExpr.identifier.suffix instanceof final SuffixIdentifier si && si.identifier != null)
      return si.identifier;
    return null;
  }

  /**
   * Visit LET clause.
   */
  @Override
  public LetClause visitLetClause(final SQLParser.LetClauseContext ctx) {
    final LetClause letClause = new LetClause();

    try {
      for (final SQLParser.LetItemContext itemCtx : ctx.letItem()) {
        final LetItem item = (LetItem) visit(itemCtx);
        letClause.items.add(item);
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build LET clause: " + e.getMessage(), e);
    }

    return letClause;
  }

  /**
   * Visit LET item (identifier = expression or identifier = (query)).
   */
  @Override
  public LetItem visitLetItem(final SQLParser.LetItemContext ctx) {
    final LetItem item = new LetItem();

    // Set the variable name
    final Identifier varName = (Identifier) visit(ctx.identifier());
    item.setVarName(varName);

    // Check if we have a statement in parentheses within the expression
    // This happens when the grammar matches: identifier EQ expression
    // where expression → MathExprContext → mathExpression (BaseContext) → baseExpression (ParenthesizedExprContext)
    // → statement
    Statement statementFromExpr = null;
    if (ctx.expression() instanceof final SQLParser.MathExprContext mathExprCtx) {
      // Navigate the parse tree to find if this is a parenthesizedExpr with a statement
      final SQLParser.MathExpressionContext mathCtx = mathExprCtx.mathExpression();

      if (mathCtx instanceof final SQLParser.BaseContext baseCtx) {
        final SQLParser.BaseExpressionContext baseExprCtx = baseCtx.baseExpression();

        if (baseExprCtx instanceof final SQLParser.ParenthesizedStmtContext parenCtx) {
          if (parenCtx.statement() != null && CollectionUtils.isEmpty(parenCtx.modifier())) {
            // Found a statement inside parentheses with no trailing modifiers - visit it directly
            statementFromExpr = (Statement) visit(parenCtx.statement());
          }
        }
      }
    }

    // Set either expression or query
    if (statementFromExpr != null) {
      // Expression was actually a parenthesized statement - use it as a query
      item.setQuery(statementFromExpr);
    } else if (ctx.expression() != null) {
      // Regular expression
      final Expression expr = (Expression) visit(ctx.expression());
      item.setExpression(expr);
    } else if (ctx.statement() != null) {
      // Direct statement (though this alternative may never be reached due to grammar ambiguity)
      final Statement stmt = (Statement) visit(ctx.statement());
      item.setQuery(stmt);
    }

    return item;
  }

  // DML STATEMENT VISITORS

  /**
   * Visit INSERT statement.
   */
  @Override
  public InsertStatement visitInsertStmt(final SQLParser.InsertStmtContext ctx) {
    final InsertStatement stmt = new InsertStatement();
    final SQLParser.InsertStatementContext insertCtx = ctx.insertStatement();

    // Target: identifier (BUCKET identifier)? | bucketIdentifier
    if (CollectionUtils.isNotEmpty(insertCtx.identifier())) {
      stmt.targetType = (Identifier) visit(insertCtx.identifier(0));
      // Check for BUCKET clause
      if (insertCtx.identifier().size() > 1) {
        stmt.targetBucketName = (Identifier) visit(insertCtx.identifier(1));
      }
    } else if (insertCtx.bucketIdentifier() != null) {
      // Convert BucketIdentifier to Bucket
      final BucketIdentifier bucketId = (BucketIdentifier) visit(insertCtx.bucketIdentifier());
      final Bucket bucket = new Bucket();
      if (bucketId.bucketName != null) {
        bucket.bucketName = bucketId.bucketName.getStringValue();
      } else if (bucketId.bucketId != null) {
        bucket.bucketNumber = bucketId.bucketId.getValue().intValue();
      } else if (bucketId.inputParam != null) {
        bucket.inputParam = bucketId.inputParam;
      }
      stmt.targetBucket = bucket;
    }

    // Insert body (VALUES, SET, or CONTENT)
    if (insertCtx.insertBody() != null) {
      stmt.insertBody = (InsertBody) visit(insertCtx.insertBody());
    }

    // RETURN clause, or PostgreSQL's trailing RETURNING (issue #11392): the same projection of the records inserted
    if (insertCtx.projection() != null) {
      stmt.returnStatement = (Projection) visit(insertCtx.projection());
    }
    if (insertCtx.returningClause() != null) {
      if (stmt.returnStatement != null)
        throw new CommandSQLParsingException("INSERT cannot have both RETURN and RETURNING: use one of them");
      stmt.returnStatement = (Projection) visit(insertCtx.returningClause().projection());
    }

    // FROM SELECT clause
    if (insertCtx.selectStatement() != null) {
      final Object visitResult = visit(insertCtx.selectStatement());
      if (visitResult instanceof SelectStatement) {
        stmt.selectStatement = (SelectStatement) visitResult;
      } else if (visitResult instanceof FromClause) {
        // Handle case where parser returns FromClause - wrap it in a SELECT
        final SelectStatement select = planned(new SelectStatement());
        select.target = (FromClause) visitResult;
        stmt.selectStatement = select;
      } else {
        // Note: Complex SELECT statements (with WHERE, etc.) may not work without parentheses
        // This is a known grammar limitation - use INSERT INTO dst (SELECT...) instead
        throw new CommandSQLParsingException(
            "INSERT...SELECT parsing incomplete: parser returned " +
                (visitResult != null ? visitResult.getClass().getSimpleName() : "null") +
                " instead of SelectStatement. Use parentheses: INSERT INTO dst (SELECT...)"
        );
      }
      stmt.selectWithFrom = insertCtx.FROM() != null;
      stmt.selectInParentheses = insertCtx.LPAREN() != null;
    }

    // UNSAFE flag
    stmt.unsafe = insertCtx.UNSAFE() != null;

    // ON DUPLICATE KEY SKIP (issue #4918)
    stmt.onDuplicateKeySkip = insertCtx.DUPLICATE() != null;

    return stmt;
  }

  /**
   * The rows of a {@code (columns) VALUES (...), (...)} clause. The grammar keeps every expression of the clause in one flat
   * list of the context, so the rows are read from the parentheses that follow {@code VALUES}: cutting the flat list every
   * {@code columns} expressions made {@code (a) VALUES (1, 2)} two records and {@code (a, b) VALUES (1, 2, 3, 4)} two as well
   * (issue #12844). A row whose size differs from the column list is the caller's mistake.
   */
  private List<List<Expression>> valueRows(final ParserRuleContext ctx, final int columns) {
    final List<List<Expression>> rows = new ArrayList<>();
    List<Expression> row = null;
    boolean afterValues = false;
    for (final ParseTree child : ctx.children) {
      if (child instanceof TerminalNode terminal) {
        final int type = terminal.getSymbol().getType();
        if (type == SQLParser.VALUES)
          afterValues = true;
        else if (afterValues && type == SQLParser.LPAREN)
          row = new ArrayList<>(columns);
        else if (afterValues && type == SQLParser.RPAREN && row != null) {
          if (row.size() != columns)
            throw new CommandSQLParsingException(
                "The row " + (rows.size() + 1) + " of VALUES holds " + row.size() + " values for " + columns + " fields");
          rows.add(row);
          row = null;
        }
      } else if (row != null && child instanceof SQLParser.ExpressionContext expression)
        row.add((Expression) visit(expression));
    }
    return rows;
  }

  /**
   * The token index of the parenthesis that opens the column list of a {@code CREATE VERTEX [type [BUCKET b]] (columns) VALUES ...},
   * {@code Integer.MAX_VALUE} when the statement has none: an identifier before it is the type or the bucket, one after it is a
   * column. Taking the first identifier as the type whatever its position made {@code CREATE VERTEX (a, b) VALUES (1, 2)} a
   * statement on a type named {@code a} with the single column {@code b} (issue #12844).
   */
  private static int columnsStart(final ParserRuleContext ctx) {
    if (ctx.children != null)
      for (final ParseTree child : ctx.children)
        if (child instanceof TerminalNode terminal && terminal.getSymbol().getType() == SQLParser.LPAREN)
          return terminal.getSymbol().getTokenIndex();
    return Integer.MAX_VALUE;
  }

  /**
   * Visit INSERT body (VALUES, SET, or CONTENT).
   */
  @Override
  public InsertBody visitInsertBody(final SQLParser.InsertBodyContext ctx) {
    final InsertBody body = new InsertBody();

    // VALUES clause: (field1, field2) VALUES (val1, val2), (val3, val4)
    if (ctx.VALUES() != null) {
      body.identifierList = new ArrayList<>();
      for (final SQLParser.PropertyNameContext propCtx : ctx.propertyName()) {
        body.identifierList.add((Identifier) visit(propCtx));
      }

      body.valueExpressions = new ArrayList<>();

      final int fieldsPerRow = body.identifierList.size();
      if (fieldsPerRow > 0 && !ctx.expression().isEmpty())
        body.valueExpressions.addAll(valueRows(ctx, fieldsPerRow));
    }
    // SET clause: SET field1 = val1, field2 = val2
    else if (ctx.SET() != null) {
      body.setExpressions = new ArrayList<>();
      for (final SQLParser.InsertSetItemContext setItemCtx : ctx.insertSetItem()) {
        final InsertSetExpression setExpr = (InsertSetExpression) visit(setItemCtx);
        body.setExpressions.add(setExpr);
      }
    }
    // CONTENT clause: CONTENT {...} or CONTENT [...] or CONTENT :param
    else if (ctx.CONTENT() != null) {
      if (ctx.json() != null) {
        body.contentJson = (Json) visit(ctx.json());
      } else if (ctx.jsonArray() != null) {
        body.contentArray = (JsonArray) visit(ctx.jsonArray());
      } else if (ctx.inputParameter() != null) {
        body.contentInputParam = (InputParameter) visit(ctx.inputParameter());
      }
    }

    return body;
  }

  /**
   * Visit INSERT SET item (field = value).
   */
  @Override
  public InsertSetExpression visitInsertSetItem(final SQLParser.InsertSetItemContext ctx) {
    final InsertSetExpression setExpr = new InsertSetExpression();
    setExpr.left = (Identifier) visit(ctx.propertyName());
    setExpr.right = (Expression) visit(ctx.expression());
    return setExpr;
  }

  /**
   * Visit UPDATE statement.
   */
  @Override
  public UpdateStatement visitUpdateStmt(final SQLParser.UpdateStmtContext ctx) {
    final UpdateStatement stmt = planned(new UpdateStatement());
    final SQLParser.UpdateStatementContext updateCtx = ctx.updateStatement();

    // Target
    stmt.target = (FromClause) visit(updateCtx.fromClause());

    pushTargetAlias(stmt.target);
    try {
      buildUpdateClauses(stmt, updateCtx);
    } finally {
      popTargetAlias();
    }

    return stmt;
  }

  /**
   * Builds every UPDATE clause but the target, whose alias is in scope for the duration of this call (issue #7153).
   */
  private void buildUpdateClauses(final UpdateStatement stmt, final SQLParser.UpdateStatementContext updateCtx) {
    // Update operations (SET, ADD, PUT, REMOVE, INCREMENT, MERGE, CONTENT)
    for (final SQLParser.UpdateOperationContext opCtx : updateCtx.updateOperation()) {
      final UpdateOperations ops = (UpdateOperations) visit(opCtx);
      stmt.operations.add(ops);
    }

    // UPSERT flag
    stmt.upsert = updateCtx.UPSERT() != null;

    // APPLY DEFAULTS flag
    stmt.applyDefaults = updateCtx.APPLY() != null && updateCtx.DEFAULTS() != null;

    // RETURN clause
    if (updateCtx.RETURN() != null) {
      stmt.returnBefore = updateCtx.BEFORE() != null;
      stmt.returnAfter = updateCtx.AFTER() != null;
      stmt.returnCount = updateCtx.COUNT() != null;
      if (updateCtx.projection() != null) {
        refuseBareClauseKeywordAsReturnItem(updateCtx.projection());
        stmt.returnProjection = (Projection) visit(updateCtx.projection());
      }
    }
    // PostgreSQL's trailing RETURNING (issue #11392): the records as the update left them, RETURN AFTER
    if (updateCtx.returningClause() != null) {
      if (updateCtx.RETURN() != null)
        throw new CommandSQLParsingException("UPDATE cannot have both RETURN and RETURNING: use one of them");
      stmt.returnAfter = true;
      refuseBareClauseKeywordAsReturnItem(updateCtx.returningClause().projection());
      stmt.returnProjection = (Projection) visit(updateCtx.returningClause().projection());
    }

    // WHERE clause
    if (updateCtx.whereClause() != null) {
      stmt.whereClause = (WhereClause) visit(updateCtx.whereClause());
    }

    // LIMIT clause
    if (updateCtx.limit() != null) {
      stmt.limit = (Limit) visit(updateCtx.limit());
    }

    // BATCH clause
    if (updateCtx.BATCH() != null) {
      final Batch batch = new Batch();
      final Expression expr = (Expression) visit(updateCtx.expression());
      if (expr.mathExpression instanceof BaseExpression baseExpr) {
        if (baseExpr.number instanceof PInteger)
          batch.num = (PInteger) baseExpr.number;
        else if (baseExpr.inputParam != null)
          batch.inputParam = baseExpr.inputParam;
        else
          batch.expression = expr;
      } else {
        batch.expression = expr;
      }
      stmt.batch = batch;
    }

    // TIMEOUT clause
    if (updateCtx.timeout() != null) {
      stmt.timeout = (Timeout) visit(updateCtx.timeout());
    }
  }

  /**
   * Visit UPDATE operation (SET, ADD, PUT, REMOVE, INCREMENT, MERGE, CONTENT).
   */
  @Override
  public UpdateOperations visitUpdateOperation(final SQLParser.UpdateOperationContext ctx) {
    final UpdateOperations ops = new UpdateOperations();

    if (ctx.SET() != null) {
      ops.type = UpdateOperations.TYPE_SET;
      for (final SQLParser.UpdateItemContext itemCtx : ctx.updateItem()) {
        ops.updateItems.add((UpdateItem) visit(itemCtx));
      }
    } else if (ctx.ADD() != null) {
      ops.type = UpdateOperations.TYPE_ADD;
      for (final SQLParser.UpdateItemContext itemCtx : ctx.updateItem()) {
        ops.updateItems.add((UpdateItem) visit(itemCtx));
      }
    } else if (ctx.PUT() != null) {
      ops.type = UpdateOperations.TYPE_PUT;
      for (final SQLParser.UpdatePutItemContext itemCtx : ctx.updatePutItem()) {
        ops.updatePutItems.add((UpdatePutItem) visit(itemCtx));
      }
    } else if (ctx.REMOVE() != null) {
      ops.type = UpdateOperations.TYPE_REMOVE;
      for (final SQLParser.UpdateRemoveItemContext itemCtx : ctx.updateRemoveItem()) {
        ops.updateRemoveItems.add((UpdateRemoveItem) visit(itemCtx));
      }
    } else if (ctx.INCREMENT() != null) {
      ops.type = UpdateOperations.TYPE_INCREMENT;
      for (final SQLParser.UpdateIncrementItemContext itemCtx : ctx.updateIncrementItem()) {
        ops.updateIncrementItems.add((UpdateIncrementItem) visit(itemCtx));
      }
    } else if (ctx.MERGE() != null) {
      ops.type = UpdateOperations.TYPE_MERGE;
      // MERGE uses json field for expression
      final Expression expr = (Expression) visit(ctx.expression());

      // Extract Json from expression
      // JSON literals can be in expr.json directly OR nested in mathExpression
      if (expr.json != null) {
        // Direct JSON literal from jsonLiteral alternative
        ops.json = expr.json;
      } else if (expr.mathExpression instanceof final BaseExpression baseExpr && baseExpr.expression != null
          && baseExpr.expression.json != null) {
        // JSON literal parsed as baseExpression mapLit alternative
        ops.json = baseExpr.expression.json;
      } else {
        // Not a JSON literal: keep the expression (input parameter, LET variable, sub-query, ...) and resolve it at execution time
        ops.expression = expr;
      }
    } else if (ctx.CONTENT() != null) {
      ops.type = UpdateOperations.TYPE_CONTENT;
      // CONTENT accepts json, jsonArray, or inputParameter (same as INSERT)
      if (ctx.json() != null) {
        ops.json = (Json) visit(ctx.json());
      } else if (ctx.jsonArray() != null) {
        ops.jsonArray = (JsonArray) visit(ctx.jsonArray());
      } else if (ctx.inputParameter() != null) {
        ops.inputParam = (InputParameter) visit(ctx.inputParameter());
      }
    }

    return ops;
  }

  /**
   * Visit UPDATE item (identifier [modifier] operator expression).
   * Grammar: updateItem : identifier modifier? (EQ | PLUSASSIGN | MINUSASSIGN | STARASSIGN | SLASHASSIGN) expression
   */
  @Override
  public UpdateItem visitUpdateItem(final SQLParser.UpdateItemContext ctx) {
    final UpdateItem item = new UpdateItem();

    // Left side: property name
    item.left = (Identifier) visit(ctx.propertyName());

    // Left modifier (optional)
    if (ctx.modifier() != null) {
      item.leftModifier = (Modifier) visit(ctx.modifier());
    }

    // The assignment target is built from a propertyName rather than an expression, so it does not pass through
    // visitIdentifierChain() and needs the target alias resolved here. Without it, UPDATE Main m SET m.touched = 1
    // reads a property named m off the record and writes touched INSIDE that (absent) nested value, silently
    // setting nothing the statement asked for (issue #7153).
    if (item.leftModifier != null && item.leftModifier.suffix != null && item.leftModifier.suffix.identifier != null
        && !item.leftModifier.suffix.star && !item.leftModifier.squareBrackets && item.leftModifier.methodCall == null
        && item.left.getStringValue().equals(targetAliases.peek())) {
      item.left = item.leftModifier.suffix.identifier;
      item.leftModifier = item.leftModifier.next;
    }

    // Operator
    if (ctx.EQ() != null) {
      item.operator = UpdateItem.OPERATOR_EQ;
    } else if (ctx.PLUSASSIGN() != null) {
      item.operator = UpdateItem.OPERATOR_PLUSASSIGN;
    } else if (ctx.MINUSASSIGN() != null) {
      item.operator = UpdateItem.OPERATOR_MINUSASSIGN;
    } else if (ctx.STARASSIGN() != null) {
      item.operator = UpdateItem.OPERATOR_STARASSIGN;
    } else if (ctx.SLASHASSIGN() != null) {
      item.operator = UpdateItem.OPERATOR_SLASHASSIGN;
    }

    // Right side: expression
    item.right = (Expression) visit(ctx.expression());

    return item;
  }

  /**
   * Visit UPDATE REMOVE item (expression [= expression]).
   * Grammar: updateRemoveItem : expression (EQ expression)?
   */
  @Override
  public UpdateRemoveItem visitUpdateRemoveItem(final SQLParser.UpdateRemoveItemContext ctx) {
    final UpdateRemoveItem item = new UpdateRemoveItem();

    // Left side: expression
    item.left = (Expression) visit(ctx.expression(0));

    // Right side: optional expression after EQ
    if (ctx.EQ() != null && ctx.expression().size() > 1) {
      item.right = (Expression) visit(ctx.expression(1));
    }

    return item;
  }

  @Override
  public UpdatePutItem visitUpdatePutItem(final SQLParser.UpdatePutItemContext ctx) {
    final UpdatePutItem item = new UpdatePutItem();
    item.setLeft((Identifier) visit(ctx.propertyName()));
    item.setKey((Expression) visit(ctx.expression(0)));
    item.setValue((Expression) visit(ctx.expression(1)));
    return item;
  }

  @Override
  public UpdateIncrementItem visitUpdateIncrementItem(final SQLParser.UpdateIncrementItemContext ctx) {
    final UpdateIncrementItem item = new UpdateIncrementItem();
    item.setLeft((Identifier) visit(ctx.propertyName()));
    if (ctx.modifier() != null) {
      item.setLeftModifier((Modifier) visit(ctx.modifier()));
    }
    item.setRight((Expression) visit(ctx.expression()));
    return item;
  }

  /**
   * Visit DELETE statement.
   */
  @Override
  public DeleteStatement visitDeleteStmt(final SQLParser.DeleteStmtContext ctx) {
    final DeleteStatement stmt = planned(new DeleteStatement());
    final SQLParser.DeleteStatementContext deleteCtx = ctx.deleteStatement();

    // FROM clause
    stmt.fromClause = (FromClause) visit(deleteCtx.fromClause());

    pushTargetAlias(stmt.fromClause);
    try {
      buildDeleteClauses(stmt, deleteCtx);
    } finally {
      popTargetAlias();
    }

    return stmt;
  }

  /**
   * Builds every DELETE clause but the target, whose alias is in scope for the duration of this call (issue #7153).
   */
  private void buildDeleteClauses(final DeleteStatement stmt, final SQLParser.DeleteStatementContext deleteCtx) {
    // DELETE VERTEX: only vertices may be deleted, kept on the AST so the statement renders as written (issue #11620)
    stmt.deleteVertex = deleteCtx.VERTEX() != null;

    // RETURN BEFORE flag
    stmt.returnBefore = deleteCtx.RETURN() != null && deleteCtx.BEFORE() != null;
    // PostgreSQL's trailing RETURNING (issue #11392): the records as they were before the delete, projected
    if (deleteCtx.returningClause() != null) {
      if (stmt.returnBefore)
        throw new CommandSQLParsingException("DELETE cannot have both RETURN BEFORE and RETURNING: use one of them");
      stmt.returnBefore = true;
      refuseBareClauseKeywordAsReturnItem(deleteCtx.returningClause().projection());
      stmt.returnProjection = (Projection) visit(deleteCtx.returningClause().projection());
    }

    // WHERE clause
    if (deleteCtx.whereClause() != null) {
      stmt.whereClause = (WhereClause) visit(deleteCtx.whereClause());
    }

    // LIMIT clause
    if (deleteCtx.limit() != null) {
      stmt.limit = (Limit) visit(deleteCtx.limit());
    }

    // BATCH clause
    if (deleteCtx.BATCH() != null) {
      final Batch batch = new Batch();
      final Expression expr = (Expression) visit(deleteCtx.expression());
      if (expr.mathExpression instanceof BaseExpression baseExpr) {
        if (baseExpr.number instanceof PInteger)
          batch.num = (PInteger) baseExpr.number;
        else if (baseExpr.inputParam != null)
          batch.inputParam = baseExpr.inputParam;
        else
          batch.expression = expr;
      } else {
        batch.expression = expr;
      }
      stmt.batch = batch;
    }

    // TIMEOUT clause (issue #14812: documented, but the grammar never had it)
    if (deleteCtx.timeout() != null)
      stmt.timeout = (Timeout) visit(deleteCtx.timeout());

    // UNSAFE flag
    stmt.unsafe = deleteCtx.UNSAFE() != null;
  }

  /**
   * Visit MOVE VERTEX statement.
   * Supports: MOVE VERTEX expr TO type:TypeName | TO bucket:name | TO bucket:id [SET|REMOVE|MERGE|CONTENT ...] [BATCH n]
   */
  @Override
  public MoveVertexStatement visitMoveVertexStmt(final SQLParser.MoveVertexStmtContext ctx) {
    final MoveVertexStatement stmt = new MoveVertexStatement();
    final SQLParser.MoveVertexStatementContext moveCtx = ctx.moveVertexStatement();

    // Source: expression (typically a subquery like "(SELECT FROM ...)")
    final Object sourceObj = visit(moveCtx.expression(0));
    final FromItem fromItem = new FromItem();

    // The expression could be a subquery (SELECT statement) or other expression
    if (sourceObj instanceof SelectStatement) {
      fromItem.statement = (SelectStatement) sourceObj;
    } else if (sourceObj instanceof SubqueryExpression) {
      // Parenthesized SELECT statement wrapped in SubqueryExpression
      fromItem.statement = ((SubqueryExpression) sourceObj).getStatement();
    } else if (sourceObj instanceof final Expression expr) {
      // Expression that contains a subquery, a RID literal or another simple form

      if (expr.rid != null) {
        // MOVE VERTEX #X:Y TO ...
        fromItem.rids = new ArrayList<>();
        fromItem.rids.add(expr.rid);
      } else if (expr.mathExpression instanceof SubqueryExpression) {
        fromItem.statement = ((SubqueryExpression) expr.mathExpression).getStatement();
      } else {
        // Fallback: use the expression itself as identifier
        fromItem.identifier = new Identifier("(" + expr.toString(null) + ")");
      }
    } else {
      // For other expressions, throw error
      throw new CommandSQLParsingException("MOVE VERTEX source must be a SELECT subquery, got: " + sourceObj.getClass().getName());
    }
    stmt.source = fromItem;

    // Target: TYPE:identifier, BUCKET:name, bucket:name (single token), bucket:id (single token) or bare identifier (bucket name)
    if (moveCtx.TYPE() != null) {
      // TO TYPE:typename
      stmt.targetType = (Identifier) visit(moveCtx.identifier());
    } else if (moveCtx.BUCKET_IDENTIFIER() != null) {
      // TO bucket:name (lexed as a single BUCKET_IDENTIFIER token)
      final String text = moveCtx.BUCKET_IDENTIFIER().getText();
      stmt.targetBucket = new Bucket(text.substring("bucket:".length()));
    } else if (moveCtx.BUCKET_NUMBER_IDENTIFIER() != null) {
      // TO bucket:123 (lexed as a single BUCKET_NUMBER_IDENTIFIER token)
      final String text = moveCtx.BUCKET_NUMBER_IDENTIFIER().getText();
      final Bucket bucket = new Bucket();
      bucket.bucketNumber = parseIntegerClause(text.substring("bucket:".length()));
      stmt.targetBucket = bucket;
    } else if (moveCtx.BUCKET() != null) {
      // TO BUCKET : bucketname (separated tokens, e.g. with spaces around the colon)
      final Identifier bucketId = (Identifier) visit(moveCtx.identifier());
      stmt.targetBucket = new Bucket(bucketId.getStringValue());
    } else {
      // TO bucketname (without bucket: prefix)
      final Identifier bucketId = (Identifier) visit(moveCtx.identifier());
      stmt.targetBucket = new Bucket(bucketId.getStringValue());
    }

    // Update operations: SET, ADD, PUT, REMOVE, INCREMENT, MERGE, CONTENT
    if (moveCtx.updateOperation() != null)
      stmt.updateOperations = (UpdateOperations) visit(moveCtx.updateOperation());

    // BATCH clause
    if (moveCtx.BATCH() != null) {
      final Batch batch = new Batch();
      // BATCH expression - get the last expression (index 1 if there was a source expression)
      final int batchExprIndex = moveCtx.expression().size() - 1;
      batch.value = visit(moveCtx.expression(batchExprIndex));
      stmt.batch = batch;
    }

    return stmt;
  }

  // DDL STATEMENT VISITORS - CREATE

  /**
   * Visit bucket identifier (integer ID, bucket name, BUCKET:name/BUCKET:id syntax, or BUCKET:parameter).
   * Grammar: bucketIdentifier : INTEGER_LITERAL | identifier | BUCKET_IDENTIFIER | BUCKET_NUMBER_IDENTIFIER
   * | BUCKET_NAMED_PARAM | BUCKET_POSITIONAL_PARAM
   */
  @Override
  public BucketIdentifier visitBucketIdentifier(final SQLParser.BucketIdentifierContext ctx) {
    final BucketIdentifier bucketId = new BucketIdentifier();

    if (ctx.INTEGER_LITERAL() != null) {
      // Bucket ID (integer)
      final PInteger pInt = new PInteger();
      pInt.setValue(parseIntegerClause(ctx.INTEGER_LITERAL().getText()));
      bucketId.bucketId = pInt;
    } else if (ctx.identifier() != null) {
      // Bucket name (identifier)
      bucketId.bucketName = (Identifier) visit(ctx.identifier());
    } else if (ctx.BUCKET_IDENTIFIER() != null) {
      // BUCKET:name format
      final String text = ctx.BUCKET_IDENTIFIER().getText();
      final String bucketName = text.substring("bucket:".length());
      bucketId.bucketName = new Identifier(bucketName);
    } else if (ctx.BUCKET_NUMBER_IDENTIFIER() != null) {
      // BUCKET:123 format
      final String text = ctx.BUCKET_NUMBER_IDENTIFIER().getText();
      final String bucketNumberStr = text.substring("bucket:".length());
      final PInteger pInt = new PInteger();
      pInt.setValue(parseIntegerClause(bucketNumberStr));
      bucketId.bucketId = pInt;
    } else if (ctx.BUCKET_NAMED_PARAM() != null) {
      // bucket::paramName format
      final String text = ctx.BUCKET_NAMED_PARAM().getText();
      final String paramName = text.substring("bucket::".length());
      final NamedParameter param = new NamedParameter();
      param.paramName = paramName;
      param.paramNumber = sequentialParamNumber(ctx, ctx.BUCKET_NAMED_PARAM().getSymbol());
      bucketId.inputParam = param;
    } else if (ctx.BUCKET_POSITIONAL_PARAM() != null) {
      // bucket:? format
      final PositionalParameter param = new PositionalParameter();
      param.paramNumber = sequentialParamNumber(ctx, ctx.BUCKET_POSITIONAL_PARAM().getSymbol());
      bucketId.inputParam = param;
    }

    return bucketId;
  }

  /**
   * Visit CREATE DOCUMENT TYPE statement.
   */
  @Override
  public CreateDocumentTypeStatement visitCreateDocumentTypeStmt(final SQLParser.CreateDocumentTypeStmtContext ctx) {
    final CreateDocumentTypeStatement stmt = new CreateDocumentTypeStatement();
    final SQLParser.CreateTypeBodyContext bodyCtx = ctx.createTypeBody();

    // Type name
    stmt.name = (Identifier) visit(bodyCtx.identifier(0));

    // IF NOT EXISTS
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // EXTENDS clause - supports multiple parent types (EXTENDS bar, baz)
    if (bodyCtx.EXTENDS() != null && bodyCtx.identifier().size() > 1) {
      stmt.supertypes = new ArrayList<>();
      // All identifiers after the first one (type name) are supertypes
      for (int i = 1; i < bodyCtx.identifier().size(); i++) {
        stmt.supertypes.add((Identifier) visit(bodyCtx.identifier(i)));
      }
    }

    // BUCKET clause (list of bucket identifiers)
    if (bodyCtx.BUCKET() != null && !bodyCtx.bucketIdentifier().isEmpty()) {
      stmt.buckets = new ArrayList<>();
      for (final SQLParser.BucketIdentifierContext bucketCtx : bodyCtx.bucketIdentifier()) {
        stmt.buckets.add((BucketIdentifier) visit(bucketCtx));
      }
    }

    // BUCKETS clause (total number)
    if (bodyCtx.BUCKETS() != null) {
      // Walk through all children to find INTEGER_LITERAL after BUCKETS token
      boolean foundBuckets = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundBuckets && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.totalBucketNo = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.BUCKETS) {
            foundBuckets = true;
          }
        }
      }
    }

    // PAGESIZE clause
    if (bodyCtx.PAGESIZE() != null) {
      // Walk through all children to find INTEGER_LITERAL after PAGESIZE token
      boolean foundPageSize = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundPageSize && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.pageSize = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.PAGESIZE) {
            foundPageSize = true;
          }
        }
      }
    }

    collectCustomMetadata(bodyCtx.customMetadataItem(), stmt.customProperties);

    return stmt;
  }

  /**
   * Visit CREATE VERTEX TYPE statement.
   */
  @Override
  public CreateVertexTypeStatement visitCreateVertexTypeStmt(final SQLParser.CreateVertexTypeStmtContext ctx) {
    final CreateVertexTypeStatement stmt = new CreateVertexTypeStatement();
    final SQLParser.CreateTypeBodyContext bodyCtx = ctx.createTypeBody();

    // Type name
    stmt.name = (Identifier) visit(bodyCtx.identifier(0));

    // IF NOT EXISTS
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // EXTENDS clause - supports multiple parent types (EXTENDS bar, baz)
    if (bodyCtx.EXTENDS() != null && bodyCtx.identifier().size() > 1) {
      stmt.supertypes = new ArrayList<>();
      // All identifiers after the first one (type name) are supertypes
      for (int i = 1; i < bodyCtx.identifier().size(); i++) {
        stmt.supertypes.add((Identifier) visit(bodyCtx.identifier(i)));
      }
    }

    // BUCKET clause (list of bucket identifiers)
    if (bodyCtx.BUCKET() != null && !bodyCtx.bucketIdentifier().isEmpty()) {
      stmt.buckets = new ArrayList<>();
      for (final SQLParser.BucketIdentifierContext bucketCtx : bodyCtx.bucketIdentifier()) {
        stmt.buckets.add((BucketIdentifier) visit(bucketCtx));
      }
    }

    // BUCKETS clause (total number)
    if (bodyCtx.BUCKETS() != null) {
      // Walk through all children to find INTEGER_LITERAL after BUCKETS token
      boolean foundBuckets = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundBuckets && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.totalBucketNo = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.BUCKETS) {
            foundBuckets = true;
          }
        }
      }
    }

    // PAGESIZE clause
    if (bodyCtx.PAGESIZE() != null) {
      // Walk through all children to find INTEGER_LITERAL after PAGESIZE token
      boolean foundPageSize = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundPageSize && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.pageSize = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.PAGESIZE) {
            foundPageSize = true;
          }
        }
      }
    }

    collectCustomMetadata(bodyCtx.customMetadataItem(), stmt.customProperties);

    return stmt;
  }

  /**
   * Visit CREATE EDGE TYPE statement.
   */
  @Override
  public CreateEdgeTypeStatement visitCreateEdgeTypeStmt(final SQLParser.CreateEdgeTypeStmtContext ctx) {
    final CreateEdgeTypeStatement stmt = new CreateEdgeTypeStatement();
    final SQLParser.CreateEdgeTypeBodyContext bodyCtx = ctx.createEdgeTypeBody();

    // Type name
    stmt.name = (Identifier) visit(bodyCtx.identifier(0));

    // IF NOT EXISTS
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // EXTENDS clause - supports multiple parent types (EXTENDS bar, baz)
    if (bodyCtx.EXTENDS() != null && bodyCtx.identifier().size() > 1) {
      stmt.supertypes = new ArrayList<>();
      // All identifiers after the first one (type name) are supertypes
      for (int i = 1; i < bodyCtx.identifier().size(); i++) {
        stmt.supertypes.add((Identifier) visit(bodyCtx.identifier(i)));
      }
    }

    // UNIDIRECTIONAL flag
    stmt.unidirectional = bodyCtx.UNIDIRECTIONAL() != null;

    // LIGHTWEIGHT / UNIQUE modifiers, accepted in either order
    stmt.lightweight = !bodyCtx.LIGHTWEIGHT().isEmpty();
    stmt.unique = !bodyCtx.UNIQUE().isEmpty();

    // BUCKET clause (list of bucket identifiers)
    if (bodyCtx.BUCKET() != null && !bodyCtx.bucketIdentifier().isEmpty()) {
      stmt.buckets = new ArrayList<>();
      for (final SQLParser.BucketIdentifierContext bucketCtx : bodyCtx.bucketIdentifier()) {
        stmt.buckets.add((BucketIdentifier) visit(bucketCtx));
      }
    }

    // BUCKETS clause (total number)
    if (bodyCtx.BUCKETS() != null) {
      // Walk through all children to find INTEGER_LITERAL after BUCKETS token
      boolean foundBuckets = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundBuckets && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.totalBucketNo = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.BUCKETS) {
            foundBuckets = true;
          }
        }
      }
    }

    // PAGESIZE clause
    if (bodyCtx.PAGESIZE() != null) {
      // Walk through all children to find INTEGER_LITERAL after PAGESIZE token
      boolean foundPageSize = false;
      for (int i = 0; i < bodyCtx.getChildCount(); i++) {
        final ParseTree child = bodyCtx.getChild(i);
        if (foundPageSize && child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
            final PInteger pInt = new PInteger();
            pInt.setValue(parseIntegerClause(termNode.getText()));
            stmt.pageSize = pInt;
            break;
          }
        }
        if (child instanceof final TerminalNode termNode) {
          if (termNode.getSymbol().getType() == SQLParser.PAGESIZE) {
            foundPageSize = true;
          }
        }
      }
    }

    collectCustomMetadata(bodyCtx.customMetadataItem(), stmt.customProperties);

    return stmt;
  }

  /**
   * Collect the inline {@code CUSTOM key = value (, key = value)*} clause shared by
   * {@code CREATE ... TYPE} and {@code CREATE PROPERTY} (issue #5409) into the target map,
   * preserving declaration order so the statement round-trips through {@code toString()}.
   */
  private void collectCustomMetadata(final List<SQLParser.CustomMetadataItemContext> items,
      final Map<Identifier, Expression> target) {
    if (items == null)
      return;

    for (final SQLParser.CustomMetadataItemContext itemCtx : items)
      target.put((Identifier) visit(itemCtx.identifier()), (Expression) visit(itemCtx.expression()));
  }

  /**
   * Visit CREATE VERTEX (instance) statement.
   * Grammar: CREATE VERTEX identifier? (VALUES | SET | CONTENT)?
   */
  @Override
  public CreateVertexStatement visitCreateVertexStmt(final SQLParser.CreateVertexStmtContext ctx) {
    final CreateVertexStatement stmt = new CreateVertexStatement();
    final SQLParser.CreateVertexBodyContext bodyCtx = ctx.createVertexBody();

    try {
      final int columnsStart = columnsStart(bodyCtx);
      // Set targetType (vertex type identifier) - first identifier in the body
      if (bodyCtx.BUCKET_IDENTIFIER() != null) {
        // bucket:name format — no type, just bucket
        final String text = bodyCtx.BUCKET_IDENTIFIER().getText(); // "bucket:name"
        final String bucketName = text.substring(text.indexOf(':') + 1);
        final Bucket bucket = new Bucket();
        bucket.bucketName = bucketName;
        stmt.targetBucket = bucket;
      } else if (bodyCtx.BUCKET_NUMBER_IDENTIFIER() != null) {
        // bucket:123 format — no type, just bucket number
        final String text = bodyCtx.BUCKET_NUMBER_IDENTIFIER().getText();
        final String bucketNum = text.substring(text.indexOf(':') + 1);
        final Bucket bucket = new Bucket();
        bucket.bucketNumber = parseIntegerClause(bucketNum);
        stmt.targetBucket = bucket;
      } else if (bodyCtx.identifier() != null && !bodyCtx.identifier().isEmpty()
          && bodyCtx.identifier(0).getStart().getTokenIndex() < columnsStart) {
        // First identifier is the target type, unless it is already a column of the list: "(a, b) VALUES (...)" names no type
        stmt.targetType = (Identifier) visit(bodyCtx.identifier(0));
        // Second identifier is the bucket name if BUCKET keyword is present
        if (bodyCtx.BUCKET() != null && bodyCtx.identifier().size() > 1
            && bodyCtx.identifier(1).getStart().getTokenIndex() < columnsStart) {
          stmt.targetBucketName = (Identifier) visit(bodyCtx.identifier(1));
        }
      }

      // Create InsertBody if we have VALUES, SET, or CONTENT clauses
      if (bodyCtx.VALUES() != null || bodyCtx.SET() != null || bodyCtx.CONTENT() != null) {
        final InsertBody body = new InsertBody();

        // Handle VALUES clause - (field1, field2) VALUES (val1, val2), (val3, val4)
        if (bodyCtx.VALUES() != null) {
          // The column list: the identifiers after the opening parenthesis, whatever precedes it
          for (final SQLParser.IdentifierContext identifierCtx : bodyCtx.identifier()) {
            if (identifierCtx.getStart().getTokenIndex() > columnsStart) {
              if (body.identifierList == null)
                body.identifierList = new ArrayList<>();
              body.identifierList.add((Identifier) visit(identifierCtx));
            }
          }

          // Build value expressions list: one row per parenthesis, each as wide as the column list
          if (bodyCtx.expression() != null && !bodyCtx.expression().isEmpty()) {
            body.valueExpressions = new ArrayList<>();

            final int colCount = body.identifierList != null ? body.identifierList.size() : 0;
            if (colCount > 0)
              body.valueExpressions.addAll(valueRows(bodyCtx, colCount));
          }
        }
        // Handle SET clause - list of updateItems
        else if (bodyCtx.SET() != null && bodyCtx.updateItem() != null) {
          body.setExpressions = new ArrayList<>();
          for (final SQLParser.UpdateItemContext updateItemCtx : bodyCtx.updateItem()) {
            // Create InsertSetExpression from updateItem
            final InsertSetExpression setExpr = new InsertSetExpression();
            setExpr.left = (Identifier) visit(updateItemCtx.propertyName());
            setExpr.right = (Expression) visit(updateItemCtx.expression());
            body.setExpressions.add(setExpr);
          }
        }
        // Handle CONTENT clause - direct json, jsonArray, or inputParameter (same as INSERT)
        else if (bodyCtx.CONTENT() != null) {
          if (bodyCtx.json() != null) {
            body.contentJson = (Json) visit(bodyCtx.json());
          } else if (bodyCtx.jsonArray() != null) {
            body.contentArray = (JsonArray) visit(bodyCtx.jsonArray());
          } else if (bodyCtx.inputParameter() != null) {
            body.contentInputParam = (InputParameter) visit(bodyCtx.inputParameter());
          }
        }

        stmt.insertBody = body;
      }

    } catch (final CommandSQLParsingException e) {
      // Already says what is wrong with the statement (a VALUES row of the wrong size): the same text INSERT gives
      throw e;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CREATE VERTEX statement: " + e.getMessage(), e);
    }

    return stmt;
  }

  /**
   * Visit CREATE EDGE (instance) statement.
   */
  @Override
  public CreateEdgeStatement visitCreateEdgeStmt(final SQLParser.CreateEdgeStmtContext ctx) {
    final CreateEdgeStatement stmt = new CreateEdgeStatement();
    final SQLParser.CreateEdgeBodyContext bodyCtx = ctx.createEdgeBody();

    try {
      // Set targetType (edge type identifier)
      if (bodyCtx.identifier() != null && !bodyCtx.identifier().isEmpty()) {
        final Identifier targetType = (Identifier) visit(bodyCtx.identifier(0));
        stmt.targetType = targetType;

        // Set targetBucketName if BUCKET clause is present
        if (bodyCtx.BUCKET() != null && bodyCtx.identifier().size() > 1)
          stmt.setTargetBucketName((Identifier) visit(bodyCtx.identifier(1)));
      }

      // Set leftExpression (FROM clause)
      if (bodyCtx.fromItem() != null && bodyCtx.fromItem().size() > 0) {
        final FromItem fromItem = (FromItem) visit(bodyCtx.fromItem(0));
        // Convert FromItem to Expression
        final Expression leftExpr = new Expression();
        if (fromItem.statement != null) {
          // Handle subquery (e.g., CREATE EDGE FROM (SELECT ...) TO ...)
          final ParenthesisExpression parenExpr = new ParenthesisExpression();
          parenExpr.setStatement(fromItem.statement);
          leftExpr.mathExpression = parenExpr;
        } else if (fromItem.identifier != null) {
          leftExpr.mathExpression = new BaseExpression(fromItem.identifier, fromItem.modifier);
        } else if (fromItem.rids != null) {
          // Handle RID, array of RIDs, or empty array
          if (fromItem.rids.isEmpty()) {
            final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
            arrayLit.items = new ArrayList<>();
            leftExpr.mathExpression = arrayLit;
          } else if (fromItem.rids.size() == 1) {
            leftExpr.rid = fromItem.rids.get(0);
          } else {
            // Multiple RIDs - create array literal
            final List<Expression> ridExprs = new ArrayList<>();
            for (final Rid rid : fromItem.rids) {
              final Expression ridExpr = new Expression();
              ridExpr.rid = rid;
              ridExprs.add(ridExpr);
            }
            final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
            arrayLit.items = ridExprs;
            leftExpr.mathExpression = arrayLit;
          }
        } else if (fromItem.inputParam != null) {
          // Handle single input parameter (e.g., CREATE EDGE FROM :rid TO ...)
          final BaseExpression baseExpr = new BaseExpression();
          baseExpr.inputParam = fromItem.inputParam;
          leftExpr.mathExpression = baseExpr;
        } else if (CollectionUtils.isNotEmpty(fromItem.inputParams)) {
          // Handle input parameters list (e.g., CREATE EDGE FROM [?, ?] TO ?)
          final List<Expression> paramExprs = new ArrayList<>();
          for (final InputParameter param : fromItem.inputParams) {
            final Expression paramExpr = new Expression();
            final BaseExpression baseExpr = new BaseExpression();
            baseExpr.inputParam = param;
            paramExpr.mathExpression = baseExpr;
            paramExprs.add(paramExpr);
          }
          final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
          arrayLit.items = paramExprs;
          leftExpr.mathExpression = arrayLit;
        }
        stmt.leftExpression = leftExpr;
      }

      // Set rightExpression (TO clause)
      if (bodyCtx.fromItem() != null && bodyCtx.fromItem().size() > 1) {
        final FromItem toItem = (FromItem) visit(bodyCtx.fromItem(1));
        // Convert FromItem to Expression
        final Expression rightExpr = new Expression();
        if (toItem.statement != null) {
          // Handle subquery (e.g., CREATE EDGE FROM ... TO (SELECT ...))
          final ParenthesisExpression parenExpr = new ParenthesisExpression();
          parenExpr.setStatement(toItem.statement);
          rightExpr.mathExpression = parenExpr;
        } else if (toItem.identifier != null) {
          rightExpr.mathExpression = new BaseExpression(toItem.identifier, toItem.modifier);
        } else if (toItem.rids != null) {
          // Handle RID, array of RIDs, or empty array
          if (toItem.rids.isEmpty()) {
            final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
            arrayLit.items = new ArrayList<>();
            rightExpr.mathExpression = arrayLit;
          } else if (toItem.rids.size() == 1) {
            rightExpr.rid = toItem.rids.get(0);
          } else {
            // Multiple RIDs - create array literal
            final List<Expression> ridExprs = new ArrayList<>();
            for (final Rid rid : toItem.rids) {
              final Expression ridExpr = new Expression();
              ridExpr.rid = rid;
              ridExprs.add(ridExpr);
            }
            final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
            arrayLit.items = ridExprs;
            rightExpr.mathExpression = arrayLit;
          }
        } else if (toItem.inputParam != null) {
          // Handle single input parameter (e.g., CREATE EDGE FROM ... TO :rid)
          final BaseExpression baseExpr = new BaseExpression();
          baseExpr.inputParam = toItem.inputParam;
          rightExpr.mathExpression = baseExpr;
        } else if (CollectionUtils.isNotEmpty(toItem.inputParams)) {
          // Handle input parameters list (e.g., CREATE EDGE FROM ? TO [?, ?])
          final List<Expression> paramExprs = new ArrayList<>();
          for (final InputParameter param : toItem.inputParams) {
            final Expression paramExpr = new Expression();
            final BaseExpression baseExpr = new BaseExpression();
            baseExpr.inputParam = param;
            paramExpr.mathExpression = baseExpr;
            paramExprs.add(paramExpr);
          }
          final ArrayLiteralExpression arrayLit = new ArrayLiteralExpression();
          arrayLit.items = paramExprs;
          rightExpr.mathExpression = arrayLit;
        }
        stmt.rightExpression = rightExpr;
      }

      // Set body (SET clause) if present
      if (bodyCtx.SET() != null && bodyCtx.updateItem() != null) {
        final InsertBody body = new InsertBody();
        body.setExpressions = new ArrayList<>();
        for (final SQLParser.UpdateItemContext updateItemCtx : bodyCtx.updateItem()) {
          // Manually create InsertSetExpression from updateItem
          final InsertSetExpression setExpr = new InsertSetExpression();
          setExpr.left = (Identifier) visit(updateItemCtx.propertyName());
          setExpr.right = (Expression) visit(updateItemCtx.expression());
          body.setExpressions.add(setExpr);
        }
        stmt.body = body;
      }

      // Set CONTENT clause if present
      // Note: CREATE EDGE CONTENT takes an expression (unlike INSERT/CREATE VERTEX which take json|jsonArray directly)
      // The expression is typically an array literal like [{'x':0}] or a map literal like {'x':0}
      if (bodyCtx.CONTENT() != null && bodyCtx.expression() != null) {
        final InsertBody body = stmt.body != null ? stmt.body : new InsertBody();
        final Expression contentExpr = (Expression) visit(bodyCtx.expression());

        // Try to extract json or jsonArray from the expression
        if (contentExpr.json != null) {
          // Direct JSON literal like {'x':0}
          body.contentJson = contentExpr.json;
        } else if (contentExpr.mathExpression instanceof final BaseExpression baseExpr) {
          // BaseExpression wrapping a map literal, array literal, or input parameter

          // Check for map literal {...} (parsed via baseExpression -> mapLit, issue #4033)
          if (baseExpr.expression != null && baseExpr.expression.json != null) {
            body.contentJson = baseExpr.expression.json;
          }
          // Check if it contains an array literal
          else if (baseExpr.expression != null
              && baseExpr.expression.mathExpression instanceof final ArrayLiteralExpression arrayLit) {

            // For CREATE EDGE, if array has single element, extract it as contentJson
            // If array has multiple elements, store as contentArray (executor will validate)
            if (arrayLit.items.size() == 1) {
              // Single element array [{'x':0}] - extract the json
              final Expression firstItem = arrayLit.items.get(0);
              Json itemJson = firstItem.json;

              // If json is null, try unwrapping from BaseExpression
              if (itemJson == null && firstItem.mathExpression instanceof final BaseExpression itemBaseExpr) {
                if (itemBaseExpr.expression != null && itemBaseExpr.expression.json != null) {
                  itemJson = itemBaseExpr.expression.json;
                }
              }

              if (itemJson != null) {
                body.contentJson = itemJson;
              }
            } else {
              // Multiple elements or non-json items - convert to JsonArray
              final JsonArray jsonArray = new JsonArray();
              for (final Expression itemExpr : arrayLit.items) {
                Json itemJson = itemExpr.json;
                // If json is null, try unwrapping from BaseExpression
                if (itemJson == null && itemExpr.mathExpression instanceof final BaseExpression itemBaseExpr) {
                  if (itemBaseExpr.expression != null && itemBaseExpr.expression.json != null) {
                    itemJson = itemBaseExpr.expression.json;
                  }
                }
                if (itemJson != null) {
                  jsonArray.items.add(itemJson);
                }
              }
              body.contentArray = jsonArray;
            }
          } else if (baseExpr.inputParam != null) {
            body.contentInputParam = baseExpr.inputParam;
          }
        } else if (contentExpr.mathExpression instanceof final ArrayLiteralExpression arrayLit) {
          // Direct ArrayLiteralExpression (shouldn't happen with current grammar, but handle it)
          if (arrayLit.items.size() == 1 && arrayLit.items.get(0).json != null) {
            body.contentJson = arrayLit.items.get(0).json;
          } else {
            final JsonArray jsonArray = new JsonArray();
            for (final Expression itemExpr : arrayLit.items) {
              if (itemExpr.json != null) {
                jsonArray.items.add(itemExpr.json);
              }
            }
            body.contentArray = jsonArray;
          }
        }

        stmt.body = body;
      }

      // Set IF NOT EXISTS flag
      stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

      // Set unidirectional flag
      if (bodyCtx.UNIDIRECTIONAL() != null) {
        stmt.unidirectional = true;
      }

      // RETRY n [WAIT ms] (issue #11448): the first INTEGER_LITERAL is the RETRY count, the second the WAIT
      if (bodyCtx.RETRY() != null) {
        stmt.retry = parseIntegerClause(bodyCtx.INTEGER_LITERAL(0).getText());
        if (bodyCtx.WAIT() != null)
          stmt.wait = parseLongClause(bodyCtx.INTEGER_LITERAL(1).getText());
      }

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build CREATE EDGE statement: " + e.getMessage(), e);
    }

    return stmt;
  }

  /**
   * Visit CREATE PROPERTY statement.
   */
  @Override
  public CreatePropertyStatement visitCreatePropertyStmt(final SQLParser.CreatePropertyStmtContext ctx) {
    final CreatePropertyStatement stmt = new CreatePropertyStatement();
    final SQLParser.CreatePropertyBodyContext bodyCtx = ctx.createPropertyBody();

    // Type.property names (identifier DOT propertyName)
    stmt.typeName = (Identifier) visit(bodyCtx.identifier());
    stmt.propertyName = (Identifier) visit(bodyCtx.propertyName());

    // IF NOT EXISTS
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // Property type - get from propertyType rule
    final SQLParser.PropertyTypeContext propTypeCtx = bodyCtx.propertyType();
    if (propTypeCtx != null) {
      stmt.propertyType = (Identifier) visit(propTypeCtx.identifier(0));

      // OF clause (optional - for types like LIST OF INTEGER)
      if (propTypeCtx.OF() != null && propTypeCtx.identifier().size() > 1) {
        stmt.ofType = (Identifier) visit(propTypeCtx.identifier(1));
      }
    }

    // Attributes (MANDATORY, READONLY, etc.)
    if (bodyCtx.propertyAttributes() != null) {
      for (final SQLParser.PropertyAttributeContext attrCtx : bodyCtx.propertyAttributes().propertyAttribute()) {
        final CreatePropertyAttributeStatement attr = (CreatePropertyAttributeStatement) visit(attrCtx);
        stmt.attributes.add(attr);
      }
    }

    collectCustomMetadata(bodyCtx.customMetadataItem(), stmt.customProperties);

    return stmt;
  }

  /**
   * Visit property attribute (e.g., MANDATORY, READONLY true, MAX 5, DEFAULT sysdate()).
   * Grammar: identifier expression?
   */
  @Override
  public CreatePropertyAttributeStatement visitPropertyAttribute(final SQLParser.PropertyAttributeContext ctx) {
    final CreatePropertyAttributeStatement attr = new CreatePropertyAttributeStatement();

    // Attribute name
    attr.settingName = (Identifier) visit(ctx.identifier());

    // Attribute value (optional expression - if not present, it's a boolean flag set to true)
    if (ctx.expression() != null) {
      attr.settingValue = (Expression) visit(ctx.expression());
    }
    // If no value specified, leave settingValue as null (implies true for boolean flags)

    return attr;
  }

  /**
   * Visit CREATE INDEX statement.
   */
  @Override
  public CreateIndexStatement visitCreateIndexStmt(final SQLParser.CreateIndexStmtContext ctx) {
    final CreateIndexStatement stmt = new CreateIndexStatement();
    final SQLParser.CreateIndexBodyContext bodyCtx = ctx.createIndexBody();

    // IF NOT EXISTS flag
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    if (bodyCtx.QUOTED_IDENTIFIER() != null) {
      // Legacy syntax: CREATE INDEX `name` [IF NOT EXISTS] indexType [ENGINE engine] [METADATA json]
      stmt.name = Identifier.quoted(bodyCtx.QUOTED_IDENTIFIER().getText());
      // No typeName — legacy indexes are not bound to a type via ON clause

      if (bodyCtx.indexType() != null) {
        if (bodyCtx.indexType().UNIQUE() != null)
          stmt.type = new Identifier("UNIQUE");
        else if (bodyCtx.indexType().NOTUNIQUE() != null)
          stmt.type = new Identifier("NOTUNIQUE");
        else if (bodyCtx.indexType().FULL_TEXT() != null)
          stmt.type = new Identifier("FULL_TEXT");
        else if (bodyCtx.indexType().identifier() != null)
          stmt.type = (Identifier) visit(bodyCtx.indexType().identifier());
      }

      int legacyIdIdx = 0;
      if (!bodyCtx.ENGINE().isEmpty() && bodyCtx.identifier().size() > legacyIdIdx) {
        stmt.engine = (Identifier) visit(bodyCtx.identifier(legacyIdIdx));
        legacyIdIdx++;
      }

      if (!bodyCtx.METADATA().isEmpty() && !bodyCtx.json().isEmpty())
        stmt.metadata = (Json) visit(bodyCtx.json(0));

      if (!bodyCtx.NULL_STRATEGY().isEmpty() && bodyCtx.identifier().size() > legacyIdIdx) {
        final Identifier nsId = (Identifier) visit(bodyCtx.identifier(legacyIdIdx));
        stmt.nullStrategy = LSMTreeIndexAbstract.NULL_STRATEGY.valueOf(nsId.getValue().toUpperCase(Locale.ROOT));
      }

      return stmt;
    }

    // New syntax: CREATE INDEX [name] [IF NOT EXISTS] ON TYPE? typeName (fields) ...
    int onTokenIndex = -1;

    // Find the ON token position in the token stream
    for (int i = 0; i < bodyCtx.getChildCount(); i++) {
      if (bodyCtx.getChild(i) instanceof final TerminalNode termNode) {
        if (termNode.getSymbol().getType() == SQLParser.ON) {
          onTokenIndex = i;
          break;
        }
      }
    }

    // Determine which identifiers are index name vs type name
    if (onTokenIndex > 0) {
      // Check if there's an identifier before ON
      boolean hasIndexName = false;
      for (int i = 0; i < onTokenIndex; i++) {
        if (bodyCtx.getChild(i) == bodyCtx.identifier(0)) {
          hasIndexName = true;
          break;
        }
      }

      if (hasIndexName && bodyCtx.identifier().size() >= 2) {
        stmt.name = (Identifier) visit(bodyCtx.identifier(0));
        stmt.typeName = (Identifier) visit(bodyCtx.identifier(1));
      } else if (bodyCtx.identifier().size() >= 1) {
        stmt.typeName = (Identifier) visit(bodyCtx.identifier(0));
      }
    } else {
      // Fallback: assume first identifier is type name if ON not found
      if (!bodyCtx.identifier().isEmpty())
        stmt.typeName = (Identifier) visit(bodyCtx.identifier(0));
    }

    // Index properties
    for (final SQLParser.IndexPropertyContext propCtx : bodyCtx.indexProperty()) {
      final CreateIndexStatement.Property prop = new CreateIndexStatement.Property();
      prop.name = (Identifier) visit(propCtx.propertyName());

      // Handle BY KEY/VALUE/ITEM syntax
      if (propCtx.BY() != null) {
        if (propCtx.KEY() != null) {
          prop.byKey = true;
        } else if (propCtx.VALUE() != null) {
          prop.byValue = true;
        } else if (propCtx.ITEM() != null) {
          prop.byItem = true;
        }
      }

      // Handle COLLATE CI syntax
      if (propCtx.COLLATE() != null && propCtx.identifier() != null)
        prop.collate = (Identifier) visit(propCtx.identifier());

      stmt.propertyList.add(prop);
    }

    // Index type (UNIQUE, NOTUNIQUE, FULL_TEXT, LSM_VECTOR, or custom identifier)
    if (bodyCtx.indexType() != null) {
      if (bodyCtx.indexType().UNIQUE() != null) {
        stmt.type = new Identifier("UNIQUE");
      } else if (bodyCtx.indexType().NOTUNIQUE() != null) {
        stmt.type = new Identifier("NOTUNIQUE");
      } else if (bodyCtx.indexType().FULL_TEXT() != null) {
        stmt.type = new Identifier("FULL_TEXT");
      } else if (bodyCtx.indexType().identifier() != null) {
        // Handle custom index types like LSM_VECTOR
        stmt.type = (Identifier) visit(bodyCtx.indexType().identifier());
      }
    }

    // NULL_STRATEGY, METADATA, ENGINE (in that order matching toString output)
    // Grammar: ... indexType? (NULL_STRATEGY identifier)? (METADATA json)? (ENGINE identifier)?
    // If index name is present: identifier(0)=name, identifier(1)=table, identifier(2+)=NULL_STRATEGY/ENGINE
    // If index name is NOT present: identifier(0)=table, identifier(1+)=NULL_STRATEGY/ENGINE

    int extraIdIndex = stmt.name != null ? 2 : 1; // Start position for NULL_STRATEGY/ENGINE identifiers

    // NULL_STRATEGY (comes first in grammar and toString)
    if (!bodyCtx.NULL_STRATEGY().isEmpty() && bodyCtx.identifier().size() > extraIdIndex) {
      final Identifier nsId = (Identifier) visit(bodyCtx.identifier(extraIdIndex));
      stmt.nullStrategy = LSMTreeIndexAbstract.NULL_STRATEGY.valueOf(nsId.getValue().toUpperCase(Locale.ROOT));
      extraIdIndex++;
    }

    // METADATA
    if (!bodyCtx.METADATA().isEmpty() && !bodyCtx.json().isEmpty()) {
      stmt.metadata = (Json) visit(bodyCtx.json(0));
    }

    // ENGINE (comes last in grammar and toString)
    if (!bodyCtx.ENGINE().isEmpty() && bodyCtx.identifier().size() > extraIdIndex) {
      stmt.engine = (Identifier) visit(bodyCtx.identifier(extraIdIndex));
    }

    return stmt;
  }

  /**
   * Visit CREATE BUCKET statement.
   * Grammar: CREATE BUCKET identifier (IF NOT EXISTS)?
   */
  @Override
  public CreateBucketStatement visitCreateBucketStmt(final SQLParser.CreateBucketStmtContext ctx) {
    final CreateBucketStatement stmt = new CreateBucketStatement();
    final SQLParser.CreateBucketBodyContext bodyCtx = ctx.createBucketBody();

    // Bucket name
    stmt.name = (Identifier) visit(bodyCtx.identifier());

    // IF NOT EXISTS flag
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    return stmt;
  }

  /**
   * Visit DEFINE FUNCTION statement.
   * Grammar: DEFINE FUNCTION identifier DOT identifier STRING_LITERAL (PARAMETERS LBRACKET parameterList RBRACKET)?
   * (LANGUAGE identifier)?
   */
  @Override
  public DefineFunctionStatement visitDefineFunctionStatement(final SQLParser.DefineFunctionStatementContext ctx) {
    final DefineFunctionStatement stmt = new DefineFunctionStatement();

    // Library name (first identifier)
    stmt.libraryName = (Identifier) visit(ctx.identifier(0));

    // Function name (second identifier)
    stmt.functionName = (Identifier) visit(ctx.identifier(1));

    // Code (quoted string). Kept verbatim (quotes + escapes) for statement re-serialization in toString().
    final String codeText = ctx.STRING_LITERAL().getText();
    stmt.codeQuoted = codeText;

    // Code (unquoted): strip the surrounding quotes AND decode the escape sequences (backslash-quote to a
    // quote, double-backslash to a single one, backslash-n to a newline, unicode escapes, ...) the same way
    // every other SQL string literal is decoded. Without this the raw escapes were stored verbatim, so a body
    // containing an escaped quote or newline produced an invalid function declaration (issue #5121).
    if ((codeText.startsWith("\"") && codeText.endsWith("\"")) || (codeText.startsWith("'") && codeText.endsWith("'")))
      stmt.code = BaseExpression.decode(codeText.substring(1, codeText.length() - 1));
    else
      stmt.code = codeText;

    // Parameters (optional)
    if (ctx.parameterList() != null) {
      stmt.parameters = new ArrayList<>();
      for (final SQLParser.IdentifierContext idCtx : ctx.parameterList().identifier()) {
        stmt.parameters.add((Identifier) visit(idCtx));
      }
    }

    // Language (optional)
    if (ctx.LANGUAGE() != null) {
      // The identifier after LANGUAGE is at index 2 (after library and function names)
      stmt.language = (Identifier) visit(ctx.identifier(2));
    }

    return stmt;
  }

  /**
   * Visit DELETE FUNCTION statement.
   * Grammar: DELETE FUNCTION identifier DOT identifier
   */
  @Override
  public DeleteFunctionStatement visitDeleteFunctionStmt(final SQLParser.DeleteFunctionStmtContext ctx) {
    final DeleteFunctionStatement stmt = new DeleteFunctionStatement();
    final SQLParser.DeleteFunctionStatementContext bodyCtx = ctx.deleteFunctionStatement();

    // Library name (first identifier)
    stmt.libraryName = (Identifier) visit(bodyCtx.identifier(0));

    // Function name (second identifier)
    stmt.functionName = (Identifier) visit(bodyCtx.identifier(1));

    return stmt;
  }

  /**
   * Visit REBUILD INDEX statement.
   * Grammar: REBUILD INDEX (identifier | STAR) (WITH identifier EQ expression (COMMA identifier EQ expression)*)?
   */
  @Override
  public RebuildIndexStatement visitRebuildIndexStatement(final SQLParser.RebuildIndexStatementContext ctx) {
    final RebuildIndexStatement stmt = new RebuildIndexStatement();

    if (ctx.STAR() != null) {
      // REBUILD INDEX * - rebuild all indexes
      stmt.all = true;
    } else if (ctx.identifier().size() > 0) {
      // REBUILD INDEX indexName (the first identifier if not with WITH params, or the only identifier if WITH)
      // If WITH is present, identifier(0) is the index name, identifier(1+) are setting keys
      stmt.name = (Identifier) visit(ctx.identifier(0));
    }

    // Handle WITH settings
    if (ctx.WITH() != null) {
      // WITH identifier EQ expression (COMMA identifier EQ expression)*
      // expression(0), expression(1), ... are setting values.
      // The setting keys are also identifiers: for the named form identifier(0) is the index name (already processed above) and
      // the keys start at identifier(1); for the `*` (STAR) form there is no index-name identifier, so the keys start at
      // identifier(0). Using the wrong offset silently drops the first setting (this was the bug behind REBUILD INDEX * WITH ...).
      final int firstSettingKeyIndex = ctx.STAR() != null ? 0 : 1;
      final List<SQLParser.IdentifierContext> settingKeys = ctx.identifier().subList(firstSettingKeyIndex, ctx.identifier().size());
      final List<SQLParser.ExpressionContext> settingValues = ctx.expression();

      final Set<String> seenKeys = new HashSet<>();
      for (int i = 0; i < settingKeys.size() && i < settingValues.size(); i++) {
        final Identifier keyId = (Identifier) visit(settingKeys.get(i));
        final Expression value = (Expression) visit(settingValues.get(i));
        putSetting(stmt.settings, seenKeys, keyId, value, "REBUILD INDEX");
      }
    }

    return stmt;
  }

  /**
   * Adds one {@code WITH} setting to a DDL statement's {@code Map<Expression, Expression> settings}, refusing a
   * duplicate key. Shared by every statement that carries such a map - {@code REBUILD INDEX}, {@code REBUILD TYPE},
   * {@code IMPORT DATABASE}, {@code EXPORT DATABASE} and {@code BACKUP DATABASE} - so a repeated setting is treated
   * the same way whichever of the five statements it is written in (issue #6409, item 2). Before this, only
   * {@code REBUILD TYPE} refused a repeat; the other four silently accepted it, last one wins.
   * <p>
   * The dedup key is the LOWERCASED setting name, not {@link Expression} identity: identity is case-sensitive
   * (issue #6401), so {@code batchSize} and {@code BATCHSIZE} would otherwise land as two separate map entries. That
   * matches how {@code REBUILD INDEX} and {@code REBUILD TYPE} already recognise a setting, with
   * {@code equalsIgnoreCase}. The other three don't read case-insensitively - {@code BackupDatabaseStatement}'s
   * switch is exact-case, and {@code Import}/{@code ExportDatabaseStatement} hand the key through as-is to the
   * integration-module setter - so for them this is a deliberate defensive choice, not a fix for an existing
   * case-insensitive read: refusing the case-only repeat is still better than silently keeping whichever spelling the
   * map iterates last.
   * <p>
   * The key itself is always built as {@code new Expression(Identifier)} - never the raw-{@code value} shape
   * {@code IMPORT}/{@code EXPORT}/{@code BACKUP DATABASE} used to use (issue #6409, item 1) - so every reader can
   * recover the setting name the same way: {@code entry.getKey().toString()}.
   */
  private static void putSetting(final Map<Expression, Expression> settings, final Set<String> seenKeys, final Identifier keyId,
      final Expression value, final String statementName) {
    final String keyName = keyId.getStringValue().toLowerCase(Locale.ENGLISH);
    if (!seenKeys.add(keyName))
      throw new CommandSQLParsingException(
          statementName + " WITH clause has duplicate setting '" + keyId.getStringValue() + "'. Each setting must appear at most once.");
    settings.put(new Expression(keyId), value);
  }

  /**
   * Visit COMPACT INDEX statement (issue #5144).
   * Grammar: COMPACT INDEX (identifier | STAR)
   */
  @Override
  public CompactIndexStatement visitCompactIndexStmt(final SQLParser.CompactIndexStmtContext ctx) {
    final SQLParser.CompactIndexStatementContext body = ctx.compactIndexStatement();
    final CompactIndexStatement stmt = new CompactIndexStatement();
    if (body.STAR() != null)
      stmt.all = true;
    else
      stmt.name = (Identifier) visit(body.identifier());
    return stmt;
  }

  /**
   * Visit COMPACT TIMESERIES TYPE statement (issue #8574).
   * Grammar: COMPACT TIMESERIES TYPE identifier
   */
  @Override
  public CompactTimeSeriesTypeStatement visitCompactTimeSeriesTypeStmt(final SQLParser.CompactTimeSeriesTypeStmtContext ctx) {
    final CompactTimeSeriesTypeStatement stmt = new CompactTimeSeriesTypeStatement();
    stmt.name = (Identifier) visit(ctx.identifier());
    return stmt;
  }

  /**
   * Visit REBUILD TYPE statement.
   * Grammar: REBUILD TYPE typeName [POLYMORPHIC] [WITH key = expression (, key = expression)*]
   */
  @Override
  public RebuildTypeStatement visitRebuildTypeStmt(final SQLParser.RebuildTypeStmtContext ctx) {
    final RebuildTypeStatement stmt = new RebuildTypeStatement();
    final SQLParser.RebuildTypeBodyContext bodyCtx = ctx.rebuildTypeBody();
    // Grammar uses explicit labels (typeName=, settingKey+=, settingValue+=) so a future grammar tweak that
    // introduces another identifier slot won't silently shift index-based bindings here.
    stmt.typeName = (Identifier) visit(bodyCtx.typeName);
    stmt.polymorphic = bodyCtx.POLYMORPHIC() != null;
    if (bodyCtx.WITH() != null) {
      final Set<String> seenKeys = new HashSet<>();
      for (int i = 0; i < bodyCtx.settingValue.size(); i++) {
        final Identifier keyId = (Identifier) visit(bodyCtx.settingKey.get(i));
        final Expression value = (Expression) visit(bodyCtx.settingValue.get(i));
        putSetting(stmt.settings, seenKeys, keyId, value, "REBUILD TYPE");
      }
    }
    return stmt;
  }

  // DDL STATEMENTS - ALTER

  /**
   * Visit ALTER TYPE statement.
   */
  @Override
  public AlterTypeStatement visitAlterTypeStmt(final SQLParser.AlterTypeStmtContext ctx) {
    final AlterTypeStatement stmt = new AlterTypeStatement();
    final SQLParser.AlterTypeBodyContext bodyCtx = ctx.alterTypeBody();

    // Type name
    stmt.name = (Identifier) visit(bodyCtx.identifier());

    // Process all alter type items. One AlterTypeStatement.Item per grammar item, which is what the grammar's
    // `alterTypeItem (COMMA alterTypeItem)*` promises: these fields used to live on the statement itself and be
    // overwritten per item, so a multi-item ALTER kept only the last one and answered OK, and because the
    // identifier list was shared, `ALIASES x, y, SUPERTYPE +A` ended up as three super types (issue #7920).
    for (final SQLParser.AlterTypeItemContext itemCtx : bodyCtx.alterTypeItem()) {
      final AlterTypeStatement.Item item = new AlterTypeStatement.Item();
      stmt.items.add(item);

      if (itemCtx.NAME() != null) {
        item.property = "name";
        item.identifierValue = (Identifier) visit(itemCtx.identifier(0));
      } else if (itemCtx.SUPERTYPE() != null) {
        item.property = "supertype";
        // Process SUPERTYPE with optional +/- prefixes for each identifier
        // Grammar: SUPERTYPE ((PLUS | MINUS)? identifier (COMMA (PLUS | MINUS)? identifier)*)
        boolean nextIsAdd = true; // Default is add if no +/- specified
        int identifierIndex = 0;
        for (int i = 0; i < itemCtx.getChildCount(); i++) {
          final var child = itemCtx.getChild(i);
          if (child instanceof final TerminalNode terminal) {
            if (terminal.getSymbol().getType() == SQLParser.PLUS) {
              nextIsAdd = true;
            } else if (terminal.getSymbol().getType() == SQLParser.MINUS) {
              nextIsAdd = false;
            }
          } else if (child instanceof SQLParser.IdentifierContext) {
            item.identifierListValue.add((Identifier) visit(itemCtx.identifier(identifierIndex++)));
            item.identifierListAddRemove.add(nextIsAdd);
            nextIsAdd = true; // Reset to default for next identifier
          }
        }
      } else if (itemCtx.BUCKETSELECTIONSTRATEGY() != null) {
        item.property = "bucketselectionstrategy";
        item.identifierValue = (Identifier) visit(itemCtx.identifier(0));
      } else if (itemCtx.BUCKET() != null) {
        item.property = "bucket";
        // Process BUCKET with +/- identifiers
        // Grammar: BUCKET ((PLUS | MINUS) identifier)+
        int identifierIndex = 0;
        for (int i = 0; i < itemCtx.getChildCount(); i++) {
          final var child = itemCtx.getChild(i);
          if (child instanceof final TerminalNode terminal) {
            if (terminal.getSymbol().getType() == SQLParser.PLUS) {
              item.identifierListAddRemove.add(true);
            } else if (terminal.getSymbol().getType() == SQLParser.MINUS) {
              item.identifierListAddRemove.add(false);
            }
          } else if (child instanceof SQLParser.IdentifierContext) {
            item.identifierListValue.add((Identifier) visit(itemCtx.identifier(identifierIndex++)));
          }
        }
      } else if (itemCtx.CUSTOM() != null) {
        // The one arm with no named property: it carries a key/value pair instead.
        item.customKey = (Identifier) visit(itemCtx.identifier(0));
        item.customValue = (Expression) visit(itemCtx.expression());
      } else if (itemCtx.ALIASES() != null) {
        item.property = "aliases";
        // Check if NULL (to clear aliases) or identifiers (to set aliases)
        if (itemCtx.NULL() != null) {
          // NULL means clear all aliases - leave identifierListValue empty
        } else {
          // Add all alias identifiers
          for (final SQLParser.IdentifierContext aliasCtx : itemCtx.identifier()) {
            item.identifierListValue.add((Identifier) visit(aliasCtx));
            item.identifierListAddRemove.add(true); // Always add for ALIASES
          }
        }
      }
    }

    // Trailing WITH key = value (, ...) settings clause. Used today by `WITH repartition = true`
    // (issue #4087) to chain a rebuild atomically with a partitioning-invalidating ALTER. The
    // grammar is generic so future settings drop in without re-touching this builder.
    final List<SQLParser.AlterTypeSettingContext> settingCtxs = bodyCtx.alterTypeSetting();
    if (settingCtxs != null) {
      for (final SQLParser.AlterTypeSettingContext settingCtx : settingCtxs) {
        // UNIQUE arrives as its own token rather than reducing to identifier - see the grammar rule.
        final Identifier key = settingCtx.identifier() != null ?
            (Identifier) visit(settingCtx.identifier()) :
            new Identifier(settingCtx.UNIQUE().getText());
        final Expression value = (Expression) visit(settingCtx.expression());
        stmt.settings.put(key, value);
      }
    }

    return stmt;
  }

  /**
   * Visit ALTER PROPERTY statement.
   */
  @Override
  public AlterPropertyStatement visitAlterPropertyStmt(final SQLParser.AlterPropertyStmtContext ctx) {
    final AlterPropertyStatement stmt = new AlterPropertyStatement();
    final SQLParser.AlterPropertyBodyContext bodyCtx = ctx.alterPropertyBody();

    // Type.property
    stmt.typeName = (Identifier) visit(bodyCtx.identifier());
    stmt.propertyName = (Identifier) visit(bodyCtx.propertyName());

    // Process all alter property items
    for (final SQLParser.AlterPropertyItemContext itemCtx : bodyCtx.alterPropertyItem()) {
      if (itemCtx.NAME() != null) {
        stmt.settingName = new Identifier("name");
        final Identifier nameId = (Identifier) visit(itemCtx.identifier());
        final BaseExpression nameBaseExpr = new BaseExpression();
        nameBaseExpr.identifier = new BaseIdentifier(nameId);
        final Expression nameExpr = new Expression();
        nameExpr.mathExpression = nameBaseExpr;
        stmt.settingValue = nameExpr;
      } else if (itemCtx.TYPE() != null) {
        stmt.settingName = new Identifier("type");
        // Property type as expression
        final Identifier typeId = new Identifier(itemCtx.propertyType().getText());
        final BaseExpression baseExpr = new BaseExpression();
        baseExpr.identifier = new BaseIdentifier(typeId);
        final Expression expr = new Expression();
        expr.mathExpression = baseExpr;
        stmt.settingValue = expr;
      } else if (itemCtx.CUSTOM() != null) {
        stmt.customPropertyName = (Identifier) visit(itemCtx.identifier());
        stmt.customPropertyValue = (Expression) visit(itemCtx.expression());
      } else if (itemCtx.identifier() != null) {
        // Property attribute (MANDATORY, READONLY, REGEXP, etc.)
        stmt.settingName = (Identifier) visit(itemCtx.identifier());
        if (itemCtx.expression() != null) {
          stmt.settingValue = (Expression) visit(itemCtx.expression());
        }
      }
    }

    return stmt;
  }

  /**
   * ALTER BUCKET is recognised only to be refused with a message that names it (issue #11796): no attribute of a bucket can be
   * altered, and the statement used to parse, plan and then fail every time with a bare {@code UnsupportedOperationException}
   * (HTTP 500), which a client or a retry policy reads as a transient server fault. Refused while the text is parsed, so a script
   * holding it runs none of its statements.
   */
  @Override
  public Object visitAlterBucketStmt(final SQLParser.AlterBucketStmtContext ctx) {
    throw new CommandSQLParsingException(ALTER_BUCKET_NOT_SUPPORTED);
  }

  /**
   * Visit ALTER DATABASE statement.
   */
  @Override
  public AlterDatabaseStatement visitAlterDatabaseStmt(final SQLParser.AlterDatabaseStmtContext ctx) {
    final AlterDatabaseStatement stmt = new AlterDatabaseStatement();
    final SQLParser.AlterDatabaseBodyContext bodyCtx = ctx.alterDatabaseBody();

    // Process all alter database items
    for (final SQLParser.AlterDatabaseItemContext itemCtx : bodyCtx.alterDatabaseItem()) {
      stmt.settingName = (Identifier) visit(itemCtx.identifier());
      stmt.settingValue = (Expression) visit(itemCtx.expression());
      // Note: grammar allows multiple items, but statement only stores one
      // This matches JavaCC behavior - last item wins
    }

    return stmt;
  }

  // DDL STATEMENTS - DROP

  /**
   * Visit DROP TYPE statement.
   */
  @Override
  public DropTypeStatement visitDropTypeStmt(final SQLParser.DropTypeStmtContext ctx) {
    final DropTypeStatement stmt = new DropTypeStatement();
    final SQLParser.DropTypeBodyContext bodyCtx = ctx.dropTypeBody();

    // Type name - can be either identifier or input parameter
    if (bodyCtx.identifier() != null) {
      stmt.name = (Identifier) visit(bodyCtx.identifier());
    } else if (bodyCtx.inputParameter() != null) {
      stmt.nameParam = (InputParameter) visit(bodyCtx.inputParameter());
    }

    // IF EXISTS
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;

    // UNSAFE
    stmt.unsafe = bodyCtx.UNSAFE() != null;

    return stmt;
  }

  /**
   * Visit DROP TIMESERIES TYPE statement - delegates to the same DropTypeStatement.
   */
  @Override
  public DropTypeStatement visitDropTimeSeriesTypeStmt(final SQLParser.DropTimeSeriesTypeStmtContext ctx) {
    final DropTypeStatement stmt = new DropTypeStatement();
    final SQLParser.DropTypeBodyContext bodyCtx = ctx.dropTypeBody();

    if (bodyCtx.identifier() != null)
      stmt.name = (Identifier) visit(bodyCtx.identifier());
    else if (bodyCtx.inputParameter() != null)
      stmt.nameParam = (InputParameter) visit(bodyCtx.inputParameter());

    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;
    stmt.unsafe = bodyCtx.UNSAFE() != null;

    return stmt;
  }

  /**
   * Visit DROP PROPERTY statement.
   */
  @Override
  public DropPropertyStatement visitDropPropertyStmt(final SQLParser.DropPropertyStmtContext ctx) {
    final DropPropertyStatement stmt = new DropPropertyStatement();
    final SQLParser.DropPropertyBodyContext bodyCtx = ctx.dropPropertyBody();

    // Type.property
    stmt.typeName = (Identifier) visit(bodyCtx.identifier());
    stmt.propertyName = (Identifier) visit(bodyCtx.propertyName());

    // IF EXISTS
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;

    // FORCE
    stmt.force = bodyCtx.FORCE() != null;

    return stmt;
  }

  /**
   * Visit DROP INDEX statement.
   */
  @Override
  public DropIndexStatement visitDropIndexStmt(final SQLParser.DropIndexStmtContext ctx) {
    final DropIndexStatement stmt = new DropIndexStatement();
    final SQLParser.DropIndexBodyContext bodyCtx = ctx.dropIndexBody();

    // Index name or STAR (*)
    if (bodyCtx.STAR() != null) {
      stmt.all = true;
    } else if (bodyCtx.identifier() != null) {
      stmt.name = (Identifier) visit(bodyCtx.identifier());
    }

    // IF EXISTS
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;

    return stmt;
  }

  /**
   * Visit DROP BUCKET statement.
   */
  @Override
  public DropBucketStatement visitDropBucketStmt(final SQLParser.DropBucketStmtContext ctx) {
    final DropBucketStatement stmt = new DropBucketStatement();
    final SQLParser.DropBucketBodyContext bodyCtx = ctx.dropBucketBody();

    // Bucket name or numeric ID
    if (bodyCtx.INTEGER_LITERAL() != null) {
      stmt.id = new PInteger();
      stmt.id.setValue(parseIntegerClause(bodyCtx.INTEGER_LITERAL().getText()));
    } else {
      stmt.name = (Identifier) visit(bodyCtx.identifier());
    }

    // IF EXISTS
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;

    return stmt;
  }

  // TRIGGER MANAGEMENT

  /**
   * Visit CREATE TRIGGER statement.
   */
  @Override
  public CreateTriggerStatement visitCreateTriggerStmt(final SQLParser.CreateTriggerStmtContext ctx) {
    final CreateTriggerStatement stmt = new CreateTriggerStatement();
    final SQLParser.CreateTriggerBodyContext bodyCtx = ctx.createTriggerBody();

    // IF NOT EXISTS flag
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // Trigger name (first identifier)
    stmt.name = (Identifier) visit(bodyCtx.identifier(0));

    // Trigger timing (BEFORE or AFTER)
    stmt.timing = (Identifier) visit(bodyCtx.triggerTiming());

    // Trigger event (CREATE, READ, UPDATE, DELETE)
    stmt.event = (Identifier) visit(bodyCtx.triggerEvent());

    // Type name (second identifier - the one after ON)
    stmt.typeName = (Identifier) visit(bodyCtx.identifier(1));

    // Action type and code (SQL or JAVASCRIPT)
    final SQLParser.TriggerActionContext actionCtx = bodyCtx.triggerAction();
    final Identifier actionTypeId = (Identifier) visit(actionCtx.identifier());
    stmt.actionType = actionTypeId;

    // Extract string literal and remove quotes
    final String rawText = actionCtx.STRING_LITERAL().getText();
    stmt.actionCode = rawText.substring(1, rawText.length() - 1);
    // KEPT WITH ITS QUOTES SO toString() CAN RE-RENDER THE EXACT ORIGINAL LITERAL (ISSUE #7794)
    stmt.actionCodeQuoted = rawText;

    return stmt;
  }

  /**
   * Visit DROP TRIGGER statement.
   */
  @Override
  public DropTriggerStatement visitDropTriggerStmt(final SQLParser.DropTriggerStmtContext ctx) {
    final DropTriggerStatement stmt = new DropTriggerStatement();
    final SQLParser.DropTriggerBodyContext bodyCtx = ctx.dropTriggerBody();

    // Trigger name
    stmt.name = (Identifier) visit(bodyCtx.identifier());

    // IF EXISTS
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;

    return stmt;
  }

  @Override
  public CreateDatabaseLinkStatement visitCreateDatabaseLinkStmt(final SQLParser.CreateDatabaseLinkStmtContext ctx) {
    final SQLParser.CreateDatabaseLinkBodyContext body = ctx.createDatabaseLinkBody();
    final CreateDatabaseLinkStatement stmt = new CreateDatabaseLinkStatement();
    stmt.target = (Identifier) visit(body.identifier());
    stmt.unidirectional = body.UNIDIRECTIONAL() != null;
    stmt.ifNotExists = body.IF() != null;
    return stmt;
  }

  @Override
  public DropDatabaseLinkStatement visitDropDatabaseLinkStmt(final SQLParser.DropDatabaseLinkStmtContext ctx) {
    final SQLParser.DropDatabaseLinkBodyContext body = ctx.dropDatabaseLinkBody();
    final DropDatabaseLinkStatement stmt = new DropDatabaseLinkStatement();
    stmt.target = (Identifier) visit(body.identifier());
    stmt.ifExists = body.IF() != null;
    return stmt;
  }

  // =========================================================================
  // MATERIALIZED VIEW MANAGEMENT
  // =========================================================================

  @Override
  public CreateMaterializedViewStatement visitCreateMaterializedViewStmt(
      final SQLParser.CreateMaterializedViewStmtContext ctx) {
    final CreateMaterializedViewStatement stmt = new CreateMaterializedViewStatement();
    final SQLParser.CreateMaterializedViewBodyContext bodyCtx = ctx.createMaterializedViewBody();

    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.selectStatement = (SelectStatement) visit(bodyCtx.selectStatement());

    if (bodyCtx.materializedViewRefreshClause() != null) {
      final SQLParser.MaterializedViewRefreshClauseContext refreshCtx =
          bodyCtx.materializedViewRefreshClause();
      if (refreshCtx.MANUAL() != null)
        stmt.refreshMode = "MANUAL";
      else if (refreshCtx.INCREMENTAL() != null)
        stmt.refreshMode = "INCREMENTAL";
      else if (refreshCtx.EVERY() != null) {
        stmt.refreshMode = "PERIODIC";
        stmt.refreshInterval = parseIntegerClause(refreshCtx.INTEGER_LITERAL().getText());
        final SQLParser.MaterializedViewTimeUnitContext unitCtx =
            refreshCtx.materializedViewTimeUnit();
        if (unitCtx.SECOND() != null)
          stmt.refreshUnit = "SECOND";
        else if (unitCtx.MINUTE() != null)
          stmt.refreshUnit = "MINUTE";
        else if (unitCtx.HOUR() != null)
          stmt.refreshUnit = "HOUR";
      }
    }

    if (bodyCtx.bucketCount != null)
      stmt.buckets = parseIntegerClause(bodyCtx.bucketCount.getText());

    if (bodyCtx.pageSize != null)
      stmt.pageSize = parseIntegerClause(bodyCtx.pageSize.getText());

    return stmt;
  }

  @Override
  public CreateTimeSeriesTypeStatement visitCreateTimeSeriesTypeStmt(
      final SQLParser.CreateTimeSeriesTypeStmtContext ctx) {
    final CreateTimeSeriesTypeStatement stmt = new CreateTimeSeriesTypeStatement();
    final SQLParser.CreateTimeSeriesTypeBodyContext bodyCtx = ctx.createTimeSeriesTypeBody();

    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;

    // The column members - the TIMESTAMP clause and the TAGS/FIELDS groups - in the order they were WRITTEN
    // (issue #7702). Walked as one list rather than read off bodyCtx.TIMESTAMP()/tsTagColumnDef()/
    // tsFieldColumnDef(): those accessors answer every timestamp, every tag and every field, each in its own
    // order, which is precisely the information loss that made a declaration whose roles interleave - or whose
    // timestamp is not its first column - unspellable. The type stores what it is given, so a statement that
    // could not say the order created a different type from the builder body that rendered it.
    stmt.timestampPosition = 0;
    boolean timestampSeen = false;
    for (final SQLParser.TsTypeMemberContext memberCtx : bodyCtx.tsTypeMember()) {
      if (memberCtx.TIMESTAMP() != null) {
        // Through visit(), not getText(): the raw token text of a back-quoted name carries its quotes and its
        // escapes, so the message would name a column the user did not write (code review on PR #7757).
        final Identifier timestamp = (Identifier) visit(memberCtx.identifier());
        if (timestampSeen)
          // The single-TIMESTAMP rule is the TYPE's, and the builder enforces it for every path; saying so here
          // as well turns a second clause into a parse-time error naming the column, rather than a create that
          // fails later with the type half-described.
          throw new CommandSQLParsingException(
              "A TIMESERIES type has exactly one TIMESTAMP column, and this statement declares a second one: '"
                  + timestamp.getStringValue() + "'");
        timestampSeen = true;
        stmt.timestampPosition = stmt.columns.size();
        stmt.timestampColumn = timestamp;
        if (memberCtx.tsPrecision() != null)
          // Locale.ENGLISH, not the default locale: the four precision names all contain an 'i', and under a
          // Turkish default locale the no-arg toUpperCase maps it to a dotted capital that matches none of them
          // (code review on PR #7721).
          stmt.precision = memberCtx.tsPrecision().getText().toUpperCase(Locale.ENGLISH);
        // The member-level tsCodecClause is the TIMESTAMP column's: the tag and field ones are nested inside
        // tsTagColumnDef/tsFieldColumnDef and so are not children of this context.
        stmt.timestampCodec = codecOf(memberCtx.tsCodecClause());
        continue;
      }

      final SQLParser.TsColumnGroupContext groupCtx = memberCtx.tsColumnGroup();
      if (groupCtx.TAGS() != null)
        for (final SQLParser.TsTagColumnDefContext colCtx : groupCtx.tsTagColumnDef())
          stmt.columns.add(columnDef(colCtx.identifier(0), colCtx.identifier(1), ColumnDefinition.ColumnRole.TAG,
              colCtx.tsCodecClause()));
      else
        for (final SQLParser.TsFieldColumnDefContext colCtx : groupCtx.tsFieldColumnDef())
          stmt.columns.add(columnDef(colCtx.identifier(0), colCtx.identifier(1), ColumnDefinition.ColumnRole.FIELD,
              colCtx.tsCodecClause()));
    }

    // SHARDS count
    if (bodyCtx.SHARDS() != null) {
      for (int i = 0; i < bodyCtx.children.size(); i++) {
        if (bodyCtx.children.get(i) instanceof TerminalNode tn
            && tn.getSymbol().getType() == SQLParser.SHARDS) {
          // Next INTEGER_LITERAL
          for (int j = i + 1; j < bodyCtx.children.size(); j++) {
            if (bodyCtx.children.get(j) instanceof TerminalNode tn2
                && tn2.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
              stmt.shards = new PInteger();
              try {
                stmt.shards.setValue(Integer.parseInt(tn2.getText()));
              } catch (final NumberFormatException e) {
                throw new CommandSQLParsingException("SHARDS value '" + tn2.getText() + "' is not a valid shard count", e);
              }
              break;
            }
          }
          break;
        }
      }
    }

    // RETENTION value with optional time unit
    if (bodyCtx.RETENTION() != null) {
      long retentionValue = 0;
      for (int i = 0; i < bodyCtx.children.size(); i++) {
        if (bodyCtx.children.get(i) instanceof TerminalNode tn
            && tn.getSymbol().getType() == SQLParser.RETENTION) {
          for (int j = i + 1; j < bodyCtx.children.size(); j++) {
            if (bodyCtx.children.get(j) instanceof TerminalNode tn2
                && tn2.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
              retentionValue = parseLongClause(tn2.getText());
              break;
            }
          }
          break;
        }
      }

      // The first tsRetentionUnit after RETENTION belongs to RETENTION
      final long multiplier = resolveTimeUnitAfterKeyword(bodyCtx, SQLParser.RETENTION, 86400000L);
      stmt.retentionMs = Math.multiplyExact(retentionValue, multiplier);
    }

    // COMPACTION_INTERVAL or COMPACTION INTERVAL - value with optional time unit
    final boolean hasCompaction = bodyCtx.COMPACTION_INTERVAL() != null || bodyCtx.COMPACTION() != null;
    if (hasCompaction) {
      long compactionValue = 0;
      final int compactionTokenType = bodyCtx.COMPACTION_INTERVAL() != null
          ? SQLParser.COMPACTION_INTERVAL : SQLParser.COMPACTION;
      for (int i = 0; i < bodyCtx.children.size(); i++) {
        if (bodyCtx.children.get(i) instanceof TerminalNode tn
            && tn.getSymbol().getType() == compactionTokenType) {
          for (int j = i + 1; j < bodyCtx.children.size(); j++) {
            if (bodyCtx.children.get(j) instanceof TerminalNode tn2
                && tn2.getSymbol().getType() == SQLParser.INTEGER_LITERAL) {
              compactionValue = parseLongClause(tn2.getText());
              break;
            }
          }
          break;
        }
      }

      final long multiplier = resolveTimeUnitAfterKeyword(bodyCtx, compactionTokenType, 3600000L);
      stmt.compactionIntervalMs = Math.multiplyExact(compactionValue, multiplier);
    }

    // DOWNSAMPLING POLICY AFTER ... GRANULARITY ... (issue #7689). Same tier clause, and the same ascending sort,
    // as ALTER TIMESERIES TYPE ... ADD DOWNSAMPLING POLICY: a policy has to mean the same thing whichever statement
    // declares it.
    if (bodyCtx.DOWNSAMPLING() != null)
      stmt.tiers = parseDownsamplingTiers(bodyCtx.downsamplingTierClause());

    return stmt;
  }

  /**
   * One {@code name TYPE [CODEC name]} column of a {@code tsColumnGroup}, tagged with the role its group gave it
   * (issue #7702). The two group branches are identical apart from that role, so they share this.
   */
  private CreateTimeSeriesTypeStatement.ColumnDef columnDef(final SQLParser.IdentifierContext nameCtx,
      final SQLParser.IdentifierContext typeCtx, final ColumnDefinition.ColumnRole role,
      final SQLParser.TsCodecClauseContext codecCtx) {
    return new CreateTimeSeriesTypeStatement.ColumnDef((Identifier) visit(nameCtx), (Identifier) visit(typeCtx), role,
        codecOf(codecCtx));
  }

  /**
   * The codec name a {@code tsCodecClause} carries, upper-cased, or {@code null} when the column named none. The
   * name is NOT resolved to a {@code TimeSeriesCodec} here: the AST carries what was written and the statement
   * resolves it when it executes, so an unknown name is reported as a command error naming the valid codecs rather
   * than as a parse failure (issue #7689).
   */
  private static String codecOf(final SQLParser.TsCodecClauseContext codecCtx) {
    return codecCtx == null ? null : codecCtx.identifier().getText().toUpperCase(Locale.ENGLISH);
  }

  /**
   * Reads a list of {@code AFTER n unit GRANULARITY n unit [OFFSET [-]n unit]} clauses into downsampling tiers, sorted ascending by
   * threshold. Shared by CREATE TIMESERIES TYPE and ALTER TIMESERIES TYPE ... ADD DOWNSAMPLING POLICY.
   */
  private static List<DownsamplingTier> parseDownsamplingTiers(
      final List<SQLParser.DownsamplingTierClauseContext> tierCtxs) {
    final List<DownsamplingTier> tiers = new ArrayList<>(tierCtxs.size());
    for (final SQLParser.DownsamplingTierClauseContext tierCtx : tierCtxs) {
      final long afterMs = Math.multiplyExact(parseLongClause(tierCtx.INTEGER_LITERAL(0).getText()), parseTimeUnitMs(tierCtx.tsTimeUnit(0)));
      final long granMs = Math.multiplyExact(parseLongClause(tierCtx.INTEGER_LITERAL(1).getText()), parseTimeUnitMs(tierCtx.tsTimeUnit(1)));
      long offsetMs = 0L;
      if (tierCtx.OFFSET() != null) {
        offsetMs = Math.multiplyExact(parseLongClause(tierCtx.INTEGER_LITERAL(2).getText()), parseTimeUnitMs(tierCtx.tsTimeUnit(2)));
        if (tierCtx.MINUS() != null)
          offsetMs = -offsetMs;
      }
      tiers.add(new DownsamplingTier(afterMs, granMs, offsetMs));
    }
    tiers.sort(Comparator.comparingLong(DownsamplingTier::afterMs));
    return tiers;
  }

  @Override
  public AlterTimeSeriesTypeStatement visitAlterTimeSeriesTypeStmt(
      final SQLParser.AlterTimeSeriesTypeStmtContext ctx) {
    final AlterTimeSeriesTypeStatement stmt = new AlterTimeSeriesTypeStatement();
    final SQLParser.AlterTimeSeriesTypeBodyContext bodyCtx = ctx.alterTimeSeriesTypeBody();

    stmt.name = (Identifier) visit(bodyCtx.identifier());

    if (bodyCtx.tsPrecision() != null)
      stmt.precision = bodyCtx.tsPrecision().getText().toUpperCase(Locale.ENGLISH);
    else if (bodyCtx.ADD() != null) {
      stmt.addPolicy = true;
      stmt.tiers.addAll(parseDownsamplingTiers(bodyCtx.downsamplingTierClause()));
    } else {
      stmt.addPolicy = false;
    }

    return stmt;
  }

  private static long parseTimeUnitMs(final SQLParser.TsTimeUnitContext unitCtx) {
    if (unitCtx.DAYS() != null)
      return 86400000L;
    if (unitCtx.HOURS() != null || unitCtx.HOUR() != null)
      return 3600000L;
    if (unitCtx.MINUTES() != null || unitCtx.MINUTE() != null)
      return 60000L;
    if (unitCtx.SECONDS() != null || unitCtx.SECOND() != null)
      return 1000L;
    return 86400000L; // default to days
  }

  /**
   * Finds the tsRetentionUnit context that follows the given keyword token type
   * in a createTimeSeriesTypeBody and returns the corresponding millisecond multiplier.
   */
  private static long resolveTimeUnitAfterKeyword(
      final SQLParser.CreateTimeSeriesTypeBodyContext bodyCtx,
      final int keywordTokenType, final long defaultMs) {
    boolean foundKeyword = false;
    boolean foundValue = false;
    for (int i = 0; i < bodyCtx.children.size(); i++) {
      final var child = bodyCtx.children.get(i);
      if (child instanceof TerminalNode tn && tn.getSymbol().getType() == keywordTokenType)
        foundKeyword = true;
      else if (foundKeyword && child instanceof TerminalNode tn
          && tn.getSymbol().getType() == SQLParser.INTEGER_LITERAL)
        foundValue = true;
      else if (foundKeyword && foundValue && child instanceof SQLParser.TsRetentionUnitContext unitCtx) {
        if (unitCtx.DAYS() != null)
          return 86400000L;
        if (unitCtx.HOURS() != null)
          return 3600000L;
        if (unitCtx.MINUTES() != null)
          return 60000L;
        if (unitCtx.SECONDS() != null)
          return 1000L;
        return defaultMs;
      }
    }
    return defaultMs;
  }

  @Override
  public DropMaterializedViewStatement visitDropMaterializedViewStmt(
      final SQLParser.DropMaterializedViewStmtContext ctx) {
    final DropMaterializedViewStatement stmt = new DropMaterializedViewStatement();
    final SQLParser.DropMaterializedViewBodyContext bodyCtx = ctx.dropMaterializedViewBody();
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;
    return stmt;
  }

  @Override
  public RefreshMaterializedViewStatement visitRefreshMaterializedViewStmt(
      final SQLParser.RefreshMaterializedViewStmtContext ctx) {
    final RefreshMaterializedViewStatement stmt = new RefreshMaterializedViewStatement();
    stmt.name = (Identifier) visit(ctx.refreshMaterializedViewBody().identifier());
    return stmt;
  }

  @Override
  public AlterMaterializedViewStatement visitAlterMaterializedViewStmt(
      final SQLParser.AlterMaterializedViewStmtContext ctx) {
    final AlterMaterializedViewStatement stmt = new AlterMaterializedViewStatement();
    final SQLParser.AlterMaterializedViewBodyContext bodyCtx = ctx.alterMaterializedViewBody();
    stmt.name = (Identifier) visit(bodyCtx.identifier());

    final SQLParser.MaterializedViewRefreshClauseContext refreshCtx =
        bodyCtx.materializedViewRefreshClause();
    if (refreshCtx.MANUAL() != null)
      stmt.refreshMode = "MANUAL";
    else if (refreshCtx.INCREMENTAL() != null)
      stmt.refreshMode = "INCREMENTAL";
    else if (refreshCtx.EVERY() != null) {
      stmt.refreshMode = "PERIODIC";
      stmt.refreshInterval = parseIntegerClause(refreshCtx.INTEGER_LITERAL().getText());
      final SQLParser.MaterializedViewTimeUnitContext unitCtx =
          refreshCtx.materializedViewTimeUnit();
      if (unitCtx.SECOND() != null)
        stmt.refreshUnit = "SECOND";
      else if (unitCtx.MINUTE() != null)
        stmt.refreshUnit = "MINUTE";
      else if (unitCtx.HOUR() != null)
        stmt.refreshUnit = "HOUR";
    }

    return stmt;
  }

  // =========================================================================
  // CONTINUOUS AGGREGATE MANAGEMENT
  // =========================================================================

  @Override
  public CreateContinuousAggregateStatement visitCreateContinuousAggregateStmt(
      final SQLParser.CreateContinuousAggregateStmtContext ctx) {
    final CreateContinuousAggregateStatement stmt = new CreateContinuousAggregateStatement();
    final SQLParser.CreateContinuousAggregateBodyContext bodyCtx = ctx.createContinuousAggregateBody();

    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.selectStatement = (SelectStatement) visit(bodyCtx.selectStatement());

    return stmt;
  }

  @Override
  public DropContinuousAggregateStatement visitDropContinuousAggregateStmt(
      final SQLParser.DropContinuousAggregateStmtContext ctx) {
    final DropContinuousAggregateStatement stmt = new DropContinuousAggregateStatement();
    final SQLParser.DropContinuousAggregateBodyContext bodyCtx = ctx.dropContinuousAggregateBody();
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;
    return stmt;
  }

  @Override
  public RefreshContinuousAggregateStatement visitRefreshContinuousAggregateStmt(
      final SQLParser.RefreshContinuousAggregateStmtContext ctx) {
    final RefreshContinuousAggregateStatement stmt = new RefreshContinuousAggregateStatement();
    stmt.name = (Identifier) visit(ctx.refreshContinuousAggregateBody().identifier());
    return stmt;
  }

  // ── Graph Analytical View ─────────────────────────────────────────────

  @Override
  public CreateGraphAnalyticalViewStatement visitCreateGraphAnalyticalViewStmt(
      final SQLParser.CreateGraphAnalyticalViewStmtContext ctx) {
    final CreateGraphAnalyticalViewStatement stmt = new CreateGraphAnalyticalViewStatement();
    final SQLParser.CreateGraphAnalyticalViewBodyContext bodyCtx = ctx.createGraphAnalyticalViewBody();

    stmt.ifNotExists = bodyCtx.IF() != null && bodyCtx.NOT() != null && bodyCtx.EXISTS() != null;
    stmt.name = (Identifier) visit(bodyCtx.viewName);

    if (bodyCtx.vertexTypeList != null)
      stmt.vertexTypes = visitIdentifierList(bodyCtx.vertexTypeList.identifier());

    if (bodyCtx.edgeTypeList != null)
      stmt.edgeTypes = visitIdentifierList(bodyCtx.edgeTypeList.identifier());

    // PROPERTIES () is an empty list, not a missing clause: the view then copies no vertex property (issue #9831)
    if (bodyCtx.props != null)
      stmt.properties = bodyCtx.propertyList != null ? visitIdentifierList(bodyCtx.propertyList.identifier()) : new Identifier[0];

    if (bodyCtx.edgePropertyList != null)
      stmt.edgeProperties = visitIdentifierList(bodyCtx.edgePropertyList.identifier());

    if (bodyCtx.updateModeName != null)
      stmt.updateModeStr = bodyCtx.updateModeName.getText();

    if (bodyCtx.COMPACTION() != null && bodyCtx.THRESHOLD() != null)
      stmt.compactionThreshold = parseCompactionThreshold(bodyCtx.INTEGER_LITERAL().getText());

    if (bodyCtx.cchWeightList != null)
      stmt.cchWeights = visitIdentifierList(bodyCtx.cchWeightList.identifier());

    return stmt;
  }

  private Identifier[] visitIdentifierList(final List<SQLParser.IdentifierContext> identifiers) {
    final Identifier[] result = new Identifier[identifiers.size()];
    for (int i = 0; i < identifiers.size(); i++)
      result[i] = (Identifier) visit(identifiers.get(i));
    return result;
  }

  @Override
  public DropGraphAnalyticalViewStatement visitDropGraphAnalyticalViewStmt(
      final SQLParser.DropGraphAnalyticalViewStmtContext ctx) {
    final DropGraphAnalyticalViewStatement stmt = new DropGraphAnalyticalViewStatement();
    final SQLParser.DropGraphAnalyticalViewBodyContext bodyCtx = ctx.dropGraphAnalyticalViewBody();
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    stmt.ifExists = bodyCtx.IF() != null && bodyCtx.EXISTS() != null;
    return stmt;
  }

  @Override
  public AlterGraphAnalyticalViewStatement visitAlterGraphAnalyticalViewStmt(
      final SQLParser.AlterGraphAnalyticalViewStmtContext ctx) {
    final AlterGraphAnalyticalViewStatement stmt = new AlterGraphAnalyticalViewStatement();
    final SQLParser.AlterGraphAnalyticalViewBodyContext bodyCtx = ctx.alterGraphAnalyticalViewBody();
    final var identifiers = bodyCtx.identifier();
    stmt.name = (Identifier) visit(identifiers.get(0));
    if (bodyCtx.MODE() != null && identifiers.size() > 1)
      stmt.updateModeStr = identifiers.get(1).getText();
    if (bodyCtx.COMPACTION() != null && bodyCtx.THRESHOLD() != null)
      stmt.compactionThreshold = parseCompactionThreshold(bodyCtx.INTEGER_LITERAL().getText());
    return stmt;
  }

  @Override
  public RebuildGraphAnalyticalViewStatement visitRebuildGraphAnalyticalViewStmt(
      final SQLParser.RebuildGraphAnalyticalViewStmtContext ctx) {
    final RebuildGraphAnalyticalViewStatement stmt = new RebuildGraphAnalyticalViewStatement();
    final SQLParser.RebuildGraphAnalyticalViewBodyContext bodyCtx = ctx.rebuildGraphAnalyticalViewBody();
    stmt.name = (Identifier) visit(bodyCtx.identifier());
    return stmt;
  }

  /**
   * Visit trigger timing (BEFORE or AFTER).
   */
  @Override
  public Identifier visitTriggerTiming(final SQLParser.TriggerTimingContext ctx) {
    if (ctx.BEFORE() != null) {
      return new Identifier("BEFORE");
    } else if (ctx.AFTER() != null) {
      return new Identifier("AFTER");
    }
    return null;
  }

  /**
   * Visit trigger event (CREATE, READ, UPDATE, DELETE).
   */
  @Override
  public Identifier visitTriggerEvent(final SQLParser.TriggerEventContext ctx) {
    if (ctx.CREATE() != null) {
      return new Identifier("CREATE");
    } else if (ctx.READ() != null) {
      return new Identifier("READ");
    } else if (ctx.UPDATE() != null) {
      return new Identifier("UPDATE");
    } else if (ctx.DELETE() != null) {
      return new Identifier("DELETE");
    }
    return null;
  }

  // DDL STATEMENTS - TRUNCATE

  /**
   * Visit TRUNCATE TYPE statement.
   */
  @Override
  public TruncateTypeStatement visitTruncateTypeStmt(final SQLParser.TruncateTypeStmtContext ctx) {
    final TruncateTypeStatement stmt = new TruncateTypeStatement();
    final SQLParser.TruncateTypeBodyContext bodyCtx = ctx.truncateTypeBody();

    // Type name
    stmt.typeName = (Identifier) visit(bodyCtx.identifier());

    // POLYMORPHIC - check if POLYMORPHIC keyword is present
    // Grammar uses (POLYMORPHIC | UNSAFE)* which returns a list, not a single token
    stmt.polymorphic = bodyCtx.POLYMORPHIC() != null && !bodyCtx.POLYMORPHIC().isEmpty();

    // UNSAFE - check if UNSAFE keyword is present
    stmt.unsafe = bodyCtx.UNSAFE() != null && !bodyCtx.UNSAFE().isEmpty();

    return stmt;
  }

  /**
   * Visit TRUNCATE BUCKET statement.
   */
  @Override
  public TruncateBucketStatement visitTruncateBucketStmt(final SQLParser.TruncateBucketStmtContext ctx) {
    final TruncateBucketStatement stmt = new TruncateBucketStatement();
    final SQLParser.TruncateBucketBodyContext bodyCtx = ctx.truncateBucketBody();

    // Bucket name or numeric ID
    if (bodyCtx.INTEGER_LITERAL() != null) {
      stmt.bucketNumber = new PInteger();
      stmt.bucketNumber.setValue(parseIntegerClause(bodyCtx.INTEGER_LITERAL().getText()));
    } else {
      stmt.bucketName = (Identifier) visit(bodyCtx.identifier());
    }

    // UNSAFE
    stmt.unsafe = bodyCtx.UNSAFE() != null;

    return stmt;
  }

  /**
   * TRUNCATE RECORD is recognised only to be refused with a message that names the statements doing its job (issue #11796). It
   * is the legacy raw delete of a record without its callbacks: in ArcadeDB that would leave the record's index entries and
   * edges pointing at a RID the bucket hands out again, so it was never implemented and failed every time with a bare
   * {@code UnsupportedOperationException} (HTTP 500). DELETE removes a record with everything that refers to it, and CHECK
   * DATABASE FIX removes a record that cannot be read and rebuilds the indexes of its bucket.
   */
  @Override
  public Object visitTruncateRecordStmt(final SQLParser.TruncateRecordStmtContext ctx) {
    throw new CommandSQLParsingException(TRUNCATE_RECORD_NOT_SUPPORTED);
  }

  /**
   * Visit FIND REFERENCES statement.
   */
  @Override
  public FindReferencesStatement visitFindReferencesStmt(final SQLParser.FindReferencesStmtContext ctx) {
    final FindReferencesStatement stmt = new FindReferencesStatement();
    final SQLParser.FindReferencesBodyContext bodyCtx = ctx.findReferencesBody();

    final SQLParser.FindReferencesTargetContext target = bodyCtx.findReferencesTarget();
    if (target instanceof SQLParser.FindReferencesRidTargetContext ridTarget) {
      stmt.setRid((Rid) visit(ridTarget.rid()));
    } else if (target instanceof SQLParser.FindReferencesSubQueryTargetContext sqTarget) {
      stmt.setSubQuery((Statement) visit(sqTarget.statement()));
    }

    if (bodyCtx.findReferencesClassList() != null) {
      for (final SQLParser.FindReferencesClassItemContext itemCtx : bodyCtx.findReferencesClassList().findReferencesClassItem()) {
        if (itemCtx instanceof SQLParser.FindReferencesClassNameContext classCtx) {
          stmt.getClasses().add((Identifier) visit(classCtx.identifier()));
        } else if (itemCtx instanceof SQLParser.FindReferencesBucketNameContext bucketCtx) {
          // BUCKET_IDENTIFIER tokenizes as "bucket:<name>" — strip the prefix.
          final String text = bucketCtx.BUCKET_IDENTIFIER().getText();
          final String bucketName = text.substring(text.indexOf(':') + 1);
          stmt.getBuckets().add(new Identifier(bucketName));
        }
      }
    }

    return stmt;
  }

  // CONTROL FLOW STATEMENTS

  /**
   * Visit LET statement.
   */
  @Override
  public LetStatement visitLetStmt(final SQLParser.LetStmtContext ctx) {
    final LetStatement stmt = new LetStatement();
    final SQLParser.LetStatementContext letCtx = ctx.letStatement();

    // Every item is built by the one helper, so the first assignment and the ones after it cannot drift apart. The items
    // after the first one used to be dropped here: in `LET $a = 1, $b = 2` the second variable stayed undefined and every
    // read of it answered null (issue #14045).
    final List<SQLParser.LetItemContext> itemContexts = letCtx.letItem();
    final LetItem first = letStatementItem(itemContexts.get(0));
    stmt.variableName = first.getVarName();
    stmt.expression = first.getExpression();
    stmt.statement = first.getQuery();
    for (int i = 1; i < itemContexts.size(); i++)
      stmt.additionalItems.add(letStatementItem(itemContexts.get(i)));

    return stmt;
  }

  /**
   * One assignment of a LET statement: the variable and what it takes, an expression or a statement. Unlike the item of a
   * LET clause ({@link #visitLetItem}), a parenthesized statement stays the expression the grammar read it as.
   */
  private LetItem letStatementItem(final SQLParser.LetItemContext itemCtx) {
    final LetItem item = new LetItem();
    item.setVarName((Identifier) visit(itemCtx.identifier()));
    if (itemCtx.expression() != null)
      item.setExpression((Expression) visit(itemCtx.expression()));
    else if (itemCtx.statement() != null)
      item.setQuery((Statement) visit(itemCtx.statement()));
    return item;
  }

  /**
   * Visit SET GLOBAL statement.
   */
  @Override
  public SetGlobalStatement visitSetGlobalStmt(final SQLParser.SetGlobalStmtContext ctx) {
    final SetGlobalStatement stmt = new SetGlobalStatement();
    final SQLParser.SetGlobalStatementContext setGlobalCtx = ctx.setGlobalStatement();

    stmt.variableName = (Identifier) visit(setGlobalCtx.identifier());
    stmt.expression = (Expression) visit(setGlobalCtx.expression());

    return stmt;
  }

  /**
   * Visit RETURN statement.
   */
  @Override
  public ReturnStatement visitReturnStmt(final SQLParser.ReturnStmtContext ctx) {
    final ReturnStatement stmt = new ReturnStatement();
    final SQLParser.ReturnStatementContext returnCtx = ctx.returnStatement();

    if (returnCtx.expression() != null) {
      stmt.expression = (Expression) visit(returnCtx.expression());
    }

    return stmt;
  }

  /**
   * Visit scriptRegularStmt - delegates to the underlying regular statement.
   * This allows all regular SQL statements to work in script context.
   */
  @Override
  public Statement visitScriptRegularStmt(final SQLParser.ScriptRegularStmtContext ctx) {
    return (Statement) visit(ctx.statement());
  }

  /**
   * Visit FOREACH statement (script-only).
   * Grammar: FOREACH LPAREN identifier IN expression RPAREN LBRACE scriptStatement* RBRACE
   */
  @Override
  public ForEachBlock visitForeachStmt(final SQLParser.ForeachStmtContext ctx) {
    final ForEachBlock block = new ForEachBlock();
    final SQLParser.ForeachStatementContext foreachCtx = ctx.foreachStatement();

    // Loop variable (the identifier after FOREACH and before IN)
    block.loopVariable = (Identifier) visit(foreachCtx.identifier());

    // Loop values (the expression after IN)
    block.loopValues = (Expression) visit(foreachCtx.expression());

    // Loop body statements (uses scriptStatement* to allow nested FOREACH/WHILE)
    for (final SQLParser.ScriptStatementContext stmtCtx : foreachCtx.scriptStatement()) {
      block.statements.add((Statement) visit(stmtCtx));
    }

    return block;
  }

  /**
   * Visit WHILE statement (script-only).
   * Grammar: WHILE LPAREN orBlock RPAREN LBRACE scriptStatement* RBRACE
   */
  @Override
  public WhileBlock visitWhileStmt(final SQLParser.WhileStmtContext ctx) {
    final WhileBlock block = new WhileBlock();
    final SQLParser.WhileStatementContext whileCtx = ctx.whileStatement();

    // Condition (the orBlock produces a BooleanExpression)
    block.condition = (BooleanExpression) visit(whileCtx.orBlock());

    // Loop body statements (uses scriptStatement* to allow nested FOREACH/WHILE)
    for (final SQLParser.ScriptStatementContext stmtCtx : whileCtx.scriptStatement()) {
      block.statements.add((Statement) visit(stmtCtx));
    }

    return block;
  }

  /**
   * Visit BREAK statement (script-only).
   * Grammar: BREAK
   */
  @Override
  public BreakStatement visitBreakStmt(final SQLParser.BreakStmtContext ctx) {
    return new BreakStatement();
  }

  /**
   * Visit function call as statement (script-only).
   * Grammar: functionCall
   * Wraps the FunctionCall in an ExpressionStatement for script execution.
   */
  @Override
  public ExpressionStatement visitFunctionStmt(final SQLParser.FunctionStmtContext ctx) {
    final ExpressionStatement stmt = new ExpressionStatement();

    // Get the function call
    final FunctionCall funcCall = (FunctionCall) visit(ctx.functionCall());

    // Wrap it in an Expression (like visitFunctionCallExpr does)
    final BaseExpression baseExpr = new BaseExpression();
    final LevelZeroIdentifier levelZero = new LevelZeroIdentifier();
    levelZero.functionCall = funcCall;
    final BaseIdentifier baseId = new BaseIdentifier();
    baseId.levelZero = levelZero;
    baseExpr.identifier = baseId;

    final Expression expr = new Expression();
    expr.mathExpression = baseExpr;

    stmt.expression = expr;
    return stmt;
  }

  /**
   * Visit IF statement.
   * Grammar: IF LPAREN orBlock RPAREN LBRACE (scriptStatement SEMICOLON?)* RBRACE (ELSE LBRACE (scriptStatement
   * SEMICOLON?)* RBRACE)?
   */
  @Override
  public IfStatement visitIfStmt(final SQLParser.IfStmtContext ctx) {
    final IfStatement stmt = new IfStatement();
    final SQLParser.IfStatementContext ifCtx = ctx.ifStatement();

    // Condition (the orBlock produces a BooleanExpression)
    stmt.expression = (BooleanExpression) visit(ifCtx.orBlock());

    // Get all script statements - first group is IF body, second group (if exists) is ELSE body
    final List<SQLParser.ScriptStatementContext> allStatements = ifCtx.scriptStatement();

    // Find the index where ELSE keyword appears (if it exists)
    int elseIndex = -1;
    if (ifCtx.ELSE() != null) {
      // Count statements until we hit the second LBRACE (which comes after ELSE)
      // The grammar generates scriptStatement* for both IF and ELSE blocks
      // We need to split them based on which block they belong to
      // This is tricky - let's use a different approach: count LBRACE tokens
      final int numBraces = ifCtx.LBRACE().size();
      if (numBraces == 2) {
        // We have both IF and ELSE blocks - need to determine the split
        // The safest way is to iterate and check each statement's start position
        // against the ELSE token position
        final int elseTokenIndex = ifCtx.ELSE().getSymbol().getTokenIndex();
        for (int i = 0; i < allStatements.size(); i++) {
          if (allStatements.get(i).start.getTokenIndex() > elseTokenIndex) {
            elseIndex = i;
            break;
          }
        }
      }
    }

    // Add statements to IF block (before ELSE) or all statements if no ELSE
    final int endIndex = elseIndex != -1 ? elseIndex : allStatements.size();
    for (int i = 0; i < endIndex; i++) {
      stmt.statements.add((Statement) visit(allStatements.get(i)));
    }

    // Add statements to ELSE block (after ELSE)
    if (elseIndex != -1) {
      for (int i = elseIndex; i < allStatements.size(); i++) {
        stmt.elseStatements.add((Statement) visit(allStatements.get(i)));
      }
    }

    return stmt;
  }

  /**
   * Visit EXPLAIN statement.
   */
  @Override
  public ExplainStatement visitExplainStmt(final SQLParser.ExplainStmtContext ctx) {
    final ExplainStatement stmt = new ExplainStatement();
    final SQLParser.ExplainStatementContext explainCtx = ctx.explainStatement();

    stmt.statement = (Statement) visit(explainCtx.statement());

    return stmt;
  }

  /**
   * Visit PROFILE statement.
   */
  @Override
  public ProfileStatement visitProfileStmt(final SQLParser.ProfileStmtContext ctx) {
    final ProfileStatement stmt = new ProfileStatement();
    final SQLParser.ProfileStatementContext profileCtx = ctx.profileStatement();

    stmt.statement = (Statement) visit(profileCtx.statement());

    return stmt;
  }

  /**
   * Visit SLEEP statement.
   * Grammar: SLEEP expression
   */
  @Override
  public SleepStatement visitSleepStmt(final SQLParser.SleepStmtContext ctx) {
    final SleepStatement stmt = new SleepStatement();
    final SQLParser.SleepStatementContext sleepCtx = ctx.sleepStatement();

    // EXPRESSION: duration in milliseconds
    stmt.expression = (Expression) visit(sleepCtx.expression());

    return stmt;
  }

  /**
   * Visit CONSOLE statement.
   * Grammar: CONSOLE DOT identifier expression
   */
  @Override
  public ConsoleStatement visitConsoleStmt(final SQLParser.ConsoleStmtContext ctx) {
    final ConsoleStatement stmt = new ConsoleStatement();
    final SQLParser.ConsoleStatementContext consoleCtx = ctx.consoleStatement();

    // LOG LEVEL: log, output, error, warn, debug. Any other is refused here, before a statement of the script runs (issue #11893)
    stmt.logLevel = (Identifier) visit(consoleCtx.identifier());
    ConsoleStatement.validateLevel(stmt.logLevel);

    // MESSAGE: expression to log
    stmt.message = (Expression) visit(consoleCtx.expression());

    return stmt;
  }

  /**
   * Visit LOCK statement.
   * Grammar: LOCK (TYPE | BUCKET) identifier (COMMA identifier)*
   */
  @Override
  public LockStatement visitLockStmt(final SQLParser.LockStmtContext ctx) {
    final LockStatement stmt = new LockStatement();
    final SQLParser.LockStatementContext lockCtx = ctx.lockStatement();

    // MODE: TYPE or BUCKET
    if (lockCtx.TYPE() != null) {
      stmt.mode = "TYPE";
    } else if (lockCtx.BUCKET() != null) {
      stmt.mode = "BUCKET";
    }

    // IDENTIFIERS: List of types or buckets to lock
    stmt.identifiers = new ArrayList<>();
    for (final SQLParser.IdentifierContext idCtx : lockCtx.identifier()) {
      stmt.identifiers.add((Identifier) visit(idCtx));
    }

    return stmt;
  }

  // TRANSACTION STATEMENTS

  /**
   * Visit BEGIN statement.
   */
  @Override
  public BeginStatement visitBeginStmt(final SQLParser.BeginStmtContext ctx) {
    final BeginStatement stmt = new BeginStatement();
    final SQLParser.BeginStatementContext beginCtx = ctx.beginStatement();

    // ISOLATION clause
    if (beginCtx.identifier() != null) {
      stmt.isolation = (Identifier) visit(beginCtx.identifier());
    }

    return stmt;
  }

  /**
   * Visit COMMIT statement.
   */
  @Override
  public CommitStatement visitCommitStmt(final SQLParser.CommitStmtContext ctx) {
    final CommitStatement stmt = new CommitStatement();
    final SQLParser.CommitStatementContext commitCtx = ctx.commitStatement();

    // RETRY clause
    if (commitCtx.INTEGER_LITERAL() != null) {
      final PInteger retry = new PInteger();
      retry.value = parseIntegerClause(commitCtx.INTEGER_LITERAL().getText());
      stmt.retry = retry;

      // ELSE clause
      if (commitCtx.ELSE() != null) {
        // ELSE {statements}
        if (commitCtx.LBRACE() != null) {
          for (final SQLParser.ScriptStatementContext stmtCtx : commitCtx.scriptStatement()) {
            final Statement elseStmt = (Statement) visit(stmtCtx);
            stmt.addElse(elseStmt);
          }
        }

        // FAIL or CONTINUE
        if (commitCtx.FAIL() != null) {
          stmt.elseFail = true;
        } else if (commitCtx.CONTINUE() != null) {
          stmt.elseFail = false;
        }
      }
    }

    return stmt;
  }

  /**
   * Visit ROLLBACK statement.
   */
  @Override
  public RollbackStatement visitRollbackStmt(final SQLParser.RollbackStmtContext ctx) {
    final RollbackStatement stmt = new RollbackStatement();
    // ROLLBACK has no parameters - just need to reference the rollbackStatement context
    return stmt;
  }

  // DATABASE MANAGEMENT STATEMENTS

  /**
   * Visit CHECK DATABASE statement.
   * Grammar: CHECK DATABASE (TYPE ident (COMMA ident)*)? (BUCKET (ident|int) (COMMA (ident|int))*)?
   * (RECORD rid (COMMA rid)*)? (FIX)? (DELETE ORPHANS)? (DELETE INVALID RECORDS)? (RECLAIM UNREFERENCED FILES)?
   * (DEEP)? (COMPRESS)?
   */
  @Override
  public CheckDatabaseStatement visitCheckDatabaseStmt(final SQLParser.CheckDatabaseStmtContext ctx) {
    final CheckDatabaseStatement stmt = new CheckDatabaseStatement();
    final SQLParser.CheckDatabaseStatementContext checkCtx = ctx.checkDatabaseStatement();

    // TYPE and BUCKET clauses share the identifier() list: an identifier is a bucket name when it comes after the BUCKET
    // token, a type name otherwise. Splitting by position matters once both clauses are present: counting every identifier as
    // a type made "TYPE V BUCKET V_0" scope the check to the types {V, V_0} and to no bucket at all (#12845)
    final int bucketTokenIndex = checkCtx.BUCKET() != null ? checkCtx.BUCKET().getSymbol().getTokenIndex() : Integer.MAX_VALUE;
    for (final SQLParser.IdentifierContext identCtx : checkCtx.identifier()) {
      if (identCtx.getStart().getTokenIndex() < bucketTokenIndex)
        stmt.types.add((Identifier) visit(identCtx));
      else {
        final BucketIdentifier bucketId = new BucketIdentifier();
        bucketId.bucketName = (Identifier) visit(identCtx);
        stmt.buckets.add(bucketId);
      }
    }

    // A bucket id: INTEGER_LITERAL appears in the rule only in the BUCKET clause
    for (final TerminalNode intNode : checkCtx.INTEGER_LITERAL()) {
      final BucketIdentifier bucketId = new BucketIdentifier();
      final PInteger pInt = new PInteger();
      pInt.setValue(parseIntegerClause(intNode.getText()));
      bucketId.bucketId = pInt;
      stmt.buckets.add(bucketId);
    }

    // Parse RECORD clause - list of RIDs (#5680): scopes the check to those records only
    if (checkCtx.RECORD() != null) {
      for (final SQLParser.RidContext ridCtx : checkCtx.rid()) {
        stmt.records.add(visitRid(ridCtx));
      }
    }

    // Parse FIX flag
    if (checkCtx.FIX() != null) {
      stmt.fix = true;
    }

    // Parse DELETE ORPHANS flag (#6090): opt-in reclaim of edge records no vertex's edge list references.
    // ORPHANS alone identifies the clause - it is the only place the token appears in this statement.
    if (checkCtx.ORPHANS() != null) {
      stmt.deleteOrphans = true;
    }

    // Parse DELETE INVALID RECORDS flag (#7952): opt-in removal of records that do not satisfy their own type's
    // existence constraints. INVALID alone identifies the clause - it is the only place the token appears here.
    if (checkCtx.INVALID() != null) {
      stmt.deleteInvalidRecords = true;
    }

    // Parse RECLAIM UNREFERENCED FILES flag (#6189): opt-in reclaim of files no schema component was ever built
    // for. RECLAIM alone identifies the clause - it is the only place the token appears in this statement.
    if (checkCtx.RECLAIM() != null) {
      stmt.reclaimUnreferencedFiles = true;
    }

    // Parse DEEP flag (#6360): the tier that decodes the data rather than reconciling what describes it.
    if (checkCtx.DEEP() != null) {
      stmt.deep = true;
    }

    // Parse COMPRESS flag
    if (checkCtx.COMPRESS() != null) {
      stmt.compress = true;
    }

    return stmt;
  }

  /**
   * Visit RESTORE DOCUMENT statement.
   * Grammar: RESTORE DOCUMENT identifier RID rid (SET updateItem (COMMA updateItem)* | CONTENT (json|jsonArray|inputParameter))?
   */
  @Override
  public RestoreDocumentStatement visitRestoreDocumentStmt(final SQLParser.RestoreDocumentStmtContext ctx) {
    final RestoreDocumentStatement stmt = new RestoreDocumentStatement();
    final SQLParser.RestoreDocumentStatementContext bodyCtx = ctx.restoreDocumentStatement();

    stmt.targetType = (Identifier) visit(bodyCtx.identifier());
    stmt.targetRid = visitRid(bodyCtx.rid());
    stmt.insertBody = buildRestoreInsertBody(bodyCtx.SET(), bodyCtx.updateItem(), bodyCtx.json(), bodyCtx.jsonArray(),
        bodyCtx.inputParameter());

    return stmt;
  }

  /**
   * Visit RESTORE VERTEX statement.
   * Grammar: RESTORE VERTEX identifier RID rid (SET updateItem (COMMA updateItem)* | CONTENT (json|jsonArray|inputParameter))?
   */
  @Override
  public RestoreVertexStatement visitRestoreVertexStmt(final SQLParser.RestoreVertexStmtContext ctx) {
    final RestoreVertexStatement stmt = new RestoreVertexStatement();
    final SQLParser.RestoreVertexStatementContext bodyCtx = ctx.restoreVertexStatement();

    stmt.targetType = (Identifier) visit(bodyCtx.identifier());
    stmt.targetRid = visitRid(bodyCtx.rid());
    stmt.insertBody = buildRestoreInsertBody(bodyCtx.SET(), bodyCtx.updateItem(), bodyCtx.json(), bodyCtx.jsonArray(),
        bodyCtx.inputParameter());

    return stmt;
  }

  /**
   * Visit RESTORE EDGE statement.
   * Grammar: RESTORE EDGE identifier RID rid FROM rid TO rid (SET updateItem (COMMA updateItem)* | CONTENT (json|jsonArray|inputParameter))?
   */
  @Override
  public RestoreEdgeStatement visitRestoreEdgeStmt(final SQLParser.RestoreEdgeStmtContext ctx) {
    final RestoreEdgeStatement stmt = new RestoreEdgeStatement();
    final SQLParser.RestoreEdgeStatementContext bodyCtx = ctx.restoreEdgeStatement();

    stmt.targetType = (Identifier) visit(bodyCtx.identifier());
    // rid() order matches grammar order: target, FROM, TO.
    stmt.targetRid = visitRid(bodyCtx.rid(0));
    stmt.fromRid = visitRid(bodyCtx.rid(1));
    stmt.toRid = visitRid(bodyCtx.rid(2));
    stmt.insertBody = buildRestoreInsertBody(bodyCtx.SET(), bodyCtx.updateItem(), bodyCtx.json(), bodyCtx.jsonArray(),
        bodyCtx.inputParameter());

    return stmt;
  }

  /**
   * Shared SET/CONTENT parsing for the three RESTORE statements - identical trailing clause in each grammar rule,
   * mirroring how visitCreateVertexStmt builds an {@link InsertBody} from the same shape.
   */
  private InsertBody buildRestoreInsertBody(final org.antlr.v4.runtime.tree.TerminalNode setToken,
      final java.util.List<SQLParser.UpdateItemContext> updateItemCtxList, final SQLParser.JsonContext jsonCtx,
      final SQLParser.JsonArrayContext jsonArrayCtx, final SQLParser.InputParameterContext inputParameterCtx) {
    if (setToken == null && jsonCtx == null && jsonArrayCtx == null && inputParameterCtx == null)
      return null;

    final InsertBody body = new InsertBody();

    if (setToken != null && updateItemCtxList != null && !updateItemCtxList.isEmpty()) {
      body.setExpressions = new ArrayList<>();
      for (final SQLParser.UpdateItemContext updateItemCtx : updateItemCtxList) {
        final InsertSetExpression setExpr = new InsertSetExpression();
        setExpr.left = (Identifier) visit(updateItemCtx.propertyName());
        setExpr.right = (Expression) visit(updateItemCtx.expression());
        body.setExpressions.add(setExpr);
      }
    } else if (jsonCtx != null) {
      body.contentJson = (Json) visit(jsonCtx);
    } else if (jsonArrayCtx != null) {
      body.contentArray = (JsonArray) visit(jsonArrayCtx);
    } else if (inputParameterCtx != null) {
      body.contentInputParam = (InputParameter) visit(inputParameterCtx);
    }

    return body;
  }

  /**
   * Visit ALIGN DATABASE statement.
   * Grammar: ALIGN DATABASE
   */
  @Override
  public AlignDatabaseStatement visitAlignDatabaseStmt(final SQLParser.AlignDatabaseStmtContext ctx) {
    return new AlignDatabaseStatement();
  }

  /**
   * Visit IMPORT DATABASE statement.
   * Grammar: IMPORT DATABASE STRING_LITERAL
   */
  @Override
  public ImportDatabaseStatement visitImportDatabaseStmt(final SQLParser.ImportDatabaseStmtContext ctx) {
    final ImportDatabaseStatement stmt = new ImportDatabaseStatement();
    final SQLParser.ImportDatabaseStatementContext importCtx = ctx.importDatabaseStatement();

    // Parse URL (optional)
    if (importCtx.url() != null) {
      final Url url = (Url) visit(importCtx.url());
      stmt.url = url;
    }
    // If no URL, it's null - this is valid for CSV imports with vertices/edges settings

    // Parse WITH settings
    if (importCtx.settingList() != null) {
      final Set<String> seenKeys = new HashSet<>();
      for (final SQLParser.SettingContext settingCtx : importCtx.settingList().setting()) {
        final Identifier key = (Identifier) visit(settingCtx.identifier());
        final Expression value = (Expression) visit(settingCtx.expression());
        putSetting(stmt.settings, seenKeys, key, value, "IMPORT DATABASE");
      }
    }

    return stmt;
  }

  /**
   * Visit EXPORT DATABASE statement.
   * Grammar: EXPORT DATABASE STRING_LITERAL
   */
  @Override
  public ExportDatabaseStatement visitExportDatabaseStmt(final SQLParser.ExportDatabaseStmtContext ctx) {
    final ExportDatabaseStatement stmt = new ExportDatabaseStatement();
    final SQLParser.ExportDatabaseStatementContext exportCtx = ctx.exportDatabaseStatement();

    // Parse URL
    if (exportCtx.url() != null) {
      final Url url = (Url) visit(exportCtx.url());
      stmt.url = url;
    }

    // Parse WITH settings
    if (exportCtx.settingList() != null) {
      final Set<String> seenKeys = new HashSet<>();
      for (final SQLParser.SettingContext settingCtx : exportCtx.settingList().setting()) {
        final Identifier key = (Identifier) visit(settingCtx.identifier());
        final Expression value = (Expression) visit(settingCtx.expression());
        putSetting(stmt.settings, seenKeys, key, value, "EXPORT DATABASE");
      }
    }

    return stmt;
  }

  /**
   * Visit url rule
   * Grammar: FILE_URL | HTTP_URL | HTTPS_URL | CLASSPATH_URL | STRING_LITERAL
   */
  @Override
  public Url visitUrl(final SQLParser.UrlContext ctx) {
    String urlString = null;

    if (ctx.FILE_URL() != null) {
      urlString = ctx.FILE_URL().getText();
    } else if (ctx.HTTP_URL() != null) {
      urlString = ctx.HTTP_URL().getText();
    } else if (ctx.HTTPS_URL() != null) {
      urlString = ctx.HTTPS_URL().getText();
    } else if (ctx.CLASSPATH_URL() != null) {
      urlString = ctx.CLASSPATH_URL().getText();
    } else if (ctx.STRING_LITERAL() != null) {
      // NOT decoded, ONLY unquoted: urlString is handed straight to BackupDatabaseStatement/ExportDatabaseStatement/
      // ImportDatabaseStatement as a filesystem path. Decoding here (issue #7894) ran BaseExpression.decode(), which
      // resolves the lexer's escape sequences and drops the backslash before any other character, over a Windows
      // path, so 'C:temp new.zip' (backslash-t, backslash-n) targeted a filename containing a TAB and a LINE FEED
      // instead. quotedLiteral (below) already carries the verbatim literal for toString(), which is what issue
      // #7800 needed decoding for; the execution-side value must stay exactly what removeQuotes produces.
      urlString = removeQuotes(ctx.STRING_LITERAL().getText());
    }

    final Url url = new Url(urlString);
    if (ctx.STRING_LITERAL() != null)
      // KEPT WITH ITS ORIGINAL QUOTES SO toString() CAN RE-RENDER THE EXACT LITERAL WITHOUT RE-ESCAPING
      // ALREADY-ESCAPED TEXT (ISSUE #7800 REVIEW)
      url.quotedLiteral = ctx.STRING_LITERAL().getText();
    return url;
  }

  /**
   * Visit BACKUP DATABASE statement.
   * Grammar: BACKUP DATABASE url (WITH settingList)?
   */
  @Override
  public BackupDatabaseStatement visitBackupDatabaseStmt(final SQLParser.BackupDatabaseStmtContext ctx) {
    final BackupDatabaseStatement stmt = new BackupDatabaseStatement();
    final SQLParser.BackupDatabaseStatementContext backupCtx = ctx.backupDatabaseStatement();

    // Parse URL
    if (backupCtx.url() != null) {
      final Url url = (Url) visit(backupCtx.url());
      stmt.url = url;
    }

    // Parse WITH settings
    if (backupCtx.settingList() != null) {
      final Set<String> seenKeys = new HashSet<>();
      for (final SQLParser.SettingContext settingCtx : backupCtx.settingList().setting()) {
        final Identifier key = (Identifier) visit(settingCtx.identifier());
        final Expression value = (Expression) visit(settingCtx.expression());
        putSetting(stmt.settings, seenKeys, key, value, "BACKUP DATABASE");
      }
    }

    return stmt;
  }

  /**
   * Visit array single selector: [0] or [expression] or [:param] or [#rid]
   * <p>
   * Special handling: If expression is INTEGER_RANGE or ELLIPSIS_INTEGER_RANGE,
   * create ArrayRangeSelector instead (JavaCC compatibility).
   */
  @Override
  public Object visitArraySingleSelector(final SQLParser.ArraySingleSelectorContext ctx) {
    try {
      if (ctx.rid() != null) {
        // RID selector like [#10:5]
        final ArraySelector selector = new ArraySelector();
        selector.rid = (Rid) visit(ctx.rid());
        return selector;

      } else if (ctx.inputParameter() != null) {
        // Parameter selector like [?] or [:name] or [$1]
        final ArraySelector selector = new ArraySelector();
        selector.inputParam = (InputParameter) visit(ctx.inputParameter());
        return selector;

      } else if (ctx.expression() != null) {
        // Check if this is an INTEGER_RANGE or ELLIPSIS_INTEGER_RANGE
        // These should create ArrayRangeSelector, not ArraySelector
        final SQLParser.ExpressionContext exprCtx = ctx.expression();

        if (exprCtx instanceof final SQLParser.MathExprContext mathCtx) {
          final SQLParser.MathExpressionContext mathExprCtx = mathCtx.mathExpression();

          if (mathExprCtx instanceof final SQLParser.BaseContext baseCtx) {
            final SQLParser.BaseExpressionContext baseExprCtx = baseCtx.baseExpression();

            // Check for INTEGER_RANGE (0..3)
            if (baseExprCtx instanceof final SQLParser.IntegerRangeContext rangeCtx) {
              return createRangeSelectorFromToken(rangeCtx.INTEGER_RANGE().getText(), false);
            }

            // Check for ELLIPSIS_INTEGER_RANGE (0...3)
            if (baseExprCtx instanceof final SQLParser.EllipsisIntegerRangeContext rangeCtx) {
              return createRangeSelectorFromToken(rangeCtx.ELLIPSIS_INTEGER_RANGE().getText(), true);
            }
          }
        }

        // Regular expression selector like [i+1]
        final ArraySelector selector = new ArraySelector();
        selector.expression = (Expression) visit(ctx.expression());
        return selector;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array selector: " + e.getMessage(), e);
    }

    return new ArraySelector();
  }

  /**
   * Array multi selector visitor - handles [0,1,2] or [expr1,expr2]
   * Grammar: LBRACKET (expression | rid | inputParameter) (COMMA (expression | rid | inputParameter))+ RBRACKET
   */
  @Override
  public ArraySingleValuesSelector visitArrayMultiSelector(final SQLParser.ArrayMultiSelectorContext ctx) {
    try {
      final ArraySingleValuesSelector multiSelector = new ArraySingleValuesSelector();

      // Add all selectors (first one plus the ones after commas)
      // the generated accessor rescans all the children on every call: fetch the list once (#9053)
      final List<SQLParser.ExpressionContext> expressions = ctx.expression();
      for (int i = 0; i < expressions.size(); i++) {
        final ArraySelector selector = new ArraySelector();
        selector.expression = (Expression) visit(expressions.get(i));
        multiSelector.items.add(selector);
      }

      return multiSelector;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build multi-value array selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array condition selector visitor - handles [whereClause].
   * Grammar: LBRACKET whereClause RBRACKET
   */
  @Override
  public Modifier visitArrayConditionSelector(final SQLParser.ArrayConditionSelectorContext ctx) {
    try {
      final WhereClause whereClause = (WhereClause) visit(ctx.whereClause());

      // Convert whereClause to OrBlock for the condition field
      final OrBlock orBlock = new OrBlock();
      if (whereClause.baseExpression != null) {
        final AndBlock andBlock = new AndBlock();
        andBlock.subBlocks.add(whereClause.baseExpression);
        orBlock.subBlocks.add(andBlock);
      }

      // Create Modifier with the condition
      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;
      modifier.condition = orBlock;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array condition selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array filter selector visitor - handles [=expression], [<expression], etc.
   * Grammar: LBRACKET comparisonOperator expression RBRACKET
   */
  @Override
  public Modifier visitArrayFilterSelector(final SQLParser.ArrayFilterSelectorContext ctx) {
    try {
      // Create RightBinaryCondition for filtering
      final RightBinaryCondition rightBinaryCondition = new RightBinaryCondition();

      // Get and set the comparison operator
      rightBinaryCondition.operator = mapComparisonOperator(ctx.comparisonOperator());

      // Get and set the right expression
      rightBinaryCondition.right = (Expression) visit(ctx.expression());

      // Create Modifier with the filter condition
      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;

      modifier.rightBinaryCondition = rightBinaryCondition;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array filter selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array binary condition selector visitor - handles [expr LIKE expr], [expr IN expr], etc.
   * Grammar: LBRACKET expression comparisonOperator expression RBRACKET
   * <p>
   * Note: This is different from arrayFilterSelector which is [operator expr].
   * This handles the full binary condition [leftExpr operator rightExpr] for operators like LIKE.
   */
  @Override
  public Modifier visitArrayBinaryCondSelector(final SQLParser.ArrayBinaryCondSelectorContext ctx) {
    try {
      // Create a binary condition to filter elements
      final BinaryCondition condition = new BinaryCondition();

      // Set left side - use special placeholder for "current element"
      // In array filter context, the left side will be substituted with each element
      condition.left = (Expression) visit(ctx.expression(0));

      // Set operator
      condition.operator = mapComparisonOperator(ctx.comparisonOperator());

      // Set right side
      condition.right = (Expression) visit(ctx.expression(1));

      // Wrap in WhereClause, then OrBlock for the condition field
      final WhereClause whereClause = new WhereClause();
      try {
        whereClause.baseExpression = condition;
      } catch (final Exception e) {
        throw new CommandSQLParsingException("Failed to set baseExpression: " + e.getMessage(), e);
      }

      final OrBlock orBlock = new OrBlock();
      try {
        final AndBlock andBlock = new AndBlock();
        andBlock.subBlocks.add(condition);
        orBlock.subBlocks.add(andBlock);
      } catch (final Exception e) {
        throw new CommandSQLParsingException("Failed to build OrBlock: " + e.getMessage(), e);
      }

      // Create Modifier with the condition
      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;

      modifier.condition = orBlock;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array binary condition selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array LIKE selector visitor - handles [LIKE expression].
   * Grammar: LBRACKET LIKE expression RBRACKET
   */
  @Override
  public Modifier visitArrayLikeSelector(final SQLParser.ArrayLikeSelectorContext ctx) {
    try {
      final RightBinaryCondition rightBinaryCondition = new RightBinaryCondition();

      rightBinaryCondition.operator = new LikeOperator();

      rightBinaryCondition.right = (Expression) visit(ctx.expression());

      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;

      modifier.rightBinaryCondition = rightBinaryCondition;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array LIKE selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array ILIKE selector visitor - handles [ILIKE expression].
   * Grammar: LBRACKET ILIKE expression RBRACKET
   */
  @Override
  public Modifier visitArrayIlikeSelector(final SQLParser.ArrayIlikeSelectorContext ctx) {
    try {
      final RightBinaryCondition rightBinaryCondition = new RightBinaryCondition();

      rightBinaryCondition.operator = new ILikeOperator();

      rightBinaryCondition.right = (Expression) visit(ctx.expression());

      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;

      modifier.rightBinaryCondition = rightBinaryCondition;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array ILIKE selector: " + e.getMessage(), e);
    }
  }

  /**
   * Array IN selector visitor - handles [IN expression].
   * Grammar: LBRACKET IN expression RBRACKET
   */
  @Override
  public Modifier visitArrayInSelector(final SQLParser.ArrayInSelectorContext ctx) {
    try {
      final RightBinaryCondition rightBinaryCondition = new RightBinaryCondition();

      rightBinaryCondition.inOperator = new InOperator();

      rightBinaryCondition.right = (Expression) visit(ctx.expression());

      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;

      modifier.rightBinaryCondition = rightBinaryCondition;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array IN selector: " + e.getMessage(), e);
    }
  }

  @Override
  public Modifier visitArrayNotInSelector(final SQLParser.ArrayNotInSelectorContext ctx) {
    try {
      final RightBinaryCondition rightBinaryCondition = new RightBinaryCondition();
      rightBinaryCondition.inOperator = new InOperator();
      rightBinaryCondition.not = true;
      rightBinaryCondition.right = (Expression) visit(ctx.expression());

      final Modifier modifier = new Modifier();
      modifier.squareBrackets = true;
      modifier.rightBinaryCondition = rightBinaryCondition;

      return modifier;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array NOT IN selector: " + e.getMessage(), e);
    }
  }

  /**
   * Create ArrayRangeSelector from INTEGER_RANGE or ELLIPSIS_INTEGER_RANGE token.
   * Splits the token text on ".." or "..." to extract from and to integers.
   */
  private ArrayRangeSelector createRangeSelectorFromToken(final String tokenText, final boolean inclusive) {
    final ArrayRangeSelector selector = new ArrayRangeSelector();

    try {
      // Split on ".." or "..."
      final String[] parts = inclusive ? tokenText.split("\\.\\.\\.") : tokenText.split("\\.\\.");

      if (parts.length == 2) {
        final int from = parseRangeBound(parts[0].trim());
        final int to = parseRangeBound(parts[1].trim());

        // Set from and to fields
        selector.from = from;

        selector.to = to;

        // Set newRange flag
        selector.newRange = true;

        // Set included flag
        selector.included = inclusive;
      }
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to parse range token: " + e.getMessage(), e);
    }

    return selector;
  }

  /**
   * Sets the FROM and TO of a range selector from the expressions of its context. The context lists only the expressions that
   * are written, so an open range ({@code [ .. 2]}, {@code [1 ..]}) has one and its position, before or after the operator
   * token, says which side it is: reading the first one as the FROM made {@code [ .. 2]} start at 2 (issue #12849).
   */
  private void readRangeBounds(final ArrayRangeSelector selector, final List<SQLParser.ExpressionContext> expressions,
      final TerminalNode operator) {
    final int operatorIndex = operator.getSymbol().getTokenIndex();
    for (final SQLParser.ExpressionContext expressionCtx : expressions) {
      final boolean isFrom = expressionCtx.getStart().getTokenIndex() < operatorIndex;
      final Expression expression = (Expression) visit(expressionCtx);
      final Integer literal = tryExtractIntegerLiteral(expression);
      if (isFrom) {
        if (literal != null)
          // Simple integer literal - set from field directly
          selector.from = literal;
        else
          selector.fromSelector = createArrayNumberSelectorFromExpression(expression);
      } else if (literal != null)
        selector.to = literal;
      else
        selector.toSelector = createArrayNumberSelectorFromExpression(expression);
    }
  }

  /**
   * A bound of an integer range token ({@code [01..010]}, optionally negative): a leading {@code 0} followed by more digits is
   * octal like in every numeric literal, so the token and {@code [01 .. 010]}, which goes through the expression parser, agree
   * (issue #12082). Hexadecimal and the {@code L} suffix were never accepted in the token and still raise
   * {@link NumberFormatException}: neither the {@code x} nor the {@code L} is a digit of the radix chosen.
   */
  private static int parseRangeBound(final String text) {
    return Integer.parseInt(text, integerLiteralRadix(text.startsWith("-") ? text.substring(1) : text));
  }

  /**
   * Visit array range selector: [0..3] (exclusive)
   */
  @Override
  public ArrayRangeSelector visitArrayRangeSelector(final SQLParser.ArrayRangeSelectorContext ctx) {
    final ArrayRangeSelector selector = new ArrayRangeSelector();

    try {
      // Set newRange flag (true for .. syntax)
      selector.newRange = true;

      // Set included flag (false for .. = exclusive)
      selector.included = false;

      readRangeBounds(selector, ctx.expression(), ctx.RANGE());

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array range selector: " + e.getMessage(), e);
    }

    return selector;
  }

  /**
   * Visit array ellipsis selector: [0...3] (inclusive)
   */
  @Override
  public ArrayRangeSelector visitArrayEllipsisSelector(final SQLParser.ArrayEllipsisSelectorContext ctx) {
    final ArrayRangeSelector selector = new ArrayRangeSelector();

    try {
      // Set newRange flag (true for ... syntax)
      selector.newRange = true;

      // Set included flag (true for ... = inclusive)
      selector.included = true;

      readRangeBounds(selector, ctx.expression(), ctx.ELLIPSIS());

    } catch (final CommandSQLParsingException e) {
      throw e;
    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to build array ellipsis selector: " + e.getMessage(), e);
    }

    return selector;
  }

  /**
   * Try to extract an integer literal from an expression.
   * Returns the integer value if it's a simple integer literal, null otherwise.
   * Throws CommandSQLParsingException if the expression is a float literal (not valid for range selectors).
   */
  private Integer tryExtractIntegerLiteral(final Expression expr) {
    try {
      if (expr != null && expr.mathExpression instanceof final BaseExpression baseExpr) {
        if (baseExpr.number != null && !(baseExpr.number instanceof PInteger)) {
          throw new CommandSQLParsingException("Range selector endpoints must be integers, not floating point values");
        }
        if (baseExpr.number instanceof PInteger && baseExpr.number.getValue() != null) {
          return baseExpr.number.getValue().intValue();
        }
      }
    } catch (final CommandSQLParsingException e) {
      throw e;
    } catch (final Exception e) {
      // Not a simple integer literal
    }
    return null;
  }

  /**
   * Helper method to create ArrayNumberSelector from an already-visited expression.
   * Handles input parameters, simple integers, and complex expressions.
   */
  private ArrayNumberSelector createArrayNumberSelectorFromExpression(final Expression expr) {
    final ArrayNumberSelector selector = new ArrayNumberSelector();

    try {
      // Check if the expression is an input parameter
      if (expr != null && expr.mathExpression instanceof final BaseExpression baseExpr) {

        if (baseExpr.inputParam != null) {
          // Input parameter like ? or :name or $1
          selector.inputValue = baseExpr.inputParam;
          return selector;
        }
      }

      // Use expressionValue for dynamic evaluation
      selector.expressionValue = expr.mathExpression;

    } catch (final Exception e) {
      throw new CommandSQLParsingException("Failed to create ArrayNumberSelector: " + e.getMessage(), e);
    }

    return selector;
  }

  /**
   * Helper method to remove quotes from string literals.
   * Handles both single and double quotes.
   */
  private String removeQuotes(final String str) {
    if (str == null || str.length() < 2) {
      return str;
    }

    if ((str.startsWith("\"") && str.endsWith("\"")) || (str.startsWith("'") && str.endsWith("'"))) {
      return str.substring(1, str.length() - 1);
    }

    return str;
  }

  /**
   * Helper method to create a BooleanExpression from a boolean literal value.
   * This is used for WHILE clauses like "while: (true)" or "while: (false)".
   */
  /**
   * The condition of a MATCH {@code where:} or {@code while:}, whose value the grammar parses as an expression. A comparison or
   * any other condition in parentheses arrives as its condition, a {@code true}/{@code false} as a literal, and any other value
   * (a function call, a property, a parameter) is tested as {@code <value> = true}, as a SQL {@code WHERE fn()} is. Those last
   * ones used to be dropped without a word, so a {@code where: (fn())} filtered nothing and a {@code while: (fn())} turned the
   * item into a single hop (found while fixing issue #11501).
   */
  private WhereClause toMatchCondition(final Object valueObj, final String key) {
    if (valueObj instanceof WhereClause whereClause)
      return whereClause;

    final WhereClause whereClause = new WhereClause();
    if (valueObj instanceof BooleanExpression booleanExpression) {
      whereClause.baseExpression = booleanExpression;
      return whereClause;
    }

    if (!(valueObj instanceof Expression))
      throw new CommandSQLParsingException("Invalid MATCH " + key + ": condition '" + valueObj + "'");

    Expression expr = (Expression) valueObj;
    while (expr.mathExpression instanceof ParenthesisExpression parenExpr && parenExpr.expression != null)
      expr = parenExpr.expression;

    if (expr.whereCondition != null)
      return expr.whereCondition;

    Boolean literal = expr.booleanValue;
    if (literal == null && expr.mathExpression instanceof BaseExpression baseExpr && baseExpr.expression != null)
      literal = baseExpr.expression.booleanValue;
    if (literal != null) {
      whereClause.baseExpression = createBooleanLiteral(literal);
      return whereClause;
    }

    final Expression right = new Expression();
    right.booleanValue = Boolean.TRUE;
    final BinaryCondition condition = new BinaryCondition();
    condition.left = expr;
    condition.operator = new EqualsCompareOperator();
    condition.right = right;
    whereClause.baseExpression = condition;
    return whereClause;
  }

  /**
   * The boolean literal of a MATCH {@code where:} / {@code while:} filter: the shared {@link BooleanExpression#TRUE} and
   * {@link BooleanExpression#FALSE} nodes a {@code WHERE true} / {@code WHERE false} builds too. Their {@code copy()} answers the
   * node itself, so a copied statement is equal to its original and hashes the same (issue #12528: an anonymous node per literal
   * kept {@code Object} identity, and its copy was never equal to it).
   */
  private static BooleanExpression createBooleanLiteral(final Boolean boolValue) {
    return boolValue != null && boolValue ? BooleanExpression.TRUE : BooleanExpression.FALSE;
  }

  private static int parseCompactionThreshold(final String text) {
    final int value;
    try {
      value = Integer.parseInt(text);
    } catch (final NumberFormatException e) {
      throw new CommandSQLParsingException("Invalid COMPACTION THRESHOLD value: '" + text + "' (must be a valid integer)");
    }
    if (value < 0)
      throw new CommandSQLParsingException("COMPACTION THRESHOLD must be >= 0 (0 = disabled), got: " + value);
    if (value == 1)
      throw new CommandSQLParsingException(
          "COMPACTION THRESHOLD = 1 is not allowed (would trigger compaction after every delta). Use 0 to disable or >= 2 for a valid threshold");
    return value;
  }

}
