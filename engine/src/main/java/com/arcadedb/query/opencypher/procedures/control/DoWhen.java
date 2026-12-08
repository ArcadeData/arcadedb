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
package com.arcadedb.query.opencypher.procedures.control;

import com.arcadedb.database.Database;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Procedure: do.when(condition, ifQuery, elseQuery, params = {})
 * <p>
 * Runs {@code ifQuery} when {@code condition} is true, {@code elseQuery} otherwise, both given as
 * Cypher query strings, with {@code params} bound into the sub-query as named parameters. Each row
 * the sub-query produces is yielded as a map under {@code value}. The sub-query is dispatched to
 * {@link Database#query} or {@link Database#command} depending on whether it is read-only, so both
 * read and write sub-queries work without the caller having to say which.
 * </p>
 * <p>
 * {@code condition} must be a literal {@code Boolean} - unlike real APOC, which coerces other
 * truthy/falsy values. Cypher boolean expressions (comparisons, {@code AND}/{@code OR}, {@code IS
 * NULL}, ...) already evaluate to {@code Boolean}, so this only rejects a caller passing something
 * else entirely (a string, a number, a list), which is intentional: a coerced non-boolean would
 * silently pick a branch rather than surfacing the caller's mistake.
 * </p>
 * <p>
 * {@code ifQuery} is type-checked unconditionally, even on a call where {@code condition} is false and
 * {@code ifQuery} never runs - a malformed call fails the same way regardless of which branch is taken,
 * rather than only failing once someone happens to trigger the true branch. {@code elseQuery} differs
 * only in that {@code null} is accepted, meaning "no else branch": the call yields zero rows rather than
 * running anything.
 * </p>
 * <p>
 * {@code params} is optional and defaults to an empty map, matching APOC's declared
 * {@code apoc.do.when(condition :: BOOLEAN, ifQuery :: STRING, elseQuery :: STRING, params = {} :: MAP)} (issue
 * #8102). It is the only one of the four APOC gives a default: {@code elseQuery} carries none there, so the
 * two-argument call stays an error here too rather than becoming an ArcadeDB-only spelling of the procedure.
 * </p>
 * <p>
 * {@code ifQuery}/{@code elseQuery} run as Cypher against this database with whatever privileges the
 * caller already has - same as real APOC's {@code apoc.do.when}/{@code apoc.cypher.doIt}, and no more
 * of a new risk than any other place in the engine that runs a caller-supplied command string. As with
 * those, never build either argument by concatenating untrusted input.
 * </p>
 * <p>
 * Example:
 * <pre>
 * CALL apoc.do.when(size($list) > 0, 'RETURN $list[0] AS first', 'RETURN null AS first', {list: $list})
 * YIELD value
 * RETURN value.first
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class DoWhen implements CypherProcedure {
  public static final String NAME = "do.when";

  @Override
  public String getName() {
    return NAME;
  }

  /**
   * Three, not four: APOC declares the trailing {@code params} with a default, so a call that omits it is a call
   * this procedure has to accept (issue #8102). It stops at three because APOC's {@code elseQuery} has no default -
   * lowering it further would make ArcadeDB accept a call APOC rejects.
   */
  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Runs ifQuery when condition is true, elseQuery otherwise, binding params into the sub-query.";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public boolean isWriteProcedure() {
    return true;
  }

  /**
   * Classifies one specific {@code CALL apoc.do.when(...)} site from the branch queries it was written with.
   * {@link #isWriteProcedure()} has to answer "writes" for every call - at registration time the branch strings
   * do not exist yet - but at a call site that spells them out as literals the answer is knowable, and the call
   * is a write only if a branch it could actually run is one.
   * <p>
   * Both branches are weighed, never only the one the condition selects: {@code condition} is an arbitrary
   * expression evaluated per row, so which branch runs is not a parse-time fact even where it happens to be
   * written here as a literal.
   * <p>
   * A call that cannot get as far as running a branch cannot write, so it is not classified as a write: a wrong
   * argument count, or a branch argument that is a literal of the wrong type, is rejected by {@link #execute}'s
   * own checks before anything runs. Answering "writes" for those would replace their actionable error
   * (<em>"ifQuery must be a string"</em>) with {@code QueryNotIdempotentException} for every caller using
   * {@link Database#query}, which is a worse answer to the same mistake and tells the caller nothing.
   * <p>
   * What stays conservative is genuine ignorance: a branch supplied as {@code $param} (or a literal
   * {@code null}, which is indistinguishable here), and a branch string this method cannot parse. The latter is
   * conservative rather than "cannot run" on purpose - {@code OpenCypherQueryEngine} strips an
   * {@code EXPLAIN}/{@code PROFILE} prefix before parsing and {@code PROFILE} does execute, so a
   * string that fails a bare parse here is not proof that nothing runs. A wrong "read-only" would route the
   * statement to the raw database instance on HA and let {@link Database#query} run it, which is exactly the bug
   * this classification exists to prevent (issue #6094).
   */
  @Override
  @SuppressWarnings("unchecked")
  public boolean isWriteProcedure(final Object[] literalArguments) {
    // Rejected by validateArgs() at execution before a branch can run; let that error surface.
    if (literalArguments.length < getMinArgs() || literalArguments.length > getMaxArgs())
      return false;
    // The array is one entry per argument WRITTEN at the call site, so it is as short as three once params became
    // optional (issue #8102). Both branch slots are still inside it: the guard above has established a length of at
    // least getMinArgs(), and elseQuery at index 2 is the last argument getMinArgs() covers. A further lowering of
    // that bound would have to bound these two reads with it.
    // The names the params map binds as variables of the branches (see withParamMapping): known when it is written out as a map, none when it
    // is not given, and unknown (null) when it is an expression
    final Map<String, Object> params = literalArguments.length > 3 && literalArguments[3] instanceof Map<?, ?> map
        ? (Map<String, Object>) map : null;
    final boolean paramsUnknown = literalArguments.length > 3 && params == null;
    return branchMayWrite(literalArguments[1], params, paramsUnknown) || branchMayWrite(literalArguments[2], params, paramsUnknown);
  }

  /**
   * Whether a branch argument could run something that writes. Only two answers are "yes": a query string that
   * parses into a statement that is not a plain read (a write, or an administration statement), and an argument the parser could
   * not resolve to a literal at all.
   * A blank branch runs nothing ({@link #execute} returns an empty stream for it) and a non-string literal is
   * rejected by {@code extractString} before any branch runs.
   * <p>
   * The parse here is deliberately recursive and it terminates. A branch string may itself contain
   * {@code CALL apoc.do.when(...)}, so this reaches {@code SimpleCypherStatement}'s constructor, its
   * {@code anyWriteProcedureCall}, and back into this method. Each step strictly consumes one level of the
   * literal nesting written into the query text, which is finite and in practice shallow - every level has to
   * escape the quoting of the level around it, so the text grows exponentially in the depth. The parser used is
   * a fresh instance and holds no state shared with the parse in progress around it.
   */
  private static boolean branchMayWrite(final Object branchQuery, final Map<String, Object> params, final boolean paramsUnknown) {
    if (branchQuery == null)
      // Dynamic, or a literal null - the two are indistinguishable here, so assume the worst.
      return true;
    if (!(branchQuery instanceof String query))
      return false;
    if (query.isBlank())
      return false;
    // The branch as it runs: with the variables of params bound when the map is written out. When it is not (an expression), the branch is
    // read as written, and one that does not parse then stays "may write", as it did
    final CypherStatement statement = parseBranch(paramsUnknown ? query : withParamMapping(query, params));
    // Unparseable as written. Not proof that nothing runs (see the EXPLAIN/PROFILE note above), so assume it writes.
    if (statement == null || !statement.isReadOnly())
      return true;
    // Read-only is not the same as a read: SHOW TRANSACTIONS and TERMINATE TRANSACTIONS write no data and are administration
    for (final OperationType type : statement.getOperationTypes())
      if (type != OperationType.READ)
        return true;
    return false;
  }

  /**
   * The kinds of operation a call of this procedure can run, as the statements of its two branches run them: the types of the
   * statement a literal branch parses into - user management is {@link OperationType#ADMIN}, a schema statement or procedure
   * {@link OperationType#SCHEMA}, a data statement the data writes it makes - so that an operation-type gate asks for what the
   * branch needs and not for what the {@code CALL} spells. A branch that is not written out as a literal, or that does not parse as
   * written, can be any statement: it is every kind of operation. A branch that is not given ({@code null}, blank) runs nothing.
   * <p>
   * A branch string may itself contain {@code CALL apoc.do.when(...)}: the statement it parses into declares its own types through
   * this method, so the types of the innermost branch reach the outermost call.
   */
  @Override
  public void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    // Rejected by validateArgs() at execution before a branch can run, so nothing of it runs
    if (arguments.size() < getMinArgs() || arguments.size() > getMaxArgs())
      return;
    collectBranchOperations(arguments.get(1), operations);
    collectBranchOperations(arguments.get(2), operations);
  }

  private static void collectBranchOperations(final Expression branch, final Set<OperationType> operations) {
    if (!(branch instanceof LiteralExpression literal)) {
      // A parameter, a variable or a text computed at run time: it can be any statement
      addEveryOperation(operations);
      return;
    }
    // A branch that is not a text (null: no branch, anything else is refused by extractString) or is blank runs nothing
    if (!(literal.getValue() instanceof String query) || query.isBlank())
      return;
    final CypherStatement statement = parseBranch(query);
    if (statement == null) {
      addEveryOperation(operations);
      return;
    }
    boolean declared = false;
    for (final OperationType type : statement.getOperationTypes())
      if (type != OperationType.READ) {
        operations.add(type);
        declared = true;
      }
    // A branch that does not read declares at least one kind of write, as the body of a subquery does
    if (!declared && !statement.isReadOnly()) {
      operations.add(OperationType.CREATE);
      operations.add(OperationType.UPDATE);
      operations.add(OperationType.DELETE);
    }
  }

  private static void addEveryOperation(final Set<OperationType> operations) {
    operations.add(OperationType.CREATE);
    operations.add(OperationType.UPDATE);
    operations.add(OperationType.DELETE);
    operations.add(OperationType.SCHEMA);
    operations.add(OperationType.ADMIN);
  }

  /** The statement a branch text parses into, or {@code null} when it does not parse as written. */
  private static CypherStatement parseBranch(final String query) {
    try {
      return new Cypher25AntlrParser().parse(query);
    } catch (final Exception e) {
      return null;
    }
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    final boolean condition = extractBoolean(args[0]);
    final String ifQuery = extractString(args[1], "ifQuery");
    final String elseQuery = args[2] == null ? "" : extractString(args[2], "elseQuery");
    final Map<String, Object> params = optionalMapArg(args, 3, "params");

    final String query = condition ? ifQuery : elseQuery;
    if (query == null || query.isBlank())
      return Stream.empty();

    final Database database = context.getDatabase();
    final QueryEngine queryEngine = database.getQueryEngine("opencypher");
    final String statement = withParamMapping(query, params);
    final boolean idempotent = queryEngine.analyze(statement).isIdempotent();

    final ResultSet resultSet = idempotent ?
        database.query("opencypher", statement, params) :
        database.command("opencypher", statement, params);
    // Drained under the per-operation element cap and the query heap budget, as a subquery is (issue #10160), and closed whatever
    // happens. Unlike an expression's list, these rows outlive the call: CallStep holds the stream of every input row of a batch
    // before it reads them, so the charge stays until the stream is closed, which CallStep does once its rows are read, when
    // reading them fails, or when the step itself is closed. A failure while draining has given the charge back already
    final OperationHeapLimit limit = OperationHeapLimit.of(context, getName() + "()");
    final List<Result> rows = limit.materialize(resultSet, row -> {
      final ResultInternal wrapped = new ResultInternal();
      // The row's columns, as APOC answers them ({n: node} for `RETURN n`): toMap() answers the entity behind a row that
      // returns one, flattening it into its properties (issue #9964)
      wrapped.setProperty("value", row.toPropertyMap(false));
      return wrapped;
    });
    return rows.stream().onClose(limit::release);
  }

  /**
   * The branch with every key of {@code params} also bound as a variable of that name, as APOC does ({@code Cypher.withParamMapping}):
   * {@code {n: n}} makes {@code SET n.old = true} work next to {@code SET $n.old = true}. The binding is a leading
   * {@code WITH $k AS k, ...}; a branch that begins with {@code EXPLAIN} or {@code PROFILE} keeps those first words first, which a
   * {@code WITH} in front of them would turn into a syntax error.
   */
  static String withParamMapping(final String query, final Map<String, Object> params) {
    if (params == null || params.isEmpty())
      return query;
    final String mapped = mapParams(query, params);
    // A standalone command (SHOW TRANSACTIONS) is no query and cannot begin with WITH: it keeps its parameters as $k references
    if (parseBranch(mapped) == null && parseBranch(query) != null)
      return query;
    return mapped;
  }

  private static String mapParams(final String query, final Map<String, Object> params) {
    // The words EXPLAIN and PROFILE come first, after any comment the branch starts with
    final int start = skipWhitespaceAndComments(query);
    final int firstWordEnd = firstWordEnd(query, start);
    final String firstWord = query.substring(start, firstWordEnd);
    if (firstWord.equalsIgnoreCase("EXPLAIN") || firstWord.equalsIgnoreCase("PROFILE"))
      return query.substring(0, firstWordEnd) + " " + mapParams(query.substring(firstWordEnd), params);

    final StringBuilder binding = new StringBuilder("WITH ");
    boolean first = true;
    for (final String key : params.keySet()) {
      if (!first)
        binding.append(", ");
      first = false;
      final String quoted = "`" + key.replace("`", "``") + "`";
      binding.append('$').append(quoted).append(" AS ").append(quoted);
    }
    return binding.append(' ').append(query).toString();
  }

  /** The index of the first character of {@code text} that is neither white space nor part of a leading comment. */
  private static int skipWhitespaceAndComments(final String text) {
    int i = 0;
    while (i < text.length()) {
      if (Character.isWhitespace(text.charAt(i)))
        i++;
      else if (text.startsWith("//", i)) {
        final int end = text.indexOf('\n', i);
        i = end < 0 ? text.length() : end + 1;
      } else if (text.startsWith("/*", i)) {
        final int end = text.indexOf("*/", i + 2);
        i = end < 0 ? text.length() : end + 2;
      } else
        break;
    }
    return i;
  }

  private static int firstWordEnd(final String text, final int start) {
    int i = start;
    while (i < text.length() && Character.isLetter(text.charAt(i)))
      i++;
    return i;
  }

  private boolean extractBoolean(final Object arg) {
    if (arg instanceof Boolean b)
      return b;
    throw new IllegalArgumentException(getName() + "(): condition must be a boolean, got " +
        (arg == null ? "null" : arg.getClass().getSimpleName()));
  }

  private String extractString(final Object arg, final String paramName) {
    if (!(arg instanceof String s))
      throw new IllegalArgumentException(getName() + "(): " + paramName + " must be a string, got " +
          (arg == null ? "null" : arg.getClass().getSimpleName()));
    return s;
  }
}
