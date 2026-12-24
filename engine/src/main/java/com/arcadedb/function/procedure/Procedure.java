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
package com.arcadedb.function.procedure;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.FunctionArity;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Base interface for procedures that can return multiple rows and modify the database.
 * <p>
 * Procedures differ from functions in that they:
 * <ul>
 *   <li>Can return multiple rows (via Stream)</li>
 *   <li>Support the YIELD clause for selecting output fields</li>
 *   <li>Can modify the database (create nodes, relationships, etc.)</li>
 *   <li>Can access the input row context for per-row execution</li>
 * </ul>
 * </p>
 * <p>
 * All procedures are registered in the {@link ProcedureRegistry} and can be used from
 * query engines that support procedure calls (e.g., Cypher CALL statements).
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 * @see ProcedureRegistry
 */
public interface Procedure {
  /**
   * Returns the fully qualified procedure name (e.g., "merge.relationship").
   *
   * @return the procedure name including namespace
   */
  String getName();

  /**
   * Returns the minimum number of arguments required.
   *
   * @return minimum argument count
   */
  int getMinArgs();

  /**
   * Returns the maximum number of arguments allowed.
   *
   * @return maximum argument count
   */
  int getMaxArgs();

  /**
   * Returns a description of the procedure for documentation.
   *
   * @return procedure description
   */
  String getDescription();

  /**
   * Returns the names of fields that can be yielded from this procedure.
   * <p>
   * Example: For merge.relationship, this would return ["rel"].
   * For algo.dijkstra, this would return ["path", "weight"].
   * </p>
   * <p>
   * An empty list (or {@code null}) declares a void procedure, as in Neo4j: Cypher's {@code CALL} step runs it once per input
   * row, drains and closes its stream, discarding whatever rows it holds, and passes the input row on unchanged when another
   * clause follows (issue #13537). A procedure whose rows matter must therefore declare the fields they carry.
   * </p>
   *
   * @return list of yield field names
   */
  List<String> getYieldFields();

  /**
   * Executes the procedure with the given arguments.
   * <p>
   * The procedure returns a Stream of Results, where each Result contains
   * the yield fields. For single-result procedures (like merge.relationship),
   * the stream will contain one element. For multi-result procedures
   * (like algo.allSimplePaths), it may contain many elements.
   * </p>
   *
   * <p>
   * A procedure for which {@link #isWriteProcedure()} returns {@code true} must perform its mutation and
   * fully materialize the returned {@link Stream} before returning it, rather than generating results lazily
   * as the stream is consumed. The caller (Cypher's {@code CALL} step) auto-commits a write procedure called
   * with no transaction already open by committing immediately after building the stream, before any
   * downstream consumer has pulled from it - a write procedure that mutated lazily during stream consumption
   * would then attempt its write after that auto-opened transaction had already closed. Every current write
   * procedure already satisfies this (e.g. by building a {@code List} and returning {@code list.stream()}, or
   * {@code Stream.of(result)} after the mutation completes).
   * </p>
   *
   * <p>
   * A read procedure whose stream knows its exact size ({@link java.util.Spliterator#SIZED}, as
   * {@code IntStream.range(0, n).mapToObj(...)} or {@code list.stream()} do) may never be traversed: when the query
   * only counts the rows ({@code CALL ... YIELD ... RETURN count(*)}), the {@code CALL} step takes the size and
   * drops the stream (issue #9453). So a SIZED stream must hold exactly the rows the procedure means to yield, and
   * must not rely on traversal for validation or side effects. Keep the size where the row count is cheap to know -
   * build the stream from a precomputed array of ids rather than a {@code filter()}, which loses it.
   * </p>
   *
   * <p>
   * The caller closes the stream: Cypher's {@code CALL} step closes it when its rows run out or fail, and when the
   * query's result set is closed with rows still unread (a {@code LIMIT}, a client that stops early; issue #10150). A
   * procedure that holds something while its rows are read - heap charged to the query, a cursor, a lock - gives it
   * back in {@link Stream#onClose(Runnable)}, which then runs whatever way the query ends.
   * </p>
   *
   * @param args     the procedure arguments (already evaluated)
   * @param inputRow the current input row (may be null for standalone CALL)
   * @param context  the command execution context
   * @return stream of results, each containing the yield fields
   */
  Stream<Result> execute(Object[] args, Result inputRow, CommandContext context);

  /**
   * Executes the procedure telling it which of its {@link #getYieldFields()} the caller is actually going to read.
   * <p>
   * A procedure whose fields cost different amounts to produce can skip the ones nobody asked for: {@code
   * path.subgraphAll} declares {@code nodes} and {@code relationships}, and building {@code relationships} means
   * materialising one edge record per edge in the component - work that is pure waste under a plain
   * {@code YIELD nodes} (issue #7976). The set is advisory: a procedure is free to ignore it and produce
   * everything, and a result still carries whatever fields the procedure put in it, because the {@code YIELD}
   * projection happens downstream in {@code CallStep} either way.
   * <p>
   * {@code requestedYieldFields} is a subset of {@link #getYieldFields()}: a {@code CALL}
   * with no {@code YIELD}, or with {@code YIELD *}, asks for every declared field. It is empty only for a procedure
   * that declares no yield fields at all, which is the one case where there is nothing to ask for - so a procedure
   * decides what to build by asking whether its own field is IN the set, never by reading emptiness as "everything".
   * The {@code CALL} path never passes {@code null}; an implementation that is also reachable from a direct caller
   * may still want to treat {@code null} as "everything", the way the three-argument overload does.
   *
   * @param args                 the procedure arguments (already evaluated)
   * @param inputRow             the current input row (may be null for standalone CALL)
   * @param context              the command execution context
   * @param requestedYieldFields the declared yield fields the caller will read
   *
   * @return stream of results, each containing the yield fields
   */
  default Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context,
      final Set<String> requestedYieldFields) {
    return execute(args, inputRow, context);
  }

  /**
   * Rejects a call whose argument count falls outside {@link #getMinArgs()}..{@link #getMaxArgs()}.
   * <p>
   * The counterpart of {@code Function.checkArity}, over the same {@link FunctionArity#check} body: a wrong argument
   * count is the same mistake whether the name resolved to a function or to a procedure, so it reads the same way
   * and carries the same status, differing only in the noun. It used to raise an {@link IllegalArgumentException}
   * with wording of its own, which {@code CallStep.executeProcedure} then wrapped - surfacing over HTTP as 500 where
   * the function path already gave 400 (issue #5627).
   * <p>
   * A wrong argument count is the caller's mistake, so this is a {@link CommandSemanticException} (HTTP 400) rather
   * than an internal failure. {@code CallStep} rethrows {@code CommandParsingException}, which this extends,
   * untouched.
   *
   * @param args the arguments the call carried, {@code null} counting as none
   *
   * @throws CommandSemanticException if the argument count is outside the declared bounds
   */
  default void checkArity(final Object[] args) {
    FunctionArity.check("Procedure", getName(), getMinArgs(), getMaxArgs(), args);
  }

  /**
   * Validates the arguments before execution. Kept as the name the {@code CALL} path calls
   * ({@code CallStep.executeProcedure}) and the name each implementation calls at the top of its {@code execute()};
   * the check itself is {@link #checkArity}.
   * <p>
   * The per-implementation calls are deliberately kept rather than folded into the {@code CALL} path alone: they are
   * not a second hand-written count check that can drift from the declared bounds - they run this very method - and
   * {@link #execute} is public, so a direct caller would otherwise index past the end of the array instead of being
   * told what it got wrong.
   *
   * @param args the arguments to validate
   *
   * @throws CommandSemanticException if the argument count is outside the declared bounds
   */
  default void validateArgs(final Object[] args) {
    checkArity(args);
  }

  /**
   * Returns the argument at {@code index}, or {@code defaultValue} when the caller passed {@code null} there or stopped
   * short of it.
   * <p>
   * The reading half of the contract {@link #checkArity} checks: once the count is within bounds, a shorter array means
   * the caller left out trailing arguments that are declared with a default - as APOC declares {@code config = {}} - so
   * the slot carries that default rather than an index past the end of the array (issues #7427, #8102). An explicit
   * {@code null} resolves to the same default as an absent argument: one rule for every procedure, where each procedure
   * family used to keep a private helper of its own and they disagreed on it (issue #8124), and the rule under which a
   * {@code null} in a defaulted slot can neither reach an unboxing nor a {@code toString()} as a
   * {@code NullPointerException}.
   *
   * @param args         the arguments, already checked by {@link #validateArgs}
   * @param index        the position of the argument
   * @param defaultValue the value of an absent or {@code null} argument
   */
  default Object argOrDefault(final Object[] args, final int index, final Object defaultValue) {
    final Object value = index < args.length ? args[index] : null;
    return value != null ? value : defaultValue;
  }

  /**
   * Returns the numeric argument at {@code index}, {@code defaultValue} when it is absent or {@code null} (see
   * {@link #argOrDefault}), and refuses any other value naming the parameter, where a cast used to surface as a bare
   * {@code ClassCastException} and a lenient read silently answered with the default.
   *
   * @param paramName the parameter name the error message reports
   *
   * @throws IllegalArgumentException when the argument is neither a number nor {@code null}
   */
  default Number optionalNumberArg(final Object[] args, final int index, final String paramName, final Number defaultValue) {
    final Object value = argOrDefault(args, index, defaultValue);
    if (value == null || value instanceof Number)
      // null only when the declared default is null: the caller decides what an absent number means
      return (Number) value;
    throw new IllegalArgumentException(
        getName() + "(): " + paramName + " must be a number, got " + value.getClass().getSimpleName());
  }

  /**
   * Returns the numeric argument at {@code index}, which has no default, and refuses a {@code null} or any other value naming the
   * parameter: an unchecked cast surfaced a non-number as a bare {@code ClassCastException} and a {@code null} as a
   * {@code NullPointerException} at the first unboxing, both answered as server errors (issue #12847).
   *
   * @param paramName the parameter name the error message reports
   *
   * @throws IllegalArgumentException when the argument is {@code null}, absent or not a number
   */
  default Number requiredNumberArg(final Object[] args, final int index, final String paramName) {
    final Number value = optionalNumberArg(args, index, paramName, null);
    if (value == null)
      throw new IllegalArgumentException(getName() + "(): " + paramName + " cannot be null");
    return value;
  }

  /**
   * Returns the map argument at {@code index}, the empty map when it is absent or {@code null} (see
   * {@link #argOrDefault}), and refuses any other value naming the parameter.
   *
   * @param paramName the parameter name the error message reports
   *
   * @throws IllegalArgumentException when the argument is neither a map nor {@code null}
   */
  @SuppressWarnings("unchecked")
  default Map<String, Object> optionalMapArg(final Object[] args, final int index, final String paramName) {
    final Object value = argOrDefault(args, index, null);
    if (value == null)
      return Collections.emptyMap();
    if (value instanceof Map<?, ?> map)
      return (Map<String, Object>) map;
    throw new IllegalArgumentException(
        getName() + "(): " + paramName + " must be a map, got " + value.getClass().getSimpleName());
  }

  /**
   * Whether the procedure commits transactions of its own while it runs, as {@code apoc.periodic.iterate} does a batch at a time (issue #14009). A statement that
   * calls one runs once, in the implicit transaction of the call, as a {@code CALL { ... } IN TRANSACTIONS} statement does: a retry of the whole statement after a
   * conflict would apply the committed batches twice, and the procedure needs the implicit transaction to commit what the statement wrote before it.
   */
  default boolean commitsInBatches() {
    return false;
  }

  /**
   * Returns whether this procedure modifies the database.
   * <p>
   * Write procedures (like merge.relationship) should return true.
   * Read-only procedures (like algo.dijkstra) should return false.
   * </p>
   *
   * @return true if the procedure can modify the database
   */
  default boolean isWriteProcedure() {
    return false;
  }

  /**
   * Refines {@link #isWriteProcedure()} for one particular call site, given whatever that site's arguments the
   * parser could resolve to constants.
   * <p>
   * {@link #isWriteProcedure()} answers for the procedure as a whole, at registration time, which for most
   * procedures is the whole truth. It is not for a procedure that runs a caller-supplied query string
   * ({@code apoc.do.when}): such a procedure has to answer {@code true} unconditionally, because at registration
   * time it has no idea what its caller will pass. At a call site whose arguments are literals it does know, and
   * this overload is where it says so - which matters because {@code isReadOnly()} on the enclosing statement
   * decides HA routing, the {@code Database.query()} idempotency gate and the follower's forward-to-leader
   * decision (issue #6094).
   * <p>
   * <b>A refinement may only narrow.</b> The caller checks {@link #isWriteProcedure()} first and only consults
   * this overload when that answered {@code true}, so returning {@code true} here from a read-only procedure has
   * no effect.
   * <p>
   * <b>{@code false} is a claim that needs proof.</b> An implementation may answer {@code false} only where it
   * can show this call will not write - either because nothing it could run writes, or because the call cannot
   * execute at all (its own argument checks reject it before any work starts, which is worth narrowing for:
   * otherwise a caller on {@code Database.query()} gets {@code QueryNotIdempotentException} in place of the
   * actionable error). Everywhere the arguments leave it genuinely unsure - a {@code null} entry, a value it
   * cannot interpret - it must keep the conservative {@code true}; guessing "read-only" is what silently
   * bypasses replication.
   *
   * @param literalArguments one entry per argument written at the call site, holding the argument's constant
   *                         value when the parser resolved it to a literal and {@code null} otherwise (a
   *                         parameter, a variable, any computed expression - and also a literal {@code null}, the
   *                         two being indistinguishable here on purpose, since both must be treated
   *                         conservatively). Never {@code null} itself; empty for a call with no arguments.
   *
   * @return true if this particular call can modify the database
   */
  default boolean isWriteProcedure(final Object[] literalArguments) {
    return isWriteProcedure();
  }
}
