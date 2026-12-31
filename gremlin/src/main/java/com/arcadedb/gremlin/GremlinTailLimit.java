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
package com.arcadedb.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import org.apache.tinkerpop.gremlin.language.grammar.GenericLiteralVisitor;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinAntlrToJava;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinBaseVisitor;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParser;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinParserException;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinQueryParser;
import org.apache.tinkerpop.gremlin.process.traversal.Bytecode;
import org.apache.tinkerpop.gremlin.process.traversal.Scope;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.step.GValue;

import java.util.Map;

/**
 * Holds the count of a {@code tail(n)} to {@code arcadedb.queryMaxHeapElementsAllowedPerOp}. TinkerPop makes the room for the n
 * traversers when the step is built, before any strategy sees the traversal, so the count is read from the request itself: the parse
 * tree of a gremlin-lang script, the instructions of a bytecode one.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class GremlinTailLimit {

  private GremlinTailLimit() {
  }

  /**
   * Refuses a gremlin-lang script with a {@code tail(n)} of more elements than an operation of a query may hold. A script the grammar
   * cannot read is left to whoever runs it.
   *
   * @param database   the database whose configuration sets the limit, null to read the global one
   * @param parameters the variables of the script, or null
   */
  public static void check(final Database database, final String script, final Map<?, ?> parameters) {
    if (script == null || !script.contains(GraphTraversal.Symbols.tail))
      return;
    final LargestTail largest = new LargestTail(parameters);
    try {
      GremlinQueryParser.parse(script, largest);
    } catch (final GremlinParserException e) {
      return;
    }
    check(database, largest.count);
  }

  /** Refuses {@code count} elements for a {@code tail()}. */
  private static void check(final Database database, final long count) {
    if (count > 0)
      OperationHeapLimit.of(database, "tail()").check(count);
  }

  /** The largest count of the {@code tail(n)} instructions of {@code bytecode} itself, or 0: nested bytecodes are not looked into. */
  public static long largestTail(final Bytecode bytecode) {
    long largest = 0L;
    for (final Bytecode.Instruction instruction : bytecode.getStepInstructions())
      if (GraphTraversal.Symbols.tail.equals(instruction.getOperator())) {
        final Object[] arguments = instruction.getArguments();
        if (arguments.length > 0 && valueOf(arguments[0]) != Scope.local && valueOf(arguments[arguments.length - 1]) instanceof Number count)
          largest = Math.max(largest, count.longValue());
      }
    return largest;
  }

  private static Object valueOf(final Object argument) {
    if (argument instanceof Bytecode.Binding<?> binding)
      return valueOf(binding.value());
    return argument instanceof GValue<?> parameter ? parameter.get() : argument;
  }

  /** Reads the counts of the {@code tail(n)} steps of a script, and builds nothing. */
  private static final class LargestTail extends GremlinBaseVisitor<Object> {
    private final Map<?, ?>             parameters;
    private final GenericLiteralVisitor literals = new GenericLiteralVisitor(new GremlinAntlrToJava());
    private       long                  count;

    private LargestTail(final Map<?, ?> parameters) {
      this.parameters = parameters;
    }

    @Override
    public Object visitTraversalMethod_tail_long(final GremlinParser.TraversalMethod_tail_longContext ctx) {
      add(ctx.integerArgument());
      return null;
    }

    @Override
    public Object visitTraversalMethod_tail_Scope_long(final GremlinParser.TraversalMethod_tail_Scope_longContext ctx) {
      // THE LOCAL FORM MAKES NO ROOM AHEAD OF THE COLLECTION IT READS
      if (!ctx.traversalScope().getText().endsWith(Scope.local.name()))
        add(ctx.integerArgument());
      return null;
    }

    private void add(final GremlinParser.IntegerArgumentContext argument) {
      final Object value;
      if (argument.integerLiteral() != null)
        value = literals.parseIntegral(argument.integerLiteral());
      else
        value = parameters == null ? null : valueOf(parameters.get(argument.variable().getText()));
      if (value instanceof Number number)
        count = Math.max(count, number.longValue());
    }
  }
}
