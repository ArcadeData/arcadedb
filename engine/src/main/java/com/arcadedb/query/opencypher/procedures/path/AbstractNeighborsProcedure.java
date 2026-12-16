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
package com.arcadedb.query.opencypher.procedures.path;

import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * The {@code apoc.neighbors.*} family (issue #14012): the nodes within, at and by distance of a start node along the relationships of a filter
 * ({@code 'KNOWS>|<FOLLOWS'}). A node is reported at the first hop that reaches it, and the start node is never reported (the walk is node-global,
 * as in APOC); an empty filter follows nothing, and a negative or zero distance reports nothing.
 * <ul>
 * <li>{@code tohop(node, types, distance)}: every node within {@code distance} hops, one row each;</li>
 * <li>{@code athop(node, types, distance)}: the nodes first reached at exactly {@code distance} hops;</li>
 * <li>{@code byhop(node, types, distance)}: one row per hop, {@code nodes} being the nodes first reached at it;</li>
 * <li>the {@code .count} forms answer the number instead: {@code value} (a list of numbers for {@code byhop.count}).</li>
 * </ul>
 */
abstract class AbstractNeighborsProcedure extends AbstractPathProcedure {
  enum Kind {TO_HOP, AT_HOP, BY_HOP}

  /** byhop answers one row per hop, so a distance past this is refused: a result that left hops out would not be the one asked for. */
  private static final long MAX_DISTANCE = 100_000;

  private final String  name;
  private final Kind    kind;
  private final boolean count;

  AbstractNeighborsProcedure(final String name, final Kind kind, final boolean count) {
    this.name = name;
    this.kind = kind;
    this.count = count;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return switch (kind) {
      case TO_HOP -> "The nodes within a number of hops of the start node along the relationships of a filter";
      case AT_HOP -> "The nodes first reached at exactly a number of hops of the start node along the relationships of a filter";
      case BY_HOP -> "The nodes first reached at each hop, up to a number of hops, one row per hop";
    } + (count ? ", as counts" : "");
  }

  @Override
  public List<String> getYieldFields() {
    return List.of(count ? "value" : kind == Kind.BY_HOP ? "nodes" : "node");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    final Vertex start = extractVertex(args[0], "node");
    if (!(args[2] instanceof Number number) || number.doubleValue() != Math.rint(number.doubleValue()))
      throw new IllegalArgumentException(name + "(): distance must be a whole number, got " + args[2]);
    final long distance = number.longValue();
    if (kind == Kind.BY_HOP && distance > MAX_DISTANCE)
      throw new IllegalArgumentException(name + "(): distance " + distance + " is above the limit of " + MAX_DISTANCE + " hops (one result row per hop)");
    final Object filter = args[1];
    final boolean followsNothing = filter instanceof String text && text.isBlank() || filter instanceof java.util.Collection<?> list && list.isEmpty();

    final List<List<Vertex>> perHop = new ArrayList<>();
    if (distance > 0) {
      // a walk ends when a level reaches nothing, so a large distance costs nothing for tohop and athop; only byhop answers a row per hop
      final long levels = Math.min(distance, Integer.MAX_VALUE);
      if (followsNothing) {
        // an empty filter follows no relationship: every hop reaches nothing (byhop still answers one empty row per hop)
        if (kind == Kind.BY_HOP)
          for (long level = 1; level <= levels; level++)
            perHop.add(List.of());
      } else {
        final Filters filters = extractPositionalFilters(filter, null, start.getDatabase(), 1);
        switch (kind) {
        case TO_HOP -> perHop.add(walk(start, filters, 1, (int) levels, context));
        case AT_HOP -> perHop.add(walk(start, filters, (int) levels, (int) levels, context));
        case BY_HOP -> {
          // one walk for every hop: it is node-global, so the nodes it reports after a level are the ones first reached there, and once the
          // frontier runs dry every later hop is an empty row
          final List<Vertex> reached = new ArrayList<>();
          final int[] levelEnds = new int[(int) levels];
          final int[] completed = { 0 };
          collectReachableComponent(start, filters, 1, (int) levels, Integer.MAX_VALUE, reached, null,
              size -> levelEnds[completed[0]++] = size, context);
          int from = 0;
          for (int level = 0; level < levels; level++) {
            if (level < completed[0]) {
              perHop.add(new ArrayList<>(reached.subList(from, levelEnds[level])));
              from = levelEnds[level];
            } else
              perHop.add(List.of());
          }
        }
        }
      }
    }

    final List<Result> rows = new ArrayList<>();
    switch (kind) {
    case BY_HOP -> {
      if (count) {
        final List<Object> counts = new ArrayList<>();
        for (final List<Vertex> hop : perHop)
          counts.add((long) hop.size());
        rows.add(row("value", counts));
      } else
        for (final List<Vertex> hop : perHop)
          rows.add(row("nodes", new ArrayList<Object>(hop)));
    }
    default -> {
      final List<Vertex> nodes = new ArrayList<>();
      for (final List<Vertex> hop : perHop)
        nodes.addAll(hop);
      if (count)
        rows.add(row("value", (long) nodes.size()));
      else
        for (final Vertex node : nodes)
          rows.add(row("node", node));
    }
    }
    return rows.stream();
  }

  private List<Vertex> walk(final Vertex start, final Filters filters, final int minLevel, final int maxLevel, final CommandContext context) {
    final List<Vertex> reached = new ArrayList<>();
    collectReachableComponent(start, filters, minLevel, maxLevel, Integer.MAX_VALUE, reached, null, context);
    return reached;
  }

  private static ResultInternal row(final String column, final Object value) {
    final ResultInternal row = new ResultInternal();
    row.setProperty(column, value);
    return row;
  }
}
