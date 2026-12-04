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
package com.arcadedb.function.sql.graph;

import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.SQLLibraryFunctionWrites;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.SQLFunction;
import com.arcadedb.function.sql.math.SQLFunctionMathAbstract;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Abstract class to find paths between nodes using heuristic .
 *
 * @author Saeed Tabrizi (saeed a_t  nowcando.com)
 */
public abstract class SQLFunctionHeuristicPathFinderAbstract extends SQLFunctionMathAbstract {
  public static final String PARAM_DIRECTION                = "direction";
  public static final String PARAM_EDGE_TYPE_NAMES          = "edgeTypeNames";
  public static final String PARAM_VERTEX_AXIS_NAMES        = "vertexAxisNames";
  public static final String PARAM_PARALLEL                 = "parallel";
  public static final String PARAM_MAX_DEPTH                = "maxDepth";
  public static final String PARAM_HEURISTIC_FORMULA        = "heuristicFormula";
  public static final String PARAM_CUSTOM_HEURISTIC_FORMULA = "customHeuristicFormula";
  public static final String PARAM_D_FACTOR                 = "dFactor";
  public static final String PARAM_TIE_BREAKER              = "tieBreaker";
  public static final String PARAM_EMPTY_IF_MAX_DEPTH       = "emptyIfMaxDepth";

  protected Boolean             paramParallel               = false;
  protected Boolean             paramTieBreaker             = true;
  protected Boolean             paramEmptyIfMaxDepth        = false;
  protected String[]            paramEdgeTypeNames          = new String[]{};
  protected String[]            paramVertexAxisNames        = new String[]{};
  protected Vertex              paramSourceVertex;
  protected Vertex              paramDestinationVertex;
  protected SQLHeuristicFormula paramHeuristicFormula       = SQLHeuristicFormula.MANHATTAN;
  protected Vertex.DIRECTION    paramDirection              = Vertex.DIRECTION.OUT;
  protected long                paramMaxDepth               = Long.MAX_VALUE;
  protected double              paramDFactor                = 1.0;
  protected String              paramCustomHeuristicFormula = "";

  /**
   * The function named by {@link #PARAM_CUSTOM_HEURISTIC_FORMULA}, resolved once when the options are bound rather than
   * once per visited node. Non-null exactly when {@link #paramHeuristicFormula} is {@link SQLHeuristicFormula#CUSTOM}.
   */
  protected SQLFunction         customHeuristicFunction;
  // The context the custom heuristic function is called with: the one of the statement, marked as one that only reads
  private   CommandContext      customHeuristicContext;

  protected       CommandContext context;
  protected final List<Vertex>   route = new LinkedList<>();

  public SQLFunctionHeuristicPathFinderAbstract(final String iName) {
    super(iName);
  }

  // Approx Great-circle distance.  Args in degrees, result in kilometers
  // obtains from https://github.com/enderceylan/CS-314--Data-Structures/blob/master/HW10-Graph.java
  public double gcdist(final double lata, final double longa, final double latb, final double longb) {
    final double midlat;
    final double psi;
    final double dist;
    midlat = 0.5 * (lata + latb);
    psi =
        0.0174532925 * Math.sqrt(Math.pow(lata - latb, 2) + Math.pow((longa - longb) * Math.cos(0.0174532925 * midlat), 2));
    dist = 6372.640112 * psi;
    return dist;
  }

  protected boolean isVariableEdgeWeight() {
    return false;
  }

  protected abstract double getDistance(final Vertex node, final Vertex parent, final Vertex target);

  protected abstract double getHeuristicCost(final Vertex node, final Vertex parent, final Vertex target,
                                             CommandContext context);

  /**
   * Resolves the SQL function named by the {@code customHeuristicFormula} option and remembers it, so an unknown name is a
   * failure of the query that supplied it rather than a silently ignored option (issue #6414).
   *
   * @param functionName the SQL function name, optionally library-qualified ({@code library.function})
   * @param ctx          the command context, used to reach the SQL query engine of the current database
   */
  protected void bindCustomHeuristicFunction(final String functionName, final CommandContext ctx) {
    final String trimmed = functionName == null ? "" : functionName.trim();
    if (trimmed.isEmpty())
      throw new CommandSQLParsingException(
          "Option '" + PARAM_CUSTOM_HEURISTIC_FORMULA + "' for function '" + getName() + "' must name a function");

    // The function is named by a text of the query, which the classification of the query does not read as a call: the estimate of
    // a search is a value, so a function that writes cannot be one
    if (!SQLLibraryFunctionWrites.of(ctx.getDatabase(), new String[] { trimmed }).isEmpty())
      throw new CommandSQLParsingException(
          "Option '" + PARAM_CUSTOM_HEURISTIC_FORMULA + "' for function '" + getName() + "' cannot name a function that writes");

    try {
      customHeuristicFunction = ((SQLQueryEngine) ctx.getDatabase().getQueryEngine("sql")).getFunction(trimmed);
    } catch (final CommandExecutionException e) {
      throw new CommandSQLParsingException(
          "Option '" + PARAM_CUSTOM_HEURISTIC_FORMULA + "' for function '" + getName() + "' names an unknown function '" + trimmed
              + "'", e);
    }
    // The check above reads the body of a function written in SQL. The body of a script tells nothing before it runs, and the
    // statement does not know this call either, the name being a text: the function is called as one a query calls, whatever
    // statement runs the search, so the database refuses what its body asks to write (issue #14679)
    final BasicCommandContext readOnly = new BasicCommandContext().setReadOnly(true);
    readOnly.setDatabase(ctx.getDatabase());
    readOnly.setParentWithoutOverridingChild(ctx);
    customHeuristicContext = readOnly;
    paramCustomHeuristicFormula = trimmed;
    paramHeuristicFormula = SQLHeuristicFormula.CUSTOM;
  }

  /**
   * Computes h(n) by invoking the user function bound by {@link #bindCustomHeuristicFunction}. The function receives
   * {@code (currentVertex, parentVertex, targetVertex, sourceVertex, depth, dFactor)} and must answer a number: unlike the
   * built-in formulas it owns h(n) entirely, so no axis is read and no tie-breaker is added on top of its answer.
   */
  protected double getCustomHeuristicCost(final Vertex node, final Vertex parent, final Vertex target, final long depth,
                                          final CommandContext ctx) {
    final Object result = customHeuristicFunction.execute(null, node, null,
        new Object[] { node, parent, target, paramSourceVertex, depth, paramDFactor }, customHeuristicContext);

    if (result instanceof Number number)
      return number.doubleValue();

    throw new CommandExecutionException(
        "Custom heuristic function '" + paramCustomHeuristicFormula + "' must return a number, returned: " + (result == null ?
            "null" :
            result + " (" + result.getClass().getSimpleName() + ")"));
  }

  protected LinkedList<RID> getPath() {
    final LinkedList<RID> result = new LinkedList<>();
    for (final Vertex v : route)
      result.add(v.getIdentity());
    return result;
  }

  protected Set<Vertex> getNeighbors(final Vertex node) {
    context.incrementVariable("getNeighbors");

    final Set<Vertex> neighbors = new HashSet<Vertex>();
    if (node != null) {
      for (final Vertex v : node.getVertices(paramDirection, paramEdgeTypeNames)) {
        final Vertex ov = v;
        if (ov != null)
          neighbors.add(ov);
      }
    }
    return neighbors;
  }

  // obtains from http://theory.stanford.edu/~amitp/GameProgramming/Heuristics.html
  protected double getSimpleHeuristicCost(final double x, final double g, final double dFactor) {
    final double dx = Math.abs(x - g);
    return dFactor * dx;
  }

  // obtains from http://theory.stanford.edu/~amitp/GameProgramming/Heuristics.html
  protected double getManhattanHeuristicCost(final double x, final double y, final double gx, final double gy,
                                             final double dFactor) {
    final double dx = Math.abs(x - gx);
    final double dy = Math.abs(y - gy);
    return dFactor * (dx + dy);
  }

  protected double getMaxAxisHeuristicCost(final double x, final double y, final double gx, final double gy,
                                           final double dFactor) {
    final double dx = Math.abs(x - gx);
    final double dy = Math.abs(y - gy);
    return dFactor * Math.max(dx, dy);
  }

  // obtains from http://theory.stanford.edu/~amitp/GameProgramming/Heuristics.html
  protected double getDiagonalHeuristicCost(final double x, final double y, final double gx, final double gy,
                                            final double dFactor) {
    final double dx = Math.abs(x - gx);
    final double dy = Math.abs(y - gy);
    final double h_diagonal = Math.min(dx, dy);
    final double h_straight = dx + dy;
    // Octile distance (admissible on 8-connected grids, not for arbitrary Euclidean-weighted graphs): straight step
    // costs D, diagonal step costs D2 = sqrt(2) * D. Fixing D2 at 2 * D (issue #8705)
    // cancelled the correction term and made this MANHATTAN.
    return dFactor * h_straight + (Math.sqrt(2) - 2) * dFactor * h_diagonal;
  }

  // obtains from http://theory.stanford.edu/~amitp/GameProgramming/Heuristics.html
  protected double getEuclideanHeuristicCost(final double x, final double y, final double gx, final double gy,
                                             final double dFactor) {
    final double dx = Math.abs(x - gx);
    final double dy = Math.abs(y - gy);

    return dFactor * Math.sqrt(Math.pow(dx, 2) + Math.pow(dy, 2));
  }

  protected double getEuclideanNoSQRHeuristicCost(final double x, final double y, final double gx, final double gy,
                                                  final double dFactor) {
    final double dx = Math.abs(x - gx);
    final double dy = Math.abs(y - gy);
    return dFactor * (Math.pow(dx, 2) + Math.pow(dy, 2));
  }

  // obtains from http://theory.stanford.edu/~amitp/GameProgramming/Heuristics.html
  protected double getTieBreakingHeuristicCost(final double x, final double y, final double sx, final double sy,
                                               final double gx, final double gy,
                                               double heuristic) {
    final double dx1 = x - gx;
    final double dy1 = y - gy;
    final double dx2 = sx - gx;
    final double dy2 = sy - gy;
    final double cross = Math.abs(dx1 * dy2 - dx2 * dy1);
    heuristic += cross * 0.0001;
    return heuristic;
  }

  protected double getTieBreakingRandomHeuristicCost(final double x, final double y, final double sx, final double sy
      , final double gx, final double gy, double heuristic) {
    final double dx1 = x - gx;
    final double dy1 = y - gy;
    final double dx2 = sx - gx;
    final double dy2 = sy - gy;
    final double cross = Math.abs(dx1 * dy2 - dx2 * dy1) + ThreadLocalRandom.current().nextFloat();
    heuristic += cross * heuristic;
    return heuristic;
  }

  protected double getManhattanHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                             final Map<String, Double> clist,
                                             final Map<String, Double> plist, final Map<String, Double> glist,
                                             final long depth, final double dFactor) {
    final double heuristic;
    double res = 0.0;
    for (final String str : axisNames) {
      res += Math.abs((clist.get(str) != null ? clist.get(str) : 0.0) - (glist.get(str) != null ? glist.get(str) :
          0.0));
    }
    heuristic = dFactor * res;
    return heuristic;
  }

  protected double getMaxAxisHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                           final Map<String, Double> clist,
                                           final Map<String, Double> plist, final Map<String, Double> glist,
                                           final long depth, final double dFactor) {
    final double heuristic;
    double res = 0.0;
    for (final String str : axisNames) {
      res = Math.max(Math.abs((clist.get(str) != null ? clist.get(str) : 0.0) - (glist.get(str) != null ?
          glist.get(str) : 0.0)), res);
    }
    heuristic = dFactor * res;
    return heuristic;
  }

  protected double getDiagonalHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                            final Map<String, Double> clist,
                                            final Map<String, Double> plist, final Map<String, Double> glist,
                                            final long depth, final double dFactor) {

    // N-dimensional octile distance: a move changing k axes at once costs sqrt(k) * D. With the deltas sorted in
    // descending order e1 >= ... >= en (e(n+1) = 0) the cheapest route costs sum((ek - e(k+1)) * sqrt(k)). For two
    // axes it equals the two-axis overload, and an axis with delta zero contributes nothing (issue #8705).
    final int n = axisNames.length;
    final double[] deltas = new double[n];
    for (int i = 0; i < n; i++) {
      final Double c = clist.get(axisNames[i]);
      final Double g = glist.get(axisNames[i]);
      deltas[i] = Math.abs((c != null ? c : 0.0) - (g != null ? g : 0.0));
    }
    Arrays.sort(deltas);
    double res = 0.0;
    for (int k = 1; k <= n; k++) {
      final double ek = deltas[n - k];
      final double next = k < n ? deltas[n - k - 1] : 0.0;
      res += (ek - next) * Math.sqrt(k);
    }
    return dFactor * res;
  }

  protected double getEuclideanHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                             final Map<String, Double> clist,
                                             final Map<String, Double> plist, final Map<String, Double> glist,
                                             final long depth, final double dFactor) {
    final double heuristic;
    double res = 0.0;
    for (final String str : axisNames) {
      res += Math.pow(Math.abs((clist.get(str) != null ? clist.get(str) : 0.0) - (glist.get(str) != null ?
          glist.get(str) : 0.0)), 2);
    }
    // dFactor scales every other heuristic, including the two-axis EUCLIDEAN next to it; this was the one of the
    // five N-axis formulas that dropped it. Invisible until #6385, because h(n) was the same number everywhere.
    heuristic = dFactor * Math.sqrt(res);
    return heuristic;
  }

  protected double getEuclideanNoSQRHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                                  final Map<String, Double> clist,
                                                  final Map<String, Double> plist, final Map<String, Double> glist,
                                                  final long depth, final double dFactor) {
    final double heuristic;
    double res = 0.0;
    for (final String str : axisNames) {
      res += Math.pow(Math.abs((clist.get(str) != null ? clist.get(str) : 0.0) - (glist.get(str) != null ?
          glist.get(str) : 0.0)), 2);
    }
    heuristic = dFactor * res;
    return heuristic;
  }

  protected double getTieBreakingHeuristicCost(final String[] axisNames, final Map<String, Double> slist,
                                               final Map<String, Double> clist,
                                               final Map<String, Double> plist, final Map<String, Double> glist,
                                               final long depth, double heuristic) {
    double res = 0.0;
    for (final String str : axisNames) {
      res += Math.abs((clist.get(str) != null ? clist.get(str) : 0.0) - (glist.get(str) != null ? glist.get(str) :
          0.0));
    }
    final double cross = res;
    heuristic += cross * 0.0001;
    return heuristic;
  }

  protected String[] stringArray(final Object fromObject) {
    if (fromObject == null)
      return new String[] {};
    if (fromObject instanceof String s)
      return toStrings(s.replace("},{", " ,").split(","));
    if (fromObject instanceof Collection<?> c)
      return toStrings(c.toArray());
    if (fromObject instanceof Object[] a)
      return toStrings(a);
    throw new CommandSQLParsingException(
        "Expected a string or a list of strings, found " + fromObject.getClass().getSimpleName());
  }

  /** Trims every value and drops null and blank ones, so an empty name never reaches an edge-type or property lookup. */
  private static String[] toStrings(final Object[] values) {
    int count = 0;
    final String[] result = new String[values.length];
    for (final Object value : values) {
      if (value == null)
        continue;
      final String trimmed = value.toString().trim();
      if (!trimmed.isEmpty())
        result[count++] = trimmed;
    }
    return count == result.length ? result : Arrays.copyOf(result, count);
  }

  /**
   * A coordinate of a vertex for the heuristic, read from the record: a missing or non-numeric one counts as 0. Options are not read
   * through here but through {@code FunctionOptions}, which refuses a value of the wrong kind (#10788).
   */
  protected Double doubleOrDefault(final Object fromObject, final double defaultValue) {
    if (fromObject == null)
      return defaultValue;
    if (fromObject instanceof Number number)
      return number.doubleValue();
    if (fromObject instanceof String) {
      try {
        return Double.parseDouble(fromObject.toString());
      } catch (final NumberFormatException ignore) {
      }
    }
    return defaultValue;
  }

}
