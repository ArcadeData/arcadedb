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
package com.arcadedb.function;

import com.arcadedb.function.coll.CollContainsSorted;
import com.arcadedb.function.coll.CollContainsAllSorted;
import com.arcadedb.function.coll.CollDifferent;
import com.arcadedb.function.coll.CollShuffle;
import com.arcadedb.function.coll.CollRandomItem;
import com.arcadedb.function.coll.CollRandomItems;
import com.arcadedb.function.text.TextClean;
import com.arcadedb.function.text.TextCompareCleaned;
import com.arcadedb.function.text.TextRepeat;
import com.arcadedb.function.text.TextSwapCase;
import com.arcadedb.function.text.TextToUpperCase;
import com.arcadedb.function.text.TextHexCharAt;
import com.arcadedb.function.text.TextIndexesOf;
import com.arcadedb.function.text.TextRegexGroups;
import com.arcadedb.function.text.TextRegexGroupsByName;
import com.arcadedb.log.LogManager;
import com.arcadedb.function.agg.*;
import com.arcadedb.function.bitwise.BitwiseOp;
import com.arcadedb.function.coll.*;
import com.arcadedb.function.convert.*;
import com.arcadedb.function.create.CreateUuid;
import com.arcadedb.function.create.CreateUuidBase64;
import com.arcadedb.function.create.CreateUuidBase64ToHex;
import com.arcadedb.function.create.CreateUuidHexToBase64;
import com.arcadedb.function.create.CreateVNode;
import com.arcadedb.function.create.CreateVRelationship;
import com.arcadedb.function.data.DataUrl;
import com.arcadedb.function.date.*;
import com.arcadedb.function.diff.DiffNodes;
import com.arcadedb.function.label.LabelExists;
import com.arcadedb.function.map.*;
import com.arcadedb.function.math.*;
import com.arcadedb.function.node.*;
import com.arcadedb.function.number.*;
import com.arcadedb.function.scoring.ScoringExistence;
import com.arcadedb.function.scoring.ScoringPareto;
import com.arcadedb.function.path.PathCombine;
import com.arcadedb.function.path.PathCreate;
import com.arcadedb.function.path.PathElements;
import com.arcadedb.function.path.PathSlice;
import com.arcadedb.function.rel.RelEndNode;
import com.arcadedb.function.rel.RelId;
import com.arcadedb.function.rel.RelStartNode;
import com.arcadedb.function.rel.RelType;
import com.arcadedb.function.cypher.CypherRunFirstColumnMany;
import com.arcadedb.function.cypher.CypherRunFirstColumnSingle;
import com.arcadedb.function.text.*;
import com.arcadedb.function.util.*;

import java.util.Collection;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

/**
 * Registry for namespaced stateless functions.
 * <p>
 * Functions are registered by their fully qualified name (e.g., "text.indexOf", "map.merge").
 * The registry provides thread-safe access to function lookup and registration.
 * </p>
 * <p>
 * For Neo4j/APOC compatibility, functions can also be accessed using the "apoc." prefix.
 * For example, "apoc.text.indexOf" will automatically resolve to "text.indexOf". A function registered under its own
 * "apoc." name answers that name instead: "apoc.date.format" follows APOC while "date.format" keeps ArcadeDB's semantics
 * (issue #12106).
 * </p>
 * <p>
 * Example usage:
 * <pre>
 * CypherFunctionRegistry.register(new TextIndexOf());
 * StatelessFunction fn = CypherFunctionRegistry.get("text.indexOf");
 * // APOC compatibility - same function
 * StatelessFunction fn2 = CypherFunctionRegistry.get("apoc.text.indexOf");
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public final class CypherFunctionRegistry {
  private static final String APOC_PREFIX = "apoc.";
  private static final Map<String, StatelessFunction> FUNCTIONS = new ConcurrentHashMap<>();
  // What the registry held once the built-ins were registered, to tell a built-in from a function registered over it
  private static final Map<String, StatelessFunction> BUILT_INS;
  // Every function an application registered, also after it is unregistered, for as long as something (a cached plan) still calls it
  private static final Set<StatelessFunction> USER_FUNCTIONS = Collections.synchronizedSet(
      Collections.newSetFromMap(new WeakHashMap<>()));

  // Static initialization block to register built-in functions
  static {
    registerBuiltInFunctions();
    BUILT_INS = Map.copyOf(FUNCTIONS);
  }

  private CypherFunctionRegistry() {
    // Utility class - prevent instantiation
  }

  /**
   * Registers a function in the registry.
   * <p>
   * Also registers the function in the unified {@link FunctionRegistry} for cross-engine access.
   * </p>
   *
   * @param function the function to register
   * @throws IllegalArgumentException if a function with the same name is already registered
   */
  public static void register(final StatelessFunction function) {
    final String name = function.getName().toLowerCase(Locale.ROOT);
    final StatelessFunction existing = FUNCTIONS.putIfAbsent(name, function);
    if (existing != null) {
      LogManager.instance().log(CypherFunctionRegistry.class, Level.WARNING,
          "Function already registered, ignoring: " + name);
    } else {
      rememberUserFunction(name, function);
      // Also register in the unified FunctionRegistry for cross-engine access
      FunctionRegistry.register(function);
    }
  }

  /**
   * Registers a function, replacing any existing function with the same name.
   * <p>
   * Also registers the function in the unified {@link FunctionRegistry} for cross-engine access.
   * </p>
   *
   * @param function the function to register
   */
  public static void registerOrReplace(final StatelessFunction function) {
    final String name = function.getName().toLowerCase(Locale.ROOT);
    rememberUserFunction(name, function);
    FUNCTIONS.put(name, function);
    // Also register in the unified FunctionRegistry for cross-engine access
    FunctionRegistry.registerOrReplace(function);
  }

  /**
   * Retrieves a function by its fully qualified name.
   * <p>
   * For APOC compatibility, the "apoc." prefix is automatically stripped.
   * For example, "apoc.text.indexOf" resolves to "text.indexOf".
   * </p>
   *
   * @param name the function name (case-insensitive)
   * @return the function, or null if not found
   */
  public static StatelessFunction get(final String name) {
    return FUNCTIONS.get(normalizeApocName(name));
  }

  /**
   * Checks if a function is registered.
   * <p>
   * For APOC compatibility, the "apoc." prefix is automatically stripped.
   * </p>
   *
   * @param name the function name (case-insensitive)
   * @return true if the function is registered
   */
  public static boolean hasFunction(final String name) {
    return FUNCTIONS.containsKey(normalizeApocName(name));
  }

  /**
   * Whether the function answering for {@code name} is the one ArcadeDB registered at startup, or no function is
   * registered under it at all. False once {@link #register} or {@link #registerOrReplace} bound an implementation of
   * its own to the name, which a caller reasoning about a built-in's behavior must not take for the built-in.
   *
   * @param name the function name (case-insensitive, the "apoc." prefix is stripped)
   */
  public static boolean isBuiltInOrUnregistered(final String name) {
    final String normalized = normalizeApocName(name);
    final StatelessFunction current = FUNCTIONS.get(normalized);
    return current == null || current == BUILT_INS.get(normalized);
  }

  /**
   * Whether {@code function} is one an application registered, now or before it was unregistered: a call of a cached plan goes on with
   * the function it resolved first, whatever its name answers for now.
   *
   * @param function the function a call resolved, null when it has resolved none yet
   */
  public static boolean isUserFunction(final StatelessFunction function) {
    return function != null && USER_FUNCTIONS.contains(function);
  }

  private static void rememberUserFunction(final String name, final StatelessFunction function) {
    // Null while the built-ins themselves are registered
    if (BUILT_INS != null && BUILT_INS.get(name) != function)
      USER_FUNCTIONS.add(function);
  }

  /**
   * Normalizes a function name by stripping the "apoc." prefix if present.
   * This provides compatibility with Neo4j APOC procedure calls.
   *
   * @param name the function name
   * @return the normalized name (lowercase, without apoc. prefix)
   */
  private static String normalizeApocName(final String name) {
    final String lowerName = name.toLowerCase(Locale.ROOT);
    // a function registered under its apoc. name is that name's, so the prefix is stripped only when none is (issue #12106)
    if (lowerName.startsWith(APOC_PREFIX) && !FUNCTIONS.containsKey(lowerName))
      return lowerName.substring(APOC_PREFIX.length());
    return lowerName;
  }

  /**
   * Returns all registered function names.
   *
   * @return unmodifiable set of function names
   */
  public static Set<String> getFunctionNames() {
    return Collections.unmodifiableSet(FUNCTIONS.keySet());
  }

  /**
   * Returns all registered functions.
   *
   * @return unmodifiable collection of functions
   */
  public static Collection<StatelessFunction> getAllFunctions() {
    return Collections.unmodifiableCollection(FUNCTIONS.values());
  }

  /**
   * Returns the number of registered functions.
   *
   * @return function count
   */
  public static int size() {
    return FUNCTIONS.size();
  }

  /**
   * Unregisters a function by name.
   * <p>
   * For APOC compatibility, the "apoc." prefix is automatically stripped.
   * </p>
   *
   * @param name the function name to unregister
   * @return the unregistered function, or null if not found
   */
  public static StatelessFunction unregister(final String name) {
    return FUNCTIONS.remove(normalizeApocName(name));
  }

  /**
   * Clears all registered functions (for testing purposes).
   */
  public static void clear() {
    FUNCTIONS.clear();
  }

  /**
   * Resets the registry to its initial state with built-in functions.
   */
  public static void reset() {
    FUNCTIONS.clear();
    // Re-register the very instances captured at startup, so isBuiltInOrUnregistered() still tells a built-in apart
    BUILT_INS.values().forEach(CypherFunctionRegistry::register);
  }

  /**
   * Registers all built-in functions.
   * Called during static initialization and reset.
   */
  private static void registerBuiltInFunctions() {
    // Collection functions
    registerCollFunctions();
    // Text functions
    registerTextFunctions();
    // Map functions
    registerMapFunctions();
    // Math functions
    registerMathFunctions();
    // Convert functions
    registerConvertFunctions();
    // Number functions
    registerNumberFunctions();
    // Date functions
    registerDateFunctions();
    // Util functions
    registerUtilFunctions();
    // Agg functions
    registerAggFunctions();
    // Node functions
    registerNodeFunctions();
    // Relationship functions
    registerRelFunctions();
    // Path functions
    registerPathFunctions();
    // Create functions
    registerCreateFunctions();
  }

  private static void registerCollFunctions() {
    register(new CollAvg());
    register(new CollDistinct());
    register(new CollFlatten());
    register(new CollIndexOf());
    // issue #13814: apoc.coll.indexOf answers -1 for a null list or value, as APOC does; coll.indexOf keeps its null (issue #3445)
    register(new ApocCollIndexOf());
    register(new CollInsert());
    register(new ApocCollInsert());
    register(new CollMax());
    register(new CollMin());
    register(new CollPairsMin());
    register(new CollRemove());
    register(new ApocCollRemove());
    register(new CollSort());
    register(new CollSum());
    register(new ApocCollSum());
    register(new CollToSet());
    register(new CollUnion());
    register(new CollUnionAll());
    register(new CypherRunFirstColumnSingle());
    register(new CypherRunFirstColumnMany());
    register(new CollContains());
    register(new CollContainsAll());
    register(new CollContainsDuplicates());
    register(new CollDuplicates());
    register(new CollDuplicatesWithCount());
    register(new CollOccurrences());
    register(new CollDisjunction());
    register(new CollFill());
    register(new CollFrequencies());
    register(new CollFrequenciesAsMap());
    register(new CollInsertAll());
    register(new CollIntersection());
    register(new CollIsEqualCollection());
    register(new CollPairWithOffset());
    register(new CollPairs());
    register(new CollPartition());
    register(new CollRemoveAll());
    register(new CollSet());
    register(new CollSubtract());
    register(new CollZip());
    register(new CollStdev());
    register(new CollSumLongs());
    register(new CollRunningTotal());
    register(new CollContainsSorted());
    register(new CollContainsAllSorted());
    register(new CollDifferent());
    register(new CollShuffle());
    register(new CollRandomItem());
    register(new CollRandomItems());
  }

  private static void registerTextFunctions() {
    register(new TextIndexOf());
    register(new TextJoin());
    register(new TextSplit());
    register(new TextReplace());
    register(new TextRegexReplace());
    register(new TextCapitalize());
    register(new TextCapitalizeAll());
    register(new TextDecapitalize());
    register(new TextDecapitalizeAll());
    register(new TextCamelCase());
    register(new TextSnakeCase());
    register(new TextUpperCamelCase());
    register(new TextLpad());
    register(new TextRpad());
    register(new TextFormat());
    register(new TextSlug());
    register(new TextRandom());
    register(new TextHexValue());
    register(new TextByteCount());
    register(new TextCharAt());
    register(new TextCode());
    register(new TextLevenshteinDistance());
    register(new TextLevenshteinSimilarity());
    register(new TextSorensenDiceSimilarity());
    register(new TextJaroWinklerDistance());
    register(new TextHammingDistance());
    register(new TextBase64Encode());
    register(new TextBase64Decode());
    register(new TextBase64UrlEncode());
    register(new TextBase64UrlDecode());
    register(new TextUrlEncode());
    register(new TextClean());
    register(new TextCompareCleaned());
    register(new TextRepeat());
    register(new TextSwapCase());
    register(new TextToUpperCase());
    register(new TextHexCharAt());
    register(new TextIndexesOf());
    register(new TextRegexGroups());
    register(new TextRegexGroupsByName());
    register(new TextUrlDecode());
  }

  private static void registerMapFunctions() {
    register(new MapMerge());
    register(new MapMergeList());
    register(new MapFromLists());
    register(new MapFromPairs());
    register(new MapSetKey());
    register(new MapFromValues());
    register(new MapSetValues());
    register(new MapSetPairs());
    register(new MapSetLists());
    register(new MapSetEntry());
    register(new MapGet());
    register(new MapMget());
    register(new MapRemoveKey());
    register(new MapRemoveKeys());
    register(new MapClean());
    register(new MapFlatten());
    register(new MapUnflatten());
    register(new MapSubmap());
    register(new MapValues());
    register(new MapGroupBy());
    register(new MapGroupByMulti());
    register(new MapSortedProperties());
  }

  private static void registerMathFunctions() {
    register(new MathSigmoid());
    register(new MathSigmoidPrime());
    register(new MathTanh());
    register(new MathCoth());
    register(new MathCosh());
    register(new MathSech());
    register(new MathSinh());
    register(new MathCsch());
    register(new MathMaxLong());
    register(new MathMinLong());
    register(new MathMaxInt());
    register(new MathMinInt());
    register(new MathMaxByte());
    register(new MathMinByte());
    register(new MathMaxDouble());
    register(new MathMinDouble());
    register(new MathRound());
    register(new BitwiseOp());
    register(new ScoringExistence());
    register(new ScoringPareto());
    register(new LabelExists());
  }

  private static void registerConvertFunctions() {
    register(new ConvertToJson());
    register(new ConvertFromJsonMap());
    register(new ConvertFromJsonList());
    register(new ConvertToMap());
    register(new ConvertToList());
    register(new ConvertToSet());
    register(new ConvertToBoolean());
    register(new ConvertToInteger());
    register(new ConvertToFloat());
    register(new ConvertToString());
  }

  private static void registerNumberFunctions() {
    register(new NumberFormat());
    register(new NumberExactAdd());
    register(new NumberExactSub());
    register(new NumberExactMul());
    register(new NumberExactDiv());
    register(new NumberExactToFloat());
    register(new NumberExactToExact());
  }

  private static void registerDateFunctions() {
    register(new DateFormat());
    register(new DateParse());
    register(new DateAdd());
    register(new DateConvert());
    register(new DateField());
    register(new DateFields());
    register(new DateCurrentTimestamp());
    register(new DateToISO8601());
    register(new DateFromISO8601());
    register(new DateSystemTimezone());
    // issue #12106: the apoc. names answer as APOC does, the date. names keep ArcadeDB's semantics
    register(new ApocDateFormat());
    register(new ApocDateParse());
    register(new ApocDateAdd());
    register(new ApocDateConvert());
    register(new ApocDateField());
    register(new ApocDateFields());
    register(new ApocDateToISO8601());
    register(new ApocDateToYears());
    register(new ApocDateConvertFormat());
  }

  private static void registerUtilFunctions() {
    register(new UtilMd5());
    register(new UtilSha1());
    register(new UtilSha256());
    register(new UtilSha384());
    register(new UtilSha512());
    register(new UtilCompress());
    register(new UtilDecompress());
    register(new UtilSleep());
    register(new UtilValidate());
    register(new UtilValidatePredicate());
    register(new DataUrl());
  }

  private static void registerAggFunctions() {
    register(new AggFirst());
    register(new AggLast());
    register(new AggNth());
    register(new AggSlice());
    register(new AggMedian());
    register(new AggPercentiles());
    register(new AggStatistics());
    register(new AggProduct());
    register(new AggMinItems());
    register(new AggMaxItems());
  }

  private static void registerNodeFunctions() {
    register(new NodeDegree());
    register(new NodeDegreeIn());
    register(new NodeDegreeOut());
    register(new NodeLabels());
    register(new NodeId());
    register(new NodeRelationshipExists());
    register(new NodeRelationshipTypes());
    register(new DiffNodes());
  }

  private static void registerRelFunctions() {
    register(new RelId());
    register(new RelType());
    register(new RelStartNode());
    register(new RelEndNode());
  }

  private static void registerPathFunctions() {
    register(new PathCreate());
    register(new PathCombine());
    register(new PathSlice());
    register(new PathElements());
  }

  private static void registerCreateFunctions() {
    register(new CreateUuid());
    register(new CreateUuidBase64());
    register(new CreateUuidHexToBase64());
    register(new CreateUuidBase64ToHex());
    register(new CreateVNode());
    register(new CreateVRelationship());
  }
}
