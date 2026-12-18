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
package com.arcadedb.census;

import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.commons.ClassRemapper;
import org.objectweb.asm.commons.Remapper;

import java.io.IOException;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15586: the lower engine packages must not gain new dependencies on the layers above them.
 * <p>
 * The census ranges over the compiled classes of the {@code engine} module ({@link CompiledClasses}) and reads every type each
 * class names: supertypes, field and method descriptors, generic signatures, annotations, instructions and method handles, as
 * ASM's {@link ClassRemapper} visits them, plus every class entry of the constant pool, which is where {@code javac} records the
 * owner of most constants it inlined. A dependency is an edge {@code source -> target}, an anonymous or local class counting
 * for the class it is written in. Today's edges are {@link #REVIEWED}, a list that can only shrink: a new edge fails, and so does
 * a listed edge that no longer exists.
 * <p>
 * Out of reach, because the class file does not name the class: a string handed to reflection, and an inlined constant used as a
 * {@code case} label, as an annotation value or in a string concatenation. A constant read through a type that inherits it is
 * recorded against that type, not against the one declaring it.
 */
class PackageLayeringCensusTest {
  private static final Set<String> ALLOWED_IN_EXCEPTION = Set.of("database/RID", "database/Identifiable");

  /** The ruled packages, relative to {@code com/arcadedb}, each with what its classes must not depend on. */
  private static final Map<String, Predicate<String>> RULES = Map.of(//
      "exception/", target -> !target.startsWith("exception/") && !ALLOWED_IN_EXCEPTION.contains(target), //
      "utility/", target -> target.startsWith("query/") || target.startsWith("graph/"), //
      "serializer/", target -> target.startsWith("query/"), //
      "engine/", target -> target.startsWith("query/") || target.startsWith("graph/"));

  /** Today's violations (#15586). Remove an entry when its dependency goes; never add one. */
  private static final Set<String> REVIEWED = Set.of(//
      "engine/BucketIterator -> graph/ImmutableVertex", //
      "engine/BucketIterator -> query/sql/executor/QueryHeapBudget", //
      "engine/DatabaseChecker -> graph/GraphDatabaseChecker", //
      "engine/LocalBucket -> graph/EdgeSegment", //
      "engine/TransactionManager -> graph/olap/GraphAnalyticalViewRegistry", //
      "engine/timeseries/promql/PromQLEvaluator -> query/sql/executor/BasicCommandContext", //
      "engine/timeseries/promql/PromQLEvaluator -> query/sql/executor/CommandContext", //
      "engine/timeseries/promql/PromQLEvaluator -> query/sql/executor/OperationHeapLimit", //
      "exception/ErrorCategory -> engine/timeseries/TimeSeriesWalkCoarsenedException", //
      "exception/ErrorCategory -> index/IndexReplacedException", //
      "exception/ErrorCategory -> index/fulltext/FullTextQueryParseException", //
      "serializer/BinaryComparator -> query/opencypher/temporal/CypherDate", //
      "serializer/BinaryComparator -> query/opencypher/temporal/CypherDateTime", //
      "serializer/BinaryComparator -> query/opencypher/temporal/CypherDuration", //
      "serializer/BinaryComparator -> query/opencypher/temporal/CypherLocalDateTime", //
      "serializer/BinarySerializer -> query/opencypher/temporal/CypherDuration", //
      "serializer/BinarySerializer -> query/sql/executor/Result", //
      "serializer/BinaryTypes -> query/opencypher/temporal/CypherDuration", //
      "serializer/BinaryTypes -> query/sql/executor/Result", //
      "serializer/JsonSerializer -> query/facet/FacetBucket", //
      "serializer/JsonSerializer -> query/facet/FacetResult", //
      "serializer/JsonSerializer -> query/facet/FacetResults", //
      "serializer/JsonSerializer -> query/facet/FacetResults$ValueEncoder", //
      "serializer/JsonSerializer -> query/facet/FacetStats", //
      "serializer/JsonSerializer -> query/opencypher/temporal/CypherDuration", //
      "serializer/JsonSerializer -> query/opencypher/traversal/TraversalPath", //
      "serializer/JsonSerializer -> query/sql/executor/Result", //
      "serializer/JsonSerializer -> query/sql/executor/ResultInternal", //
      "serializer/JsonSerializer -> query/sql/executor/ResultSet", //
      "serializer/json/JSONObject -> query/opencypher/traversal/TraversalPath", //
      "utility/CollectionUtils -> query/sql/executor/Result", //
      "utility/CollectionUtils -> query/sql/executor/ResultSet", //
      "utility/DateUtils -> query/opencypher/temporal/CypherDate", //
      "utility/DateUtils -> query/opencypher/temporal/CypherDateTime", //
      "utility/DateUtils -> query/opencypher/temporal/CypherLocalDateTime", //
      "utility/MultiIterator -> graph/IterableGraph", //
      "utility/RecordTableFormatter -> query/sql/executor/Result", //
      "utility/RecordTableFormatter$TableRecordRow -> query/sql/executor/Result", //
      "utility/SafeHttpFetcher -> query/sql/executor/WorkGuard", //
      "utility/SafeHttpFetcher$GuardedInputStream -> query/sql/executor/WorkGuard");

  @Test
  void engineLayersGainNoNewViolation() throws Exception {
    final Set<String> found = violations(engineClasses(), engineTypes());

    final Set<String> added = new TreeSet<>(found);
    added.removeAll(REVIEWED);
    assertThat(added).as("new layering violations: a lower engine package must not depend on a layer above it (issue #15586). "
        + "Move the code or invert the dependency instead of listing it").isEmpty();

    final Set<String> gone = new TreeSet<>(REVIEWED);
    gone.removeAll(found);
    assertThat(gone).as("REVIEWED violations that no longer exist: remove them, the list only shrinks").isEmpty();
  }

  @Test
  void theScanStillReachesEveryRuledPackage() throws Exception {
    final Set<String> types = engineTypes();

    for (final String ruled : RULES.keySet())
      assertThat(types).as("the scan still reaches the engine package " + ruled).anyMatch(type -> type.startsWith(ruled));
    for (final String forbidden : List.of("query/", "graph/"))
      assertThat(types).as("the scan still reaches the forbidden engine package " + forbidden)
          .anyMatch(type -> type.startsWith(forbidden));
    assertThat(types).as("the scan still reaches the types allowed in exception").containsAll(ALLOWED_IN_EXCEPTION);
  }

  /** The control: the probes sit in the ruled packages and hold one forbidden dependency per shape the scan must see. */
  @Test
  void theCensusSeesEveryShapeOfADependency() throws Exception {
    final Set<String> found = violations(CompiledClasses.ofTheProbes(), engineTypes());
    found.removeIf(edge -> !edge.substring(0, edge.indexOf(' ')).endsWith("LayeringProbe"));

    assertThat(found).containsExactlyInAnyOrder(//
        "engine/EngineLayeringProbe -> graph/Edge", //
        "engine/EngineLayeringProbe -> graph/EdgeSegment", //
        "engine/EngineLayeringProbe -> graph/MutableVertex", //
        "engine/EngineLayeringProbe -> graph/Vertex", //
        "engine/EngineLayeringProbe -> query/QueryEngineManager", //
        "exception/ExceptionLayeringProbe -> GlobalConfiguration", //
        "exception/ExceptionLayeringProbe -> utility/FileUtils", //
        "serializer/json/SerializerLayeringProbe -> query/sql/executor/Result", //
        "serializer/json/SerializerLayeringProbe -> query/sql/executor/ResultSet", //
        "utility/UtilityLayeringProbe -> graph/Vertex", //
        "utility/UtilityLayeringProbe -> query/QueryEngine");
  }

  private static Map<String, byte[]> engineClasses() throws IOException, URISyntaxException {
    return CompiledClasses.byModule().get("engine");
  }

  private static Set<String> engineTypes() throws IOException, URISyntaxException {
    final Set<String> types = new TreeSet<>();
    for (final String classFile : engineClasses().keySet())
      types.add(CompiledClasses.keyOf(classFile));
    return types;
  }

  /** The forbidden edges of {@code sources}, towards the types of {@code engineTypes}, as {@code source -> target}. */
  private static Set<String> violations(final Map<String, byte[]> sources, final Set<String> engineTypes) {
    final Set<String> violations = new TreeSet<>();
    for (final Map.Entry<String, byte[]> entry : sources.entrySet()) {
      final String source = CompiledClasses.keyOf(entry.getKey());
      for (final Map.Entry<String, Predicate<String>> rule : RULES.entrySet())
        if (source.startsWith(rule.getKey()))
          for (final String target : typesNamedBy(entry.getValue()))
            if (engineTypes.contains(target) && rule.getValue().test(target))
              violations.add(source + " -> " + target);
    }
    return violations;
  }

  private static final int CONSTANT_CLASS = 7;

  private static Set<String> typesNamedBy(final byte[] bytes) {
    final Set<String> types = new TreeSet<>();
    final Remapper recorder = new Remapper(Opcodes.ASM9) {
      @Override
      public String map(final String internalName) {
        types.add(CompiledClasses.keyOf(internalName));
        return internalName;
      }
    };
    final ClassReader reader = new ClassReader(bytes);
    reader.accept(new ClassRemapper(new ClassWriter(0), recorder), ClassReader.SKIP_FRAMES);

    // NO INSTRUCTION NAMES THE OWNER OF AN INLINED CONSTANT: ONLY ITS CONSTANT POOL ENTRY IS LEFT
    final char[] buffer = new char[reader.getMaxStringLength()];
    for (int i = 1; i < reader.getItemCount(); i++) {
      final int offset = reader.getItem(i);
      // THE SLOT AFTER A LONG OR DOUBLE CONSTANT IS EMPTY, ITS OFFSET IS 0
      if (offset > 0 && reader.readByte(offset - 1) == CONSTANT_CLASS) {
        final String name = reader.readUTF8(offset, buffer);
        // AN ARRAY CLASS IS SPELLED AS A DESCRIPTOR
        recorder.map(name.charAt(0) != '[' ? name : Type.getType(name).getElementType().getInternalName());
      }
    }
    return types;
  }
}
