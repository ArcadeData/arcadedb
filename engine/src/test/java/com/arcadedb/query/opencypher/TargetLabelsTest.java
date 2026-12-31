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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.schema.DocumentType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The label test of a node reached by expansion (#15731).
 * <p>
 * The types: {@code A}, {@code B}, {@code C}, {@code B2 (extends B)} and {@code BC (extends B and C)}.
 */
class TargetLabelsTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE VERTEX TYPE B2 EXTENDS B");
    database.command("sql", "CREATE VERTEX TYPE BC EXTENDS B, C");
  }

  @Test
  void oneLabelMatchesItsSubtypes() {
    final TargetLabels labels = TargetLabels.of(List.of("B"));

    assertThat(matchingTypes(labels)).containsExactly("B", "B2", "BC");
    assertThat(labels.bucketIds(database.getSchema())).containsExactlyInAnyOrder(bucketsOf("B", "B2", "BC"));
    assertThat(labels).hasToString("B");
    database.transaction(() -> {
      assertThat(labels.matches(database.newVertex("B2").save())).isTrue();
      assertThat(labels.matches(database.newVertex("A").save())).isFalse();
    });
  }

  @Test
  void anyAlternativeMatches() {
    final TargetLabels labels = TargetLabels.of(List.of("A", "C"));

    assertThat(matchingTypes(labels)).containsExactly("A", "C", "BC");
    assertThat(labels.bucketIds(database.getSchema())).containsExactlyInAnyOrder(bucketsOf("A", "C", "BC"));
    assertThat(labels).hasToString("A|C");
    database.transaction(() -> {
      assertThat(labels.matches(database.newVertex("A").save())).isTrue();
      assertThat(labels.matches(database.newVertex("BC").save())).isTrue();
      assertThat(labels.matches(database.newVertex("B").save())).isFalse();
    });
  }

  @Test
  void aMissingTypeMatchesNothing() {
    final TargetLabels missing = TargetLabels.of(List.of("Missing"));
    assertThat(matchingTypes(missing)).isEmpty();
    assertThat(missing.bucketIds(database.getSchema())).isEmpty();
    assertThat(missing.matches((DocumentType) null)).isFalse();

    // ...and takes nothing from the other alternatives
    final TargetLabels withMissing = TargetLabels.of(List.of("Missing", "C"));
    assertThat(matchingTypes(withMissing)).containsExactly("C", "BC");
    assertThat(withMissing.bucketIds(database.getSchema())).containsExactlyInAnyOrder(bucketsOf("C", "BC"));
  }

  @Test
  void aTypeOfTwoAlternativesGivesItsBucketsOnce() {
    assertThat(TargetLabels.of(List.of("B", "C")).bucketIds(database.getSchema()))//
        .doesNotHaveDuplicates()//
        .containsExactlyInAnyOrder(bucketsOf("B", "C", "B2", "BC"));
  }

  @Test
  void aVirtualNodeIsTestedOnItsOwnLabels() {
    // Neither label names a type of the schema
    final VirtualVertex node = new VirtualVertex(database, List.of("V", "W"), Map.of());

    assertThat(TargetLabels.of(List.of("W")).matches(node)).isTrue();
    assertThat(TargetLabels.of(List.of("B", "V")).matches(node)).isTrue();
    assertThat(TargetLabels.of(List.of("B", "C")).matches(node)).isFalse();
  }

  @Test
  void noLabelIsNull() {
    assertThat(TargetLabels.of(null)).isNull();
    assertThat(TargetLabels.of(List.of())).isNull();
  }

  private List<String> matchingTypes(final TargetLabels labels) {
    final List<String> matching = new ArrayList<>();
    for (final String name : List.of("A", "B", "C", "B2", "BC"))
      if (labels.matches(database.getSchema().getType(name)))
        matching.add(name);
    return matching;
  }

  /** The own buckets of the types, without the ones of their subtypes. */
  private int[] bucketsOf(final String... types) {
    return List.of(types).stream()//
        .flatMap(type -> database.getSchema().getType(type).getBucketIds(false).stream())//
        .mapToInt(Integer::intValue).toArray();
  }
}
