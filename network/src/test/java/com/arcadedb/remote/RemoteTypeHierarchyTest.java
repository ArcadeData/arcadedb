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
package com.arcadedb.remote;

import com.arcadedb.engine.Bucket;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The hierarchy methods of {@link RemoteDocumentType} answer what {@code LocalDocumentType} answers over the same schema:
 * <pre>
 *   Base (Base_0, p_base)      Mixin (Mixin_0)
 *    |-- Mid (Mid_0, p_mid)       |
 *    |    |-- Leaf (Leaf_0, p_leaf)
 *    |    `-- Multi (Multi_0)  also extends Mixin
 *    `-- Other (Other_0, Other_1)
 * </pre>
 * The polymorphic buckets of a type are its own and the buckets of every type BELOW it (where its records can be); the remote
 * client answered the buckets of the types ABOVE it. The polymorphic property names are those of the whole hierarchy above, the
 * remote answer stopped at the direct parents. A type is a sub type and a super type of itself, and asking about a name no type has
 * answers false.
 */
class RemoteTypeHierarchyTest {
  private final Map<String, RemoteDocumentType> types = new LinkedHashMap<>();

  @BeforeEach
  void buildSchema() {
    final RemoteDatabase database = mock(RemoteDatabase.class);
    final RemoteSchema schema = mock(RemoteSchema.class);
    when(database.getSchema()).thenReturn(schema);
    when(schema.getBucketByName(anyString())).thenAnswer(invocation -> new RemoteBucket(invocation.getArgument(0)));
    when(schema.getType(anyString())).thenAnswer(invocation -> types.get(invocation.<String>getArgument(0)));
    when(schema.getTypeOrNull(anyString())).thenAnswer(invocation -> types.get(invocation.<String>getArgument(0)));
    when(schema.getTypes()).thenAnswer(invocation -> new ArrayList<DocumentType>(types.values()));

    add(database, "Base", List.of("Base_0"), List.of(), "p_base");
    add(database, "Mixin", List.of("Mixin_0"), List.of());
    add(database, "Mid", List.of("Mid_0"), List.of("Base"), "p_mid");
    add(database, "Leaf", List.of("Leaf_0"), List.of("Mid"), "p_leaf");
    add(database, "Multi", List.of("Multi_0"), List.of("Mid", "Mixin"));
    add(database, "Other", List.of("Other_0", "Other_1"), List.of("Base"));
  }

  private void add(final RemoteDatabase database, final String name, final List<String> buckets, final List<String> parents,
      final String... propertyNames) {
    final List<Map<String, Object>> properties = new ArrayList<>();
    int id = 1;
    for (final String propertyName : propertyNames) {
      final Map<String, Object> property = new HashMap<>();
      property.put("name", propertyName);
      property.put("type", "STRING");
      property.put("id", id++);
      properties.add(property);
    }
    final Result record = mock(Result.class);
    when(record.getProperty("name")).thenReturn(name);
    when(record.getProperty("records")).thenReturn(0);
    when(record.getProperty("buckets")).thenReturn(buckets);
    when(record.getProperty("bucketSelectionStrategy")).thenReturn("round-robin");
    when(record.getProperty("parentTypes")).thenReturn(parents);
    when(record.getProperty("properties")).thenReturn(properties);
    when(record.hasProperty("aliases")).thenReturn(false);
    when(record.hasProperty("custom")).thenReturn(false);
    when(record.getProperty("custom")).thenReturn(Collections.emptyMap());
    types.put(name, new RemoteDocumentType(database, record));
  }

  private static List<String> names(final List<Bucket> buckets) {
    return buckets.stream().map(Bucket::getName).toList();
  }

  @Test
  void polymorphicBucketsAreTheTypesOwnAndTheOnesBelowIt() {
    assertThat(names(types.get("Base").getBuckets(false))).containsExactly("Base_0");
    assertThat(names(types.get("Base").getBuckets(true))).containsExactlyInAnyOrder("Base_0", "Mid_0", "Leaf_0", "Multi_0", "Other_0", "Other_1");
    assertThat(names(types.get("Mid").getBuckets(true))).containsExactlyInAnyOrder("Mid_0", "Leaf_0", "Multi_0");
    assertThat(names(types.get("Mixin").getBuckets(true))).containsExactlyInAnyOrder("Mixin_0", "Multi_0");
  }

  @Test
  void aTypeWithNothingBelowItHoldsItsOwnBucketsOnly() {
    assertThat(names(types.get("Leaf").getBuckets(true))).containsExactly("Leaf_0");
    assertThat(names(types.get("Multi").getBuckets(true))).containsExactly("Multi_0");
    assertThat(names(types.get("Other").getBuckets(true))).containsExactly("Other_0", "Other_1");
  }

  @Test
  void polymorphicPropertyNamesCoverTheWholeHierarchyAbove() {
    assertThat(types.get("Leaf").getPolymorphicPropertyNames()).containsExactlyInAnyOrder("p_base", "p_mid", "p_leaf");
    assertThat(types.get("Multi").getPolymorphicPropertyNames()).containsExactlyInAnyOrder("p_base", "p_mid");
    assertThat(types.get("Base").getPolymorphicPropertyNames()).containsExactly("p_base");
    // the same set the polymorphic properties and existsPolymorphicProperty() answer
    assertThat(types.get("Leaf").getPolymorphicProperties()).extracting(property -> property.getName())
        .containsExactlyInAnyOrder("p_base", "p_mid", "p_leaf");
    assertThat(types.get("Leaf").existsPolymorphicProperty("p_base")).isTrue();
  }

  @Test
  void aTypeIsASubTypeAndASuperTypeOfItself() {
    assertThat(types.get("Mid").isSubTypeOf("Mid")).isTrue();
    assertThat(types.get("Mid").isSubTypeOf("mid")).isTrue();
    assertThat(types.get("Mid").isSuperTypeOf("Mid")).isTrue();
    assertThat(types.get("Mid").isSuperTypeOf("MID")).isTrue();
  }

  @Test
  void subAndSuperTypesAreAskedAtAnyDepth() {
    assertThat(types.get("Leaf").isSubTypeOf("Base")).isTrue();
    assertThat(types.get("Multi").isSubTypeOf("Mixin")).isTrue();
    assertThat(types.get("Base").isSuperTypeOf("Leaf")).isTrue();
    // a descendant is found by any case of its name, as LocalDocumentType does
    assertThat(types.get("Base").isSuperTypeOf("leaf")).isTrue();
    assertThat(types.get("Base").isSuperTypeOf("LEAF")).isTrue();
    assertThat(types.get("Leaf").isSuperTypeOf("base")).isFalse();
    assertThat(types.get("Leaf").isSubTypeOf("Other")).isFalse();
    assertThat(types.get("Base").isSubTypeOf("Leaf")).isFalse();
    assertThat(types.get("Leaf").isSuperTypeOf("Base")).isFalse();
  }

  @Test
  void aNameNoTypeHasIsNoSubTypeAndDoesNotThrow() {
    assertThat(types.get("Base").isSuperTypeOf("NoSuchType")).isFalse();
    assertThat(types.get("Base").isSubTypeOf("NoSuchType")).isFalse();
  }
}
