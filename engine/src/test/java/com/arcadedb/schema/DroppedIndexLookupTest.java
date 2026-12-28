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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lookup of an index by its properties and family takes no lock, so another session can drop the index between the read of the
 * map and the read of the type of the index it answered. The drop is made here at exactly that point.
 */
class DroppedIndexLookupTest extends TestHelper {
  private static final List<String> PROPERTIES = List.of("id");

  @Test
  void anIndexDroppedWhileItIsLookedUpIsNotThere() throws Exception {
    final LocalDocumentType type = indexedType();
    dropAtTheNextRead(type);

    assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.LSM_TREE)).isNull();
  }

  @Test
  void createIndexBuildsTheIndexThatWasDroppedUnderItsLookup() throws Exception {
    final LocalDocumentType type = indexedType();
    dropAtTheNextRead(type);

    final TypeIndex created = database.getSchema().buildTypeIndex("V", new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withIgnoreIfExists(true).create();

    assertThat(created.isValid()).isTrue();
    assertThat(type.getAllIndexes(false)).containsExactly(created);
  }

  /** The drop of the key index moves the FULL_TEXT index on the same properties back into the key map. */
  @ParameterizedTest
  @ValueSource(strings = { "indexesByProperties", "fullTextIndexesByProperties" })
  void theFullTextIndexIsFoundWhenTheKeyIndexBesideItIsDroppedDuringTheLookup(final String readOf) throws Exception {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("V");
    type.createProperty("id", Type.STRING);
    final TypeIndex keyIndex = type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "id");
    final TypeIndex fullText = type.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "id");
    // after the key map is read, or before the FULL_TEXT map is
    dropAtTheNextRead(type, readOf, keyIndex, readOf.equals("fullTextIndexesByProperties"));

    assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.FULL_TEXT)).isSameAs(fullText);
  }

  /** A drop takes the bucket indexes away first: what is left cannot say its family. A new index has none yet either, and is there. */
  @Test
  void anIndexWithoutBucketIndexesIsNotThereOnlyWhileItIsDropped() throws Exception {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("V");
    type.createProperty("id", Type.STRING);
    final TypeIndex index = type.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "id");
    final IndexInternal[] onBuckets = index.getIndexesOnBuckets();
    for (final IndexInternal onBucket : onBuckets)
      index.removeIndexOnBucket(onBucket);
    final Field dropping = TypeIndex.class.getDeclaredField("dropping");
    dropping.setAccessible(true);
    try {
      assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.LSM_TREE)).isSameAs(index);

      dropping.set(index, true);
      assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.LSM_TREE)).isNull();
      assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.FULL_TEXT)).isNull();
    } finally {
      dropping.set(index, false);
      for (final IndexInternal onBucket : onBuckets)
        index.addIndexOnBucket(onBucket);
    }
  }

  /** The bucket indexes of a new index must not go to the wrapper a failed drop left empty: it would never answer a query. */
  @Test
  void aWrapperAFailedDropLeftEmptyIsReplaced() throws Exception {
    final LocalDocumentType type = indexedType();
    final TypeIndex index = type.getIndexByProperties(PROPERTIES);
    final IndexInternal[] onBuckets = index.getIndexesOnBuckets();
    for (final IndexInternal onBucket : onBuckets)
      index.removeIndexOnBucket(onBucket);
    final Field dropping = TypeIndex.class.getDeclaredField("dropping");
    dropping.setAccessible(true);
    dropping.set(index, true);

    final TypeIndex replacement = type.typeIndexFor(onBuckets[0], new String[] { "id" });
    for (final IndexInternal onBucket : onBuckets)
      replacement.addIndexOnBucket(onBucket);

    assertThat(replacement).isNotSameAs(index);
    assertThat(replacement.isDropping()).isFalse();
  }

  /** A lookup takes no lock: an index that moves between the two maps is in the new one before it leaves the old one. */
  @Test
  void aFullTextIndexThatMovesBetweenTheMapsIsAlwaysInOneOfThem() throws Exception {
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType("V");
    type.createProperty("id", Type.STRING);
    final TypeIndex fullText = type.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "id");
    final List<String> moves = new ArrayList<>();
    watchRemovals(type, "indexesByProperties", "fullTextIndexesByProperties", moves);
    watchRemovals(type, "fullTextIndexesByProperties", "indexesByProperties", moves);

    final TypeIndex keyIndex = type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "id");
    keyIndex.drop();

    assertThat(moves).containsExactly("indexesByProperties true", "fullTextIndexesByProperties true");
    assertThat(type.getIndexByProperties(PROPERTIES, Schema.INDEX_TYPE.FULL_TEXT)).isSameAs(fullText);
  }

  /** Records, for each removal of an entry from {@code from}, whether {@code to} already holds it. */
  private void watchRemovals(final LocalDocumentType type, final String from, final String to, final List<String> moves)
      throws Exception {
    final Field field = LocalDocumentType.class.getDeclaredField(from);
    field.setAccessible(true);
    final Field other = LocalDocumentType.class.getDeclaredField(to);
    other.setAccessible(true);
    @SuppressWarnings("unchecked")
    final ConcurrentHashMap<List<String>, TypeIndex> current = (ConcurrentHashMap<List<String>, TypeIndex>) field.get(type);
    field.set(type, new ConcurrentHashMap<>(current) {
      @Override
      public boolean remove(final Object key, final Object value) {
        try {
          moves.add(from + " " + (((Map<?, ?>) other.get(type)).get(key) == value));
        } catch (final IllegalAccessException e) {
          throw new IllegalStateException(e);
        }
        return super.remove(key, value);
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "existsIndex", "getIndexByName" })
  void theNameOfAnIndexDroppedWhileItIsLookedUpIsFree(final String after) {
    indexedType();
    final Schema schema = database.getSchema();
    final Schema dropping = (Schema) Proxy.newProxyInstance(Schema.class.getClassLoader(), new Class<?>[] { Schema.class },
        (proxy, method, args) -> {
          final Object answer;
          try {
            answer = method.invoke(schema, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
          if (method.getName().equals(after))
            schema.dropIndex("V[id]");
          return answer;
        });

    assertThat(LocalDocumentType.defaultIndexName(dropping, "V", PROPERTIES, Schema.INDEX_TYPE.FULL_TEXT)).isEqualTo("V[id]");
  }

  private LocalDocumentType indexedType() {
    final DocumentType type = database.getSchema().createDocumentType("V");
    type.createProperty("id", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "id");
    return (LocalDocumentType) type;
  }

  private void dropAtTheNextRead(final LocalDocumentType type) throws Exception {
    dropAtTheNextRead(type, "indexesByProperties", type.getIndexByProperties(PROPERTIES), false);
  }

  /** Swaps a map of the type for one that drops {@code victim} when it is next read, once: before the read, or after it. */
  private void dropAtTheNextRead(final LocalDocumentType type, final String map, final TypeIndex victim, final boolean before)
      throws Exception {
    final Field field = LocalDocumentType.class.getDeclaredField(map);
    field.setAccessible(true);
    @SuppressWarnings("unchecked")
    final ConcurrentHashMap<List<String>, TypeIndex> current = (ConcurrentHashMap<List<String>, TypeIndex>) field.get(type);
    final ConcurrentHashMap<List<String>, TypeIndex> dropping = new ConcurrentHashMap<>(current) {
      private boolean dropped;

      @Override
      public TypeIndex get(final Object key) {
        final TypeIndex read = before ? null : super.get(key);
        if (!dropped) {
          dropped = true;
          victim.drop();
        }
        return before ? super.get(key) : read;
      }
    };
    field.set(type, dropping);
  }
}
