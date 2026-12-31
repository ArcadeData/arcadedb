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

import com.arcadedb.database.Database;
import com.arcadedb.engine.Bucket;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14227: the hierarchy methods of {@link RemoteDocumentType} answer what the embedded type of the same server database
 * answers:
 * <pre>
 *   Base (p_base)              Mixin
 *    |-- Mid (p_mid)             |
 *    |    |-- Leaf (p_leaf)      |
 *    |    `-- Multi  ------------'  (extends Mid and Mixin)
 *    `-- Other (2 buckets)
 * </pre>
 * The polymorphic buckets of a type are its own and those of every type BELOW it (the remote client answered those of the types
 * ABOVE it), the polymorphic property names come from the whole hierarchy above (the remote client stopped at the direct parents),
 * a type is a sub type and a super type of itself whatever the case of the name, and a name no type has is no sub type (the remote
 * client threw).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class RemoteTypeHierarchyIT extends BaseGraphServerTest {
  private static final String[] TYPES = { "Base", "Mixin", "Mid", "Leaf", "Multi", "Other" };

  private RemoteDatabase remote;
  private Database       embedded;

  @Override
  protected String getDatabaseName() {
    return "issue14227";
  }

  @BeforeEach
  void createHierarchy() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
        BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    for (final String sql : new String[] { "CREATE DOCUMENT TYPE Base", "CREATE PROPERTY Base.p_base STRING",
        "CREATE DOCUMENT TYPE Mixin", "CREATE DOCUMENT TYPE Mid EXTENDS Base", "CREATE PROPERTY Mid.p_mid STRING",
        "CREATE DOCUMENT TYPE Leaf EXTENDS Mid", "CREATE PROPERTY Leaf.p_leaf STRING", "CREATE DOCUMENT TYPE Multi EXTENDS Mid, Mixin",
        "CREATE DOCUMENT TYPE Other EXTENDS Base BUCKETS 2" })
      remote.command("sql", sql);
    ((RemoteSchema) remote.getSchema()).reload();
    embedded = getServerDatabase(0, getDatabaseName());
  }

  @AfterEach
  void closeRemote() {
    if (remote != null)
      remote.close();
  }

  @Test
  void polymorphicBucketsAreTheOwnAndThoseOfTheTypesBelow() {
    for (final String name : TYPES) {
      final DocumentType local = embedded.getSchema().getType(name);
      final DocumentType remoteType = remote.getSchema().getType(name);
      assertThat(bucketNames(remoteType.getBuckets(true))).as("%s.getBuckets(true)", name)
          .isEqualTo(bucketNames(local.getBuckets(true)));
      assertThat(bucketNames(remoteType.getBuckets(false))).as("%s.getBuckets(false)", name)
          .isEqualTo(bucketNames(local.getBuckets(false)));
    }

    // spelled out: the buckets of Leaf are no longer mixed with those of Mid and Base, Base reaches every type below it
    final TreeSet<String> leaf = bucketNames(remote.getSchema().getType("Leaf").getBuckets(true));
    assertThat(leaf).isEqualTo(bucketNames(remote.getSchema().getType("Leaf").getBuckets(false)));
    final TreeSet<String> base = bucketNames(remote.getSchema().getType("Base").getBuckets(true));
    for (final String below : new String[] { "Base", "Mid", "Leaf", "Multi", "Other" })
      assertThat(base).containsAll(bucketNames(remote.getSchema().getType(below).getBuckets(false)));
    assertThat(base).doesNotContainAnyElementsOf(bucketNames(remote.getSchema().getType("Mixin").getBuckets(false)));
  }

  @Test
  void polymorphicPropertyNamesComeFromTheWholeHierarchyAbove() {
    for (final String name : TYPES)
      assertThat(new TreeSet<>(remote.getSchema().getType(name).getPolymorphicPropertyNames())).as("%s.getPolymorphicPropertyNames()",
          name).isEqualTo(new TreeSet<>(embedded.getSchema().getType(name).getPolymorphicPropertyNames()));

    assertThat(remote.getSchema().getType("Leaf").getPolymorphicPropertyNames()).containsExactlyInAnyOrder("p_base", "p_mid", "p_leaf");
  }

  @Test
  void subAndSuperTypeAnswersMatchTheEmbeddedType() {
    for (final String name : TYPES) {
      final DocumentType local = embedded.getSchema().getType(name);
      final DocumentType remoteType = remote.getSchema().getType(name);
      for (final String other : TYPES)
        for (final String spelled : new String[] { other, other.toLowerCase(Locale.ENGLISH), other.toUpperCase(Locale.ENGLISH) }) {
          assertThat(remoteType.isSubTypeOf(spelled)).as("%s.isSubTypeOf(%s)", name, spelled).isEqualTo(local.isSubTypeOf(spelled));
          assertThat(remoteType.isSuperTypeOf(spelled)).as("%s.isSuperTypeOf(%s)", name, spelled)
              .isEqualTo(local.isSuperTypeOf(spelled));
        }
      assertThat(remoteType.isSubTypeOf("NoSuchType")).as("%s.isSubTypeOf(NoSuchType)", name).isFalse();
      assertThat(remoteType.isSuperTypeOf("NoSuchType")).as("%s.isSuperTypeOf(NoSuchType)", name).isFalse();
      assertThat(remoteType.isSubTypeOf(null)).isFalse();
      assertThat(remoteType.isSuperTypeOf(null)).isFalse();
    }

    // spelled out: a type is both a sub type and a super type of itself
    assertThat(remote.getSchema().getType("Mid").isSubTypeOf("Mid")).isTrue();
    assertThat(remote.getSchema().getType("Mid").isSuperTypeOf("Mid")).isTrue();
    assertThat(remote.getSchema().getType("Base").isSuperTypeOf("leaf")).isTrue();
    assertThat(remote.getSchema().getType("Multi").isSubTypeOf("MIXIN")).isTrue();
  }

  private static TreeSet<String> bucketNames(final List<Bucket> buckets) {
    final TreeSet<String> names = new TreeSet<>();
    for (final Bucket bucket : buckets)
      names.add(bucket.getName());
    return names;
  }
}
