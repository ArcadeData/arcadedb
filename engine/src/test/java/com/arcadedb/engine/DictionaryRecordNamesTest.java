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
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The names records add to the schema dictionary are limited by {@link GlobalConfiguration#DICTIONARY_MAX_RAM}, the names a
 * schema declares are not, and a crash recovery reads the dictionary again once, when the replay is over.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DictionaryRecordNamesTest extends TestHelper {
  /** Names of this length fill a dictionary limited to 1MB with a handful of them. */
  private static final int LONG_NAME = 50_000;
  /** More of them than 1MB holds. */
  private static final int TOO_MANY  = 30;

  @BeforeEach
  void limitTheDictionary() {
    database.getSchema().createVertexType("Note");
    database.getSchema().createEdgeType("Link");
    database.getConfiguration().setValue(GlobalConfiguration.DICTIONARY_MAX_RAM, 1L);
  }

  @AfterEach
  void removeHooks() throws Exception {
    TransactionManager.pageAppliedHookForTesting = null;
    beforeReplayHook().set(null, null);
  }

  @Test
  void aRecordWithANewNameIsRefusedOnceTheDictionaryIsFull() {
    final RID[] known = new RID[1];
    database.transaction(() -> known[0] = database.newVertex("Note").set("known", 1).save().getIdentity());

    assertThatThrownBy(this::fillWithRecords).isInstanceOf(SchemaException.class)
        .hasStackTraceContaining(GlobalConfiguration.DICTIONARY_MAX_RAM.getKey());
    final int names = names();
    assertThat(names).as("some names fit").isGreaterThan(3).isLessThan(TOO_MANY);

    // What the dictionary already has keeps working
    database.transaction(() -> known[0].asVertex().modify().set("known", 2).save());
    assertThat(known[0].asVertex().getInteger("known")).isEqualTo(2);
    assertThat(names()).isEqualTo(names);
  }

  @Test
  void aComputedNameIsRefusedOnceTheDictionaryIsFull() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "UNWIND range(1, " + TOO_MANY + ") AS i CREATE (n:Note) SET n[toString(i) + $suffix] = 1 RETURN count(n)",
        Map.of("suffix", "x".repeat(LONG_NAME))).close())).hasStackTraceContaining(GlobalConfiguration.DICTIONARY_MAX_RAM.getKey());
    assertThat(names()).isLessThan(TOO_MANY);
  }

  @Test
  void anEdgeOfABatchWithANewNameIsRefusedOnceTheDictionaryIsFull() {
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      for (int i = 0; i < vertices.length; i++) {
        final MutableVertex vertex = database.newVertex("Note").save();
        vertices[i] = vertex.getIdentity();
      }
    });

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        for (int i = 0; i < TOO_MANY; i++)
          batch.newEdge(vertices[0], "Link", vertices[1], longName(i), i);
      }
    }).hasStackTraceContaining(GlobalConfiguration.DICTIONARY_MAX_RAM.getKey());
    assertThat(names()).isLessThan(TOO_MANY);
  }

  @Test
  void theSchemaCanBeDeclaredWhenTheDictionaryIsFull() {
    assertThatThrownBy(this::fillWithRecords).isInstanceOf(RuntimeException.class);

    database.getSchema().createDocumentType("Declared");
    for (int i = 0; i < 5; i++)
      database.getSchema().getType("Declared").createProperty("declared" + longName(i), Type.INTEGER);

    // A record that uses a declared name does not register anything
    database.transaction(() -> database.newDocument("Declared").set("declared" + longName(4), 7).save());
    assertThat(database.countType("Declared", false)).isEqualTo(1);
  }

  @Test
  void theLimitCanBeRaisedOrDisabled() {
    assertThatThrownBy(this::fillWithRecords).isInstanceOf(RuntimeException.class);

    database.command("sql", "ALTER DATABASE `" + GlobalConfiguration.DICTIONARY_MAX_RAM.getKey() + "` 0");
    fillWithRecords();
    assertThat(names()).isGreaterThanOrEqualTo(TOO_MANY);
  }

  @Test
  void aDictionaryPastTheLimitStillOpens() {
    database.getConfiguration().setValue(GlobalConfiguration.DICTIONARY_MAX_RAM, 0L);
    fillWithRecords();
    database.getConfiguration().setValue(GlobalConfiguration.DICTIONARY_MAX_RAM, 1L);
    final int names = names();

    reopenDatabase();
    database.getConfiguration().setValue(GlobalConfiguration.DICTIONARY_MAX_RAM, 1L);

    assertThat(names()).isEqualTo(names);
    database.transaction(() -> database.newVertex("Note").set(longName(3), "again").save());
    // The total is counted again by the load
    assertThatThrownBy(() -> database.transaction(() -> database.newVertex("Note").set("unseen", 1).save()))
        .hasStackTraceContaining(GlobalConfiguration.DICTIONARY_MAX_RAM.getKey());
  }

  @Test
  void aRecoveryReadsTheDictionaryOnceTheReplayIsOver() throws Exception {
    final int records = 40;
    // Nothing committed below reaches the data files: the WAL is all the next open has
    assertThat(PageManager.INSTANCE.getFlushThread().setSuspended(database, true)).isTrue();
    for (int i = 0; i < records; i++) {
      final int n = i;
      database.transaction(() -> database.newVertex("Note").set("name" + n, n).save());
    }
    final int names = names();
    ((LocalDatabase) database).kill();
    database.close();

    final LocalDatabase[] replaying = new LocalDatabase[1];
    final Set<Integer> sizes = new HashSet<>();
    beforeReplayHook().set(null, (Consumer<LocalDatabase>) db -> replaying[0] = db);
    TransactionManager.pageAppliedHookForTesting = () -> sizes.add(
        replaying[0].getSchema().getDictionary().getDictionaryMap().size());

    database = factory.open();

    assertThat(sizes).as("the names seen while the replay runs").hasSize(1);
    assertThat(sizes.iterator().next()).isLessThan(names);
    assertThat(names()).isEqualTo(names);
    assertThat(database.query("sql", "SELECT FROM Note WHERE name39 = 39").stream().count()).isEqualTo(1);
    assertThat(((LocalDatabase) database).getTransactionManager().isLastRecoveryIncomplete()).isFalse();
  }

  private void fillWithRecords() {
    for (int i = 0; i < TOO_MANY; i++) {
      final String name = longName(i);
      database.transaction(() -> database.newVertex("Note").set(name, 1).save());
    }
  }

  private static String longName(final int i) {
    return i + "x".repeat(LONG_NAME);
  }

  private int names() {
    return database.getSchema().getDictionary().getDictionaryMap().size();
  }

  private static Field beforeReplayHook() throws NoSuchFieldException {
    final Field field = LocalDatabase.class.getDeclaredField("TEST_BEFORE_RECOVERY_REPLAY_HOOK");
    field.setAccessible(true);
    return field;
  }
}
