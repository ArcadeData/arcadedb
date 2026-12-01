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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A record that was not saved yet has no RID to be equal by, so it is equal to itself only: two new records used to be equal to each
 * other (a document and a vertex included) while their hash codes differed, and a list of new records answered {@code indexOf},
 * {@code contains} and {@code remove} for another one.
 */
class UnsavedRecordEqualsTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Note");
    database.getSchema().createVertexType("Person");
  }

  @Test
  void twoNewRecordsAreNotEqual() {
    final MutableDocument first = database.newDocument("Note").set("n", 1);
    final MutableDocument second = database.newDocument("Note").set("n", 2);
    final MutableVertex vertex = database.newVertex("Person").set("n", 1);

    assertThat(first).isEqualTo(first).isNotEqualTo(second).isNotEqualTo(vertex);
    assertThat(vertex).isNotEqualTo(second);
  }

  @Test
  void aListOfNewRecordsFindsAndRemovesTheOneAsked() {
    final MutableDocument first = database.newDocument("Note").set("n", 1);
    final MutableDocument second = database.newDocument("Note").set("n", 2);
    final MutableDocument never = database.newDocument("Note").set("n", 3);
    final List<MutableDocument> list = new ArrayList<>(List.of(first, second));

    assertThat(list.indexOf(second)).isEqualTo(1);
    assertThat(list.contains(never)).isFalse();
    assertThat(list.remove(second)).isTrue();
    assertThat(list).containsExactly(first);
  }

  @Test
  void aRidIsNotEqualToANewRecordAndDoesNotFailAskingForIt() {
    final RID[] saved = new RID[1];
    database.transaction(() -> saved[0] = database.newDocument("Note").set("n", 1).save().getIdentity());

    assertThat(saved[0].equals(database.newDocument("Note"))).isFalse();
  }

  @Test
  void aRecordKeepsBeingEqualToTheSameRecordLoadedAgain() {
    final MutableDocument[] created = new MutableDocument[1];
    database.transaction(() -> created[0] = database.newDocument("Note").set("n", 1).save());
    final RID rid = created[0].getIdentity();

    database.transaction(() -> {
      final Document loaded = database.lookupByRID(rid, true).asDocument();
      assertThat(loaded).isEqualTo(created[0]).hasSameHashCodeAs(created[0]);
      assertThat(created[0]).isEqualTo(loaded);
      assertThat(loaded).isEqualTo(rid);
      assertThat(rid).isEqualTo(loaded);
    });
  }

  @Test
  void aRecordWhoseCreationWasRolledBackIsEqualToItselfOnly() {
    database.begin();
    final MutableDocument first = database.newDocument("Note").set("n", 1).save();
    final MutableDocument second = database.newDocument("Note").set("n", 2).save();
    database.rollback();

    assertThat(first.getIdentity()).isNull();
    assertThat(first).isEqualTo(first).isNotEqualTo(second);
  }
}
