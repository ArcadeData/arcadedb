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
import com.arcadedb.graph.GAVVertex;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.EdgeType;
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
  private EdgeType knows;

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Note");
    database.getSchema().createVertexType("Person");
    knows = database.getSchema().createEdgeType("Knows");
  }

  @Test
  void twoNewRecordsAreNotEqual() {
    final MutableDocument first = database.newDocument("Note").set("n", 1);
    final MutableDocument second = database.newDocument("Note").set("n", 2);
    final MutableVertex vertex = database.newVertex("Person").set("n", 1);

    assertThat(first).isEqualTo(first).isNotEqualTo(second).isNotEqualTo(vertex);
    assertThat(second).isNotEqualTo(first);
    assertThat(vertex).isEqualTo(vertex).isNotEqualTo(second).isNotEqualTo(first);
  }

  @Test
  void twoNewEdgesAreNotEqual() {
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      ends[0] = database.newVertex("Person").save().getIdentity();
      ends[1] = database.newVertex("Person").save().getIdentity();
    });

    final MutableEdge first = new MutableEdge(database, knows, ends[0], ends[1]);
    final MutableEdge second = new MutableEdge(database, knows, ends[0], ends[1]);

    assertThat(first.getIdentity()).isNull();
    assertThat(first).isEqualTo(first).isNotEqualTo(second);
    assertThat(second).isNotEqualTo(first);
  }

  @Test
  void aNewRecordIsNotEqualToASavedOneInEitherDirection() {
    final MutableDocument[] saved = new MutableDocument[1];
    database.transaction(() -> saved[0] = database.newDocument("Note").set("n", 1).save());
    final MutableDocument fresh = database.newDocument("Note").set("n", 1);

    assertThat(fresh).isNotEqualTo(saved[0]).isNotEqualTo(saved[0].getIdentity());
    assertThat(saved[0]).isNotEqualTo(fresh);
  }

  @Test
  void aNewRecordAndAnEmbeddedDocumentWithTheSameContentAreNotEqualInEitherDirection() {
    final MutableDocument host = database.newDocument("Note");
    final MutableEmbeddedDocument embedded = host.newEmbeddedDocument("Note", "emb");
    embedded.set("n", 1);
    final MutableDocument fresh = database.newDocument("Note").set("n", 1);

    // SAME CONTENT: THE EMBEDDED DOCUMENT COMPARES BY CONTENT, SO ONLY THE PENDING IDENTITY OF THE NEW RECORD TELLS THEM APART
    assertThat(embedded.toMap()).isEqualTo(fresh.toMap());

    assertThat(fresh).isNotEqualTo(embedded);
    assertThat(embedded).isNotEqualTo(fresh);
    assertThat(List.of(fresh).contains(embedded)).isFalse();
    assertThat(List.of(embedded).contains(fresh)).isFalse();

    // EMBEDDED DOCUMENTS KEEP COMPARING BY CONTENT WITH EACH OTHER
    final MutableEmbeddedDocument twin = host.newEmbeddedDocument("Note", "twin");
    twin.set("n", 1);
    assertThat(embedded).isEqualTo(twin).hasSameHashCodeAs(twin);
    assertThat(twin).isEqualTo(embedded);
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
  void anAnalyticalViewVertexIsNotEqualToANewRecordAndDoesNotFailAskingForIt() {
    final RID[] saved = new RID[1];
    database.transaction(() -> saved[0] = database.newVertex("Person").set("n", 1).save().getIdentity());
    final GAVVertex viewVertex = new GAVVertex(saved[0], 0, null, database);
    final MutableVertex fresh = database.newVertex("Person");

    assertThat(viewVertex.equals(fresh)).isFalse();
    assertThat(fresh.equals(viewVertex)).isFalse();
    assertThat(viewVertex.equals(saved[0])).isTrue();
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
