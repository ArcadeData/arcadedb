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
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14031: the text of a record that holds itself (or another record) in a property names the nested record by its identity; printing it whole recursed without end and
 * ended in a StackOverflowError.
 */
class MutableDocumentSelfReferenceToStringTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("SelfRef");
    database.getSchema().createDocumentType("SelfRefPart");
  }

  @Test
  void aRecordHoldingItselfPrintsItsIdentityNotItself() {
    final String[] text = new String[1];
    final String[] rid = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef").set("a", 1);
      v.save();
      v.set("z", v);
      rid[0] = v.getIdentity().toString();
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo(rid[0] + "@SelfRef[a=1,z=" + rid[0] + "]");
  }

  @Test
  void anUnsavedRecordInAPropertyIsNamedByItsType() {
    final String[] text = new String[1];
    database.transaction(() -> {
      final var holder = database.newVertex("SelfRef");
      final var nested = database.newVertex("SelfRef");
      holder.set("n", nested);
      text[0] = holder.toString();
    });
    assertThat(text[0]).contains("n=<unsaved SelfRef>");
  }

  /** An unsaved record has no identity to be named by, and one that holds itself is the same recursion. */
  @Test
  void anUnsavedRecordHoldingItselfDoesNotRecurse() {
    final String[] text = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef");
      v.set("z", v);
      v.set("zs", List.of(v));
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo("@SelfRef[z=<unsaved SelfRef>,zs=[<unsaved SelfRef>]]");
  }

  /** The third statement of the issue: SET n.z = [n]. A list, a set or a map printed its elements whole, the record included. */
  @Test
  void aRecordHeldInACollectionOrAMapOfItselfPrintsItsIdentity() {
    final String[] text = new String[1];
    final String[] rid = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef").set("a", 1);
      v.save();
      final Set<Object> set = new LinkedHashSet<>();
      set.add(v);
      final Map<String, Object> map = new LinkedHashMap<>();
      map.put("k", v);
      map.put("nested", List.of(v, 2));
      v.set("list", List.of(v, "x"));
      v.set("set", set);
      v.set("map", map);
      rid[0] = v.getIdentity().toString();
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo(
        rid[0] + "@SelfRef[a=1,list=[" + rid[0] + ", x],set=[" + rid[0] + "],map={k=" + rid[0] + ", nested=[" + rid[0] + ", 2]}]");
  }

  /** A collection of plain values prints as it always did. */
  @Test
  void collectionsAndMapsOfPlainValuesPrintAsBefore() {
    final String[] text = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef");
      final Map<String, Object> map = new LinkedHashMap<>();
      map.put("k", 1);
      map.put("n", null);
      v.set("list", List.of(1, "x", List.of()));
      v.set("map", map);
      v.set("empty", Map.of());
      v.set("bytes", new byte[3]);
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo("@SelfRef[list=[1, x, []],map={k=1, n=null},empty={},bytes=[3]]");
  }

  /** An embedded document never has an identity: it is content of its owner and is still printed whole. */
  @Test
  void anEmbeddedDocumentIsStillPrintedWhole() {
    final String[] text = new String[1];
    database.transaction(() -> {
      final var v = database.newVertex("SelfRef");
      v.newEmbeddedDocument("SelfRefPart", "part").set("b", 2);
      v.set("parts", List.of(v.get("part")));
      text[0] = v.toString();
    });
    assertThat(text[0]).isEqualTo("@SelfRef[part=@SelfRefPart[b=2],parts=[@SelfRefPart[b=2]]]");
  }

  /** The statements of the issue, through the openCypher engine: the value read back in the same statement is printable. */
  @Test
  void theCypherStatementsOfTheIssueAnswerAPrintableValue() {
    database.transaction(() -> database.command("opencypher", "CREATE (:SelfRef {a: 1})"));

    for (final String statement : List.of(//
        "MATCH (n:SelfRef) SET n.z = n RETURN n.z AS z, n",//
        "MATCH (n:SelfRef) SET n += {z: n} RETURN n.z AS z, n",//
        "MATCH (n:SelfRef) SET n.z = [n] RETURN n.z AS z, n")) {
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", statement)) {
          assertThat(resultSet.hasNext()).as(statement).isTrue();
          final Result row = resultSet.next();
          final Vertex n = row.getProperty("n");
          final String rid = n.getIdentity().toString();
          assertThat(String.valueOf((Object) row.getProperty("z"))).as(statement).contains(rid);
          assertThat(n.toString()).as(statement).startsWith(rid + "@SelfRef[");
          assertThat(row.toString()).as(statement).contains(rid);
          assertThat(row.toJSON().toString()).as(statement).contains(rid);
        }
      });
    }

    // What was stored is the link
    try (final ResultSet resultSet = database.query("opencypher", "MATCH (n:SelfRef) RETURN n")) {
      final Vertex n = resultSet.next().getProperty("n");
      assertThat(n.toString()).contains(n.getIdentity().toString());
      assertThat(((MutableVertex) n.modify()).toString()).contains(n.getIdentity().toString());
    }
  }
}
