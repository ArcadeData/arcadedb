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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14869: an {@code optional:true} node reached through a nested path {@code .(out('K'))} or a field hop
 * {@code .l} failed with a NullPointerException. {@code OptionalMatchStep} always built a plain method traverser, and those items
 * carry no method.
 */
class Issue14869MatchOptionalNestedPathTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("X").createProperty("l", Type.LINK);
    database.getSchema().createVertexType("Y");
    database.getSchema().createEdgeType("K");
    database.transaction(() -> {
      final MutableVertex y = database.newVertex("Y").set("n", 1).save();
      final MutableVertex x1 = database.newVertex("X").set("n", 1).set("l", y.getIdentity()).save();
      database.newVertex("X").set("n", 2).save();
      x1.newEdge("K", y).save();
    });
  }

  @Test
  void plainHopIsTheReference() {
    assertThat(rows("MATCH {type:X, as:x}.out('K'){type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,1", "2,null");
  }

  @Test
  void nestedPathKeepsTheRowWithAndWithoutTarget() {
    assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,1", "2,null");
  }

  @Test
  void fieldHopKeepsTheRowWithAndWithoutTarget() {
    assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,1", "2,null");
  }

  @Test
  void nestedPathFilterThatRejectsTheTargetLeavesItNull() {
    assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, where:(n = 2), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,null", "2,null");
  }

  @Test
  void fieldHopFilterThatRejectsTheTargetLeavesItNull() {
    assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, where:(n = 2), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,null", "2,null");
  }

  @Test
  void nestedPathFilterThatAcceptsTheTargetBindsIt() {
    assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, where:(n = 1), optional:true} RETURN x.n as xn, y.n as yn ORDER BY xn"))
        .containsExactly("1,1", "2,null");
  }

  @Test
  void countMatchesThePlainHop() {
    final List<String> plain = rows("MATCH {type:X, as:x}.out('K'){type:Y, as:y, optional:true} RETURN count(*) as c");
    assertThat(rows("MATCH {type:X, as:x}.(out('K')){type:Y, as:y, optional:true} RETURN count(*) as c")).isEqualTo(plain);
    assertThat(rows("MATCH {type:X, as:x}.l{type:Y, as:y, optional:true} RETURN count(*) as c")).isEqualTo(plain);
    assertThat(plain.equals(List.of("2"))).isTrue();
  }

  private List<String> rows(final String match) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", match)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (!sb.isEmpty())
            sb.append(',');
          sb.append((Object) row.getProperty(name));
        }
        out.add(sb.toString());
      }
    }
    return out;
  }
}
