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
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14700: a DECIMAL that {@code =} calls equal to a DOUBLE bound (#8882) is neither below nor above it,
 * and a DECIMAL index answers the rows the scan answers. Type N has no index, type I has one on {@code m}, type C one on
 * {@code (m, j)}.
 */
class Issue14700DecimalDoubleBoundTest extends TestHelper {
  // k = 0..8: 17 digits above 0.3, 17 digits below it, 18 digits below it, 0.3, the binary value of 0.3d, above, below, and the
  // binary values of the doubles next to 0.3d: the ends of the widened index seek, which only the check of each entry drops
  private static final BigDecimal[] VALUES = { new BigDecimal("0.30000000000000001"), new BigDecimal("0.29999999999999999"),
      new BigDecimal("0.299999999999999995"), new BigDecimal("0.3"), new BigDecimal(0.3d), new BigDecimal("0.31"),
      new BigDecimal("0.29"), new BigDecimal(Math.nextUp(0.3d)), new BigDecimal(Math.nextDown(0.3d)) };
  private static final String[]     TYPES  = { "N", "I", "C" };

  @Override
  protected void beginTest() {
    for (final String type : TYPES) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".m DECIMAL");
      database.command("sql", "CREATE PROPERTY " + type + ".d DOUBLE");
      database.command("sql", "CREATE PROPERTY " + type + ".j INTEGER");
    }
    database.command("sql", "CREATE INDEX ON I (m) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON C (m, j) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : TYPES)
        for (int k = 0; k < VALUES.length; k++)
          database.newVertex(type).set("k", k, "m", VALUES[k], "d", 0.3d, "j", k % 2).save();
    });
  }

  @Test
  void orderingAgreesWithEquality() {
    assertThat(Type.equalsLooserThanOrder(VALUES[0], 0.3d)).isTrue();
    assertThat(Type.equalsLooserThanOrder(0.3d, VALUES[4])).isTrue();
    assertThat(Type.equalsLooserThanOrder(VALUES[2], 0.3d)).isFalse();
    assertThat(Type.equalsLooserThanOrder(VALUES[5], 0.3d)).isFalse();
    assertThat(Type.equalsLooserThanOrder(VALUES[7], 0.3d)).isFalse();
  }

  @Test
  void sqlScanAndIndexAgree() {
    for (final String type : TYPES) {
      assertThat(sql(type, "m = ?")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m = 0.3")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m > ?")).as(type).containsExactly(5, 7);
      assertThat(sql(type, "m < ?")).as(type).containsExactly(2, 6, 8);
      assertThat(sql(type, "m >= ?")).as(type).containsExactly(0, 1, 3, 4, 5, 7);
      assertThat(sql(type, "m <= ?")).as(type).containsExactly(0, 1, 2, 3, 4, 6, 8);
      assertThat(sql(type, "m <> ?")).as(type).containsExactly(2, 5, 6, 7, 8);
      assertThat(sql(type, "m >= ? AND m <= ?")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m BETWEEN ? AND ?")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m IN [?, 0.1]")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m > d")).as(type).containsExactly(5, 7);
      assertThat(sql(type, "m = d")).as(type).containsExactly(0, 1, 3, 4);
      assertThat(sql(type, "m = ? AND j = 0")).as(type).containsExactly(0, 4);
    }
  }

  @Test
  void cypherScanAndIndexAgree() {
    // openCypher compares a DECIMAL with a DOUBLE in double precision, so the 18 digit value equals 0.3 there
    for (final String type : TYPES) {
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m = $p RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m = 0.3 RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4);
      assertThat(cypher("MATCH (n:" + type + " {m: 0.3}) RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m IN [$p, 0.1] RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m > $p RETURN n.k AS k")).as(type).containsExactly(5, 7);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m >= $p RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4, 5, 7);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m < $p RETURN n.k AS k")).as(type).containsExactly(6, 8);
      assertThat(cypher("MATCH (n:" + type + ") WHERE n.m <= $p RETURN n.k AS k")).as(type).containsExactly(0, 1, 2, 3, 4, 6, 8);
      assertThat(cypher("MATCH (n:" + type + " {m: 0.3, j: 0}) RETURN n.k AS k")).as(type).containsExactly(0, 2, 4);
    }
  }

  private List<Integer> sql(final String type, final String where) {
    final int parameters = where.length() - where.replace("?", "").length();
    final Object[] values = new Object[parameters];
    for (int i = 0; i < parameters; i++)
      values[i] = 0.3d;
    return ks(database.query("sql", "SELECT k FROM " + type + " WHERE " + where + " ORDER BY k", values));
  }

  private List<Integer> cypher(final String match) {
    return ks(database.query("opencypher", match + " ORDER BY k", Map.of("p", 0.3d)));
  }

  private static List<Integer> ks(final ResultSet rs) {
    final List<Integer> ks = new ArrayList<>();
    try (rs) {
      while (rs.hasNext())
        ks.add(rs.next().<Integer>getProperty("k"));
    }
    return ks;
  }
}
