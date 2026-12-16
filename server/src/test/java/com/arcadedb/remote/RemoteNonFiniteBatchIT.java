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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code NaN} or infinite FLOAT / DOUBLE sent by {@link RemoteGraphBatch} is stored as that number, as the same value sent as a
 * statement parameter is (issue #14225 fixed the command route and {@code save()}, issue #15232 the bulk loader). The writer used
 * to append the Java text of the number, a bare {@code NaN} token that the server reads as the STRING "NaN": an undeclared property
 * was stored as a STRING, and an ARRAY_OF_FLOATS holding one NaN failed the whole batch. The value is checked on the server's own
 * database, so the check does not depend on how the client reads the number back.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RemoteNonFiniteBatchIT extends BaseGraphServerTest {
  private RemoteDatabase remote;

  @Override
  protected String getDatabaseName() {
    return "nonfinitebatch";
  }

  @BeforeEach
  void connect() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    remote.command("sql", "CREATE VERTEX TYPE VB");
    remote.command("sql", "CREATE PROPERTY VB.dd DOUBLE");
    remote.command("sql", "CREATE PROPERTY VB.ff ARRAY_OF_FLOATS");
    remote.command("sql", "CREATE EDGE TYPE EB");
  }

  @AfterEach
  void disconnect() {
    if (remote != null)
      remote.close();
  }

  @Test
  void anUndeclaredNonFinitePropertyIsStoredAsTheNumberTheCommandRouteStores() {
    final Object[] values = { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Float.NaN, Float.POSITIVE_INFINITY,
        Float.NEGATIVE_INFINITY };

    try (final RemoteGraphBatch batch = remote.batch().build()) {
      for (int i = 0; i < values.length; i++)
        batch.createVertex("VB", "k", "batch-" + i, "u", values[i], "dd", values[i]);
    }
    for (int i = 0; i < values.length; i++)
      remote.command("sql", "INSERT INTO VB SET k = :k, u = :v, dd = :v", Map.of("k", "command-" + i, "v", values[i]));

    for (int i = 0; i < values.length; i++) {
      final Result viaBatch = serverRow("batch-" + i);
      final Result viaCommand = serverRow("command-" + i);

      assertThat(viaBatch.<Object>getProperty("u")).isInstanceOf(values[i].getClass());
      assertThat(viaBatch.<Object>getProperty("u")).isEqualTo(viaCommand.<Object>getProperty("u"));
      assertThat(viaBatch.<Object>getProperty("dd")).isInstanceOf(Double.class);
      assertThat(viaBatch.<Object>getProperty("dd")).isEqualTo(viaCommand.<Object>getProperty("dd"));
      assertThat(serverType("batch-" + i, "u")).isEqualTo(serverType("command-" + i, "u"));
    }
  }

  @Test
  void anArrayHoldingANonFiniteElementLoadsAsTheArray() {
    try (final RemoteGraphBatch batch = remote.batch().build()) {
      batch.createVertex("VB", "k", "floats", "ff", new float[] { 1f, Float.NaN, Float.NEGATIVE_INFINITY },
          "uf", new float[] { 1f, Float.NaN });
      batch.createVertex("VB", "k", "doubles", "ff", new float[] { 1f, 2f }, "ud", new double[] { Double.POSITIVE_INFINITY, 1.5d });
      batch.createVertex("VB", "k", "boxed", "uo", new Object[] { 1.5d, Double.NaN }, "ul", List.of(Float.POSITIVE_INFINITY, 2.5d));
    }

    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet rs = database.query("sql", "SELECT FROM VB WHERE k = 'floats'")) {
      final Result row = rs.next();
      assertThat(serverType("floats", "ff")).isEqualTo(Type.ARRAY_OF_FLOATS);
      final float[] ff = row.getProperty("ff");
      assertThat(ff).hasSize(3);
      assertThat(ff[0]).isEqualTo(1f);
      assertThat(ff[1]).isNaN();
      assertThat(ff[2]).isEqualTo(Float.NEGATIVE_INFINITY);
      final List<Object> uf = row.getProperty("uf");
      assertThat(uf).hasSize(2);
      assertThat(((Number) uf.get(0)).floatValue()).isEqualTo(1f);
      assertThat(((Number) uf.get(1)).floatValue()).isNaN();
    }
    final Result doubles = serverRow("doubles");
    final List<Object> ud = doubles.getProperty("ud");
    assertThat(ud).hasSize(2);
    assertThat(ud.get(0)).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(((Number) ud.get(1)).doubleValue()).isEqualTo(1.5d);
    final Result boxed = serverRow("boxed");
    final List<Object> uo = boxed.getProperty("uo");
    assertThat(((Number) uo.get(0)).doubleValue()).isEqualTo(1.5d);
    assertThat((Double) uo.get(1)).isNaN();
    final List<Object> ul = boxed.getProperty("ul");
    assertThat(ul.get(0)).isEqualTo(Float.POSITIVE_INFINITY);
    assertThat(((Number) ul.get(1)).doubleValue()).isEqualTo(2.5d);
  }

  @Test
  void aNonFiniteEdgePropertyIsStoredAsTheNumber() {
    try (final RemoteGraphBatch batch = remote.batch().build()) {
      final String a = batch.createVertex("VB", "k", "a");
      final String b = batch.createVertex("VB", "k", "b");
      batch.createEdge("EB", a, b, "w", Double.POSITIVE_INFINITY, "q", Float.NaN);
    }

    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet rs = database.query("sql", "SELECT w, q FROM EB")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("w")).isInstanceOf(Double.class).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(row.<Object>getProperty("q")).isInstanceOf(Float.class);
      assertThat((Float) row.getProperty("q")).isNaN();
    }
  }

  @Test
  void aStringThatSaysNaNStaysAString() {
    try (final RemoteGraphBatch batch = remote.batch().build()) {
      batch.createVertex("VB", "k", "text", "u", "NaN");
    }

    assertThat(serverRow("text").<Object>getProperty("u")).isEqualTo("NaN");
  }

  private Result serverRow(final String key) {
    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet rs = database.query("sql", "SELECT FROM VB WHERE k = :k", Map.of("k", key))) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next();
    }
  }

  private Type serverType(final String key, final String property) {
    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet rs = database.query("sql", "SELECT FROM VB WHERE k = :k", Map.of("k", key))) {
      assertThat(rs.hasNext()).isTrue();
      return Type.getTypeByValue(rs.next().getProperty(property));
    }
  }
}
