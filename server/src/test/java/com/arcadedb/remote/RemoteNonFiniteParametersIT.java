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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code NaN} or infinite FLOAT / DOUBLE sent by the HTTP {@link RemoteDatabase} as a statement parameter or in a {@code save()} is
 * stored as that number, as the embedded API stores it: it used to be sent as JSON {@code null} and stored as null, with no error.
 * The value is checked on the server's own database, so the check does not depend on how the client reads the number back.
 */
class RemoteNonFiniteParametersIT extends BaseGraphServerTest {
  private RemoteDatabase remote;

  @Override
  protected String getDatabaseName() {
    return "nonfiniteparams";
  }

  @BeforeEach
  void connect() {
    remote = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    remote.command("sql", "CREATE DOCUMENT TYPE NF");
    remote.command("sql", "CREATE PROPERTY NF.d DOUBLE");
    remote.command("sql", "CREATE PROPERTY NF.f FLOAT");
  }

  @AfterEach
  void disconnect() {
    if (remote != null)
      remote.close();
  }

  @Test
  void aStatementParameterIsStoredAsTheNonFiniteNumber() {
    remote.command("sql", "INSERT INTO NF SET k = 'param', d = :d, f = :f, free = :d, items = :items",
        Map.of("d", Double.NaN, "f", Float.NEGATIVE_INFINITY, "items", List.of(1.5d, Double.POSITIVE_INFINITY)));

    final Result row = serverRow("param");
    assertThat((Double) row.getProperty("d")).isNaN();
    assertThat(row.<Float>getProperty("f")).isEqualTo(Float.NEGATIVE_INFINITY);
    assertThat((Double) row.getProperty("free")).isNaN();
    assertThat(row.<List<Object>>getProperty("items")).containsExactly(1.5d, Double.POSITIVE_INFINITY);
  }

  @Test
  void aSavedDocumentKeepsTheNonFiniteNumber() {
    remote.transaction(() -> {
      final MutableDocument doc = remote.newDocument("NF");
      doc.set("k", "saved").set("d", Double.POSITIVE_INFINITY).set("f", Float.NaN).set("free", Double.NEGATIVE_INFINITY);
      doc.save();
    });

    final Result row = serverRow("saved");
    assertThat(row.<Double>getProperty("d")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat((Float) row.getProperty("f")).isNaN();
    assertThat(row.<Double>getProperty("free")).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  @Test
  void aNonFiniteNumberIsComparedAsTheNumberItIs() {
    remote.command("sql", "INSERT INTO NF SET k = 'cmp', d = :d", Map.of("d", Double.POSITIVE_INFINITY));

    try (final ResultSet rs = remote.query("sql", "SELECT count(*) AS c FROM NF WHERE k = 'cmp' AND d = :d",
        Map.of("d", Double.POSITIVE_INFINITY))) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
    try (final ResultSet rs = remote.query("sql", "SELECT count(*) AS c FROM NF WHERE k = 'cmp' AND d = :d",
        Map.of("d", Double.NEGATIVE_INFINITY))) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(0L);
    }
  }

  @Test
  void aNonFiniteElementOfAnArrayParameterIsStoredAsTheNumber() {
    remote.command("sql", "INSERT INTO NF SET k = 'arrays', doubles = :doubles, floats = :floats, objects = :objects",
        Map.of("doubles", new double[] { 1.5d, Double.NaN, Double.NEGATIVE_INFINITY }, "floats", new float[] { Float.POSITIVE_INFINITY, 2.5f },
            "objects", new Object[] { 1.5d, Double.POSITIVE_INFINITY }));

    final Result row = serverRow("arrays");
    final List<Object> doubles = row.getProperty("doubles");
    assertThat(doubles).hasSize(3);
    assertThat(doubles.get(0)).isEqualTo(1.5d);
    assertThat((Double) doubles.get(1)).isNaN();
    assertThat(doubles.get(2)).isEqualTo(Double.NEGATIVE_INFINITY);
    final List<Object> floats = row.getProperty("floats");
    assertThat(floats).hasSize(2);
    assertThat(floats.get(0)).isEqualTo(Float.POSITIVE_INFINITY);
    assertThat(((Number) floats.get(1)).floatValue()).isEqualTo(2.5f);
    assertThat(row.<List<Object>>getProperty("objects")).containsExactly(1.5d, Double.POSITIVE_INFINITY);
  }

  private Result serverRow(final String key) {
    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet rs = database.query("sql", "SELECT FROM NF WHERE k = :k", Map.of("k", key))) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next();
    }
  }
}
