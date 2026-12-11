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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

class ImportDatabaseStatementTestParserTest extends AbstractParserTest {

  @Test
  void plain() {
    checkRightSyntax("IMPORT DATABASE http://www.foo.bar");
    checkRightSyntax("import database http://www.foo.bar");
    checkRightSyntax("IMPORT DATABASE https://www.foo.bar");
    checkRightSyntax("IMPORT DATABASE file:///foo/bar/");
    checkRightSyntax("IMPORT DATABASE http://www.foo.bar WITH forceDatabaseCreate = true");
    checkRightSyntax("IMPORT DATABASE http://www.foo.bar WITH forceDatabaseCreate = true, commitEvery = 10000");

    checkWrongSyntax("import database file:///foo/bar/ foo bar");
    checkWrongSyntax("import database http://www.foo.bar asdf ");
    checkWrongSyntax("IMPORT DATABASE https://www.foo.bar asd ");
  }

  /**
   * Regression test for GitHub issue #1552.
   * IMPORT DATABASE should allow optional URL when vertices/edges files are specified.
   */
  @Test
  void regressionIssue1552OptionalUrl() {
    // URL should be optional when using vertices/edges settings
    checkRightSyntax("IMPORT DATABASE WITH vertices=\"file://vertices.csv\"");
    checkRightSyntax("IMPORT DATABASE WITH vertices=\"file://vertices.csv\", verticesFileType=csv, typeIdProperty=Id");
    checkRightSyntax(
        """
        IMPORT DATABASE WITH vertices="file://vertices.csv", verticesFileType=csv, typeIdProperty=Id, \
        edges="file://edges.csv", edgesFileType=csv, edgeFromField="From", edgeToField="To"\
        """);
  }

  /**
   * Regression test for issue #6087: {@code copy()} only carried the URL over, so every {@code WITH ...} setting was
   * silently dropped by the copy. Same defect {@code BackupDatabaseStatement} had (#6080).
   */
  @Test
  void copyKeepsTheWithSettings() {
    final SimpleNode parsed = checkRightSyntax("IMPORT DATABASE http://www.foo.bar WITH forceDatabaseCreate = true, commitEvery = 10000");
    assertThat(parsed).isInstanceOf(ImportDatabaseStatement.class);

    final ImportDatabaseStatement original = (ImportDatabaseStatement) parsed;
    assertThat(renderSettings(original)).containsOnly(entry("forceDatabaseCreate", "true"), entry("commitEvery", "10000"));

    final ImportDatabaseStatement copy = (ImportDatabaseStatement) original.copy();

    assertThat(renderSettings(copy)).isEqualTo(renderSettings(original));
    assertThat(copy.url).isEqualTo(original.url);
  }

  @Test
  void copyOfAStatementWithoutSettingsKeepsAnEmptyMap() {
    final SimpleNode parsed = checkRightSyntax("IMPORT DATABASE http://www.foo.bar");
    final ImportDatabaseStatement original = (ImportDatabaseStatement) parsed;
    assertThat(original.settings).isEmpty();

    final ImportDatabaseStatement copy = (ImportDatabaseStatement) original.copy();

    assertThat(copy.settings).isEmpty();
    assertThat(copy.url).isEqualTo(original.url);
  }

  /**
   * Regression test for issue #14240: a setting written as a JSON literal evaluates to a {@code Map} or a {@code List}, and the
   * importer was handed its {@code toString()} ({@code {F=[{@type=My Type/1}]}}), which is not JSON. The value must reach the
   * importer as the JSON that was written, whatever its keys and values hold.
   */
  @Test
  void aMapSettingValueReachesTheImporterAsJson() {
    final String value = importerValue("IMPORT DATABASE file:///foo.json WITH mapping = {\"F\": [{\"@cat\": \"v\", \"@type\": \"My Type/1\"}]}",
        "mapping");

    final JSONObject mapping = new JSONObject(value);
    final JSONObject first = mapping.getJSONArray("F").getJSONObject(0);
    assertThat(first.getString("@cat")).isEqualTo("v");
    assertThat(first.getString("@type")).isEqualTo("My Type/1");
  }

  @Test
  void aListSettingValueReachesTheImporterAsJson() {
    final String value = importerValue("IMPORT DATABASE file:///foo.json WITH mapping = [\"a b\", \"c/d, e\", {\"k\": \"v=1\"}]", "mapping");

    final JSONArray list = new JSONArray(value);
    assertThat(list.length()).isEqualTo(3);
    assertThat(list.getString(0)).isEqualTo("a b");
    assertThat(list.getString(1)).isEqualTo("c/d, e");
    assertThat(list.getJSONObject(2).getString("k")).isEqualTo("v=1");
  }

  @Test
  void aScalarSettingValueKeepsItsText() {
    final String statement = "IMPORT DATABASE file:///foo.json WITH commitEvery = 10000, forceDatabaseCreate = true, typeIdProperty = \"Id\"";

    assertThat(importerValue(statement, "commitEvery")).isEqualTo("10000");
    assertThat(importerValue(statement, "forceDatabaseCreate")).isEqualTo("true");
    assertThat(importerValue(statement, "typeIdProperty")).isEqualTo("Id");
  }

  /** The text {@code executeSimple} hands the importer for the setting {@code name} of {@code sql}. */
  private String importerValue(final String sql, final String name) {
    final ImportDatabaseStatement statement = (ImportDatabaseStatement) checkRightSyntax(sql);
    for (final Map.Entry<Expression, Expression> entry : statement.settings.entrySet())
      if (name.equals(entry.getKey().toString()))
        return ImportDatabaseStatement.settingValueToString(entry.getValue().execute((Identifiable) null, new BasicCommandContext()),
            entry.getValue());
    throw new AssertionError("The statement has no setting '" + name + "'");
  }

  /**
   * Renders the settings the way {@code executeSimple} consumes them: the setting name read back with
   * {@code toString()} against the rendered value. The key is built as {@code new Expression(Identifier)} - never
   * the raw-{@code value} shape this used to read (issue #6409, item 1) - so {@code toString()} is how every one of
   * the five {@code WITH}-settings statements recovers it now.
   */
  private static Map<String, String> renderSettings(final ImportDatabaseStatement statement) {
    final Map<String, String> rendered = new HashMap<>();
    for (final Map.Entry<Expression, Expression> entry : statement.settings.entrySet())
      rendered.put(entry.getKey().toString(), entry.getValue().toString());
    return rendered;
  }
}
