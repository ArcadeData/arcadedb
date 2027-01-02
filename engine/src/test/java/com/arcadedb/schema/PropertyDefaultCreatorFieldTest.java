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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The creator of a default value is an optional field of the property, which an embedded database never fills.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PropertyDefaultCreatorFieldTest extends TestHelper {
  private static final String FIELD = "defaultCreator";

  @Test
  void onlyADefaultThatRunsAQueryOrACallHasACreator() {
    for (final String text : new String[] { "1", "'a'", "null", "true", "[1, 2]", "1 + 2", "#1:0", "{\"a\": 1}" })
      assertThat(runsCode(text)).as(text).isFalse();
    for (final String text : new String[] { "sysdate()", "uuid()", "'a'.toUpperCase()", "(SELECT 1)", "[uuid()]", "{\"a\": uuid()}",
        "1 + abs(-1)", "(#1:0).name", "ifnull(null, (SELECT 1))", "CASE WHEN true THEN uuid() ELSE 1 END" })
      assertThat(runsCode(text)).as(text).isTrue();
  }

  @Test
  void theCreatorIsKeptByTheSchemaFileAndByARename() {
    final DocumentType type = database.getSchema().createDocumentType("S");
    restore(type.createProperty("id", Type.STRING), "uuid()", "bob");
    restore(type.createProperty("plain", Type.STRING), "uuid()", null);

    reopenDatabase();
    assertThat(json("id").getString(FIELD)).isEqualTo("bob");
    assertThat(json("plain").has(FIELD)).isFalse();

    database.getSchema().getType("S").getProperty("id").rename("code");
    reopenDatabase();
    assertThat(json("code").getString(FIELD)).isEqualTo("bob");
    assertThat(json("code").getString("default")).isEqualTo("uuid()");
    // no security manager: there is no user to look up
    database.transaction(() -> assertThat(database.newDocument("S").save().getString("code")).isNotEmpty());

    database.getSchema().getType("S").getProperty("code").setDefaultValue("'fixed'");
    assertThat(json("code").has(FIELD)).isFalse();
  }

  @Test
  void theDefinitionOfAPropertyDoesNotSayWhoCreatesIt() {
    final DocumentType type = database.getSchema().createDocumentType("S");
    type.createProperty("id", new JSONObject().put("type", "STRING").put("default", "uuid()").put(FIELD, "bob"));
    assertThat(json("id").getString("default")).isEqualTo("uuid()");
    assertThat(json("id").has(FIELD)).isFalse();
  }

  @Test
  void aChangeOfTheTypeOfThePropertyKeepsTheCreator() {
    database.command("sql", "CREATE VERTEX TYPE S").close();
    restore(database.getSchema().getType("S").createProperty("n", Type.INTEGER), "abs(-1)", "bob");
    database.command("opencypher", "CREATE CONSTRAINT FOR (s:S) REQUIRE s.n IS :: INTEGER").close();
    assertThat(database.getSchema().getType("S").getProperty("n").getType()).isEqualTo(Type.LONG);
    assertThat(json("n").getString(FIELD)).isEqualTo("bob");
  }

  @Test
  void aDefaultThatCannotBeRestoredKeepsItsCreatorUntilItIsSetAgain() {
    final LocalProperty property = (LocalProperty) database.getSchema().createDocumentType("S").createProperty("id", Type.STRING);
    property.keepUnrestoredAttributes(new JSONObject().put("default", "uuid()").put(FIELD, "bob"));
    assertThat(json("id").getString(FIELD)).isEqualTo("bob");
    property.setDefaultValue("sysdate()");
    assertThat(json("id").getString("default")).isEqualTo("sysdate()");
    assertThat(json("id").has(FIELD)).isFalse();
  }

  @Test
  void anEmbeddedDatabaseRecordsNoCreatorAndEvaluatesTheDefault() {
    database.command("sql", "CREATE DOCUMENT TYPE S").close();
    database.command("sql", "CREATE PROPERTY S.id STRING (default uuid())").close();
    assertThat(json("id").has(FIELD)).isFalse();
    database.transaction(() -> database.command("sql", "INSERT INTO S SET name = 'a'").close());
    try (final ResultSet rs = database.query("sql", "SELECT id FROM S")) {
      assertThat(rs.next().<String>getProperty("id")).hasSize(36);
    }
  }

  private boolean runsCode(final String text) {
    return AbstractProperty.runsCode(new SQLAntlrParser(database).parseExpression(text));
  }

  private static void restore(final Property property, final String value, final String creator) {
    ((LocalProperty) property).restoreDefaultValue(value, creator);
  }

  private JSONObject json(final String property) {
    return database.getSchema().getType("S").getProperty(property).toJSON();
  }
}
