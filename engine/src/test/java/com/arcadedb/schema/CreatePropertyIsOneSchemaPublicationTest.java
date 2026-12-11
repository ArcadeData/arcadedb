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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code CREATE PROPERTY} publishes {@code schema.json} once, as {@code CREATE TYPE} does: the property, each attribute and the CUSTOM
 * values used to be a publication of their own, so a process that died between them left the property created without the attributes
 * of the statement (no MANDATORY, no READONLY, no bound) and the retry of the statement was refused because the property exists. A
 * CUSTOM value the property refuses once it exists must not leave it behind either, and one that cannot be computed is refused before
 * it exists (issue #12809).
 * <p>
 * The moment a process death would leave on disk is read from inside the statement: the value of an attribute is computed after the
 * property exists, by a function that reads the schema file as it is at that moment.
 */
class CreatePropertyIsOneSchemaPublicationTest extends TestHelper {
  private static final AtomicReference<String>  SCHEMA_FILE_SEEN_BY_THE_STATEMENT = new AtomicReference<>();
  private static final AtomicReference<Boolean> FRAME_OPEN_WHERE_THE_PROBE_RAN    = new AtomicReference<>();

  /** Answers 100 and keeps the content of schema.json as the statement that calls it is half done. */
  public static class SchemaFileProbe extends SQLFunctionAbstract {
    public static final String NAME = "schemaFileProbe";

    public SchemaFileProbe() {
      super(NAME);
    }

    @Override
    public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
        final CommandContext context) {
      // an expression must not run under the schema write lock the frame of the statement holds: it may wait for work that needs it
      // the frame of a schema change marks the schema dirty as it opens: an expression that finds it clean runs before the frame
      FRAME_OPEN_WHERE_THE_PROBE_RAN.set(((DatabaseInternal) context.getDatabase()).getSchema().getEmbedded().isDirty());
      try {
        SCHEMA_FILE_SEEN_BY_THE_STATEMENT.set(
            Files.readString(new File(context.getDatabase().getDatabasePath(), "schema.json").toPath()));
      } catch (final IOException e) {
        throw new IllegalStateException(e);
      }
      return 100;
    }

    @Override
    public String getSyntax() {
      return NAME + "()";
    }
  }

  /**
   * Answers 100 after creating {@code T.c}, as a concurrent statement would between the check of the statement that calls it and its
   * creation of the property under the lock.
   */
  public static class ConcurrentCreation extends SQLFunctionAbstract {
    public static final String NAME = "createTcMeanwhile";

    public ConcurrentCreation() {
      super(NAME);
    }

    @Override
    public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
        final CommandContext context) {
      context.getDatabase().getSchema().getType("T").createProperty("c", Type.INTEGER);
      return 100;
    }

    @Override
    public String getSyntax() {
      return NAME + "()";
    }
  }

  @BeforeEach
  void registerProbe() {
    DefaultSQLFunctionFactory.getInstance().register(new SchemaFileProbe());
    DefaultSQLFunctionFactory.getInstance().register(new ConcurrentCreation());
    SCHEMA_FILE_SEEN_BY_THE_STATEMENT.set(null);
    FRAME_OPEN_WHERE_THE_PROBE_RAN.set(null);
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.command("sql", "CREATE PROPERTY T.a STRING").close();
  }

  @AfterEach
  void unregisterProbe() {
    DefaultSQLFunctionFactory.getInstance().unregister(SchemaFileProbe.NAME);
    DefaultSQLFunctionFactory.getInstance().unregister(ConcurrentCreation.NAME);
  }

  private static JSONObject propertiesOfT(final String schemaFile) {
    return new JSONObject(schemaFile).getJSONObject("types").getJSONObject("T").getJSONObject("properties");
  }

  @Test
  void thePropertyIsNotInTheSchemaFileWhileItsAttributesAreBeingSet() {
    final long versionBefore = database.getSchema().getEmbedded().getVersion();
    database.command("sql", "CREATE PROPERTY T.p INTEGER (MAX schemaFileProbe(), MANDATORY true)").close();

    assertThat(SCHEMA_FILE_SEEN_BY_THE_STATEMENT.get()).as("the statement ran the probe").isNotNull();
    assertThat(FRAME_OPEN_WHERE_THE_PROBE_RAN.get()).as("the expression of an attribute runs outside the schema frame").isFalse();
    assertThat(database.getSchema().getEmbedded().getVersion() - versionBefore).as("one publication for the statement").isEqualTo(1);
    assertThat(propertiesOfT(SCHEMA_FILE_SEEN_BY_THE_STATEMENT.get()).has("p"))
        .as("schema.json as a process death in the middle of the statement leaves it").isFalse();

    reopenDatabase();
    final Property p = database.getSchema().getType("T").getProperty("p");
    assertThat(p.getMax()).isEqualTo("100");
    assertThat(p.isMandatory()).isTrue();
  }

  @Test
  void aCustomValueThatCannotBeComputedLeavesNoProperty() {
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.q INTEGER CUSTOM a = 1 / 0")).isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().getType("T").existsProperty("q")).isFalse();
    reopenDatabase();
    assertThat(database.getSchema().getType("T").existsProperty("q")).isFalse();
  }

  /**
   * A CUSTOM value the property refuses once it exists (one nested deeper than a schema file can hold) used to be applied after the
   * frame's undo: the frame closed normally, published the property without the value, and the retry was refused as "already exists".
   */
  @Test
  void aCustomValueThePropertyRefusesLeavesNoProperty() throws IOException {
    final File schemaFile = new File(database.getDatabasePath(), "schema.json");
    final String before = propertiesOfT(Files.readString(schemaFile.toPath())).toString();

    List<Object> tooDeep = new ArrayList<>();
    for (int i = 0; i < SchemaValueNesting.MAX_DEPTH + 1; i++) {
      final List<Object> wrapper = new ArrayList<>();
      wrapper.add(tooDeep);
      tooDeep = wrapper;
    }
    final Map<String, Object> params = Map.of("deep", tooDeep);

    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.d INTEGER (MANDATORY true) CUSTOM nested = :deep", params))
        .isInstanceOf(SchemaException.class).hasMessageContaining("nested more than");

    assertThat(database.getSchema().getType("T").existsProperty("d")).isFalse();
    assertThat(propertiesOfT(Files.readString(schemaFile.toPath())).toString()).isEqualTo(before);
    reopenDatabase();
    assertThat(database.getSchema().getType("T").existsProperty("d")).isFalse();

    // the statement can be run again once the value is fixed
    database.command("sql", "CREATE PROPERTY T.d INTEGER (MANDATORY true) CUSTOM nested = 'flat'").close();
    assertThat(database.getSchema().getType("T").getProperty("d").getCustomValue("nested")).isEqualTo("flat");
  }

  /** IF NOT EXISTS on a property that exists answers created=false and leaves it as it was. */
  @Test
  void ifNotExistsOnAnExistingPropertyAnswersNotCreated() {
    final long versionBefore = database.getSchema().getEmbedded().getVersion();
    try (final ResultSet rs = database.command("sql", "CREATE PROPERTY T.a IF NOT EXISTS INTEGER (MANDATORY true)")) {
      final Result row = rs.next();
      assertThat(row.<Boolean>getProperty("created")).isFalse();
    }
    final Property a = database.getSchema().getType("T").getProperty("a");
    assertThat(a.getType()).isEqualTo(Type.STRING);
    assertThat(a.isMandatory()).isFalse();
    assertThat(database.getSchema().getEmbedded().getVersion()).isEqualTo(versionBefore);
  }

  /**
   * The property created by another statement between the check of IF NOT EXISTS and the creation under the lock (issue #11040): the
   * creation inside the frame finds it, the statement answers created=false, and the property the other statement created stays as it
   * created it, not dropped by the undo of this one nor given its attributes.
   */
  @Test
  void ifNotExistsAnswersNotCreatedWhenThePropertyIsCreatedMeanwhile() {
    try (final ResultSet rs = database.command("sql", "CREATE PROPERTY T.c IF NOT EXISTS INTEGER (MAX createTcMeanwhile(), MANDATORY true)")) {
      final Result row = rs.next();
      assertThat(row.<Boolean>getProperty("created")).isFalse();
    }
    reopenDatabase();
    final Property c = database.getSchema().getType("T").getProperty("c");
    assertThat(c).isNotNull();
    assertThat(c.getMax()).isNull();
    assertThat(c.isMandatory()).isFalse();
  }

  /** Without IF NOT EXISTS the same race refuses the statement, and the property the other statement created stays. */
  @Test
  void aPropertyCreatedMeanwhileRefusesTheStatementAndStays() {
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.c INTEGER (MAX createTcMeanwhile(), MANDATORY true)"))
        .isInstanceOf(AlreadyExistsException.class);

    reopenDatabase();
    final Property c = database.getSchema().getType("T").getProperty("c");
    assertThat(c).isNotNull();
    assertThat(c.getMax()).isNull();
    assertThat(c.isMandatory()).isFalse();
  }

  @Test
  void aRefusedAttributeLeavesTheSchemaFileAsItWas() throws IOException {
    final File schemaFile = new File(database.getDatabasePath(), "schema.json");
    final String before = propertiesOfT(Files.readString(schemaFile.toPath())).toString();

    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY T.r STRING (MANDATORY true, REGEXP '[')"))
        .isInstanceOf(RuntimeException.class);

    assertThat(database.getSchema().getType("T").existsProperty("r")).isFalse();
    assertThat(propertiesOfT(Files.readString(schemaFile.toPath())).toString()).isEqualTo(before);
  }

  @Test
  void aCreatedPropertyKeepsEveryAttributeAndCustomValueAfterAReopen() {
    database.command("sql", "CREATE PROPERTY T.s STRING (MANDATORY true, NOTNULL true, MIN 2, MAX 9, REGEXP '[a-z]+', READONLY true) CUSTOM unit = 'm'")
        .close();

    reopenDatabase();
    final Property s = database.getSchema().getType("T").getProperty("s");
    assertThat(s.isMandatory()).isTrue();
    assertThat(s.isNotNull()).isTrue();
    assertThat(s.getMin()).isEqualTo("2");
    assertThat(s.getMax()).isEqualTo("9");
    assertThat(s.getRegexp()).isEqualTo("[a-z]+");
    assertThat(s.isReadonly()).isTrue();
    assertThat(s.getCustomValue("unit")).isEqualTo("m");
  }
}
