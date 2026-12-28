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
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.FunctionLibraryFactory;
import com.arcadedb.function.FunctionMemberWithCreator;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The creator of a function and of its library is an optional field of the schema document: an embedded database never fills it, and the
 * rest of the document is what the versions without it write and read.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class FunctionCreatorFieldTest extends TestHelper {
  @ParameterizedTest
  @CsvSource({ "sql, SELECT :a AS r", "js, return a", "opencypher, RETURN $a AS r" })
  void theCreatorSurvivesAReadOfTheDocument(final String language, final String code) {
    database.command("sql", "DEFINE FUNCTION lib.f \"" + code + "\" PARAMETERS [a] LANGUAGE " + language).close();
    final String withoutCreators = library().toString();
    assertThat(withoutCreators).doesNotContain("creator");

    final JSONObject document = schema().toJSON();
    final JSONObject library = document.getJSONObject("functions").getJSONObject("lib");
    library.put("creator", "alice");
    library.getJSONObject("functions").getJSONObject("f").put("creator", "bob");
    read(document);
    assertThat(creatorOf(schema().getFunctionLibrary("lib"))).isEqualTo("alice");
    assertThat(creatorOf(schema().getFunction("lib", "f"))).isEqualTo("bob");
    assertThat(library().toMap()).isEqualTo(library.toMap());

    // The members the older versions know are the same, beside the new ones they ignore
    final JSONObject written = schema().toJSON();
    assertThat(written.getJSONObject("functions").getJSONObject("lib").keySet()).containsExactlyInAnyOrder("language", "functions",
        "creator");
    assertThat(LocalSchema.removeFunctionCreators(written)).isEqualTo(Set.of("lib"));
    assertThat(written.getJSONObject("functions").getJSONObject("lib").toMap()).isEqualTo(new JSONObject(withoutCreators).toMap());

    // A document saved by an older version has no creators: the function works, with none recorded
    read(written);
    assertThat(creatorOf(schema().getFunctionLibrary("lib"))).isNull();
    assertThat(creatorOf(schema().getFunction("lib", "f"))).isNull();
    assertThat(String.valueOf(schema().getFunction("lib", "f").execute("x"))).contains("x");
    assertThat(library().toMap()).isEqualTo(new JSONObject(withoutCreators).toMap());
  }

  @Test
  void aDocumentWithNoFunctionsHasNothingToRemove() {
    assertThat(LocalSchema.removeFunctionCreators(new JSONObject())).isEmpty();
    assertThat(LocalSchema.removeFunctionCreators(new JSONObject().put("functions", new JSONObject().put("a", 1)))).isEmpty();
    assertThat(LocalSchema.removeFunctionCreators(schema().toJSON())).isEmpty();
  }

  @Test
  void anEmbeddedDatabaseRecordsNoCreatorAndReplacesAnyFunction() {
    final FunctionMemberWithCreator definition = (FunctionMemberWithCreator) FunctionLibraryFactory.createLibrary(database, "own", "sql");
    // The schema records who creates it, not what the definition says
    definition.setCreator("alice");
    schema().registerFunctionLibrary((FunctionLibraryDefinition<?>) definition);
    assertThat(creatorOf(schema().getFunctionLibrary("own"))).isNull();

    database.command("sql", "DEFINE FUNCTION own.f \"SELECT 1 AS r\" LANGUAGE sql").close();
    reopenDatabase();
    assertThat(creatorOf(schema().getFunction("own", "f"))).isNull();
    database.command("sql", "DELETE FUNCTION own.f").close();
    database.command("sql", "DEFINE FUNCTION own.f \"SELECT 2 AS r\" LANGUAGE sql").close();
    assertThat(((Number) schema().getFunction("own", "f").execute()).intValue()).isEqualTo(2);
    schema().unregisterFunctionLibrary("own");
    assertThat(schema().hasFunctionLibrary("own")).isFalse();
  }

  private LocalSchema schema() {
    return (LocalSchema) database.getSchema().getEmbedded();
  }

  private JSONObject library() {
    return schema().toJSON().getJSONObject("functions").getJSONObject("lib");
  }

  private void read(final JSONObject document) {
    assertThat(schema().restoreSchemaMembersFromJSON(document, LocalSchema.SchemaMemberSource.SCHEMA_FILE)).isZero();
  }

  private static String creatorOf(final Object member) {
    return ((FunctionMemberWithCreator) member).getCreator();
  }
}
