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
package com.arcadedb.integration.importer;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A JSONL import sets the custom values of a type and of a property each in one step (issue #14831): all of them are restored,
 * and they survive a reopen.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JsonlImportCustomValuesTest {
  private static final String DATABASE_PATH = "target/databases/jsonl-import-custom-values";
  private static final String JSONL_PATH    = "target/databases/jsonl-import-custom-values.jsonl";

  @BeforeEach
  @AfterEach
  void clean() {
    TestHelper.checkActiveDatabases();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    new File(JSONL_PATH).delete();
  }

  @Test
  void theCustomValuesOfATypeAndOfAPropertyAreAllRestored() throws Exception {
    final File file = new File(JSONL_PATH);
    file.getParentFile().mkdirs();
    Files.writeString(file.toPath(), "{\"t\":\"schema\",\"c\":{\"settings\":{\"zoneId\":\"UTC\",\"dateFormat\":\"yyyy-MM-dd\","
        + "\"dateTimeFormat\":\"yyyy-MM-dd HH:mm:ss\"},\"types\":{"
        + "\"T\":{\"type\":\"d\",\"parents\":[],\"properties\":{"
        + "\"p\":{\"type\":\"STRING\",\"custom\":{\"label\":\"Name\",\"weight\":3,\"flag\":true}}},"
        + "\"indexes\":{},\"custom\":{\"owner\":\"sales\",\"version\":2,\"tags\":[\"a\",\"b\"]}}}}}\n");

    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.command("sql", "IMPORT DATABASE file://" + file.getAbsolutePath()).close();
      assertRestored(database);
    }

    try (final Database database = new DatabaseFactory(DATABASE_PATH).open()) {
      assertRestored(database);
      database.drop();
    }
  }

  private static void assertRestored(final Database database) {
    final DocumentType type = database.getSchema().getType("T");
    assertThat(type.getCustomKeys()).containsExactlyInAnyOrder("owner", "version", "tags");
    assertThat(type.getCustomValue("owner")).isEqualTo("sales");
    assertThat(((Number) type.getCustomValue("version")).intValue()).isEqualTo(2);

    final Property property = type.getProperty("p");
    assertThat(property.getCustomKeys()).containsExactlyInAnyOrder("label", "weight", "flag");
    assertThat(property.getCustomValue("label")).isEqualTo("Name");
    assertThat(((Number) property.getCustomValue("weight")).intValue()).isEqualTo(3);
    assertThat(property.getCustomValue("flag")).isEqualTo(true);
  }
}
