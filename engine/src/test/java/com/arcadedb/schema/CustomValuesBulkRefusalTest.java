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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The custom values of a property set in one step (issue #14831) are refused as a whole when the principal may not change the
 * schema. Set one by one, each value reached the refusal handler of {@link DocumentType#createProperty} with that refusal, which the
 * schema load relies on to keep what it cannot restore (issue #11301): set in one step, each value still does, and nothing is set.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CustomValuesBulkRefusalTest {
  private static final String DATABASE_PATH = "target/databases/test-custom-values-bulk-refusal";

  private Database database;

  @BeforeEach
  void createDatabase() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    database = new DatabaseFactory(DATABASE_PATH).setSecurity(db -> {
    }).create();
  }

  @AfterEach
  void dropDatabase() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void aSchemaRefusalReachesTheHandlerForEveryValueAndSetsNone() {
    final LocalProperty property = (LocalProperty) database.getSchema().createDocumentType("T").createProperty("p", Type.STRING);
    property.setCustomValue("kept", "k");

    final Map<String, Object> values = new LinkedHashMap<>();
    values.put("a", 1);
    values.put("kept", null);
    values.put("b", 2);

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(readOnlyPrincipal());

    final List<String> reported = new ArrayList<>();
    final List<RuntimeException> refusals = new ArrayList<>();
    property.setCustomValues(values, (key, refusal) -> {
      reported.add(key);
      refusals.add(refusal);
    });
    assertThat(reported).containsExactly("a", "kept", "b");
    assertThat(refusals).allMatch(refusal -> refusal instanceof SecurityException);

    // Without a handler the refusal is thrown
    assertThatThrownBy(() -> property.setCustomValues(values, null)).isInstanceOf(SecurityException.class);

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    assertThat(property.getCustomKeys()).containsExactly("kept");
  }

  /** A principal allowed to read the database and nothing else on it, and everything on every file. */
  private static SecurityDatabaseUser readOnlyPrincipal() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "read-only-user";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return false;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
