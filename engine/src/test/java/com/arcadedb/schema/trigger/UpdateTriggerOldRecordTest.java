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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The documentation gives an UPDATE trigger the record as it was before the update: {@code $oldRecord} in a SQL body, {@code oldRecord}
 * in a JavaScript body and the third argument of {@code JavaTrigger.execute()}, null for the other events. The adapter passed null
 * for every update, so {@code $oldRecord.name} was null and {@code oldRecord} was undefined.
 */
class UpdateTriggerOldRecordTest extends TestHelper {
  static final List<String> SEEN = new ArrayList<>();

  public static class RecordingTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      SEEN.add(((Document) record).getString("name") + "<-" + (oldRecord == null ? "null" : ((Document) oldRecord).getString("name")));
      return true;
    }
  }

  @BeforeEach
  void createSchema() {
    SEEN.clear();
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE Audit");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET name = 'a'"));
  }

  @Test
  void sqlTriggersSeeTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tb BEFORE UPDATE ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Audit SET k = \"before\", o = $oldRecord.name, n = $record.name'");
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Audit SET k = \"after\", o = $oldRecord.name, n = $record.name'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'before'")).isEqualTo("a->b");
    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'after'")).isEqualTo("a->b");
  }

  @Test
  void javaScriptTriggersSeeTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tj AFTER UPDATE ON TYPE P EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"INSERT INTO Audit SET k = ?, o = ?, n = ?\", \"js\", oldRecord.get(\"name\"), record.get(\"name\"))'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'js'")).isEqualTo("a->b");
  }

  @Test
  void javaTriggersGetTheRecordBeforeTheUpdateAsTheirThirdArgument() {
    database.command("sql", "CREATE TRIGGER tjava AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(SEEN).containsExactly("b<-a");
  }

  @Test
  void aRecordCreatedByTheSameTransactionIsSeenAsItWasBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tjava AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO P SET name = 'x'");
      database.command("sql", "UPDATE P SET name = 'y' WHERE name = 'x'");
    });

    assertThat(SEEN).containsExactly("y<-x");
  }

  @Test
  void createTriggersHaveNoRecordBefore() {
    database.command("sql", "CREATE TRIGGER tc AFTER CREATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET name = 'n'"));

    assertThat(SEEN).containsExactly("n<-null");
  }

  private String audit(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final var row = rs.next();
      return row.<String>getProperty("o") + "->" + row.<String>getProperty("n");
    }
  }
}
