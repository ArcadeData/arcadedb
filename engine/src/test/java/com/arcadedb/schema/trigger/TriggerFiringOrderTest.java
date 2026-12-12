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
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalDocumentType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The documentation says that when several triggers exist for the same event on the same type they execute in alphabetical order by
 * trigger name. They fired in the order they were created (and, after a reopen, in the iteration order of the schema's trigger
 * HashMap). Issue #14382.
 */
class TriggerFiringOrderTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE P").close();
    database.command("sql", "CREATE DOCUMENT TYPE Log").close();
  }

  private void createLoggingTrigger(final String name, final String timing, final String event) {
    database.command("sql", "CREATE TRIGGER " + name + " " + timing + " " + event + " ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Log SET t = \"" + name + "\"'").close();
  }

  /**
   * The names the triggers logged, in the order they fired. ORDER BY @rid is that order because Log is a document type with one
   * bucket (TYPE_DEFAULT_BUCKETS defaults to 1), so its RIDs grow with each insert: a type with several buckets would interleave
   * them and this would no longer pin the firing order.
   */
  private List<String> fired() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT t FROM Log ORDER BY @rid")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("t"));
    }
    return names;
  }

  @Test
  void triggersFireInAlphabeticalOrderWhateverTheCreationOrder() {
    createLoggingTrigger("m5", "AFTER", "CREATE");
    createLoggingTrigger("z9", "AFTER", "CREATE");
    createLoggingTrigger("a1", "AFTER", "CREATE");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

    assertThat(fired()).containsExactly("a1", "m5", "z9");
  }

  @Test
  void beforeTriggersFireInAlphabeticalOrderToo() {
    createLoggingTrigger("zb", "BEFORE", "UPDATE");
    createLoggingTrigger("ab", "BEFORE", "UPDATE");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

    database.transaction(() -> database.command("sql", "UPDATE P SET x = 2").close());

    assertThat(fired()).containsExactly("ab", "zb");
  }

  @Test
  void theOrderSurvivesAReopen() {
    // A reopen registers the triggers in the iteration order of the schema's HashMaps keyed by name, not in creation order.
    // These names come back in a non-alphabetical order there (without the fix they fired as zeta, mid, alpha), so the test
    // cannot pass by the coincidence of the hash order, as m5/z9/a1 did
    createLoggingTrigger("mid", "AFTER", "CREATE");
    createLoggingTrigger("zeta", "AFTER", "CREATE");
    createLoggingTrigger("alpha", "AFTER", "CREATE");

    reopenDatabase();
    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

    assertThat(fired()).containsExactly("alpha", "mid", "zeta");
  }

  @Test
  void everyWriteEventKeepsTheOrderAfterAReopen() {
    // Every registerListener overload orders the trigger listeners, not only the AFTER CREATE one
    for (final String event : new String[] { "CREATE", "UPDATE", "DELETE" })
      for (final String timing : new String[] { "BEFORE", "AFTER" }) {
        final String suffix = timing.charAt(0) + event.substring(0, 1);
        createLoggingTrigger("zeta" + suffix, timing, event);
        createLoggingTrigger("mid" + suffix, timing, event);
        createLoggingTrigger("alpha" + suffix, timing, event);
      }

    reopenDatabase();
    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());
    database.transaction(() -> database.command("sql", "UPDATE P SET x = 2").close());
    database.transaction(() -> database.command("sql", "DELETE FROM P").close());

    assertThat(fired()).containsExactly(//
        "alphaBC", "midBC", "zetaBC", "alphaAC", "midAC", "zetaAC",//
        "alphaBU", "midBU", "zetaBU", "alphaAU", "midAU", "zetaAU",//
        "alphaBD", "midBD", "zetaBD", "alphaAD", "midAD", "zetaAD");
  }

  @Test
  void readTriggersKeepTheOrderAfterAReopen() {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("P").set("x", 1).save().getIdentity());
    for (final String timing : new String[] { "BEFORE", "AFTER" }) {
      final String suffix = timing.charAt(0) + "R";
      createLoggingTrigger("zeta" + suffix, timing, "READ");
      createLoggingTrigger("mid" + suffix, timing, "READ");
      createLoggingTrigger("alpha" + suffix, timing, "READ");
    }

    reopenDatabase();
    database.transaction(() -> database.lookupByRID(rid[0], true).asDocument().get("x"));

    assertThat(fired()).containsExactly("alphaBR", "midBR", "zetaBR", "alphaAR", "midAR", "zetaAR");
  }

  @Test
  void theOrderIsByCodePointSoUppercaseComesFirst() {
    createLoggingTrigger("a1", "AFTER", "CREATE");
    createLoggingTrigger("Z1", "AFTER", "CREATE");
    createLoggingTrigger("B1", "AFTER", "CREATE");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

    assertThat(fired()).containsExactly("B1", "Z1", "a1");
  }

  @Test
  void aRecreatedTriggerTakesItsPlaceByName() {
    createLoggingTrigger("a1", "AFTER", "CREATE");
    createLoggingTrigger("m5", "AFTER", "CREATE");
    createLoggingTrigger("z9", "AFTER", "CREATE");

    database.command("sql", "DROP TRIGGER a1").close();
    createLoggingTrigger("a1", "AFTER", "CREATE");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

    assertThat(fired()).containsExactly("a1", "m5", "z9");
  }

  @Test
  void aListenerThatIsNotATriggerKeepsItsRegistrationPlace() {
    // Only the triggers are ordered by name: any other listener of the registry is appended where it was registered, and the
    // triggers sort among themselves around it
    createLoggingTrigger("m5", "AFTER", "CREATE");
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("P");
    final List<String> apiCalls = new ArrayList<>();
    final AfterRecordCreateListener apiListener = record -> {
      apiCalls.add("api");
      database.newDocument("Log").set("t", "api").save();
    };
    type.getTriggerEvents().registerListener(apiListener);
    try {
      createLoggingTrigger("z9", "AFTER", "CREATE");
      createLoggingTrigger("a1", "AFTER", "CREATE");

      database.transaction(() -> database.command("sql", "INSERT INTO P SET x = 1").close());

      assertThat(apiCalls).containsExactly("api");
      assertThat(fired()).containsExactly("a1", "m5", "api", "z9");
    } finally {
      type.getTriggerEvents().unregisterListener(apiListener);
    }
  }
}
