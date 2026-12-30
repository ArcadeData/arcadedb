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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** The creator of a trigger is an optional field of its definition, which an embedded database never fills. */
class TriggerCreatorFieldTest extends TestHelper {
  @Test
  void theCreatorSurvivesARoundTrip() {
    final TriggerImpl trigger = new TriggerImpl("T", Trigger.TriggerTiming.AFTER, Trigger.TriggerEvent.CREATE, "S", Trigger.ActionType.SQL,
        "SELECT 1");
    assertThat(trigger.toJSON().has("creator")).isFalse();
    assertThat(TriggerImpl.fromJSON(trigger.toJSON()).getCreator()).isNull();

    trigger.setCreator("bob");
    final JSONObject json = trigger.toJSON();
    assertThat(json.getString("creator")).isEqualTo("bob");
    assertThat(TriggerImpl.fromJSON(json).getCreator()).isEqualTo("bob");
    assertThat(TriggerImpl.fromJSON(new JSONObject(json.toString())).toJSON().toString()).isEqualTo(json.toString());
  }

  @Test
  void anEmbeddedDatabaseRecordsNoCreatorAndRunsTheBody() {
    database.command("sql", "CREATE DOCUMENT TYPE S").close();
    database.command("sql", "CREATE DOCUMENT TYPE Log").close();
    final TriggerImpl definition = new TriggerImpl("T", Trigger.TriggerTiming.AFTER, Trigger.TriggerEvent.CREATE, "S",
        Trigger.ActionType.SQL, "INSERT INTO Log SET name = $record.name");
    // The schema records who creates it, not what the definition says
    definition.setCreator("bob");
    database.getSchema().createTrigger(definition);
    assertThat(database.getSchema().getTrigger("T").getCreator()).isNull();

    reopenDatabase();
    assertThat(database.getSchema().getTrigger("T").getCreator()).isNull();
    database.transaction(() -> database.newDocument("S").set("name", "a").save());
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS n FROM Log")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
  }
}
