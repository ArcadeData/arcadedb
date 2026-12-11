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
import com.arcadedb.database.Database;
import com.arcadedb.database.Record;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.schema.trigger.TriggerExecutionException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code CREATE TRIGGER ... EXECUTE JAVA} naming a class that cannot be loaded is refused when the listener is registered, which was
 * after the trigger had been stored in the schema: the statement failed and the trigger stayed, so the name was taken and
 * {@code DROP TRIGGER} was needed to create it again.
 */
class CreateTriggerRefusedLeavesNothingTest extends TestHelper {

  @Test
  void aJavaTriggerWhoseClassCannotBeLoadedIsNotLeftInTheSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();

    assertThatThrownBy(() -> database.command("sql", "CREATE TRIGGER tg AFTER CREATE ON TYPE T EXECUTE JAVA 'no.such.Class'"))
        .isInstanceOf(TriggerExecutionException.class);

    assertThat(database.getSchema().existsTrigger("tg")).isFalse();
    assertThat(database.getSchema().getTriggersForType("T")).isEmpty();

    // the name is free: the statement with a body that works creates it
    database.command("sql", "CREATE TRIGGER tg AFTER CREATE ON TYPE T EXECUTE SQL 'SELECT 1'").close();
    assertThat(database.getSchema().existsTrigger("tg")).isTrue();

    reopenDatabase();
    assertThat(database.getSchema().existsTrigger("tg")).isTrue();
    assertThat(database.getSchema().getTrigger("tg").getActionType()).isEqualTo(Trigger.ActionType.SQL);
  }

  /**
   * A class that is found but cannot be initialized (a static initializer that throws, or a dependency missing from the classpath)
   * is refused with an {@link Error}, not with a {@link RuntimeException}: it must leave nothing behind either.
   */
  @Test
  void aJavaTriggerWhoseClassFailsToInitializeIsNotLeftInTheSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();

    assertThatThrownBy(() -> database.command("sql",
        "CREATE TRIGGER tg AFTER CREATE ON TYPE T EXECUTE JAVA '" + FailingInitializerTrigger.class.getName() + "'"))
        .isInstanceOf(Throwable.class);

    assertThat(database.getSchema().existsTrigger("tg")).isFalse();
    assertThat(database.getSchema().getTriggersForType("T")).isEmpty();

    database.command("sql", "CREATE TRIGGER tg AFTER CREATE ON TYPE T EXECUTE SQL 'SELECT 1'").close();
    assertThat(database.getSchema().existsTrigger("tg")).isTrue();
  }

  public static class FailingInitializerTrigger implements JavaTrigger {
    static {
      if (Boolean.parseBoolean("true"))
        throw new IllegalStateException("static initializer refused");
    }

    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      return true;
    }
  }
}
