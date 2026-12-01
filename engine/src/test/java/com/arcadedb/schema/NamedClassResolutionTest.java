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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.serializer.BinarySerializer;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A class named by a statement or by a setting (a trigger class, a bucket selection strategy, the class a date is held as) is
 * loaded without being initialized, and a class that is not what the name is used for is refused before it is instantiated.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class NamedClassResolutionTest extends TestHelper {

  static final AtomicBoolean TRIGGER_INITIALIZED    = new AtomicBoolean();
  static final AtomicBoolean STRATEGY_INITIALIZED   = new AtomicBoolean();
  static final AtomicBoolean SETTING_INITIALIZED    = new AtomicBoolean();
  static final AtomicBoolean SERIALIZER_INITIALIZED = new AtomicBoolean();

  public static class NotATrigger {
    static {
      TRIGGER_INITIALIZED.set(true);
    }
  }

  public static class NotAStrategy {
    static {
      STRATEGY_INITIALIZED.set(true);
    }
  }

  public static class NotASetting {
    static {
      SETTING_INITIALIZED.set(true);
    }
  }

  public static class NotAnImplementation {
    static {
      SERIALIZER_INITIALIZED.set(true);
    }
  }

  @Test
  void aTriggerClassThatIsNoTriggerIsRefusedWithoutBeingInitialized() {
    database.getSchema().createDocumentType("User");

    assertThatThrownBy(() -> database.command("sql",
        "CREATE TRIGGER not_a_trigger BEFORE CREATE ON TYPE User EXECUTE JAVA '" + NotATrigger.class.getName() + "'"))
        .hasMessageContaining(NotATrigger.class.getName());
    assertThat(TRIGGER_INITIALIZED).isFalse();
  }

  @Test
  void aTriggerClassOfTheClasspathKeepsWorking() {
    database.getSchema().createDocumentType("User");

    database.command("sql", "CREATE TRIGGER java_trigger BEFORE CREATE ON TYPE User EXECUTE JAVA 'com.arcadedb.query.sql.TestJavaTrigger'");
    database.transaction(() -> database.newDocument("User").set("name", "John").save());

    assertThat(database.query("sql", "SELECT FROM User WHERE triggeredByJava = true").hasNext()).isTrue();
  }

  @Test
  void aBucketSelectionStrategyClassThatIsNoStrategyIsRefusedWithoutBeingInitialized() {
    database.getSchema().createDocumentType("User");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE User BucketSelectionStrategy `" + NotAStrategy.class.getName() + "`"))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining(NotAStrategy.class.getName());
    assertThat(STRATEGY_INITIALIZED).isFalse();
  }

  @Test
  void aBucketSelectionStrategyClassOfTheClasspathKeepsWorking() {
    final DocumentType type = database.getSchema().createDocumentType("User");

    database.command("sql", "ALTER TYPE User BucketSelectionStrategy `com.arcadedb.database.bucketselectionstrategy.ThreadBucketSelectionStrategy`");

    assertThat(type.getBucketSelectionStrategy().getName()).isEqualTo("thread");
  }

  @Test
  void aSettingClassNameIsResolvedWithoutInitializingTheClass() {
    assertThat(GlobalConfiguration.DATE_TIME_IMPLEMENTATION.coerceFromAdminCommand(NotASetting.class.getName())).isEqualTo(NotASetting.class);
    assertThat(SETTING_INITIALIZED).isFalse();

    assertThat(GlobalConfiguration.DATE_TIME_IMPLEMENTATION.coerceFromAdminCommand("java.time.LocalDateTime")).isEqualTo(LocalDateTime.class);
    assertThatThrownBy(() -> GlobalConfiguration.DATE_TIME_IMPLEMENTATION.coerceFromAdminCommand("no.such.Implementation"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aDateImplementationNameIsResolvedWithoutInitializingTheClass() {
    final BinarySerializer serializer = new BinarySerializer(new ContextConfiguration());

    serializer.setDateTimeImplementation(NotAnImplementation.class.getName());
    assertThat(serializer.getDateTimeImplementation()).isEqualTo(NotAnImplementation.class);
    assertThat(SERIALIZER_INITIALIZED).isFalse();

    serializer.setDateTimeImplementation("java.time.LocalDateTime");
    assertThat(serializer.getDateTimeImplementation()).isEqualTo(LocalDateTime.class);
  }
}
