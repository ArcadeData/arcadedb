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
package com.arcadedb.query.sql.method;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The class name {@code convert()} accepts as a target is resolved without initializing the class, and only a class the conversion
 * can produce is accepted: the value classes of the database types, the collections, and the class of the value itself.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SQLMethodConvertTargetClassTest extends TestHelper {

  static final AtomicBoolean PLAIN_INITIALIZED      = new AtomicBoolean();
  static final AtomicBoolean ENUM_INITIALIZED       = new AtomicBoolean();
  static final AtomicBoolean COLLECTION_INITIALIZED = new AtomicBoolean();
  static final AtomicBoolean FAILING_INITIALIZED    = new AtomicBoolean();

  /** A class with a static initializer that is no value class of the database. */
  public static class PlainWithInitializer {
    static {
      PLAIN_INITIALIZED.set(true);
    }
  }

  /** An enum, the one kind of class the conversion initializes by itself when it is the target. */
  public enum EnumWithInitializer {
    FIRST,
    SECOND;

    static {
      ENUM_INITIALIZED.set(true);
    }
  }

  /** A collection class, accepted as a target and then never instantiated by the conversion. */
  public static class CollectionWithInitializer extends ArrayList<Object> {
    static {
      COLLECTION_INITIALIZED.set(true);
    }
  }

  /** A class whose static initializer fails. */
  public static class FailingInitializer {
    static {
      FAILING_INITIALIZED.set(true);
      if (FAILING_INITIALIZED.get())
        throw new IllegalStateException("initializer failed");
    }
  }

  private Object convert(final Object value, final String target) {
    try (final ResultSet rs = database.query("sql", "SELECT :v.convert('" + target + "') AS r", Map.of("v", value))) {
      return rs.next().getProperty("r");
    }
  }

  private void assertRefused(final String target) {
    assertThatThrownBy(() -> convert("x", target)).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining(target);
  }

  @Test
  void aClassThatIsNoValueClassIsRefusedWithoutBeingInitialized() {
    assertRefused(PlainWithInitializer.class.getName());
    assertThat(PLAIN_INITIALIZED).isFalse();
  }

  @Test
  void anEnumIsRefusedWithoutBeingInitialized() {
    assertRefused(EnumWithInitializer.class.getName());
    assertThatThrownBy(() -> convert("FIRST", EnumWithInitializer.class.getName())).isInstanceOf(CommandSQLParsingException.class);
    assertThatThrownBy(() -> convert(1, EnumWithInitializer.class.getName())).isInstanceOf(CommandSQLParsingException.class);
    assertThat(ENUM_INITIALIZED).isFalse();
  }

  @Test
  void aClassWhoseInitializerFailsIsRefusedEveryTime() {
    assertRefused(FailingInitializer.class.getName());
    assertRefused(FailingInitializer.class.getName());
    assertThat(FAILING_INITIALIZED).isFalse();
  }

  @Test
  void anAcceptedCollectionClassIsNotInitialized() {
    assertThat(convert(List.of(1, 2), CollectionWithInitializer.class.getName())).isEqualTo(List.of(1, 2));
    assertThat(COLLECTION_INITIALIZED).isFalse();
  }

  @Test
  void aClassThatDoesNotExistIsRefused() {
    assertRefused("com.arcadedb.no.such.Type");
    assertRefused("no.such.Type");
    assertRefused("java.lang.");
    assertRefused(".");
  }

  @Test
  void aNameWithTheDatabaseTypeKeywordsKeepsWorking() {
    assertThat(convert("12", "INTEGER")).isEqualTo(12);
    assertThat(convert("12", "long")).isEqualTo(12L);
    assertThat(convert(12, "STRING")).isEqualTo("12");
    assertThat(convert("12.5", "DECIMAL")).isEqualTo(new BigDecimal("12.5"));
    assertThatThrownBy(() -> convert("x", "nope")).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("nope");
  }

  @Test
  void theValueClassesOfTheDatabaseTypesKeepWorking() {
    assertThat(convert("12", "java.lang.Integer")).isEqualTo(12);
    assertThat(convert("12", "java.lang.Long")).isEqualTo(12L);
    assertThat(convert("12", "java.lang.Short")).isEqualTo((short) 12);
    assertThat(convert("12", "java.lang.Byte")).isEqualTo((byte) 12);
    assertThat(convert("12.5", "java.lang.Float")).isEqualTo(12.5f);
    assertThat(convert("12.5", "java.lang.Double")).isEqualTo(12.5d);
    assertThat(convert("true", "java.lang.Boolean")).isEqualTo(true);
    assertThat(convert(12, "java.lang.String")).isEqualTo("12");
    assertThat(convert("12.5", "java.math.BigDecimal")).isEqualTo(new BigDecimal("12.5"));
    assertThat(convert("2024-01-02", "java.time.LocalDate")).isEqualTo(LocalDate.of(2024, 1, 2));
    assertThat(convert(1700000000000L, "java.util.Date")).isEqualTo(new Date(1700000000000L));
  }

  @Test
  void theCollectionClassesKeepWorking() {
    assertThat(convert(List.of(1, 1, 2), "java.util.Set")).isEqualTo(Set.of(1, 2));
    assertThat(convert(List.of(1, 1, 2), "java.util.HashSet")).isEqualTo(new HashSet<>(List.of(1, 2)));
    assertThat(convert(Set.of(1), "java.util.List")).isEqualTo(List.of(1));
    assertThat(convert(1, "java.util.ArrayList")).isEqualTo(List.of(1));
    assertThat(convert(Set.of(1), "java.util.Collection")).isInstanceOf(Collection.class);
  }

  @Test
  void aSuperClassOfTheValueKeepsAnsweringTheValue() {
    assertThat(convert("x", "java.lang.Object")).isEqualTo("x");
    assertThat(convert("x", "java.lang.CharSequence")).isEqualTo("x");
    assertThat(convert(1, "java.lang.Number")).isEqualTo(1);
  }

  /**
   * java.time.Duration and Period are in the type table because a DURATION is written from them (issue #13935), but the
   * conversion has no case that produces either: accepted as a target, it answered the value unconverted.
   */
  @Test
  void aClassADurationIsOnlyWrittenFromIsNoTarget() {
    assertRefused(Duration.class.getName());
    assertRefused(Period.class.getName());
    assertThat(convert(Duration.ofSeconds(5), Duration.class.getName())).isEqualTo(Duration.ofSeconds(5));
    assertThat(convert(Period.ofDays(5), Period.class.getName())).isEqualTo(Period.ofDays(5));
  }

  @Test
  void aNullValueOrNullTargetAnswersNull() {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("v", null);
    try (final ResultSet rs = database.query("sql", "SELECT :v.convert('java.lang.Integer') AS r, 'x'.convert(null) AS s", parameters)) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("r")).isNull();
      assertThat(row.<Object>getProperty("s")).isNull();
    }
  }
}
