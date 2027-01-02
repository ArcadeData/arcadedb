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
package com.arcadedb.query.sql.parser;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.serializer.BinarySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16391.
 * <p>
 * The text a condition compares with a DATE property held as a {@link Date} is read as its day once per execution, and the day is
 * kept apart from the instant the same text is for a DATETIME.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DateDayOperandTest extends TestHelper {
  private static final LocalDate DAY  = LocalDate.of(2026, 3, 1);
  private static final ZoneId    ROME = ZoneId.of("Europe/Rome");

  private TimeZone defaultZone;

  @BeforeEach
  void useDatesInRome() {
    defaultZone = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone(ROME));
    database.getSchema().setTimeZone(TimeZone.getTimeZone(ROME));
    GlobalConfiguration.DATE_IMPLEMENTATION.setValue(Date.class);
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(Date.class);
    final BinarySerializer serializer = ((DatabaseInternal) database).getSerializer();
    serializer.setDateImplementation(Date.class);
    serializer.setDateTimeImplementation(Date.class);
  }

  @AfterEach
  void restoreSettings() {
    TimeZone.setDefault(defaultZone);
    GlobalConfiguration.DATE_IMPLEMENTATION.reset();
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.reset();
  }

  @Test
  void aTextIsReadAsItsDayOncePerExecution() {
    database.command("sql", "CREATE DOCUMENT TYPE D").close();
    database.command("sql", "CREATE PROPERTY D.v DATE").close();
    database.transaction(() -> {
      for (int i = 0; i < 40; ++i)
        database.command("sql", "INSERT INTO D SET v = ?", utcMidnight(DAY.plusDays(i % 3 - 1))).close();
    });
    final List<Document> records = records("D");
    assertThat(records).hasSize(40);

    for (final String operator : new String[] { "=", "<>", "<", "<=", ">", ">=", "<=>" })
      for (final boolean mirrored : new boolean[] { false, true }) {
        final String text = mirrored ? "'2026-03-01' " + operator + " v" : "v " + operator + " '2026-03-01'";
        final BinaryCondition condition = (BinaryCondition) condition(text);
        final BasicCommandContext context = context();
        for (final Document record : records) {
          final int order = Long.compare(record.getDate("v").getTime(), utcMidnight(DAY).getTime());
          assertThat(condition.evaluate(record, context)).as(text).isEqualTo(expected(operator, mirrored ? -order : order));
          assertThat(condition.evaluate(new ResultInternal(record), context)).as(text).isEqualTo(expected(operator, mirrored ? -order : order));
        }
        assertThat(condition.rightConversion(context).conversions()).as(text).isEqualTo(1);
      }

    final BetweenCondition between = (BetweenCondition) condition("v BETWEEN '2026-03-01' AND '2026-03-02'");
    final BasicCommandContext context = context();
    for (final Document record : records)
      assertThat(between.evaluate(record, context)).isEqualTo(!record.getDate("v").before(utcMidnight(DAY)));
    assertThat(between.boundConversion(context, true).conversions()).isEqualTo(1);
    assertThat(between.boundConversion(context, false).conversions()).isEqualTo(1);
  }

  /** One memo asked for the day of a DATE and for the instant of a DATETIME answers each its own. */
  @Test
  void aDateAndADateTimeOfOneConditionAreKeptApart() {
    database.command("sql", "CREATE DOCUMENT TYPE D").close();
    database.command("sql", "CREATE PROPERTY D.v DATE").close();
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.command("sql", "CREATE PROPERTY T.v DATETIME").close();
    final Date romeMidnight = Date.from(DAY.atStartOfDay(ROME).toInstant());
    database.transaction(() -> {
      database.command("sql", "INSERT INTO D SET v = ?", utcMidnight(DAY)).close();
      database.command("sql", "INSERT INTO T SET v = ?", romeMidnight).close();
      database.command("sql", "INSERT INTO T SET v = ?", utcMidnight(DAY)).close();
    });
    final Document date = records("D").getFirst();
    final List<Document> dateTimes = records("T");

    final BinaryCondition condition = (BinaryCondition) condition("v = '2026-03-01'");
    final BasicCommandContext context = context();
    for (int i = 0; i < 20; ++i) {
      assertThat(condition.evaluate(date, context)).isTrue();
      for (final Document dateTime : dateTimes)
        assertThat(condition.evaluate(dateTime, context)).isEqualTo(dateTime.getDate("v").equals(romeMidnight));
    }
    assertThat(condition.rightConversion(context).conversions()).isEqualTo(2);
  }

  /** A row that holds the value and not its record has no declaration to ask: the text stays the instant it names. */
  @Test
  void aRowThatIsNoRecordKeepsTheInstantOfTheText() {
    final BinaryCondition condition = (BinaryCondition) condition("v = '2026-03-01'");
    final BasicCommandContext context = context();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", Date.from(DAY.atStartOfDay(ROME).toInstant()))), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", utcMidnight(DAY))), context)).isFalse();
  }

  private static Date utcMidnight(final LocalDate day) {
    return Date.from(day.atStartOfDay().toInstant(ZoneOffset.UTC));
  }

  private static Boolean expected(final String operator, final int order) {
    return switch (operator) {
      case "=", "<=>" -> order == 0;
      case "<>" -> order != 0;
      case "<" -> order < 0;
      case "<=" -> order <= 0;
      case ">" -> order > 0;
      default -> order >= 0;
    };
  }

  private List<Document> records(final String type) {
    final List<Document> records = new ArrayList<>();
    for (final Iterator<Record> it = database.iterateType(type, false); it.hasNext(); )
      records.add((Document) it.next());
    return records;
  }

  private static BooleanExpression condition(final String condition) {
    final SelectStatement statement = (SelectStatement) new SQLAntlrParser(null).parse("SELECT FROM D WHERE " + condition);
    return statement.getWhereClause().flatten().getFirst().getSubBlocks().getFirst();
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }
}
