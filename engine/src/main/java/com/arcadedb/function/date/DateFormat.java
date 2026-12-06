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
package com.arcadedb.function.date;

import com.arcadedb.query.sql.executor.CommandContext;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

/**
 * date.format(timestamp, unit, format) - Format timestamp to string.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class DateFormat extends AbstractDateFunction {
  @Override
  protected String getSimpleName() {
    return "format";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Format a timestamp to a string using the specified format pattern";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      return null;

    final long timestamp = toMillis(args[0]);
    final String unit = args.length > 1 && args[1] != null ? args[1].toString() : UNIT_MS;
    final String format = args.length > 2 && args[2] != null ? args[2].toString() : null;

    // The unit is validated for every argument. Only a count is scaled: a point in time is already in milliseconds
    final long unitMillis = unitToMillis(unit);
    final long millis;
    try {
      millis = isPointInTime(args[0]) ? timestamp : Math.multiplyExact(timestamp, unitMillis);
    } catch (final ArithmeticException e) {
      // issue #14882: a count too large for its unit is the caller's mistake, as in date.add and date.convert
      throw new IllegalArgumentException("Date arithmetic overflow: " + timestamp + " " + unit + " is out of the range of a timestamp", e);
    }

    // Format the timestamp
    final ZonedDateTime dateTime = Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault());
    final DateTimeFormatter formatter = getFormatter(format);

    return dateTime.format(formatter);
  }
}
