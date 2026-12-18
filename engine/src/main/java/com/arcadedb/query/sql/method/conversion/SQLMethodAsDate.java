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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.DateUtils;

import java.time.format.DateTimeParseException;
import java.time.temporal.Temporal;
import java.util.Calendar;
import java.util.Date;

/**
 * Transforms a value to date. If the conversion is not possible, null is returned.
 *
 * @author Johann Sorel (Geomatys)
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodAsDate extends AbstractSQLMethod {

  public static final String NAME = "asdate";

  public SQLMethodAsDate() {
    super(NAME, 0, 1);
  }

  @Override
  public String getSyntax() {
    return "asDate([<format>])";
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context, final Object[] params) {
    if (value == null)
      return null;

    // A date-time, an instant or a number answers its DAY, as a string does and as convert('date') does: the receiver used to come
    // back unchanged (a DATETIME kept its time and its type) and a number was read as epoch milliseconds, so GROUP BY x.asDate()
    // gave one group per row and x.asDate() = '2024-01-01'.asDate() matched nothing. A number is read as a DATE property reads it
    // (a count of epoch days, or epoch milliseconds standing for their UTC day), and the answer is in the database's DATE class
    // (issue #14648).
    if (value instanceof Date || value instanceof Temporal || value instanceof Calendar || value instanceof Number)
      return Type.convertToDateValueOrNull(context != null ? context.getDatabase() : null, value);

    // The same shape as the sibling asDatetime(): an explicit format is the caller saying exactly how to read the
    // string, so that pattern alone applies; without one the shared write-path chain decides, so asDate() reads
    // every spelling an INSERT accepts - including the SQL timestamp with a fractional second, of which it keeps
    // the date part - rather than only the schema's single dateFormat pattern. A value that matches nothing
    // answers null, as date() and asDatetime() do (issue #8090).
    final Object date;
    try {
      date = params.length > 0 && params[0] != null ?
          DateUtils.parseDateTimeKeepingWallClockWithFormat(value.toString(), params[0].toString()) :
          DateUtils.parseDateTimeKeepingWallClock(context.getDatabase(), value.toString()).toLocalDate()
              .atStartOfDay();
    } catch (final DateTimeParseException e) {
      return null;
    }

    return DateUtils.getDate(date, context.getDatabase().getSerializer().getDateImplementation());
  }
}
