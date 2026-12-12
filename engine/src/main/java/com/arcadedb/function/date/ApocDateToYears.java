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

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.CommandContext;

import java.text.ParseException;

/**
 * apoc.date.toYears(value, format = 'yyyy-MM-dd HH:mm:ss') - The years (365 days each) of a count of milliseconds, or of the text of a date read with a
 * {@link java.text.SimpleDateFormat} pattern, which counts them from 1970 as APOC does (so {@code '2020-02-03'} is 2020.12...); a null is refused.
 */
public class ApocDateToYears extends AbstractApocDateFunction {
  @Override
  protected String getSimpleName() {
    return "toYears";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Convert milliseconds, or a date text, to years of 365 days: apoc.date.toYears(value, format = 'yyyy-MM-dd HH:mm:ss')";
  }

  private static final double MILLIS_PER_YEAR = 365.0D * 24 * 60 * 60 * 1000;

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      throw new InvalidArgumentException("apoc.date.toYears() does not take a null value");
    if (args[0] instanceof Number number)
      return number.doubleValue() / MILLIS_PER_YEAR;
    if (!(args[0] instanceof CharSequence))
      throw new InvalidArgumentException("apoc.date.toYears() takes milliseconds or the text of a date");
    final String text = args[0].toString();
    final String pattern = patternArgument(args, 1);
    try {
      return 1970 + simpleDateFormat(pattern, null).parse(text).getTime() / MILLIS_PER_YEAR;
    } catch (final ParseException e) {
      throw new InvalidArgumentException(getName() + "(): '" + InvalidArgumentException.quote(text) + "' cannot be parsed with the format '"
          + InvalidArgumentException.quote(pattern) + "'", e);
    }
  }
}
