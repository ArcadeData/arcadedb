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
import java.util.Date;

/**
 * apoc.date.convertFormat(temporal, currentFormat, convertTo = 'yyyy-MM-dd') - The text of a date read with one {@link java.text.SimpleDateFormat}
 * pattern, written with another, in UTC; a null text answers null.
 */
public class ApocDateConvertFormat extends AbstractApocDateFunction {
  @Override
  protected String getSimpleName() {
    return "convertFormat";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Convert the text of a date from one format to another: apoc.date.convertFormat(temporal, currentFormat, convertTo = 'yyyy-MM-dd')";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (args[0] == null)
      return null;
    final String text = args[0].toString();
    final String current = args[1] == null ? DEFAULT_FORMAT : args[1].toString();
    final String target = args.length > 2 && args[2] != null ? args[2].toString() : "yyyy-MM-dd";
    final Date date;
    try {
      date = simpleDateFormat(current, null).parse(text);
    } catch (final ParseException e) {
      throw new InvalidArgumentException(getName() + "(): '" + InvalidArgumentException.quote(text) + "' cannot be parsed with the format '"
          + InvalidArgumentException.quote(current) + "'", e);
    }
    return simpleDateFormat(target, null).format(date);
  }
}
