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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

/**
 * Expression representing a simple variable reference.
 * Example: n, r, person
 */
public class VariableExpression implements Expression {
  private final String  variableName;
  private final boolean quoted;

  public VariableExpression(final String variableName) {
    this(variableName, false);
  }

  /**
   * @param quoted true when the reference was written as one backtick-quoted identifier (the name here is the unquoted one): a
   *               name that is really a variable, whatever characters it holds, and not text the parser made a variable out of
   */
  public VariableExpression(final String variableName, final boolean quoted) {
    this.variableName = variableName;
    this.quoted = quoted;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    return result.getProperty(variableName);
  }

  @Override
  public boolean isAggregation() {
    return false;
  }

  @Override
  public String getText() {
    return variableName;
  }

  public String getVariableName() {
    return variableName;
  }

  /** True when the reference was written as one backtick-quoted identifier. */
  public boolean isQuoted() {
    return quoted;
  }
}
