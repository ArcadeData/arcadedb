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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.database.Document;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.opencypher.ast.IsTypedExpression;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.schema.LocalProperty;

import java.lang.reflect.Array;

/**
 * Holds the values a transaction wrote before a property type constraint ({@code REQUIRE n.p IS :: T}) was created to the rule the
 * statement applied to the stored ones (issue #15560). The declaration behind the constraint is not enough: it takes what the type can be
 * read from (an integer under a FLOAT, a number under a DURATION), and nothing converts a value saved before it, so the record would
 * keep one its own constraint answers false for.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class CypherTypeConstraintCheck {
  private final String         propertyName;
  private final CypherTypeName required;
  private final LocalProperty  property;

  private CypherTypeConstraintCheck(final LocalProperty property, final CypherTypeName required) {
    this.property = property;
    this.propertyName = property.getName();
    this.required = required;
  }

  /** The check of the type constraint on the property, or null when none is on it. */
  public static CypherTypeConstraintCheck of(final LocalProperty property) {
    final CypherTypeName required = CypherConstraintRegistry.requiredType(property.getOwner(), property.getName(), property.getType());
    return required != null ? new CypherTypeConstraintCheck(property, required) : null;
  }

  /** What the value of the document violates, or null when it conforms or is not there. */
  public String violationOf(final Document document) {
    final Object value = TemporalUtil.convertFromStorage(document, propertyName, property.getType());
    if (value == null || IsTypedExpression.conforms(value, required))
      return null;
    return "its type constraint requires IS :: " + required + " and the record holds " + describe(value);
  }

  /** A stored value as a refusal names it: an array by its component type and length, which is what a vector type checks. */
  static String describe(final Object value) {
    final Class<?> component = value.getClass().getComponentType();
    if (component != null)
      return component.getSimpleName() + "[" + Array.getLength(value) + "]";
    return value + " (" + CypherFunctionHelper.cypherTypeName(value) + ")";
  }
}
