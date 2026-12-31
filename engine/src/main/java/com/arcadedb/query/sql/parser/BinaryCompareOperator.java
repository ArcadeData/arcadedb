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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

/**
 * Created by luigidellaquila on 12/11/14.
 */
@ExcludeFromJacocoGeneratedReport
public interface BinaryCompareOperator {
  boolean execute(DatabaseInternal database, Object left, Object right);

  /**
   * {@link #execute(DatabaseInternal, Object, Object)}, converting a string on the right through {@code rightConversion}, the memo
   * of an execution whose right operand is the same string on every record (issue #12713). An operator that converts nothing
   * answers as {@link #execute(DatabaseInternal, Object, Object)} does.
   *
   * @param rightConversion the memo of the right operand, or null to convert it as it is
   */
  default boolean execute(final DatabaseInternal database, final Object left, final Object right,
      final ConstantOperandConversion rightConversion) {
    return execute(database, left, right);
  }

  /**
   * {@link #execute(DatabaseInternal, Object, Object, ConstantOperandConversion)} of a value read from the record ({@code left}) against a
   * constant, a literal or a parameter ({@code right}). The comparison operators convert the constant to the class of the value there, as
   * the declared type of a property asks and as an index lookup converts its key (#8913, #12921), where {@code execute} decides by the two
   * values alone, the same whichever side each stands on (issue #14487). Any other operator answers as {@code execute} does.
   */
  default boolean executeAgainstConstant(final DatabaseInternal database, final Object left, final Object right,
      final ConstantOperandConversion rightConversion) {
    return execute(database, left, right, rightConversion);
  }

  BinaryCompareOperator copy();

  default boolean isRangeOperator() {
    return false;
  }

  /**
   * The operator that answers {@code b op' a} exactly when this one answers {@code a op b} ({@code <} for {@code >}, {@code =} for
   * itself), or {@code null} when the operator has no such mirror. A comparison written with the literal on the left is evaluated
   * as its mirror, with the operand that carries the type on the left, as the conversion of the other operand expects (issue #12921).
   */
  default BinaryCompareOperator mirrored() {
    return null;
  }

  /**
   * Whether {@link #mirrored()} answers {@code right op' left} as this operator answers {@code left op right} for these two values,
   * on top of the conversion it fixes. True for an operator that reads both operands alike; false for one that reads one side in a
   * way of its own, such as the multi-value left operand of {@code <=>}, which has to stay where it was written.
   */
  default boolean isMirrorableWith(final Object left, final Object right) {
    return true;
  }

  /**
   * SQL three-valued logic: true when a comparison with a null operand is unknown (not false), so a NOT around it stays unknown
   * and a WHERE leaves the record out (issue #8979). False for the operators that test the null itself, such as {@code <=>}.
   */
  default boolean isUnknownOnNull() {
    return false;
  }

  boolean isLess();

  boolean isGreater();

  boolean isInclude();

  default boolean isGreaterInclude() {
    return isGreater() && isInclude();
  }

  default boolean isLessInclude() {
    return isLess() && isInclude();
  }
}
