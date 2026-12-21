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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.SQLMethod;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.NumberUtils;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * @author Johann Sorel (Geomatys)
 */
public abstract class AbstractSQLMethod implements SQLMethod {
  /**
   * The built-in methods that are pure functions of the value and arguments (#12466). Listed by name here, in one place, so that
   * adding a method to the plan cache is a visible decision: the conversions that read the database's date and time settings
   * ({@code asString}, {@code asDate}, {@code format}) and everything that reads the schema or the context are deliberately absent.
   * <p>
   * It is a list of names, so a subclass that reuses one of them inherits {@code true}: harmless, because the planner asks only the
   * implementations the method factory registered itself ({@code DefaultSQLMethodFactory#isBuiltInDeterministic}). The census
   * test {@code SqlParameterPlanCacheTest#theDeterministicBuiltInsAreExactlyTheReviewedList} pins the resulting set.
   */
  private static final Set<String> DETERMINISTIC = Set.of("size", "length", "tolowercase", "touppercase", "trim", "left", "right",
      "substring", "charat", "indexof", "lastindexof", "prefix", "append", "capitalize", "first", "last", "keys", "values");

  private final String name;
  private final int    minParams;
  private final int    maxParams;

  public AbstractSQLMethod(final String name) {
    this(name, 0);
  }

  public AbstractSQLMethod(final String name, final int nbparams) {
    this(name, nbparams, nbparams);
  }

  public AbstractSQLMethod(final String name, final int minParams, final int maxParams) {
    this.name = name;
    this.minParams = minParams;
    this.maxParams = maxParams;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public boolean isDeterministic() {
    return DETERMINISTIC.contains(name);
  }

  @Override
  public int getMinParams() {
    return minParams;
  }

  @Override
  public int getMaxParams() {
    return maxParams;
  }

  @Override
  public String getSyntax() {
    final StringBuilder sb = new StringBuilder("<field>.");
    sb.append(getName());
    sb.append('(');
    for (int i = 0; i < minParams; i++) {
      if (i != 0) {
        sb.append(", ");
      }
      sb.append("param");
      sb.append(i + 1);
    }
    if (minParams != maxParams) {
      if (maxParams == -1) {
        // UNBOUNDED/VARIADIC: MIRRORS FunctionArity.describe()'S "AT LEAST N" PHRASING FOR THE EQUIVALENT CASE
        if (minParams == 0) {
          sb.append("[param1[, param2]*]");
        } else {
          sb.append("[, param");
          sb.append(minParams + 1);
          sb.append("]*");
        }
      } else {
        sb.append('[');
        for (int i = minParams; i < maxParams; i++) {
          if (i != 0) {
            sb.append(", ");
          }
          sb.append("param");
          sb.append(i + 1);
        }
        sb.append(']');
      }
    }
    sb.append(')');

    return sb.toString();
  }

  /**
   * Reads a character-index argument (a from/to position, a length, a character count) as an int.
   * <p>
   * {@code Integer.parseInt(param.toString())} - what every one of these methods used to do - rejects a decimal
   * literal, so the perfectly ordinary {@code "abcdef".substring(2.5)} answered a NumberFormatException (HTTP 500)
   * instead of an index, and the #5885 clamps could never run because the parse threw first (issue #6389). A number
   * is truncated toward zero and saturated into the int range; a string is parsed the same way; anything else is a
   * typed argument error.
   *
   * @param param        the argument value
   * @param argumentName the argument's name, for the error message
   *
   * @return the argument as an int
   *
   * @throws IllegalArgumentException if the value cannot be read as a number
   */
  protected int indexArgument(final Object param, final String argumentName) {
    final Integer index = NumberUtils.saturateToIntOrNull(param);
    if (index != null)
      return index;

    throw new IllegalArgumentException(
        getName() + "() requires a numeric <" + argumentName + ">, but received " + NumberUtils.describeRejectedNumber(
            param));
  }

  /**
   * Reads the receiver of a numeric conversion method ({@code asInteger()}, {@code asLong()}, ...) as the text to
   * parse, answering {@code null} when there is nothing to parse: a {@code null} value, an empty string, or a string
   * of nothing but whitespace.
   * <p>
   * The seven conversion methods each did their own triage and only {@code asInteger()} had a blank guard at all, so
   * {@code ''.asInteger()} answered {@code null} while {@code ''.asLong()} threw a NumberFormatException and failed
   * the whole query - and an empty string is the ordinary representation of a blank field in imported CSV/JSON, so a
   * cast that worked at one width broke at every other one. {@code asInteger()}'s guard also tested the untrimmed
   * string and parsed the trimmed one, which let {@code ' '.asInteger()} through to {@code Integer.valueOf("")}
   * (issue #6825). Trimming before the blank test is what closes that gap, and having one helper is what keeps the
   * next hardening from reaching only one of the seven - the same move {@code SQLAggregatedFunction} made for the
   * aggregates in #6390.
   *
   * @param value the value the method was invoked on
   *
   * @return the trimmed text to parse, or {@code null} when the value is null or blank
   */
  protected String numericTextOrNull(final Object value) {
    if (value == null)
      return null;
    final String text = value.toString().trim();
    return text.isEmpty() ? null : text;
  }

  /**
   * Converts a value to {@code targetClass} by the one rule that {@code convert()} and the four methods narrowing a number to an
   * integral type ({@code asInteger()}, {@code asShort()}, {@code asByte()} and {@code asLong()}) share: {@link Type#convertOrNull}
   * with the range of a LONG target held. A value the target cannot hold answers {@code null}: a conversion asked for inside a
   * query is an ordinary miss, never a wrong number and never a refusal of the whole query.
   * <p>
   * The plain conversion has no range check for LONG, which it keeps for the comparison callers that rely on it, so a BigInteger or
   * BigDecimal beyond 64 bits would wrap to its low 64 bits and a Double or Float would saturate, where INTEGER, SHORT and BYTE
   * answer null (issue #13029). The range is the one a LONG property holds ({@link Type#isBeyondLongRange}).
   * <p>
   * The four methods used to take the raw {@code intValue()} of the number, so a value outside the target range answered its low
   * bits ({@code 3000000000.asInteger()} was {@code -1294967296}) where {@code convert('INTEGER')} and the same number spelled as a
   * string answered {@code null} (issue #13933).
   * <p>
   * The context can be {@code null}: a number needs no database to be narrowed, so a method called on its own converts it all the same.
   */
  protected static Object convertOrNull(final CommandContext context, final Object value, final Class<?> targetClass) {
    if ((targetClass == Long.class || targetClass == Long.TYPE) && value instanceof Number number && Type.isBeyondLongRange(number))
      return null;
    return Type.convertOrNull(context != null ? context.getDatabase() : null, value, targetClass);
  }

  /**
   * Parses the receiver of a numeric conversion method as the number {@code parser} reads, answering {@code null} when there is
   * nothing to parse ({@link #numericTextOrNull}) and when the text is not a number of that width: {@code 'abc'},
   * {@code '12abc'}, {@code '1e'}, or {@code '300'} as a byte.
   * <p>
   * The seven conversion methods each handed the text to {@code Integer.valueOf} and friends, and none caught the
   * {@link NumberFormatException}: one non-numeric value in a column threw it out of the executor and aborted the whole
   * ResultSet, although {@code asDecimal()}'s contract is "if the conversion is not possible, null is returned" (issue #12527).
   * A receiver is data, not an argument the caller got wrong, so the value that cannot be converted is answered as null, like
   * the blank one (#6825), and the other rows convert. One helper is what keeps the next hardening from reaching only one of
   * the seven.
   *
   * @param value  the value the method was invoked on
   * @param parser reads the trimmed text, throwing {@link NumberFormatException} for a text it cannot read
   *
   * @return the parsed number, or {@code null} when the value is null, blank or not a number of the width asked for
   */
  protected <T extends Number> T parseNumberOrNull(final Object value, final Function<String, T> parser) {
    final String text = numericTextOrNull(value);
    if (text == null)
      return null;
    try {
      return parser.apply(text);
    } catch (final NumberFormatException e) {
      return null;
    }
  }

  /**
   * Reads the receiver of a collection method ({@code join()}, {@code sort()}, {@code transform()}, ...) as a
   * {@link List}, answering {@code null} when the value is not a collection at all: {@code null}, a scalar, or a map.
   * <p>
   * Every collection method used to type-test its receiver for {@code List} (or {@code Collection}) on its own and
   * fall through to {@code toString()} or to an identity return on anything else. A {@code String[]} - what
   * {@code split()} produced, and what a JSON array parameter still arrives as - therefore met a different failure in
   * every method: {@code join()} and {@code asString()} leaked the array's identity {@code toString()}
   * ({@code "[Ljava.lang.String;@7a8fa663"}) into the result set, {@code sort()} returned it unsorted with no error,
   * {@code asList()} wrapped the whole array as a single element (issue #7027). One helper is what keeps the next
   * hardening from reaching only one of them, the same move {@link #numericTextOrNull} made for the conversion
   * methods in #6825.
   * <p>
   * A {@code List} is answered as is, so the read-only methods pay nothing for it; an {@code Object[]} is answered as
   * a fixed-size view of the array; every other collection, primitive array, iterable or iterator is materialised
   * into a new list. Callers that mutate the result must copy it first.
   *
   * @param value the value the method was invoked on
   *
   * @return the receiver as a list, or {@code null} when it is not a collection
   */
  @SuppressWarnings("unchecked")
  protected static List<Object> listReceiverOrNull(final Object value) {
    // THE COMMON CASE FIRST, AHEAD OF THE REFLECTIVE isMultiValue() TEST: A List IS ANSWERED AS IS AT THE COST OF ONE
    // instanceof
    if (value instanceof List)
      return (List<Object>) value;

    // A BARE Iterator IS NOT A MultiValue.isMultiValue() (THAT TEST COVERS Iterable, NOT Iterator), SO IT IS ADMITTED
    // EXPLICITLY OR THE MATERIALISATION BELOW WOULD NEVER SEE ONE
    if (value == null || value instanceof Map || !(MultiValue.isMultiValue(value) || value instanceof Iterator))
      return null;

    final List<Object> list = MultiValue.getMultiValueAsList(value);
    if (list != null)
      return list;

    // AN ITERABLE, AN ITERATOR OR A RESULT SET: MATERIALISE IT ONCE
    final List<Object> materialised = new ArrayList<>();
    for (final Iterator<?> iterator = MultiValue.getMultiValueIterator(value); iterator.hasNext(); )
      materialised.add(iterator.next());
    return materialised;
  }

  /**
   * Reads one value a projection method ({@code include()}, {@code exclude()}) filters, as a map of names to values: a
   * record answers its properties (plus its metadata fields when {@code includeMetadata} is set), a {@link Result} the
   * properties of the ROW ({@link Result#toPropertyMap(boolean)}), a map itself, anything else {@code null}. A projection is
   * a value, never a record: a record stamped with the source RID turned {@code save()} on the projection into a partial
   * overwrite (issue #9840).
   * <p>
   * A row is never read through {@link Result#toMap()}: that answers the record behind a projected row, so an overridden
   * alias came back with its stored value, and an excluded column - {@code @rid} included - came back at all (issue #9964).
   * <p>
   * The returned map may be the caller's own (a map receiver): callers copy before they change it.
   *
   * @param value           the value the method was invoked on, or one element of it
   * @param includeMetadata whether a record's metadata fields are part of the answer, see {@link #referencesMetadata}
   *
   * @return the properties to project, or {@code null} when the value is not a record, a result or a map
   */
  @SuppressWarnings("unchecked")
  protected static Map<String, Object> projectionSource(final Object value, final boolean includeMetadata) {
    if (value instanceof Identifiable identifiable) {
      final Record record = identifiable.getRecord();
      return record instanceof Document document ? document.toMap(includeMetadata) : null;
    }
    if (value instanceof Result result)
      return result.toPropertyMap(includeMetadata);
    if (value instanceof Map)
      return (Map<String, Object>) value;
    return null;
  }

  /**
   * Whether any of a projection method's field names is a metadata field ({@code @rid}, {@code @type}, {@code @*},
   * ...). Metadata is part of a record's projection only when the caller names one, so a plain {@code exclude('secret')}
   * can be stored back as an embedded map rather than as a map carrying {@code @type}.
   *
   * @param fieldNames the method's arguments
   *
   * @return true if at least one argument starts with {@code @}
   */
  protected static boolean referencesMetadata(final Object[] fieldNames) {
    for (final Object fn : fieldNames)
      if (fn != null && fn.toString().startsWith("@"))
        return true;
    return false;
  }

  protected Object getParameterValue(final Identifiable iRecord, final String iValue) {
    // an empty text names no field, and a lone quote is no quoted text: both used to fail with a
    // StringIndexOutOfBoundsException, a server fault for the caller's argument (issue #12020)
    if (iValue == null || iValue.isEmpty())
      return null;

    if (iValue.length() > 1 && (iValue.charAt(0) == '\'' || iValue.charAt(0) == '"')) {
      // GET THE VALUE AS STRING
      return iValue.substring(1, iValue.length() - 1);
    }

    if (iRecord == null) {
      return null;
    }
    // SEARCH FOR FIELD
    return iRecord.asDocument().get(iValue);
  }

  @Override
  public int compareTo(final SQLMethod o) {
    return this.getName().compareTo(o.getName());
  }

  @Override
  public String toString() {
    return name;
  }

  @Override
  public boolean evaluateParameters() {
    return true;
  }
}
