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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the arguments of the Cypher STRING functions: a non-STRING value in a STRING position (the primary one,
 * the secondary ones, the string sliced by left()/right()/substring()) or a non-INTEGER length is a client error (HTTP 400)
 * rather than a silent textual conversion or a 500, a negative substring() index is refused, and an explicit null length
 * propagates null wherever the start index lands.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherStringFunctionArgumentTest {
  /**
   * Regression test for issue #5798: {@code toUpper()}, {@code toLower()}, {@code trim()}, {@code lTrim()},
   * {@code rTrim()}, {@code split()} and {@code replace()} declare a {@code STRING} input domain but silently
   * converted any value via {@code Object.toString()} instead of rejecting it, so {@code toUpper(5)} and
   * {@code toUpper(toString(5))} were observationally identical. Handing a non-STRING value to one of these
   * functions is the client's mistake and must be a {@link CommandSemanticException} (400), not a silently
   * "successful" textual conversion. Same class of fix as issues #5484 (numeric family) and #5476/#5477
   * (head/last/tail/size).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class StringFunctionArgument extends TestHelper {

    // ===================== the reproducers from the issue =====================

    // Regression: #5798
    @Test
    void toUpperOfIntegerIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN toUpper(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void toUpperOfBooleanIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN toUpper(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5798
    @Test
    void toUpperOfListIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN toUpper([1,2]) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("LIST");
    }

    // Regression: #5798
    @Test
    void splitOfNonStringFirstArgumentIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN split(5, ',') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void toLowerOfIntegerIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN toLower(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toLower()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void trimOfIntegerIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN trim(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("trim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void lTrimOfIntegerIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN lTrim(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("lTrim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void rTrimOfIntegerIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN rTrim(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("rTrim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void replaceOfNonStringFirstArgumentIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN replace(5, 'a', 'b') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5798
    @Test
    void theSqlStyleThreeArgumentTrimFormRejectsANonStringSource() {
      // trim(BOTH/LEADING/TRAILING char FROM string) is a separate code path from the 1- and 2-argument
      // forms above (CypherTrimFunction's args.length == 3 branch); exercise it directly since it is not
      // reachable through the 1-argument parse-time static check.
      assertThatThrownBy(() -> consume("RETURN trim(BOTH 'x' FROM 5) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("trim()")
          .hasMessageContaining("STRING");
    }

    // ===================== the alias spellings share the same check =====================

    // Regression: #5798
    @Test
    void theAliasSpellingsRejectANonStringArgumentToo() {
      // canonicalStringFunctionName() maps the parser's lower-cased alias to the same spelling the runtime
      // check uses; exercise the aliases directly rather than only through their canonical name.
      assertThatThrownBy(() -> consume("RETURN upper(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN lower(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toLower()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN ltrim(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("lTrim()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN rtrim(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("rTrim()")
          .hasMessageContaining("STRING");
    }

    // ===================== the primary argument is checked independent of a null secondary one =====================

    // Regression: #5798
    @Test
    void thePrimaryArgumentIsCheckedEvenWhenASecondaryArgumentIsNull() {
      // A null secondary argument (delimiter, search text, trim character) must not let an out-of-domain
      // primary argument slip through as a silent null: the type check on the primary argument must run
      // before null propagation decides the answer, mirroring the #5484 convention for MathBinaryFunction
      // and RoundFunction.
      assertThatThrownBy(() -> consume("RETURN replace(5, null, 'b') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN split(5, null) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN lTrim(5, null) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("lTrim()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN rTrim(5, null) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("rTrim()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN btrim(5, null) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("trim()")
          .hasMessageContaining("STRING");
    }

    // ===================== explicit conversion still works =====================

    // Regression: #5798
    @Test
    void explicitToStringConversionStillWorks() {
      // The distinction the issue is about: an explicit conversion is a valid STRING argument.
      assertThat(single("RETURN toUpper(toString(5)) AS r")).isEqualTo("5");
    }

    // ===================== null propagation is not a type error =====================

    // Regression: #5798
    @Test
    void nullPropagationIsNotATypeError() {
      assertThat(single("RETURN toUpper(null) AS r")).isNull();
      assertThat(single("RETURN toLower(null) AS r")).isNull();
      assertThat(single("RETURN trim(null) AS r")).isNull();
      assertThat(single("RETURN lTrim(null) AS r")).isNull();
      assertThat(single("RETURN rTrim(null) AS r")).isNull();
      assertThat(single("RETURN split(null, ',') AS r")).isNull();
      assertThat(single("RETURN replace(null, 'a', 'b') AS r")).isNull();
    }

    // ===================== valid STRING arguments still work =====================

    // Regression: #5798
    @Test
    void validStringArgumentsStillWork() {
      assertThat(single("RETURN toUpper('abc') AS r")).isEqualTo("ABC");
      assertThat(single("RETURN toLower('ABC') AS r")).isEqualTo("abc");
      assertThat(single("RETURN trim('  abc  ') AS r")).isEqualTo("abc");
      assertThat(single("RETURN lTrim('  abc') AS r")).isEqualTo("abc");
      assertThat(single("RETURN rTrim('abc  ') AS r")).isEqualTo("abc");
      assertThat(single("RETURN split('a,b', ',') AS r").toString()).isEqualTo("[a, b]");
      assertThat(single("RETURN replace('abc', 'b', 'x') AS r")).isEqualTo("axc");
    }

    // ===================== the runtime path, exercised through a property =====================

    // Regression: #5798
    @Test
    void aPropertyHoldingAnIntegerIsRejectedAtRuntime() {
      // The type is known only while the query runs, so this exercises the executor itself rather than the
      // statically-known-argument check in the validator.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5798 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5798) RETURN toUpper(n.age) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("STRING");
    }

    // ===================== the parse-time literal check =====================

    // Regression: #5798
    @Test
    void aLiteralArgumentFailsEvenWhenNoRowMatches() {
      // Neo4j rejects an out-of-domain literal before running the query, so it fails even where the function
      // would never be called. Same behaviour as the numeric family (#5484).
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5798 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5798) WHERE n.name = 'nobody' RETURN toUpper(5) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toUpper()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("MATCH (n:Issue5798) WHERE n.name = 'nobody' RETURN toLower(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("toLower()")
          .hasMessageContaining("BOOLEAN");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #6608: issue #5798 (fixed by PR #5901) made several string functions reject a
   * non-STRING value in their PRIMARY argument position, but the remaining STRING-typed argument positions of
   * the same functions - {@code split()}'s delimiter, {@code replace()}'s search and replacement text,
   * {@code trim()}/{@code btrim()}/{@code lTrim()}/{@code rTrim()}'s trim-character argument - still accepted
   * any value and silently converted it via {@code Object.toString()}. {@code char.length()} (a.k.a.
   * {@code char_length()}) was not covered by #5798 at all, in any argument position.
   * <p>
   * Handing a non-STRING value to one of these positions is the client's mistake and must be a
   * {@link CommandSemanticException} (400), not a silently "successful" textual conversion, exactly as the
   * primary argument position already behaves since #5798.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class StringFunctionSecondaryArgument extends TestHelper {

    // ===================== the reproducers from the issue =====================

    // Regression: #6608
    @Test
    void replaceOfNonStringSearchOrReplacementArgumentIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN replace('a', 1, 'b') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN replace('a', 1, []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN replace('a', 'x', []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void splitOfNonStringDelimiterIsAClientTypeError() {
      // a LIST of delimiters is a valid second argument since issue #12396 (Neo4j 5: split('a', ['b'])), so the
      // refused shape is a list with an element that is not a string
      assertThatThrownBy(() -> consume("RETURN split('a', [1]) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN split('a', true) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void lTrimOfNonStringTrimCharacterIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN lTrim('a', []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("lTrim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void rTrimOfNonStringTrimCharacterIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN rTrim('a', []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("rTrim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void btrimOfNonStringTrimCharacterIsAClientTypeError() {
      // 2-argument form: btrim(source, trimCharacter).
      assertThatThrownBy(() -> consume("RETURN btrim('a', []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("trim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void theSqlStyleThreeArgumentTrimFormRejectsANonStringTrimCharacter() {
      // trim(BOTH/LEADING/TRAILING char FROM string): char is args[1], source is args[2].
      assertThatThrownBy(() -> consume("RETURN trim(BOTH [] FROM 'a') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("trim()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6608
    @Test
    void charLengthOfANonStringArgumentIsAClientTypeError() {
      // char.length() and char_length() are aliases resolving to the same executor (CypherFunctionFactory),
      // so both report under the executor's own getName() spelling, same convention as the toUpper()/upper()
      // aliases in issue #5798.
      assertThatThrownBy(() -> consume("RETURN char.length([]) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("char_length()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN char_length(5) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("char_length()")
          .hasMessageContaining("STRING");
    }

    // ===================== the internal consistency controls from the issue still pass =====================

    // Regression: #6608
    @Test
    void thePrimaryArgumentPositionsFixedByIssue5798StillReject() {
      assertThatThrownBy(() -> consume("RETURN split(5, ',') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()");
      assertThatThrownBy(() -> consume("RETURN replace(5, 'a', 'b') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("replace()");
      assertThatThrownBy(() -> consume("RETURN btrim('a', 1, []) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("trim()");
    }

    // ===================== null propagation is not a type error =====================

    // Regression: #6608
    @Test
    void nullPropagationIsNotATypeError() {
      assertThat(single("RETURN split('a,b', null) AS r")).isNull();
      assertThat(single("RETURN replace('a', null, 'b') AS r")).isNull();
      assertThat(single("RETURN replace('a', 'a', null) AS r")).isNull();
      assertThat(single("RETURN lTrim('a', null) AS r")).isNull();
      assertThat(single("RETURN rTrim('a', null) AS r")).isNull();
      assertThat(single("RETURN btrim('a', null) AS r")).isNull();
      assertThat(single("RETURN char.length(null) AS r")).isNull();
    }

    // ===================== explicit conversion still works =====================

    // Regression: #6608
    @Test
    void explicitToStringConversionStillWorks() {
      assertThat(single("RETURN split('a1b', toString(1)) AS r").toString()).isEqualTo("[a, b]");
      assertThat(single("RETURN replace('a1b', toString(1), 'x') AS r")).isEqualTo("axb");
      assertThat(single("RETURN char.length(toString(42)) AS r")).isEqualTo(2L);
    }

    // ===================== valid arguments still work (no regression) =====================

    // Regression: #6608
    @Test
    void validArgumentsStillWork() {
      assertThat(single("RETURN split('a,b', ',') AS r").toString()).isEqualTo("[a, b]");
      assertThat(single("RETURN replace('abc', 'b', 'x') AS r")).isEqualTo("axc");
      assertThat(single("RETURN lTrim('xxabc', 'x') AS r")).isEqualTo("abc");
      assertThat(single("RETURN rTrim('abcxx', 'x') AS r")).isEqualTo("abc");
      assertThat(single("RETURN btrim('xxabcxx', 'x') AS r")).isEqualTo("abc");
      assertThat(single("RETURN trim(BOTH 'x' FROM 'xxabcxx') AS r")).isEqualTo("abc");
      assertThat(single("RETURN char.length('ab') AS r")).isEqualTo(2L);
      assertThat(single("RETURN char_length('ab') AS r")).isEqualTo(2L);
    }

    // ===================== pre-existing ambiguity noted by review, out of scope for this fix =====================

    // Regression: #6608
    @Test
    void btrimCalledWithThreePositionalArgumentsIsAPreExistingAmbiguityNotIntroducedByThisFix() {
      // btrim() has no dedicated SQL-style grammar rule (only the reserved TRIM keyword does - see
      // ParseTreeSearch#findTrimFunctionRecursive), so a 3-argument call to it is parsed as an
      // ordinary function call and reaches CypherTrimFunction's args.length == 3 branch positionally:
      // args[0] is read as "mode" (never LEADING/TRAILING, so it silently falls through to "trim both"),
      // args[1] as the trim character, and args[2] as the source - NOT args[0] as the source a caller
      // writing btrim(source, char, somethingElse) by analogy with the 2-arg form would expect. This
      // predates #6608 (this fix only added the type check on args[1]/args[2], it did not change which
      // position plays which role) and is pinned here as documented, current behaviour rather than fixed,
      // since resolving it is a separate, unscoped question of whether btrim() should even accept 3
      // arguments at all.
      assertThat(single("RETURN btrim('unused-as-mode', 'x', 'xxabcxx') AS r")).isEqualTo("abc");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #11692: the leading argument of {@code left()}, {@code right()} and {@code substring()} is
   * the STRING being sliced, yet any other value reached {@code Object.toString()} and was sliced as text, so
   * {@code left([1, 2], 1)} answered {@code "["}, {@code substring(a.v, 0)} on an integer property answered {@code "1"} and
   * {@code left(a.b, 2)} on a boolean property answered {@code "tr"}. Cypher declares {@code f(original :: STRING, ...)},
   * and Neo4j, Memgraph and FalkorDB all raise a type error: so must ArcadeDB, as the client error (HTTP 400) the rest of
   * the STRING family already raises (#5798, #6608) and the numeric positions of the same three functions raise (#6609).
   */
  @Nested
  class StringFunctionSlicedArgument extends TestHelper {

    @BeforeEach
    void createNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (a:Issue11692 {id: 1, v: 1, s: 'abc', b: true, l: [1, 2]})"));
    }

    // ===================== list literals (the reproducer) =====================

    // Regression: #11692
    @Test
    void leftOfListLiteralIsAClientTypeError() {
      assertStaticTypeError("RETURN left([1, 2], 1) AS r", "left()", "LIST");
    }

    // Regression: #11692
    @Test
    void rightOfListLiteralIsAClientTypeError() {
      assertStaticTypeError("RETURN right([1, 2], 1) AS r", "right()", "LIST");
    }

    // Regression: #11692
    @Test
    void substringOfListLiteralIsAClientTypeError() {
      assertStaticTypeError("RETURN substring([1, 2], 0) AS r", "substring()", "LIST");
    }

    // ===================== property values, known only once the query runs =====================

    // Regression: #11692
    @Test
    void substringOfIntegerPropertyIsAClientTypeError() {
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.v, 0) AS r", "substring()", "INTEGER");
    }

    // Regression: #11692
    @Test
    void leftOfBooleanPropertyIsAClientTypeError() {
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN left(a.b, 2) AS r", "left()", "BOOLEAN");
    }

    // Regression: #11692
    @Test
    void leftAndRightOfListPropertyAreClientTypeErrors() {
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN left(a.l, 1) AS r", "left()", "LIST");
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN right(a.l, 1) AS r", "right()", "LIST");
    }

    // Regression: #11692
    @Test
    void substringWithLengthOfIntegerPropertyIsAClientTypeError() {
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.v, 0, 1) AS r", "substring()", "INTEGER");
    }

    // Regression: #11692
    @Test
    void theTypeIsCheckedBeforeANullLengthDecidesTheAnswer() {
      // Same order as replace() (#5798): an out-of-domain argument is reported whichever other position is null.
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN left(a.l, null) AS r", "left()", "LIST");
      assertTypeError("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.v, null) AS r", "substring()", "INTEGER");
    }

    // ===================== literal non-string controls (#6608 family) =====================

    // Regression: #11692
    @Test
    void nonStringLiteralsAreClientTypeErrors() {
      assertStaticTypeError("RETURN left(5, 1) AS r", "left()", "INTEGER");
      assertStaticTypeError("RETURN right(true, 1) AS r", "right()", "BOOLEAN");
      assertStaticTypeError("RETURN substring(1.5, 0) AS r", "substring()", "FLOAT");
      assertStaticTypeError("RETURN left({a: 1}, 1) AS r", "left()", "MAP");
    }

    // Regression: #11692
    @Test
    void aNonStringLiteralFailsEvenWhenNoRowMatches() {
      // A literal's type is readable in the query text, so it is rejected before the query runs, as Neo4j does and as the
      // numeric positions of the same functions already are (#6609).
      assertStaticTypeError("MATCH (a:Issue11692) WHERE a.id = 42 RETURN left([1, 2], 1) AS r", "left()", "LIST");
      assertStaticTypeError("MATCH (a:Issue11692) WHERE a.id = 42 RETURN right(5, 1) AS r", "right()", "INTEGER");
      assertStaticTypeError("MATCH (a:Issue11692) WHERE a.id = 42 RETURN substring(true, 0) AS r", "substring()", "BOOLEAN");
    }

    // ===================== arguments that are still accepted =====================

    // Regression: #11692
    @Test
    void stringArgumentsStillWork() {
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN left(a.s, 2) AS r")).isEqualTo("ab");
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN right(a.s, 2) AS r")).isEqualTo("bc");
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.s, 1) AS r")).isEqualTo("bc");
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.s, 0, 1) AS r")).isEqualTo("a");
      assertThat(single("RETURN left('hello', 3) AS r")).isEqualTo("hel");
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN left(toString(a.v), 1) AS r")).isEqualTo("1");
    }

    // Regression: #11692
    @Test
    void nullPropagationIsNotATypeError() {
      assertThat(single("RETURN left(null, 1) AS r")).isNull();
      assertThat(single("RETURN right(null, 1) AS r")).isNull();
      assertThat(single("RETURN substring(null, 0) AS r")).isNull();
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN left(a.missing, 1) AS r")).isNull();
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN right(a.missing, 1) AS r")).isNull();
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN substring(a.missing, 0, 1) AS r")).isNull();
      assertThat(single("MATCH (a:Issue11692 {id: 1}) RETURN left(a.s, null) AS r")).isNull();
    }

    /** A literal: its type is readable in the query text, so the statement is refused before it runs. */
    private void assertStaticTypeError(final String query, final String function, final String actualType) {
      assertThatThrownBy(() -> consume(query))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Type mismatch")
          .hasMessageContaining(function)
          .hasMessageContaining("a STRING")
          .hasMessageContaining(actualType);
    }

    /** A value only known once the query runs: a run-time type error (issue #13859). */
    private void assertTypeError(final String query, final String function, final String actualType) {
      assertThatThrownBy(() -> consume(query))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Type mismatch")
          .hasMessageContaining(function)
          .hasMessageContaining("a STRING")
          .hasMessageContaining(actualType);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(rs.hasNext()).isFalse();
        return row.getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #6609: {@code RETURN left('a', [])} (and the same shape for {@code right()} and
   * {@code substring()}) reached an unchecked {@code (Number) args[1]} cast, so the {@code java.lang.ClassCastException}
   * escaped as {@code CommandExecutionException} / HTTP 500 "Error on transaction commit" instead of a client-facing
   * type error. Handing a LIST to a function declared {@code f(..., length :: INTEGER)} is the client's mistake, not an
   * internal fault: Neo4j answers {@code Neo.ClientError.Statement.TypeError} (22N27) and ArcadeDB must answer 400.
   *
   * <p>Same class of fix as issue #5484 (the numeric family) and issue #5798 (the STRING family): #5901's own
   * description names {@code left()}/{@code right()} as a follow-up left out of that fix's scope, and {@code substring()}
   * shares the same unchecked numeric cast path.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class LeftRightSubstringFunctionArgument extends TestHelper {

    // ===================== the reproducer =====================

    // Regression: #6609
    @Test
    void leftOfListLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN left('a', []) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("LIST");
    }

    // Regression: #6609
    @Test
    void rightOfListLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN right('a', []) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("right()")
          .hasMessageContaining("LIST");
    }

    // Regression: #6609
    @Test
    void substringOfListLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN substring('aa', 0, []) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("substring()")
          .hasMessageContaining("LIST");
    }

    // Regression: #6609
    @Test
    void substringOfListStartIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN substring('aa', []) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("substring()")
          .hasMessageContaining("LIST");
    }

    // ===================== other out-of-domain types =====================

    // Regression: #6609
    @Test
    void leftOfBooleanLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN left('a', true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #6609
    @Test
    void leftOfStringLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN left('a', 'two') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("STRING");
    }

    // Regression: #6609
    @Test
    void leftOfMapLengthIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN left('a', {a: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("MAP");
    }

    // ===================== runtime path (type known only once the query runs) =====================

    // Regression: #6609
    @Test
    void leftOfListPropertyIsRejectedAtRuntime() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue6609 {name: 'a', tags: [1, 2]})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue6609) RETURN left(n.name, n.tags) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("LIST");
    }

    // ===================== a literal fails even when no row matches =====================

    // Regression: #6609
    @Test
    void aListLiteralFailsEvenWhenNoRowMatches() {
      // Neo4j rejects an out-of-domain literal before running the query, so it fails even where the function would
      // never be called. Same parse-time guarantee already given to the pure-numeric family (issue #5484).
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue6609 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue6609) WHERE n.name = 'nobody' RETURN left('a', [1,2]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("LIST");
      assertThatThrownBy(() -> consume("MATCH (n:Issue6609) WHERE n.name = 'nobody' RETURN right('a', [1,2]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("right()")
          .hasMessageContaining("LIST");
      assertThatThrownBy(() -> consume("MATCH (n:Issue6609) WHERE n.name = 'nobody' RETURN substring('aa', 0, [1]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("substring()")
          .hasMessageContaining("LIST");
    }

    // ===================== the primary STRING argument =====================

    // Regression: #6609
    @Test
    void thePrimaryStringArgumentIsTypeChecked() {
      // Out of scope for #6609, closed by #11692: left()/right()/substring()'s primary text argument used to convert any
      // value via toString(). It is now the same client type error as the rest of the STRING family.
      assertThatThrownBy(() -> consume("RETURN left(5, 1) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("left()")
          .hasMessageContaining("INTEGER");
    }

    // ===================== arguments that are still accepted =====================

    // Regression: #6609
    @Test
    void nullPropagationIsNotATypeError() {
      assertThat(single("RETURN left('a', null) AS r")).isNull();
      assertThat(single("RETURN right('a', null) AS r")).isNull();
      assertThat(single("RETURN substring('a', null) AS r")).isNull();
      assertThat(single("RETURN substring('a', 0, null) AS r")).isNull();
    }

    // Regression: #6609
    @Test
    void normalArgumentsStillWork() {
      assertThat(single("RETURN left('hello', 3) AS r")).isEqualTo("hel");
      assertThat(single("RETURN right('hello', 3) AS r")).isEqualTo("llo");
      assertThat(single("RETURN substring('hello', 1, 3) AS r")).isEqualTo("ell");
      assertThat(single("RETURN substring('hello', 1) AS r")).isEqualTo("ello");
    }

    // Regression: #6609
    @Test
    void negativeLengthIsStillAClientErrorNotATypeError() {
      // Regression guard: a well-typed but out-of-range Number (issue #5296/#5793) must still be reported the way it
      // was before this fix, distinct from the type-mismatch message this issue adds.
      assertThatThrownBy(() -> consume("RETURN left('a', -1) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("negative length")
          .hasMessageNotContaining("Type mismatch");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #5793: {@code substring()} with a negative start index or a negative length raised a
   * plain {@code CommandExecutionException}, which the HTTP layer maps to a 500 status - a server-error
   * classification for what is really an invalid-argument client error. The sibling functions {@code left()} and
   * {@code right()} were already fixed the same way for issue #5296: they throw {@code CommandSemanticException},
   * which extends {@code CommandParsingException} and which {@code AbstractServerHttpHandler} maps to 400. This test
   * pins {@code substring()} to the same classification.
   */
  @Nested
  class SubstringNegativeArgument extends TestHelper {

    // Regression: #5793
    @Test
    void substringNegativeStartIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN substring('hi', -1) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .isInstanceOf(CommandParsingException.class)
          .isNotInstanceOf(CommandExecutionException.class);
    }

    // Regression: #5793
    @Test
    void substringNegativeStartWithLengthIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN substring('hi', -3, 2) AS r"))
          .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #5793
    @Test
    void substringNegativeLengthIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN substring('hi', 1, -2) AS r"))
          .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #5793
    @Test
    void substringNegativeStartAndLengthIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN substring('hi', -1, 2) AS r"))
          .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #5793
    @Test
    void substringNonNegativeArgumentsStillWork() {
      // Guard against an over-broad fix that rejects legitimate calls.
      assertThat(single("RETURN substring('hello world', 6) AS r")).isEqualTo("world");
      assertThat(single("RETURN substring('hello world', 0, 5) AS r")).isEqualTo("hello");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        rs.hasNext();
      }
    }
  }

  /**
   * Regression test for issue #5809: {@code substring(original, start, null)} correctly propagated {@code null} (the
   * fix for #5193) as long as {@code start < length(original)}, but fell through to the two-argument "empty tail"
   * behavior and returned {@code ""} once {@code start} reached or passed the end of the string. Null propagation
   * for an explicit {@code null} length argument must not depend on where the start index lands - the boundary check
   * that returns {@code ""} for the omitted-length form must not run before the explicit-null check for the
   * three-argument form.
   */
  @Nested
  class SubstringNullLengthBoundary extends TestHelper {

    // Regression: #5809
    @Test
    void substringPropagatesNullLengthWhenStartIsBeforeTheEnd() {
      // The #5193 witness - already correct before this fix, pinned here so a regression is caught alongside the
      // boundary cases below.
      assertThat(single("RETURN substring('ab', 1, null) AS r")).isNull();
    }

    // Regression: #5809
    @Test
    void substringPropagatesNullLengthWhenStartIsAtTheEnd() {
      assertThat(single("RETURN substring('ab', 2, null) AS r")).isNull();
    }

    // Regression: #5809
    @Test
    void substringPropagatesNullLengthWhenStartIsPastTheEnd() {
      assertThat(single("RETURN substring('ab', 3, null) AS r")).isNull();
    }

    // Regression: #5809
    @Test
    void substringStillReturnsTheEmptyTailWhenLengthIsOmittedAtOrPastTheEnd() {
      // The two-argument (length omitted) form legitimately returns the empty tail at and past the boundary - this
      // is the behavior that must not be disturbed by the null-length fix above.
      assertThat(single("RETURN substring('ab', 2) AS r")).isEqualTo("");
      assertThat(single("RETURN substring('ab', 3) AS r")).isEqualTo("");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }
  }

  /** The string functions count code points, not UTF-16 units. */
  @Nested
  class CodePoints extends TestHelper {
    private static final String GRIN = new String(Character.toChars(0x1F600));

    // Regression: #8998
    @Test
    void stringFunctionsCountCodePoints() {
      final String s = GRIN + "a";
      assertThat(column("RETURN size($s) AS v", "v", "s", s)).containsExactly(2L);
      assertThat(column("RETURN char_length($s) AS v", "v", "s", s)).containsExactly(2L);
      assertThat(column("RETURN left($s, 1) AS v", "v", "s", s)).containsExactly(GRIN);
      assertThat(column("RETURN left($s, 5) AS v", "v", "s", s)).containsExactly(s);
      assertThat(column("RETURN left($s, 0) AS v", "v", "s", s)).containsExactly("");
      assertThat(column("RETURN right($s, 1) AS v", "v", "s", s)).containsExactly("a");
      assertThat(column("RETURN right($s, 2) AS v", "v", "s", s)).containsExactly(s);
      assertThat(column("RETURN right($s, 0) AS v", "v", "s", s)).containsExactly("");
      assertThat(column("RETURN substring($s, 1) AS v", "v", "s", s)).containsExactly("a");
      assertThat(column("RETURN substring($s, 0, 1) AS v", "v", "s", s)).containsExactly(GRIN);
      assertThat(column("RETURN substring($s, 2) AS v", "v", "s", s)).containsExactly("");
      assertThat(column("RETURN substring($s, 0, 10) AS v", "v", "s", s)).containsExactly(s);
      assertThat(column("RETURN substring($s, 1, 2147483647) AS v", "v", "s", s)).containsExactly("a");
      assertThat(column("RETURN reverse($s) AS v", "v", "s", s)).containsExactly("a" + GRIN);
    }

    // Regression: #8998
    @Test
    void stringFunctionsUnchangedOnBmpText() {
      assertThat(column("RETURN size('hello') AS v", "v")).containsExactly(5L);
      assertThat(column("RETURN left('hello', 2) AS v", "v")).containsExactly("he");
      assertThat(column("RETURN right('hello', 2) AS v", "v")).containsExactly("lo");
      assertThat(column("RETURN substring('hello', 1, 3) AS v", "v")).containsExactly("ell");
    }

    // Regression: #8998
    @Test
    void substringAndNegativeLengthsOnSeveralSupplementaryCharacters() {
      final String s = GRIN + GRIN + "b" + GRIN + "c";
      assertThat(column("RETURN substring($s, 1, 3) AS v", "v", "s", s)).containsExactly(GRIN + "b" + GRIN);
      assertThat(column("RETURN substring($s, 3) AS v", "v", "s", s)).containsExactly(GRIN + "c");
      assertThat(column("RETURN left($s, 3) AS v", "v", "s", s)).containsExactly(GRIN + GRIN + "b");
      assertThat(column("RETURN right($s, 3) AS v", "v", "s", s)).containsExactly("b" + GRIN + "c");
      assertThatThrownBy(() -> column("RETURN left($s, -1) AS v", "v", "s", s)).isInstanceOf(CommandSemanticException.class);
      assertThatThrownBy(() -> column("RETURN right($s, -1) AS v", "v", "s", s)).isInstanceOf(CommandSemanticException.class);
    }

    private List<Object> column(final String query, final String column, final Object... params) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.getProperty(column));
        }
      }
      return out;
    }
  }

  /**
   * Issue #14089: every slice of the empty text is the empty text, so {@code substring('', start[, length])} and {@code left('', length)}
   * answer {@code ''} whatever the start or the length, as Neo4j does; they used to refuse a negative one. A text with content still
   * refuses a negative start or length, and {@code right()} refuses a negative length on any text, as Neo4j does too.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  // Regression: #14089
  @Nested
  class EmptyTextSlicing extends TestHelper {
    @Test
    void theEmptyTextAnswersTheEmptyText() {
      assertThat(value("RETURN substring('', 2, -1) AS x")).isEqualTo("");
      assertThat(value("RETURN substring('', -3) AS x")).isEqualTo("");
      assertThat(value("RETURN substring('', -3, 2) AS x")).isEqualTo("");
      assertThat(value("RETURN left('', -2) AS x")).isEqualTo("");
    }

    @Test
    void theEmptyTextFromAPropertyAnswersTheEmptyText() {
      database.transaction(() -> database.command("opencypher", "CREATE (:N {s: ''})"));
      assertThat(value("MATCH (n:N) RETURN substring(n.s, -1, 1) AS x")).isEqualTo("");
      assertThat(value("MATCH (n:N) RETURN left(n.s, -1) AS x")).isEqualTo("");
    }

    @Test
    void aValidIndexOnTheEmptyTextAnswersAsBefore() {
      assertThat(value("RETURN substring('', 0) AS x")).isEqualTo("");
      assertThat(value("RETURN substring('', 2) AS x")).isEqualTo("");
      assertThat(value("RETURN substring('', 0, 3) AS x")).isEqualTo("");
      assertThat(value("RETURN left('', 0) AS x")).isEqualTo("");
      assertThat(value("RETURN right('', 0) AS x")).isEqualTo("");
    }

    @Test
    void nullStillAnswersNull() {
      assertThat(value("RETURN substring('', null) AS x")).isNull();
      assertThat(value("RETURN substring('', -1, null) AS x")).isNull();
      assertThat(value("RETURN left('', null) AS x")).isNull();
      assertThat(value("RETURN substring(null, -1) AS x")).isNull();
    }

    @Test
    void aWrongTypeIsStillRefused() {
      assertThatThrownBy(() -> value("RETURN substring('', 'a') AS x")).isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> value("RETURN left('', [1]) AS x")).isInstanceOf(CommandParsingException.class);
    }

    @Test
    void aNegativeIndexOnATextWithContentIsStillRefused() {
      assertThatThrownBy(() -> value("RETURN substring('hello', 2, -1) AS x")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("negative length");
      assertThatThrownBy(() -> value("RETURN substring('hello', -3) AS x")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("negative start");
      assertThatThrownBy(() -> value("RETURN left('hello', -2) AS x")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("negative length");
      assertThatThrownBy(() -> value("RETURN right('hello', -2) AS x")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("negative length");
      assertThatThrownBy(() -> value("RETURN right('', -2) AS x")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("negative length");
    }

    private Object value(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        assertThat(rs.hasNext()).isTrue();
        final Object value = rs.next().getProperty("x");
        assertThat(rs.hasNext()).isFalse();
        return value;
      }
    }
  }
}
