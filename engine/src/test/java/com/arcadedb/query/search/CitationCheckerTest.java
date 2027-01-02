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
package com.arcadedb.query.search;

import com.arcadedb.query.search.CitationChecker.Result;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CitationCheckerTest {
  private static final Set<Integer> ONLY_ONE = Set.of(1);

  @Test
  void aNumberTheEvidenceHoldsResolvesAndOneItDoesNotIsRejected() {
    final Result result = CitationChecker.check("Northstar customers can return items within 30 days [1]. Gift cards are excluded [9].",
        ONLY_ONE);

    assertThat(result.cited()).containsExactly(1);
    assertThat(result.invalid()).containsExactly(9);
    assertThat(result.malformed()).isEmpty();
    assertThat(result.grounded()).isFalse();
  }

  @Test
  void anAnswerWhoseEveryCitationResolvesIsGrounded() {
    final Result result = CitationChecker.check("Returns are accepted for 30 days [1].", ONLY_ONE);

    assertThat(result.cited()).containsExactly(1);
    assertThat(result.invalid()).isEmpty();
    assertThat(result.grounded()).isTrue();
  }

  @Test
  void anAnswerThatCitesNothingIsNotGrounded() {
    final Result result = CitationChecker.check("Returns are accepted for 30 days.", ONLY_ONE);

    assertThat(result.cited()).isEmpty();
    assertThat(result.grounded()).isFalse();
  }

  @Test
  void aListAndARangeCiteEachNumberTheyName() {
    final Result result = CitationChecker.check("A [1, 4], B [2-3], C [5].", Set.of(1, 2, 3, 4));

    assertThat(result.cited()).containsExactly(1, 2, 3, 4);
    assertThat(result.invalid()).containsExactly(5);
  }

  @Test
  void aNumberCitedTwiceIsListedOnceInOrder() {
    final Result result = CitationChecker.check("[3] and [1] and [3]", Set.of(1, 3));

    assertThat(result.cited()).containsExactly(1, 3);
  }

  @Test
  void zeroIsNeverEvidence() {
    final Result result = CitationChecker.check("array[0] and [1]", ONLY_ONE);

    assertThat(result.invalid()).containsExactly(0);
    assertThat(result.grounded()).isFalse();
  }

  @Test
  void aBackwardsOrOversizedRangeIsMalformedNotExpanded() {
    final Result result = CitationChecker.check("[3-1] and [1-" + (CitationChecker.MAX_RANGE + 2) + "] and [1]", Set.of(1, 2, 3));

    assertThat(result.malformed()).containsExactly("[3-1]", "[1-" + (CitationChecker.MAX_RANGE + 2) + "]");
    assertThat(result.cited()).containsExactly(1);
    assertThat(result.invalid()).isEmpty();
    assertThat(result.grounded()).isFalse();
  }

  @Test
  void aNumberTooLargeToBeAnEvidenceNumberIsMalformed() {
    final Result result = CitationChecker.check("[12345678901] and [1]", ONLY_ONE);

    assertThat(result.malformed()).containsExactly("[12345678901]");
    assertThat(result.grounded()).isFalse();
  }

  @Test
  void bracketsThatHoldMoreThanNumbersAreNotCitations() {
    final Result result = CitationChecker.check("see [the policy], [1a] and [] but [1] says 30 days", ONLY_ONE);

    assertThat(result.cited()).containsExactly(1);
    assertThat(result.invalid()).isEmpty();
    assertThat(result.malformed()).isEmpty();
    assertThat(result.grounded()).isTrue();
  }

  @Test
  void anAnswerPastTheBoundIsRefused() {
    assertThatThrownBy(() -> CitationChecker.check("x".repeat(CitationChecker.MAX_ANSWER_CHARS + 1), ONLY_ONE))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(String.valueOf(CitationChecker.MAX_ANSWER_CHARS));
  }

  @Test
  void aLongRunOfDigitsAndSeparatorsIsCheckedInLinearTime() {
    final String hostile = "[" + "1,".repeat(40_000) + "x";

    final Result result = CitationChecker.check(hostile, ONLY_ONE);

    assertThat(result.cited()).isEmpty();
  }
}
