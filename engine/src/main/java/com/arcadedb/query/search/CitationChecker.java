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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Checks the {@code [n]} citations of a draft answer against the evidence a search numbered ({@link SearchEvidence}).
 * <p>
 * It checks references and nothing else: every number the answer cites must be one the search returned. It does not read the passage,
 * so an answer that cites a real passage for a claim the passage does not make passes. A marker is {@code [3]}, {@code [1, 4]},
 * {@code [2-5]} or a mix, {@code [1-3, 7]}; brackets that hold anything else are not citations.
 */
public final class CitationChecker {
  public static final int MAX_ANSWER_CHARS = 100_000;
  /** The widest range a marker may span: a {@code [1-999999999]} is an attempt to make the checker enumerate, not a citation. */
  public static final int MAX_RANGE        = 1_000;

  /**
   * Possessive quantifiers throughout: a marker that never closes is abandoned in one pass over its text instead of being retried at
   * every split of its digits and separators.
   */
  private static final Pattern MARKER = Pattern.compile("\\[\\s*+(\\d++(?:\\s*+[-,]\\s*+\\d++)*+)\\s*+]");
  private static final Pattern PART   = Pattern.compile("\\s*+,\\s*+");

  /**
   * @param cited     the numbers the answer cites that the evidence holds, ascending
   * @param invalid   the numbers it cites that the evidence does not hold, ascending
   * @param malformed the markers that cannot be read as citations: a backwards or oversized range, a number too large to be one
   */
  public record Result(List<Integer> cited, List<Integer> invalid, List<String> malformed) {
    /** True when the answer cites at least one passage and every marker in it resolves. */
    public boolean grounded() {
      return !cited.isEmpty() && invalid.isEmpty() && malformed.isEmpty();
    }
  }

  private CitationChecker() {
  }

  /**
   * @param answer          the draft answer
   * @param evidenceNumbers the numbers of the evidence the search returned
   *
   * @throws IllegalArgumentException when the answer is longer than {@link #MAX_ANSWER_CHARS}
   */
  public static Result check(final String answer, final Set<Integer> evidenceNumbers) {
    if (answer.length() > MAX_ANSWER_CHARS)
      throw new IllegalArgumentException("'answer' is longer than " + MAX_ANSWER_CHARS + " characters");

    final Set<Integer> cited = new TreeSet<>();
    final Set<Integer> invalid = new TreeSet<>();
    final List<String> malformed = new ArrayList<>();

    final Matcher marker = MARKER.matcher(answer);
    while (marker.find()) {
      final List<Integer> numbers = numbersOf(marker.group(1));
      if (numbers == null) {
        malformed.add(marker.group());
        continue;
      }
      for (final int number : numbers)
        (evidenceNumbers.contains(number) ? cited : invalid).add(number);
    }
    return new Result(List.copyOf(cited), List.copyOf(invalid), List.copyOf(malformed));
  }

  /** The numbers a marker's text names, or null when one of its parts cannot be read as citations. */
  private static List<Integer> numbersOf(final String text) {
    final List<Integer> numbers = new ArrayList<>();
    for (final String part : PART.split(text)) {
      final int dash = part.indexOf('-');
      if (dash < 0) {
        final Integer number = number(part);
        if (number == null)
          return null;
        numbers.add(number);
        continue;
      }
      final Integer from = number(part.substring(0, dash).strip());
      final Integer to = number(part.substring(dash + 1).strip());
      if (from == null || to == null || from > to || to - from > MAX_RANGE)
        return null;
      for (int n = from; n <= to; n++)
        numbers.add(n);
    }
    return numbers;
  }

  /** A number of at most nine digits, which fits an int; null for a longer one. */
  private static Integer number(final String digits) {
    return digits.length() > 9 ? null : Integer.valueOf(digits);
  }
}
